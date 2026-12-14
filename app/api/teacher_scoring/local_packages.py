"""教师评分工作台本地试卷包端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExamGradingTask,
    BizExamGradingTemplate,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizPackageUpload,
)
from app.models.modules.users import User
from app.services.assignment_strategies import resolve_exam_strategy
from app.services.candidate_assignment_pipeline import (
    load_candidate_assignments_artifact,
    parse_candidate_assignments,
    persist_candidate_assignments,
)
from app.services.candidate_assignment_store import (
    assignment_to_dict,
    delete_candidate_assignments,
    list_candidate_assignments,
)
from app.services.file_role_recognition import (
    is_answer_supporting_document as _is_answer_supporting_document,
    is_blank_supporting_document as _is_blank_supporting_document,
    is_student_answer_document as _is_student_answer_document,
)
from app.services.package_structure_recognition import (
    infer_paper_prefix,
    recognize_package_structure,
)
from app.services.package_student_store import (
    get_student_answer_json,
    list_student_nos,
)
from app.services.paper_structure_builder import (
    enrich_reference_answers_with_max_score,
    parse_blank_paper,
)
from app.services.structure_serializer import serialize_package
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_owned_exam,
    _get_owned_local_package,
    _get_subject_id,
    _record_access_condition,
)
from app.services.teacher_scoring.common import (
    _copy_stream_in_chunks,
    _extract_result_comment,
    _extract_result_score,
    _normalize_local_package_id,
    _parsed_package_name,
    _safe_upload_name,
    _save_upload_file_stream,
    _success_response_with_data,
    _to_int_or_none,
)
from app.services.teacher_scoring.constants import LOCAL_PACKAGE_STAGE_DIR
from app.services.teacher_scoring.exam_materials import (
    _bound_exam_blank_paper_json,
    _expected_reference_questions_from_package,
    _find_supporting_word_document,
)
from app.services.teacher_scoring.package_parsing import _resolve_student_answer_folder
from app.services.teacher_scoring.parse_pipeline import _collect_candidate_folder_paths
from app.services.teacher_scoring.result_processing import (
    _apply_database_q4_route_selection,
    _save_local_grading_record,
    _set_formal_score_on_student_json,
)
from app.services.teacher_scoring.schema_patches import (
    _ensure_grading_record_schema,
    _ensure_local_package_schema,
)
from app.services.teacher_scoring.serializers import (
    _grading_record_to_dict,
    _local_package_to_dict,
    _resolve_local_package_storage_root,
)
from app.services.teacher_scoring.standards_service import _effective_local_package_student_count
from app.services.teacher_scoring.storage import _build_local_package_final_dir
from app.services.teacher_scoring_document_parser import (
    process_package_documents,
    process_reference_document,
)
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from pathlib import Path
from sqlalchemy import (
    func,
    select,
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import defer
from starlette.requests import Request
from starlette.responses import FileResponse
from uuid import uuid4
import json
import os
import shutil
import subprocess
import zipfile


async def register_local_package(request: Request):
    """登记或匹配浏览器本地试卷包，不上传大文件。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    try:
        data = await request.json()
    except Exception:
        return error_response("本地试卷包数据格式不正确", code=400, http_status_code=400)

    package_name = str(data.get("package_name") or "").strip()
    package_fingerprint = str(data.get("package_fingerprint") or "").strip()
    source_token = str(data.get("source_token") or "").strip()
    if not package_name:
        return error_response("试卷包名称不能为空")
    if not package_fingerprint:
        return error_response("试卷包指纹不能为空")

    structure_summary = data.get("structure_summary") if isinstance(data.get("structure_summary"), dict) else {}
    answer_index = data.get("answer_index") if isinstance(data.get("answer_index"), list) else []
    file_manifest = data.get("file_manifest") if isinstance(data.get("file_manifest"), list) else []

    def _pick_best_package_id(candidates):
        """从 (local_package_id, updated_at) 行中选最优记录 ID。

        匹配阶段只查主键和更新时间两个小字段，避免把 parsed_students 等
        几十 MB 的 JSON 大字段拉进 MySQL 排序缓冲区（Out of sort memory）。
        优先选历史评分记录最多的试卷包，其次按更新时间。
        """
        candidate_list = [
            (int(row[0]), row[1].timestamp() if row[1] else 0)
            for row in (candidates or [])
            if row[0] is not None
        ]
        if not candidate_list:
            return None
        record_count_map = {}
        ids = [item[0] for item in candidate_list]
        count_rows = db.execute(
            select(
                BizLocalGradingRecord.local_package_id,
                func.count(BizLocalGradingRecord.record_id),
            )
            .where(
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                BizLocalGradingRecord.local_package_id.in_(ids),
            )
            .group_by(BizLocalGradingRecord.local_package_id)
        ).all()
        record_count_map = {row[0]: int(row[1] or 0) for row in count_rows}
        return sorted(
            candidate_list,
            key=lambda item: (record_count_map.get(item[0], 0), item[1], item[0]),
            reverse=True,
        )[0][0]

    def _package_has_real_students(package) -> bool:
        # 只有解析出真实题目（非 is_blank 且 result 非空）的试卷包才可复用；
        # 历史“考生数量对、题目全空”的坏缓存不允许再被指纹匹配命中。
        students = package.parsed_students
        if not isinstance(students, list):
            return False
        return any(
            isinstance(student, dict)
            and not student.get("is_blank")
            and isinstance(student.get("result"), list)
            and student["result"]
            for student in students
        )

    def _find_matching_package(db):
        # 四级匹配：完整指纹 -> 快速指纹 -> 学号哈希 -> 文件指纹。
        # 文件指纹只依赖原始文件（路径+大小+内容哈希），可以在
        # Word 全量转换之前计算，用于“重复上传同一试卷包”秒级复用。
        for condition in (
            [BizLocalExamPackage.package_fingerprint == package_fingerprint],
            [BizLocalExamPackage.quick_fingerprint == quick_fingerprint] if quick_fingerprint else None,
            [BizLocalExamPackage.student_no_hash == student_no_hash] if student_no_hash else None,
            [BizLocalExamPackage.file_fingerprint == file_fingerprint] if file_fingerprint else None,
        ):
            if not condition:
                continue
            rows = db.execute(
                select(
                    BizLocalExamPackage.local_package_id,
                    BizLocalExamPackage.updated_at,
                ).where(
                    *base_package_filters,
                    *condition,
                )
            ).all()
            best_id = _pick_best_package_id(rows)
            if best_id is None:
                continue
            candidate = db.execute(
                select(BizLocalExamPackage).where(
                    BizLocalExamPackage.local_package_id == best_id
                )
            ).scalar_one_or_none()
            if candidate is not None and _package_has_real_students(candidate):
                return candidate
        return None

    _ensure_local_package_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        base_package_filters = [
            BizLocalExamPackage.subject_id == subject_id,
            BizLocalExamPackage.exam_id == exam_id,
            _record_access_condition(BizLocalExamPackage, user["user_id"]),
            BizLocalExamPackage.status == "active",
        ]
        quick_fingerprint = str(data.get("quick_fingerprint") or "").strip()
        student_no_hash = str(data.get("student_no_hash") or "").strip()
        file_fingerprint = str(data.get("file_fingerprint") or "").strip()
        probe = bool(data.get("probe"))
        package = _find_matching_package(db)
        matched = package is not None
        if matched and probe:
            # 探测模式：只查询是否已有同内容试卷包，不改动任何数据。
            return success_response(
                {"matched": True, "package": _local_package_to_dict(package)},
                message="已匹配历史试卷包",
                code=0,
            )
        if not package:
            if probe:
                # 探测未命中时不创建记录，等真正解析完成后再登记。
                return success_response({"matched": False, "package": None}, code=0)
            package = BizLocalExamPackage(
                subject_id=subject_id,
                exam_id=exam_id,
                creator_id=int(user["user_id"]),
                package_name=_parsed_package_name(package_name) if source_token else package_name,
                package_fingerprint=package_fingerprint,
            )
            db.add(package)

        if not matched and source_token:
            package_name = _parsed_package_name(package_name)
        package.package_name = package_name
        package.quick_fingerprint = quick_fingerprint or None
        package.file_fingerprint = file_fingerprint or None
        package.folder_name = str(data.get("folder_name") or "").strip() or None
        package.json_file_name = str(data.get("json_file_name") or "").strip() or None
        package.json_file_size = _to_int_or_none(data.get("json_file_size"))
        package.student_count = _to_int_or_none(data.get("student_count")) or len(answer_index)
        package.image_count = _to_int_or_none(data.get("image_count")) or len(file_manifest)
        package.word_document_count = _to_int_or_none(data.get("word_document_count")) or 0
        package.total_file_size = _to_int_or_none(data.get("total_file_size"))
        package.total_image_size = _to_int_or_none(data.get("total_image_size"))
        package.total_word_size = _to_int_or_none(data.get("total_word_size"))
        package.student_no_hash = student_no_hash or None
        package.structure_summary = structure_summary
        package.answer_index = answer_index
        package.file_manifest = file_manifest
        if isinstance(data.get("parsed_students"), list):
            package.parsed_students = data["parsed_students"]
        if isinstance(data.get("parsed_image_manifest"), list):
            package.parsed_image_manifest = data["parsed_image_manifest"]
        if source_token and structure_summary.get("answer_key_name"):
            package.reference_answers = None
            package.answer_key_json = None
        if source_token and structure_summary.get("blank_paper_name"):
            package.blank_paper_json = None
        if isinstance(data.get("reference_answers"), list):
            package.reference_answers = data["reference_answers"]
        if isinstance(data.get("blank_paper_json"), dict):
            package.blank_paper_json = data["blank_paper_json"]
        if isinstance(data.get("answer_key_json"), dict):
            package.answer_key_json = data["answer_key_json"]
        package.status = "active"
        db.commit()
        db.refresh(package)

    if source_token:
        stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user["user_id"]) / source_token
        with get_db() as db:
            final_dir = _build_local_package_final_dir(db, package.local_package_id)
        try:
            final_dir.parent.mkdir(parents=True, exist_ok=True)
            if final_dir.exists():
                shutil.rmtree(final_dir)
            if stage_dir.exists():
                shutil.move(str(stage_dir), str(final_dir))
                with get_db() as db:
                    stored = db.execute(
                        select(BizLocalExamPackage).where(
                            BizLocalExamPackage.local_package_id == package.local_package_id
                        )
                    ).scalar_one_or_none()
                    if stored:
                        stored.parsed_storage_path = final_dir.relative_to(settings.MCP_BASE_DIR).as_posix()
                        assignment_result = load_candidate_assignments_artifact(final_dir, stage_dir)
                        persist_candidate_assignments(
                            db,
                            local_package_id=stored.local_package_id,
                            subject_id=stored.subject_id,
                            exam_id=stored.exam_id,
                            creator_id=stored.creator_id,
                            assignment_result=assignment_result,
                        )
                        db.commit()
                        db.refresh(stored)
                        package = stored
        except Exception as exc:
            mcp_logger.error(f"移动本地试卷包持久化文件失败: {exc}")

    return success_response({
        "matched": matched,
        "package": _local_package_to_dict(package),
    }, message="本地试卷包匹配成功" if matched else "本地试卷包登记成功", code=0)


async def process_local_package(request: Request):
    """批量转换试卷包中的学生 Word，并保存参考答案原文件。"""
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    # 试卷包文件夹可能包含上千个文件（考生文档 + 数据库备份等），
    # Starlette 默认限制 1000 个文件 part、1MB 字段，超限会直接返回 400，
    # 这里显式放宽，避免大试卷包上传被框架拦截。
    try:
        form = await request.form(
            max_files=20000,
            max_fields=10000,
            max_part_size=512 * 1024 * 1024,
        )
    except Exception as exc:
        mcp_logger.error(f"解析试卷包上传表单失败: {exc}")
        return error_response(
            f"上传数据解析失败：{exc}",
            code=400,
            http_status_code=400,
        )
    package_name = str(form.get("package_name") or "").strip()
    uploaded_files = form.getlist("files")
    try:
        relative_paths = json.loads(str(form.get("file_paths") or "[]"))
    except (TypeError, json.JSONDecodeError):
        relative_paths = []
    try:
        raw_folder_paths = json.loads(str(form.get("folder_paths") or "[]"))
    except (TypeError, json.JSONDecodeError):
        raw_folder_paths = []
    folder_paths = [
        str(item)
        for item in raw_folder_paths
        if isinstance(item, str) and item.strip()
    ] if isinstance(raw_folder_paths, list) else []
    if not package_name or (not uploaded_files and not folder_paths):
        return error_response("试卷包名称和试卷包文件不能为空", code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

    token = uuid4().hex
    stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user["user_id"]) / token
    input_dir = stage_dir / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    saved_inputs: list[Path] = []
    try:
        for index, upload in enumerate(uploaded_files):
            if not getattr(upload, "filename", None):
                continue
            raw_relative = str(relative_paths[index] if index < len(relative_paths) else upload.filename)
            if Path(upload.filename).suffix.lower() == ".zip":
                archive_path = Path(upload.filename).name
                try:
                    with zipfile.ZipFile(upload.file) as archive:
                        for member in archive.infolist():
                            raw_member_path = member.filename.replace("\\", "/")
                            member_path = Path(raw_member_path)
                            if member_path.is_absolute() or ".." in member_path.parts:
                                continue
                            safe_parts = [part for part in member_path.parts if part not in ("", ".")]
                            if not safe_parts:
                                continue
                            relative_member = Path(*safe_parts)
                            target = input_dir / relative_member
                            if member.is_dir():
                                target.mkdir(parents=True, exist_ok=True)
                                folder_paths.append(relative_member.as_posix())
                                continue
                            target.parent.mkdir(parents=True, exist_ok=True)
                            with archive.open(member) as source, target.open("wb") as destination:
                                _copy_stream_in_chunks(source, destination)
                            saved_inputs.append(target)
                            parent = relative_member.parent
                            while parent.parts:
                                folder_paths.append(parent.as_posix())
                                parent = parent.parent
                except zipfile.BadZipFile as exc:
                    raise ValueError(f"压缩包无法读取：{archive_path}") from exc
                continue
            relative = Path(raw_relative.replace("\\", "/"))
            if relative.is_absolute() or ".." in relative.parts:
                continue
            relative = Path(*[part for part in relative.parts if part not in ("", ".")])
            if not relative.parts:
                relative = Path(upload.filename)
            target = input_dir / relative
            # 单个文件保存失败（如超长路径触发 Windows MAX_PATH）只跳过，
            # 不让一个考生的异常提交拖垮整包上传
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                await _save_upload_file_stream(upload, target)
            except OSError as save_exc:
                mcp_logger.warning(
                    f"跳过无法保存的答案文件: relative={relative.as_posix()}, error={save_exc}"
                )
                continue
            saved_inputs.append(target)

        def save_supporting(field_name: str) -> Path | None:
            upload = form.get(field_name)
            if not upload or not getattr(upload, "filename", None):
                return None
            target = stage_dir / "supporting" / Path(upload.filename).name
            target.parent.mkdir(parents=True, exist_ok=True)
            return target

        answer_upload = form.get("answer_key")
        answer_path = save_supporting("answer_key")
        if answer_path:
            await _save_upload_file_stream(answer_upload, answer_path)

        # 试卷结构只来自考试管理中绑定的空白试卷。答卷解析请求不再接受
        # 空白试卷覆盖参数，也不从考生文件中反推模板。
        blank_path = None
        if exam.blank_paper_path:
            configured_blank = (Path(settings.MCP_BASE_DIR) / str(exam.blank_paper_path)).resolve()
            base_dir = Path(settings.MCP_BASE_DIR).resolve()
            try:
                configured_blank.relative_to(base_dir)
            except ValueError:
                configured_blank = None
            if configured_blank and configured_blank.is_file():
                blank_path = stage_dir / "supporting" / configured_blank.name
                blank_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(configured_blank, blank_path)
        if not blank_path or not blank_path.is_file():
            raise ValueError("当前考试尚未上传空白试卷，请先到考试管理中新增或编辑考试并上传空白试卷")

        # 空白试卷必须由教师在考试管理中明确上传；不再从考生作答文件反推，
        # 避免考生改动过的文件被误当成试卷结构模板。

        student_documents = [
            path for path in saved_inputs
            if _is_student_answer_document(path)
            and not _is_answer_supporting_document(path)
            and not _is_blank_supporting_document(path)
            and not (blank_path and path.name == blank_path.name)
            and not (answer_path and path.name == answer_path.name)
        ]
        json_candidates = [
            path for path in saved_inputs if path.suffix.lower() == ".json"
        ]
        existing_json = json_candidates[0] if json_candidates else None
        # 空白卷解析：试卷结构只允许来自考试绑定的空白试卷。
        blank_paper_document = None
        blank_paper_images: list = []
        if blank_path and blank_path.is_file():
            try:
                blank_parsed = parse_blank_paper(blank_path, stage_dir / "parsed")
                blank_paper_document = blank_parsed.get("blank_paper_json")
                # 空白卷参考图片并入包图片清单：只有进入 parsed_image_manifest，
                # 前端图片解析器才能按 media/blank_paper/... 引用显示
                blank_paper_images = blank_parsed.get("images") or []
            except Exception as blank_exc:
                mcp_logger.warning(f"空白试卷解析失败: {blank_exc}")
        # 试卷前缀从 input 目录推断（33A 包误用默认 32A 会导致考生 ID 带错误前缀）
        inferred_paper = infer_paper_prefix(input_dir)
        # 上传表单可能包含完整目录树；这里只把试卷目录下的直接考生目录
        # 传给文档解析器，避免工程内部目录被追加为空白考生。
        folder_paths = _collect_candidate_folder_paths(input_dir, inferred_paper)
        # 表单明确指定的答案卷/空白卷相对路径（显式指定优先于文件名关键词猜测）
        known_answer_key_rel = None
        known_blank_paper_rel = None
        try:
            if answer_path and answer_path.is_file():
                known_answer_key_rel = answer_path.relative_to(stage_dir).as_posix()
            if blank_path and blank_path.is_file():
                known_blank_paper_rel = blank_path.relative_to(stage_dir).as_posix()
        except ValueError:
            pass
        parsed = process_package_documents(
            student_documents=student_documents,
            existing_json=existing_json,
            input_files=saved_inputs,
            output_dir=stage_dir / "parsed",
            input_root=input_dir,
            folder_paths=folder_paths,
            blank_paper_document=blank_paper_document,
            paper=inferred_paper,
            llm_options={
                "enabled": (
                    bool(settings.REFERENCE_PARSER_LLM_ENABLED)
                    and bool(str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip())
                ),
                "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
                "model": settings.REFERENCE_PARSER_LLM_MODEL,
                "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
                "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
            },
        )
        image_manifest = []
        for item in [*parsed["images"], *blank_paper_images]:
            copied = dict(item)
            copied["storage_path"] = str(Path(copied["storage_path"]).relative_to(stage_dir)).replace("\\", "/")
            image_manifest.append(copied)

        parsed_students = parsed["students"]
        blank_student_count = sum(
            1
            for student in parsed_students
            if isinstance(student, dict) and student.get("is_blank")
        )
        if parsed_students and blank_student_count == len(parsed_students):
            mcp_logger.warning(
                f"试卷包未解析出任何考生答题文档，全部 {len(parsed_students)} 名考生为空白卷: "
                f"package_name={package_name}"
            )

        # 第五步改造：结构序列化双写（manifest/unified-paper/candidate-answers/
        # parse-report）。失败只记日志，不影响解析结果返回。
        serialized = serialize_package(
            stage_dir,
            paper=inferred_paper,
            known_answer_key=known_answer_key_rel,
            known_blank_paper=known_blank_paper_rel,
        )
        if serialized.get("status") != "success":
            mcp_logger.warning(f"结构序列化失败（不影响解析结果）: {serialized.get('error')}")

        assignment_strategy = resolve_exam_strategy(
            getattr(exam, "assignment_strategy", None),
            paper_code=inferred_paper,
            exam_name=getattr(exam, "exam_name", None),
        )
        candidate_assignment = parse_candidate_assignments(
            input_dir,
            stage_dir / "parsed" / "candidate-assignment",
            paper_code=inferred_paper,
            strategy=assignment_strategy,
            parsed_students=parsed_students,
            content_extract_suffix=Path(str(exam.blank_paper_path or "")).suffix.lower() or None,
        )

        return success_response({
            "source_token": token,
            "students": parsed_students,
            "blank_student_count": blank_student_count,
            "students_json": Path(parsed["students_json"]).relative_to(stage_dir).as_posix(),
            "images": image_manifest,
            "supporting_files": {
                "answer_key_name": answer_path.name if answer_path else None,
                "blank_paper_name": blank_path.name if blank_path else None,
            },
            "structure_serialized": serialized.get("status") == "success",
            "parse_report": (serialized.get("report") or {}).get("summary"),
            "candidate_assignment": (
                candidate_assignment.get("summary") if isinstance(candidate_assignment, dict) else None
            ),
        }, message="试卷包文档已批量转换并解析", code=0)
    except Exception as exc:
        shutil.rmtree(stage_dir, ignore_errors=True)
        mcp_logger.exception(f"批量转换试卷包文档失败: {exc}")
        if isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile)):
            return error_response(
                f"试卷包文档转换失败: {exc}",
                code=400,
                http_status_code=400,
            )
        return error_response(f"试卷包文档转换失败: {exc}", code=500, http_status_code=500)


async def get_local_package(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

    result = _local_package_to_dict(package)
    # 历史试卷包可能没有持久化空白卷 JSON。此时只能读取当前考试绑定的
    # 空白试卷，确保 package(subject_id, exam_id) 与题目结构严格对应。
    if not isinstance(result.get("blank_paper_json"), dict):
        result["blank_paper_json"] = _bound_exam_blank_paper_json(exam)
    # 大包按需加载：parsed_students 是响应的大头（851 名考生可达 12MB）。
    # 评阅页先取考生名册（students_meta=1，仅学号），当前评阅考生的完整
    # 解析树再按 student_no=学号 逐个获取，避免一次性下发整包作答数据。
    # 图片清单（答卷文档插图，可达数千条）同样按需裁剪：名册模式不携带，
    # 单考生模式只保留该考生答卷文档的插图条目。
    students_meta = str(request.query_params.get("students_meta") or "").strip().lower() in {"1", "true", "yes"}
    requested_student_no = str(request.query_params.get("student_no") or "").strip()
    parsed_students_value = result.get("parsed_students")
    if isinstance(parsed_students_value, list) and (students_meta or requested_student_no):
        image_manifest_value = result.get("parsed_image_manifest")
        if requested_student_no:
            result["parsed_students"] = [
                item for item in parsed_students_value
                if isinstance(item, dict) and str(item.get("id") or item.get("studentId") or item.get("student_no") or "").strip() == requested_student_no
            ]
            if isinstance(image_manifest_value, list):
                result["parsed_image_manifest"] = [
                    item for item in image_manifest_value
                    if isinstance(item, dict) and requested_student_no in json.dumps(item, ensure_ascii=False)
                ]
        else:
            result["parsed_students"] = [
                {"id": str(item.get("id") or item.get("studentId") or item.get("student_no") or "").strip()}
                for item in parsed_students_value
                if isinstance(item, dict)
            ]
            # 名册模式保留完整图片清单元数据（仅路径/URL，无二进制，大包约 1MB）：
            # 前端切断 IndexedDB 后，题干配图等共享图片只能来自服务端清单
    return success_response(result)


async def get_candidate_assignments(request: Request):
    """读取试卷包中按考生保存的统一题目归属解析报告。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    requested_student_no = str(request.query_params.get("student_no") or "").strip()
    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(
            db,
            user["user_id"],
            subject_id,
            exam_id,
            local_package_id,
        )
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

        records = list_candidate_assignments(db, local_package_id=package.local_package_id)
        if requested_student_no:
            records = [
                record for record in records
                if str(record.student_no or "").strip() == requested_student_no
            ]

    return success_response({
        "local_package_id": package.local_package_id,
        "package_id": f"local_{package.local_package_id}",
        "package_name": package.package_name,
        "paper_code": records[0].paper_code if records else None,
        "count": len(records),
        "assignments": [assignment_to_dict(record) for record in records],
    })


async def get_local_package_results_data(request: Request):
    """Return a compact, mode-scoped payload for the trial/formal results pages."""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    mode = (request.query_params.get("mode") or "").strip().lower()
    if mode not in {"trial", "formal"}:
        return error_response("结果类型不正确", code=400, http_status_code=400)
    requested_student_no = (request.query_params.get("student_no") or "").strip()
    requested_standard_id = _to_int_or_none(request.query_params.get("standard_id"))

    _ensure_local_package_schema()
    _ensure_grading_record_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        # 名册与样例作答改读中间表（见下方），SELECT 不再整列加载
        # parsed_students 大 JSON（大包可达 8MB，本接口被结果页每 3 秒轮询）
        package_row = db.execute(
            select(
                BizLocalExamPackage.local_package_id,
                BizLocalExamPackage.package_name,
                BizLocalExamPackage.student_count,
                BizLocalExamPackage.parsed_storage_path,
            ).where(
                BizLocalExamPackage.local_package_id == int(local_package_id),
                BizLocalExamPackage.subject_id == subject_id,
                BizLocalExamPackage.exam_id == exam_id,
                _record_access_condition(BizLocalExamPackage, user["user_id"]),
                BizLocalExamPackage.status == "active",
            )
        ).one_or_none()
        if not package_row:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

        effective_student_count = _effective_local_package_student_count(
            db, package_row.local_package_id, package_row.student_count
        )

        task_query = select(BizExamGradingTask).where(
                BizExamGradingTask.local_package_id == package_row.local_package_id,
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            )
        if requested_standard_id:
            task_query = task_query.where(BizExamGradingTask.standard_id == requested_standard_id)
        task = db.execute(task_query.order_by(BizExamGradingTask.created_at.desc(), BizExamGradingTask.task_id.desc())).scalars().first()
        template_id = task.template_id if task else None
        selected_standard_id = task.standard_id if task else requested_standard_id
        template_row = db.execute(
            select(BizExamGradingTemplate.template_name, BizExamGradingTemplate.template_items).where(
                BizExamGradingTemplate.template_id == template_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
        ).first() if template_id else None

        students = []
        sample_student = None
        assignment_records = list_candidate_assignments(
            db, local_package_id=package_row.local_package_id
        )
        assignment_student_json = {
            str(record.student_no or "").strip(): (
                (record.assignment_json or {}).get("student")
                if isinstance(record.assignment_json, dict)
                else None
            )
            for record in assignment_records
            if str(record.student_no or "").strip()
        }
        # 名册与样例作答优先读中间表 biz_package_student（每考生一行，名册
        # 只查学号列、样例按需取单行）；中间表无数据时回退 parsed_students
        # 旧列（兼容异常场景）。语义与旧循环口径一致：
        # requested 命中时名册只保留到该考生（原循环 break）、未命中时样例
        # 置空交给下方归属档案兜底、无 requested 时样例取首考生。
        roster_student_nos = list_student_nos(db, package_row.local_package_id)
        parsed_students = None
        if roster_student_nos:
            if requested_student_no and requested_student_no in roster_student_nos:
                match_index = roster_student_nos.index(requested_student_no)
                students = [
                    {"student_no": student_no}
                    for student_no in roster_student_nos[:match_index + 1]
                ]
                sample_student = {
                    "student_no": requested_student_no,
                    "answer_json": get_student_answer_json(
                        db, package_row.local_package_id, requested_student_no
                    ) or {},
                }
            else:
                students = [{"student_no": student_no} for student_no in roster_student_nos]
                if not requested_student_no:
                    # The first parsed answer provides question labels/text for the page.
                    sample_student = {
                        "student_no": roster_student_nos[0],
                        "answer_json": get_student_answer_json(
                            db, package_row.local_package_id, roster_student_nos[0]
                        ) or {},
                    }
        else:
            parsed_students = db.scalar(
                select(BizLocalExamPackage.parsed_students).where(
                    BizLocalExamPackage.local_package_id == int(local_package_id)
                )
            ) or []
            for item in parsed_students if isinstance(parsed_students, list) else []:
                if not isinstance(item, dict):
                    continue
                student_no = str(
                    item.get("id")
                    or item.get("studentId")
                    or item.get("student_no")
                    or item.get("studentNo")
                    or ""
                ).strip()
                if not student_no:
                    continue
                students.append({"student_no": student_no})
                if requested_student_no and student_no == requested_student_no:
                    sample_student = {"student_no": student_no, "answer_json": item}
                    break
                if not requested_student_no and sample_student is None:
                    # The first parsed answer provides question labels/text for the page.
                    sample_student = {"student_no": student_no, "answer_json": item}

        # 33A 等 MCP 归属解析会识别出比 Word 内容解析更多的考生。结果页
        # 的试卷数量必须按完整归属集合展示，缺少可读答卷内容的考生仍保留
        # 一行，后续评分状态由评分记录决定。
        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted(assignment_student_json):
                if student_no and student_no not in known_student_nos:
                    students.append({"student_no": student_no})
        elif not sample_student and requested_student_no in assignment_student_json:
            sample_student = {
                "student_no": requested_student_no,
                "answer_json": assignment_student_json.get(requested_student_no) or {},
            }
        elif requested_student_no:
            # 即使旧试卷包没有 parsed_students/归属报告，只要正式评分记录存在，
            # 详情页也必须能打开该考生并读取评分记录。
            mcp_logger.warning(
                f"[结果数据诊断] 考生 {requested_student_no} 未命中解析数据: "
                f"名册={len(students)} (数据源={'中间表' if parsed_students is None else '旧列'}), "
                f"归属记录={len(assignment_records)} 条, "
                f"归属档案命中={requested_student_no in assignment_student_json}"
            )
            sample_student = {"student_no": requested_student_no, "answer_json": {}}

        record_columns = [
            BizLocalGradingRecord.record_id,
            BizLocalGradingRecord.local_package_id,
            BizLocalGradingRecord.subject_id,
            BizLocalGradingRecord.exam_id,
            BizLocalGradingRecord.package_fingerprint,
            BizLocalGradingRecord.student_no,
            BizLocalGradingRecord.question_no,
            BizLocalGradingRecord.question_label,
            BizLocalGradingRecord.grading_mode,
            BizLocalGradingRecord.mcp_service_id,
            BizLocalGradingRecord.mcp_service_name,
            BizLocalGradingRecord.template_id,
            BizLocalGradingRecord.template_name,
            BizLocalGradingRecord.standard_label,
            BizLocalGradingRecord.standard_id,
            BizLocalGradingRecord.standard_version_no,
            BizLocalGradingRecord.question_version_no,
            BizLocalGradingRecord.score,
            BizLocalGradingRecord.max_score,
            BizLocalGradingRecord.grading_desc,
            BizLocalGradingRecord.question_text,
            BizLocalGradingRecord.answer_text,
            BizLocalGradingRecord.image_name,
            BizLocalGradingRecord.needs_manual,
            BizLocalGradingRecord.needs_review,
            BizLocalGradingRecord.review_summary,
            BizLocalGradingRecord.is_trial,
            BizLocalGradingRecord.round_note,
            BizLocalGradingRecord.round_starred,
            BizLocalGradingRecord.creator_id,
            BizLocalGradingRecord.graded_at,
            BizLocalGradingRecord.updated_at,
        ]
        # 旧评分记录可能只把分数和评语保存在 MCP 原始结果中。结果列表
        # 不需要读取大字段，考生详情请求则读取原始结果并按旧格式即时补齐。
        if requested_student_no:
            record_columns.append(BizLocalGradingRecord.mcp_raw_json)
        records_query = select(*record_columns).where(
            BizLocalGradingRecord.local_package_id == package_row.local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            BizLocalGradingRecord.is_trial.is_(mode == "trial"),
            *([BizLocalGradingRecord.student_no == requested_student_no] if requested_student_no else []),
            # 切换阅卷标准后旧记录不清除：结果页展示全部记录，前端按
            # "每考生每题取最新一条"聚合，重新评阅会原地覆盖旧记录
        ).order_by(BizLocalGradingRecord.graded_at.desc(), BizLocalGradingRecord.record_id.desc())
        record_rows = db.execute(records_query).all()
        creator_ids = {row.creator_id for row in record_rows}
        creator_names = {}
        if creator_ids:
            user_rows = db.execute(
                select(User.id, User.fullname, User.username).where(User.id.in_(creator_ids))
            ).all()
            creator_names = {
                row[0]: (row[1] or row[2] or f"用户{row[0]}")
                for row in user_rows
            }

        records = []
        for row in record_rows:
            raw_result = getattr(row, "mcp_raw_json", None)
            score = (
                float(row.score)
                if row.score is not None
                else _extract_result_score(raw_result)
            )
            grading_desc = row.grading_desc or _extract_result_comment(raw_result)
            records.append({
                "record_id": row.record_id,
                "local_package_id": row.local_package_id,
                "package_id": f"local_{row.local_package_id}",
                "subject_id": row.subject_id,
                "exam_id": row.exam_id,
                "package_fingerprint": row.package_fingerprint,
                "student_no": row.student_no,
                "question_no": row.question_no,
                "question_label": row.question_label,
                "grading_mode": row.grading_mode,
                "mcp_service_id": row.mcp_service_id,
                "mcp_service_name": row.mcp_service_name,
                "template_id": row.template_id,
                "template_name": row.template_name,
                "standard_label": row.standard_label,
                "standard_id": row.standard_id,
                "standard_version_no": row.standard_version_no,
                "question_version_no": row.question_version_no,
                "score": score,
                "max_score": float(row.max_score) if row.max_score is not None else None,
                "grading_desc": grading_desc,
                "question_text": row.question_text,
                "answer_text": row.answer_text,
                "image_name": row.image_name,
                "needs_manual": int(row.needs_manual or 0),
                "needs_review": int(getattr(row, "needs_review", 0) or 0),
                "review_summary": str(getattr(row, "review_summary", "") or ""),
                "is_trial": bool(row.is_trial),
                "round_note": row.round_note,
                "round_starred": bool(row.round_starred),
                "creator_name": creator_names.get(row.creator_id, ""),
                "graded_at": row.graded_at.strftime("%Y-%m-%d %H:%M:%S") if row.graded_at else None,
                "updated_at": row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if row.updated_at else None,
            })

        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted({str(item.get("student_no") or "").strip() for item in records} - known_student_nos):
                if student_no:
                    students.append({"student_no": student_no})

        # 明细请求附带考生答题结果文件夹的绝对路径，供教师端打开查看
        answer_folder_path = ""
        if requested_student_no:
            try:
                folder = _resolve_student_answer_folder(package_row, requested_student_no)
                if folder and Path(folder).is_dir():
                    answer_folder_path = str(Path(folder).resolve())
            except Exception as folder_exc:
                mcp_logger.warning(f"定位考生答题文件夹失败: {folder_exc}")

    if requested_student_no:
        students = [sample_student] if sample_student else []
    elif sample_student:
        students[0] = sample_student
    return success_response({
        "local_package_id": package_row.local_package_id,
        "package_id": f"local_{package_row.local_package_id}",
        "package_name": package_row.package_name,
        "student_count": effective_student_count,
        "template_id": template_id,
        "template_name": template_row[0] if template_row else "",
        "template_items": template_row[1] if template_row else [],
        "standard_id": selected_standard_id,
        # 明细请求只返回单个考生，不重复解析空白卷；首次结果页请求会携带结构，
        # 前端随后复用当前 package 的结构计算总分。
        # 详情请求也需要空白卷题干，用于补齐只有评分记录/文件归属而没有答卷文本的考生。
        "blank_paper_json": _bound_exam_blank_paper_json(exam),
        "answer_folder_path": answer_folder_path,
        "students": students,
        "records": records,
    })


async def import_local_package_reference_answers(request: Request):
    """按需解析本地试卷包已上传的参考答案和评分标准文件。"""
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        if not package.parsed_storage_path:
            return error_response(
                "当前试卷包没有保存参考答案和评分标准原文件，请重新上传试卷包",
                code=400,
                http_status_code=400,
            )

        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)

        structure_summary = package.structure_summary or {}
        answer_path = _find_supporting_word_document(
            root,
            str(structure_summary.get("answer_key_name") or "").strip() or None,
        )
        if not answer_path:
            return error_response(
                "未找到参考答案和评分标准 Word 文件，请重新上传试卷包并选择该文件",
                code=400,
                http_status_code=400,
            )

        try:
            llm_options = {
                "enabled": (
                    bool(settings.REFERENCE_PARSER_LLM_ENABLED)
                    and bool(str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip())
                ),
                "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
                "model": settings.REFERENCE_PARSER_LLM_MODEL,
                "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
                "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
            }
            reference = process_reference_document(
                answer_path,
                root / "parsed",
                json_filename="answer-key.json",
                image_dir_name="answer-images",
                image_prefix="answer",
                llm_options=llm_options,
                expected_questions=_expected_reference_questions_from_package(package),
            )
        except Exception as exc:
            mcp_logger.error(f"导入参考答案和评分标准失败: {exc}")
            return error_response(
                f"导入参考答案和评分标准失败: {exc}",
                code=500,
                http_status_code=500,
            )

        # 第四步改造：从评分细则文本提取每题满分（补充 max_score 字段）；
        # 空白卷骨架（注册时随包解析产出）一并入库，供确认页/结构对齐使用。
        max_score_enriched = enrich_reference_answers_with_max_score(reference["reference_answers"])
        blank_paper_loaded = False
        blank_paper_json_path = root / "parsed" / "blank-paper.json"
        if blank_paper_json_path.is_file():
            try:
                package.blank_paper_json = json.loads(blank_paper_json_path.read_text(encoding="utf-8"))
                blank_paper_loaded = True
            except (OSError, json.JSONDecodeError) as blank_exc:
                mcp_logger.warning(f"空白试卷骨架读取失败: {blank_exc}")

        package.reference_answers = reference["reference_answers"]
        package.answer_key_json = reference["document"]
        db.commit()
        db.refresh(package)
        # 答案卷导入后刷新结构序列化（unified-paper 此时才有权威题目结构）
        import_summary = package.structure_summary or {}
        import_answer_name = str(import_summary.get("answer_key_name") or "").strip()
        import_blank_name = str(import_summary.get("blank_paper_name") or "").strip()
        serialized = serialize_package(
            root,
            paper="",
            known_answer_key=f"supporting/{import_answer_name}" if import_answer_name else None,
            known_blank_paper=f"supporting/{import_blank_name}" if import_blank_name else None,
        )
        if serialized.get("status") != "success":
            mcp_logger.warning(f"结构序列化失败（不影响答案导入结果）: {serialized.get('error')}")
        result = _local_package_to_dict(package)
        result["imported_reference_count"] = len(reference["reference_answers"])
        result["reference_parser_mode"] = reference.get("parser_mode")
        result["reference_parser_warnings"] = reference.get("warnings") or []
        result["reference_llm_error"] = reference.get("llm_error")
        result["max_score_enriched_count"] = max_score_enriched
        result["blank_paper_loaded"] = blank_paper_loaded
        result["structure_serialized"] = serialized.get("status") == "success"
        result["parse_report"] = (serialized.get("report") or {}).get("summary")

    return success_response(result, message="参考答案和评分标准已导入", code=0)


async def get_local_package_file(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    relative_path = str(request.query_params.get("path") or "").replace("\\", "/").lstrip("/")
    if not relative_path or ".." in Path(relative_path).parts:
        return error_response("文件路径不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package or not package.parsed_storage_path:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
        target = (root / relative_path).resolve()
        try:
            target.relative_to(root)
        except ValueError:
            return error_response("文件路径不正确", code=400, http_status_code=400)
        if not target.is_file():
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
    return FileResponse(target)


async def delete_local_package(request: Request):
    """删除一次解析记录及其产物，保留答卷上传原始包。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        _ensure_local_package_schema()
        with get_db() as db:
            package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
            if not package:
                return error_response("本地试卷包不存在或无权删除", code=404, http_status_code=404)

            storage_path = str(package.parsed_storage_path or "")
            # 解析记录删除后，上传记录退回“待解析”，这样教师可以重新解析，
            # 也明确区分“删除解析”和“删除试卷原包”。
            upload_rows = db.execute(
                select(BizPackageUpload).where(
                    BizPackageUpload.local_package_id == package.local_package_id,
                    BizPackageUpload.subject_id == subject_id,
                    BizPackageUpload.exam_id == exam_id,
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )
            ).scalars().all()
            for upload_row in upload_rows:
                upload_row.local_package_id = None
                upload_row.status = "uploaded"
                upload_row.parse_error = None

            db.execute(
                BizExamGradingTask.__table__.delete().where(
                    BizExamGradingTask.local_package_id == package.local_package_id,
                    BizExamGradingTask.subject_id == subject_id,
                    BizExamGradingTask.exam_id == exam_id,
                )
            )

            db.execute(
                BizLocalGradingRecord.__table__.delete().where(
                    BizLocalGradingRecord.local_package_id == package.local_package_id,
                    BizLocalGradingRecord.subject_id == subject_id,
                    BizLocalGradingRecord.exam_id == exam_id,
                )
            )
            delete_candidate_assignments(
                db,
                local_package_id=package.local_package_id,
            )
            db.delete(package)
            db.commit()
    except SQLAlchemyError as exc:
        mcp_logger.error(f"彻底删除本地试卷包失败: {str(exc)}")
        return error_response(f"彻底删除本地试卷包失败: {str(exc)}", code=500, http_status_code=500)

    if storage_path:
        stored_root = (Path(settings.MCP_BASE_DIR) / storage_path).resolve()
        base_root = Path(settings.MCP_BASE_DIR).resolve()
        try:
            stored_root.relative_to(base_root)
        except ValueError:
            stored_root = None
        if stored_root and stored_root.exists():
            shutil.rmtree(stored_root, ignore_errors=True)
    return success_response(None, message="解析记录已删除，原始答卷包仍保留", code=0)


async def get_local_package_structure(request: Request):
    """包结构预检（只读）：返回 Manifest 形态的定位结果。

    供教师确认页与排查使用：考生清单、命中的布局模式、答案卷/素材豁免定位；
    识别失败时返回人话报错与目录树预览。不改动任何包数据。
    """
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        if not getattr(package, "parsed_storage_path", None):
            return error_response("试卷包尚未完成解析，无结构可预检", code=400, http_status_code=400)
        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("试卷包尚未完成解析，无结构可预检", code=400, http_status_code=400)
        # paper 由 input 目录自动推断（如 33A），可用查询参数覆盖
        paper = (request.query_params.get("paper") or "").strip()
        # 包记录里上传时明确指定的答案卷/空白卷文件名（显式定位优先）
        structure_summary = package.structure_summary or {}
        known_answer_key = None
        known_blank_paper = None
        answer_key_name = str(structure_summary.get("answer_key_name") or "").strip()
        blank_paper_name = str(structure_summary.get("blank_paper_name") or "").strip()
        if answer_key_name:
            known_answer_key = f"supporting/{answer_key_name}"
        if blank_paper_name:
            known_blank_paper = f"supporting/{blank_paper_name}"
        # 解析阶段已生成教师可读报告快照。报告页只需要这份报告；再次调用
        # recognize_package_structure 会递归遍历整个上传目录，对大包尤其慢。
        # 旧包或快照损坏时仍走原识别逻辑，保证兼容。
        parse_report_path = root / "parsed" / "parse-report.json"
        result = None
        if parse_report_path.is_file():
            try:
                cached_report = json.loads(parse_report_path.read_text(encoding="utf-8"))
                if isinstance(cached_report, dict):
                    summary = cached_report.get("summary") or {}
                    files = cached_report.get("files") or {}
                    result = {
                        "status": "success",
                        "diagnostics": {
                            "matchedLayout": summary.get("matchedLayout"),
                            "candidateCount": summary.get("candidateCount", 0),
                            "blankCount": summary.get("blankCandidateCount", 0),
                            "answerKeyFound": bool(files.get("answerKey")),
                            "ignoredCount": len(files.get("ignored") or []),
                        },
                        "parse_report": cached_report,
                    }
            except (OSError, json.JSONDecodeError) as report_exc:
                mcp_logger.warning(f"解析报告快照读取失败，回退目录识别: {report_exc}")
        if result is None:
            result = recognize_package_structure(
                root, paper,
                known_answer_key=known_answer_key,
                known_blank_paper=known_blank_paper,
            )
        # 附带解析报告（结构序列化产物），供前端报告弹窗展示
        if parse_report_path.is_file():
            if "parse_report" not in result:
                try:
                    result["parse_report"] = json.loads(parse_report_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as report_exc:
                    mcp_logger.warning(f"解析报告读取失败: {report_exc}")
        # 统一归属结果覆盖原始内容解析统计，同时保留原始数量，便于排查
        # 内容解析与文件归属两套结果的差异。
        assignment_result = None
        cached_summary = (
            result.get("parse_report", {}).get("summary", {})
            if isinstance(result.get("parse_report"), dict)
            else {}
        )
        assignment_count = cached_summary.get("assignmentCandidateCount")
        assignment_blank_count = cached_summary.get("assignmentBlankCandidateCount")
        # 归属统计是否真实存在：缓存快照带统计、或归属产物存在才视为已抽取。
        assignment_has_data = assignment_count is not None or assignment_blank_count is not None
        # 老快照没有归属统计时才读完整归属产物；新快照避免加载可能包含
        # 数百名考生明细的大 JSON，只为取得两个计数。
        if assignment_count is None or assignment_blank_count is None:
            assignment_result = load_candidate_assignments_artifact(root)
            if isinstance(assignment_result, dict):
                assignment_has_data = True
            assignment_summary = assignment_result.get("summary") if isinstance(assignment_result, dict) else None
            if assignment_count is None and isinstance(assignment_summary, dict):
                assignment_count = assignment_summary.get("assignedCandidateCount")
                if assignment_count is None:
                    assignment_count = assignment_summary.get("candidateCount")
            if assignment_blank_count is None and isinstance(assignment_summary, dict):
                assignment_blank_count = assignment_summary.get("blankCandidateCount")
            if assignment_blank_count is None and isinstance(assignment_result, dict):
                assignment_blank_count = sum(
                    1 for item in assignment_result.get("students") or []
                    if isinstance(item, dict) and item.get("isBlank")
                )
        if assignment_count is None:
            persisted_assignments = list_candidate_assignments(db, local_package_id=package.local_package_id)
            assignment_count = len(persisted_assignments)
            if persisted_assignments:
                assignment_has_data = True
        # 空文件夹只进入解析报告，不写入可评分的归属表。空白数量必须以
        # 结构识别器已经确认的“考生目录”清单为准，不能递归扫描所有空目录：
        # 考生目录下的空子目录、工程目录等也可能包含学号片段，会被误计为考生。
        if isinstance(result.get("parse_report"), dict) and result.get("manifest"):
            manifest_candidates = ((result.get("manifest") or {}).get("candidates") or {})
            resolved_candidates = manifest_candidates.get("resolved")
            if isinstance(resolved_candidates, list):
                blank_candidates = [
                    item for item in resolved_candidates
                    if isinstance(item, dict) and item.get("isBlank")
                ]
                # resolved 已按考生目录归一化；仍按 candidateId/answerRoot 去重，
                # 兼容历史包中同一考生被不同层级规则重复命中的情况。
                blank_keys = set()
                empty_folder_ids = []
                for item in blank_candidates:
                    candidate_id = str(item.get("candidateId") or "").strip()
                    answer_root = str(item.get("answerRoot") or "").strip()
                    key = candidate_id or answer_root
                    if not key or key in blank_keys:
                        continue
                    blank_keys.add(key)
                    if candidate_id:
                        empty_folder_ids.append(candidate_id)
                assignment_blank_count = len(blank_keys)
                issues = result["parse_report"].setdefault("issues", {})
                issues["emptyFolderCandidateCount"] = assignment_blank_count
                issues["emptyFolderCandidates"] = sorted(set(empty_folder_ids))[:200]
        if assignment_count is not None and assignment_has_data and isinstance(result.get("parse_report"), dict):
            # 归属未执行（答案抽取 pending）时不覆盖：candidateCount 保留
            # 内容解析出的考生数，避免报告显示 0 考生造成"解析失败"误解。
            report = result["parse_report"]
            summary = report.setdefault("summary", {})
            summary["contentCandidateCount"] = summary.get("candidateCount", 0)
            # 报告总数包含空文件夹考生；题目归属折叠列表只展示可归属的
            # 考生，因此另保留 assignmentCandidateCount 供列表使用。
            summary["candidateCount"] = int(assignment_count) + int(assignment_blank_count or 0)
            summary["assignmentCandidateCount"] = int(assignment_count)
            summary["assignmentSource"] = (
                assignment_result.get("source")
                if isinstance(assignment_result, dict)
                else cached_summary.get("assignmentSource")
            )
            summary["assignmentBlankCandidateCount"] = int(assignment_blank_count or 0)
            # 解析报告的“识别考生”包含空文件夹；空白试卷数量单独展示。
            summary["blankCandidateCount"] = int(assignment_blank_count or 0)
        return _success_response_with_data(result)


async def local_package_detail(request: Request):
    if request.method == "GET":
        return await get_local_package(request)
    if request.method == "DELETE":
        return await delete_local_package(request)
    return error_response("请求方法不支持", code=405, http_status_code=405)


async def list_local_grading_records(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    include_raw = request.query_params.get("include_raw") != "0"

    _ensure_local_package_schema()
    _ensure_grading_record_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        query = select(BizLocalGradingRecord).where(
            BizLocalGradingRecord.local_package_id == package.local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
        )
        student_no = (request.query_params.get("student_no") or "").strip()
        question_no = (request.query_params.get("question_no") or "").strip()
        standard_id = _to_int_or_none(request.query_params.get("standard_id"))
        if student_no:
            query = query.where(BizLocalGradingRecord.student_no == student_no)
        if question_no:
            query = query.where(BizLocalGradingRecord.question_no == question_no)
        if standard_id:
            query = query.where(BizLocalGradingRecord.standard_id == standard_id)
        # 先只按主键排序（小字段 filesort），再取整行，避免大文本记录
        # 触发 MySQL "Out of sort memory"。
        ordered_ids = db.execute(
            query.with_only_columns(BizLocalGradingRecord.record_id)
            .order_by(BizLocalGradingRecord.graded_at.desc())
        ).scalars().all()
        if ordered_ids:
            record_query = select(BizLocalGradingRecord).where(
                    BizLocalGradingRecord.record_id.in_(list(ordered_ids))
                )
            if not include_raw:
                record_query = record_query.options(defer(BizLocalGradingRecord.mcp_raw_json))
            rows = db.execute(record_query).scalars().all()
            by_id = {record.record_id: record for record in rows}
            records = [by_id[record_id] for record_id in ordered_ids if record_id in by_id]
        else:
            records = []

        creator_names = {}
        creator_ids = {record.creator_id for record in records}
        if creator_ids:
            user_rows = db.execute(
                select(User.id, User.fullname, User.username).where(User.id.in_(creator_ids))
            ).all()
            creator_names = {
                row[0]: (row[1] or row[2] or f"用户{row[0]}")
                for row in user_rows
            }

    return success_response([
        _grading_record_to_dict(record, creator_names.get(record.creator_id, ""), include_raw=include_raw)
        for record in records
    ])


async def update_local_grading_round(request: Request):
    """更新试阅轮次的备注/星标（按记录ID批量，作用于同一轮的全部记录）。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求数据格式不正确", code=400, http_status_code=400)

    record_ids = [int(item) for item in (data.get("record_ids") or []) if str(item).strip().isdigit()]
    if not record_ids:
        return error_response("缺少需要更新的记录ID", code=400, http_status_code=400)
    if "note" not in data and "starred" not in data:
        return error_response("没有需要更新的内容", code=400, http_status_code=400)

    note = data.get("note")
    if note is not None and len(str(note)) > 255:
        return error_response("备注最长 255 个字符", code=400, http_status_code=400)
    starred = data.get("starred")

    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        records = db.execute(
            select(BizLocalGradingRecord).where(
                BizLocalGradingRecord.record_id.in_(record_ids),
                BizLocalGradingRecord.local_package_id == package.local_package_id,
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            )
        ).scalars().all()
        if not records:
            return error_response("没有可更新的评分记录", code=404, http_status_code=404)
        for record in records:
            if note is not None:
                record.round_note = str(note).strip() or None
            if starred is not None:
                record.round_starred = bool(starred)
        db.commit()

    return success_response({"updated": len(records)}, message="更新成功", code=0)


async def delete_local_grading_records(request: Request):
    """删除不需要的历史试阅记录（仅允许删除试阅记录，正式评阅记录不可删除）。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求数据格式不正确", code=400, http_status_code=400)

    record_ids = [int(item) for item in (data.get("record_ids") or []) if str(item).strip().isdigit()]
    if not record_ids:
        return error_response("缺少需要删除的记录ID", code=400, http_status_code=400)

    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        records = db.execute(
            select(BizLocalGradingRecord).where(
                BizLocalGradingRecord.record_id.in_(record_ids),
                BizLocalGradingRecord.local_package_id == package.local_package_id,
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                BizLocalGradingRecord.is_trial == True,  # noqa: E712
            )
        ).scalars().all()
        if not records:
            return error_response("没有可删除的试阅记录（正式评阅记录不可删除）", code=404, http_status_code=404)
        for record in records:
            db.delete(record)
        db.commit()

    return success_response({"deleted": len(records)}, message="删除成功", code=0)


async def save_local_grading_records(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("评分结果数据格式不正确", code=400, http_status_code=400)
    records_payload = data.get("records") if isinstance(data.get("records"), list) else None
    if records_payload is None:
        records_payload = [data]
    if not records_payload:
        return error_response("没有需要保存的评分结果")

    try:
        with get_db() as db:
            _ensure_grading_record_schema()
            package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
            if not package:
                return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
            saved_records = []
            # 批量保存同样先攒写回，全部保存后一次性应用
            pending_updates = []
            for payload in records_payload:
                if not isinstance(payload, dict):
                    continue
                record = _save_local_grading_record(
                    db,
                    apply_student_json=False,
                    user_id=user["user_id"],
                    subject_id=subject_id,
                    exam_id=exam_id,
                    local_package=package,
                    payload=payload,
                )
                saved_records.append(record)
                if record is not None and not record.is_trial:
                    pending_updates.append({
                        "student_no": record.student_no,
                        "question_no": record.question_no,
                        "score": record.score,
                        "comment": record.grading_desc,
                    })
            student_nos = list(dict.fromkeys(
                str(update.get("student_no") or "").strip()
                for update in pending_updates
            ))
            for student_no in [item for item in student_nos if item]:
                # 数据库第四大题二选一：先收口，再写回最终分数
                final_updates, _zeroed = _apply_database_q4_route_selection(
                    db, package, student_no
                )
                if not final_updates:
                    final_updates = [
                        update for update in pending_updates
                        if str(update.get("student_no") or "").strip() == student_no
                    ]
                for update in final_updates:
                    _set_formal_score_on_student_json(
                        package,
                        student_no=update["student_no"],
                        question_no=update["question_no"],
                        score=update["score"],
                        comment=update["comment"],
                    )
            db.commit()
            result = [_grading_record_to_dict(record) for record in saved_records]
    except (SQLAlchemyError, ValueError) as exc:
        mcp_logger.error(f"保存本地评分结果失败: {str(exc)}")
        return error_response(f"保存本地评分结果失败: {str(exc)}", code=500, http_status_code=500)

    return success_response(result, message="评分结果保存成功", code=0)


async def open_student_answer_folder(request: Request):
    """在服务器所在机器的资源管理器中打开考生的答题结果文件夹。

    本平台为教师本机部署（浏览器与后端同机），点击链接时由后端调用系统
    打开对应文件夹；跨机器部署时打开的是后端所在机器的资源管理器。
    """
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    student_no = (request.query_params.get("student_no") or "").strip()
    if not student_no:
        return error_response("缺少考生信息", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        folder = _resolve_student_answer_folder(package, student_no, include_empty=True)
        if not folder or not Path(folder).is_dir():
            # 空白考生（解析时未上传任何作答文件）可能连考生文件夹都不存在：
            # 在其同卷号目录下创建 <学号>/KS 结构并直接打开，保证点击进入的
            # 是考生自己的 KS 文件夹（教师可后续手动补放文件）；
            # 非空白考生找不到文件夹才是真正的异常，保持 404
            is_blank_student = any(
                isinstance(s, dict)
                and str(s.get("id") or "") == student_no
                and (s.get("is_blank") or str(s.get("answer_status") or "") == "blank")
                for s in (package.parsed_students or [])
            )
            fallback = None
            created = False
            if is_blank_student:
                root = _resolve_local_package_storage_root(package)
                if root and (root / "input").is_dir():
                    input_root = root / "input"
                    safe_student = _safe_upload_name(student_no)
                    # 优先在与该考生同卷号（其他考生所在）的目录下创建
                    paper_dirs = [
                        p for p in sorted(input_root.iterdir())
                        if p.is_dir() and next(p.iterdir(), None) is not None
                    ]
                    for paper_dir in paper_dirs:
                        ks_dir = paper_dir / safe_student / "KS"
                        ks_dir.mkdir(parents=True, exist_ok=True)
                        fallback = ks_dir
                        created = True
                        break
                    if fallback is None:
                        ks_dir = input_root / safe_student / "KS"
                        ks_dir.mkdir(parents=True, exist_ok=True)
                        fallback = ks_dir
                        created = True
            if not fallback:
                return error_response("未找到该考生的答题结果文件夹", code=404, http_status_code=404)
            folder_path = str(Path(fallback).resolve())
            try:
                if hasattr(os, "startfile"):
                    os.startfile(folder_path)  # Windows：资源管理器打开
                else:
                    subprocess.Popen(["xdg-open", folder_path])
            except Exception as exc:
                return error_response(f"打开文件夹失败: {exc}", code=500, http_status_code=500)
            message = (
                "该考生为空白试卷考生（未上传答题文件），已打开其 KS 文件夹"
                if created else
                "该考生为空白试卷考生（未上传答题文件），已打开试卷包作答目录"
            )
            return success_response({"path": folder_path}, message=message, code=0)
        folder_path = str(Path(folder).resolve())
        try:
            if hasattr(os, "startfile"):
                os.startfile(folder_path)  # Windows：资源管理器打开
            else:
                subprocess.Popen(["xdg-open", folder_path])
        except Exception as exc:
            return error_response(f"打开文件夹失败: {exc}", code=500, http_status_code=500)
        return success_response({"path": folder_path})


async def local_grading_records(request: Request):
    if request.method == "GET":
        return await list_local_grading_records(request)
    if request.method == "POST":
        return await save_local_grading_records(request)
    return error_response("请求方法不支持", code=405, http_status_code=405)
