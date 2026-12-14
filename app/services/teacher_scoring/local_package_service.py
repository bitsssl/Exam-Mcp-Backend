"""教师评分工作台本地试卷包处理服务（Phase C 自 register/process 端点下沉）。

process_local_package_files：暂存上传文件（含 zip 展开）、Word 批量转换、
结构序列化与考生归属解析，返回结果页载荷；失败抛 ScoringActionError。
逻辑与拆分前的端点内联实现逐字一致（仅 user_id 参量化）。
"""
import shutil
import zipfile
from pathlib import Path
from uuid import uuid4

from app.core.config import settings
from app.services.assignment_strategies import resolve_exam_strategy
from app.services.candidate_assignment_pipeline import parse_candidate_assignments
from app.services.file_role_recognition import (
    is_answer_supporting_document as _is_answer_supporting_document,
    is_blank_supporting_document as _is_blank_supporting_document,
    is_student_answer_document as _is_student_answer_document,
)
from app.services.paper_structure_builder import parse_blank_paper
from app.services.package_structure_recognition import infer_paper_prefix
from app.services.structure_serializer import serialize_package
from app.services.teacher_scoring.common import (
    _copy_stream_in_chunks,
    _save_upload_file_stream,
)
from app.services.teacher_scoring.constants import LOCAL_PACKAGE_STAGE_DIR
from app.services.teacher_scoring.parse_pipeline import _collect_candidate_folder_paths
from app.services.teacher_scoring_document_parser import process_package_documents
from app.utils.logging import mcp_logger

from app.services.teacher_scoring.errors import ScoringActionError


async def process_local_package_files(
    *,
    user_id,
    exam,
    package_name,
    form,
    uploaded_files,
    relative_paths,
    folder_paths,
):
    """批量转换试卷包中的学生 Word 并解析结构；失败抛 ScoringActionError。"""
    token = uuid4().hex
    stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user_id) / token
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

        return {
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
        }
    except Exception as exc:
        shutil.rmtree(stage_dir, ignore_errors=True)
        mcp_logger.exception(f"批量转换试卷包文档失败: {exc}")
        if isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile)):
            raise ScoringActionError(
                f"试卷包文档转换失败: {exc}",
                code=400,
                http_status_code=400,
            )
        raise ScoringActionError(f"试卷包文档转换失败: {exc}", code=500, http_status_code=500)
