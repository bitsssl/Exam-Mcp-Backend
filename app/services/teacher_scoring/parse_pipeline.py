"""教师评分工作台答卷包解析管线与进程池（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：解析进程池（GIL 隔离）、run_parse_pipeline 子进程解析入口
（解压→文档转换→序列化→落库→搬移到正式目录）。
注意：run_parse_pipeline 经 ProcessPoolExecutor 调度（Windows spawn），
本模块顶层必须保持可 pickle 且导入轻量。
"""
import json
import shutil
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import select, text, update

from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExamGradingStandard,
    BizLocalExamPackage,
    BizPackageUpload,
)
from app.services.file_role_recognition import (
    EXCEL_ANSWER_SUFFIXES,
    is_answer_supporting_document as _is_answer_supporting_document,
    is_blank_supporting_document as _is_blank_supporting_document,
    is_student_answer_document as _is_student_answer_document,
    path_contains_student_id as _path_contains_student_id,
)
from app.services.paper_structure_builder import parse_blank_paper
from app.services.package_structure_recognition import extract_student_id, infer_paper_prefix
from app.services.structure_serializer import serialize_package
from app.services.teacher_scoring.access import _get_owned_exam_sync, _record_access_condition
from app.services.teacher_scoring.common import _copy_stream_in_chunks, _parsed_package_name
from app.services.teacher_scoring.constants import LOCAL_PACKAGE_STAGE_DIR
from app.services.teacher_scoring.storage import (
    _build_local_package_final_dir,
    _windows_long_path,
    _ZIP_SKIP_DIR_SEGMENTS,
)
from app.services.teacher_scoring_document_parser import (
    WORD_SUFFIXES as DOCUMENT_WORD_SUFFIXES,
    process_package_documents,
)
from app.utils.logging import mcp_logger


def _collect_candidate_folder_paths(input_root: Path, paper: str = "") -> list[str]:
    """只收集试卷布局中的直接考生目录，避免把工程子目录误识别为考生。

    支持 input/<考生>/... 和 input/<试卷>/<考生>/... 两种现有布局。
    目录内部的 KS、Unity、Library 等子目录不再参与学号识别；空考生目录
    由上传阶段保存的目录清单提供，因此同样会被保留。
    """
    if not input_root.is_dir():
        return []
    result: set[str] = set()
    for first_level in sorted(input_root.iterdir(), key=lambda item: item.name.lower()):
        if not first_level.is_dir() or first_level.name.upper() == "KS":
            continue
        if extract_student_id(first_level.name, paper):
            result.add(first_level.relative_to(input_root).as_posix())
            continue
        # 第一层通常是试卷目录（如 33A）；只检查它的直接子目录。
        for candidate_dir in sorted(first_level.iterdir(), key=lambda item: item.name.lower()):
            if not candidate_dir.is_dir() or candidate_dir.name.upper() == "KS":
                continue
            if extract_student_id(candidate_dir.name, paper):
                result.add(candidate_dir.relative_to(input_root).as_posix())
    return sorted(result, key=lambda item: (item.count("/"), item.lower()))


# 答卷包解析在独立进程执行：解压、文档转换、报告序列化里大量 C 扩展
# （zipfile 校验、lxml、JSON 编码）会长时间持有 GIL，线程池挡不住，
# 只有跨进程才能真正隔离，保证解析期间 API 服务零卡顿。
_PARSE_PIPELINE_POOL = None


def _get_parse_pipeline_pool() -> ProcessPoolExecutor:
    global _PARSE_PIPELINE_POOL
    if _PARSE_PIPELINE_POOL is None:
        _PARSE_PIPELINE_POOL = ProcessPoolExecutor(max_workers=2)
    return _PARSE_PIPELINE_POOL


def _reset_parse_pipeline_pool() -> None:
    global _PARSE_PIPELINE_POOL
    _PARSE_PIPELINE_POOL = None


def run_parse_pipeline(payload: dict) -> dict:
    """在独立子进程中执行答卷包解析管线（解压→转换→序列化→落库→搬移）。

    必须保持为模块级函数且入参/返回值均可 pickle：经 ProcessPoolExecutor
    调度到子进程运行，解析内部的 C 扩展（zipfile 校验、lxml、JSON 编码）
    持有 GIL 时不再影响 API 进程，解析期间科目/考试等接口保持流畅。
    返回值只带轻量统计，几十 MB 的考生 JSON 只落库、不跨进程回传。
    """
    upload_id = int(payload["upload_id"])
    subject_id = int(payload["subject_id"])
    exam_id = int(payload["exam_id"])
    user_id = int(payload["user_id"])
    package_name = str(payload.get("package_name") or "")
    storage_path = str(payload.get("storage_path") or "")
    structure_snapshot = payload.get("structure_snapshot")
    llm_options = payload.get("llm_options") or {}
    existing_local_package_id = payload.get("existing_local_package_id")
    existing_local_package_id = int(existing_local_package_id) if existing_local_package_id else None

    base_root = Path(settings.MCP_BASE_DIR).resolve()
    package_root = (base_root / storage_path).resolve()
    token = uuid4().hex
    stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user_id) / token
    input_dir, parsed_dir = stage_dir / "input", stage_dir / "parsed"
    input_dir.mkdir(parents=True, exist_ok=True)
    # 解析各阶段计时打点：用于定位长耗时阶段与接口卡顿的对应关系
    marks = {"start": time.time()}
    try:
        # ---- 1. 暂存：恢复空目录、解压 ZIP、复制全部文件到暂存目录 ----
        for source_dir in package_root.rglob("*"):
            if not source_dir.is_dir():
                continue
            relative_dir = source_dir.relative_to(package_root)
            if not relative_dir.parts:
                continue
            # 构建产物目录（obj/bin/.vs/packages/node_modules 等）不创建：
            # 深层目录会触发 Windows 260 字符路径限制导致整包解析失败
            if {part.lower() for part in relative_dir.parts} & _ZIP_SKIP_DIR_SEGMENTS:
                continue
            try:
                Path(_windows_long_path(input_dir / relative_dir)).mkdir(parents=True, exist_ok=True)
            except OSError:
                continue
        for source in package_root.rglob("*"):
            if not source.is_file():
                continue
            relative = source.relative_to(package_root)
            # IDE/构建产物目录（obj/bin/.vs/packages/node_modules 等）：全是编译
            # 临时文件，不是考生作答；且层级极深的文件会触发 Windows 260 字符
            # 路径限制导致整包解析失败，暂存时直接跳过
            if {part.lower() for part in relative.parts} & _ZIP_SKIP_DIR_SEGMENTS:
                continue
            if source.suffix.lower() == ".zip":
                try:
                    with zipfile.ZipFile(source) as archive:
                        for member in archive.infolist():
                            member_path = Path(member.filename.replace("\\", "/"))
                            if member_path.is_absolute() or ".." in member_path.parts:
                                continue
                            safe_parts = [part for part in member_path.parts if part not in ("", ".")]
                            if not safe_parts:
                                continue
                            if {part.lower() for part in safe_parts} & _ZIP_SKIP_DIR_SEGMENTS:
                                continue
                            target = input_dir.joinpath(*safe_parts)
                            if member.is_dir():
                                Path(_windows_long_path(target)).mkdir(parents=True, exist_ok=True)
                                continue
                            Path(_windows_long_path(target.parent)).mkdir(parents=True, exist_ok=True)
                            with archive.open(member) as source_stream, target.open("wb") as target_stream:
                                _copy_stream_in_chunks(source_stream, target_stream)
                except (zipfile.BadZipFile, OSError):
                    # 嵌套 zip 损坏或为空（如考生没真正压缩出的 0 字节 SZ.zip）：
                    # 按普通文件原样保留，不让单个坏附件打崩整包解析
                    target = input_dir / relative
                    Path(_windows_long_path(target.parent)).mkdir(parents=True, exist_ok=True)
                    try:
                        shutil.copy2(_windows_long_path(source.resolve()), _windows_long_path(target.resolve()))
                    except OSError:
                        continue
                continue
            target = input_dir / relative
            Path(_windows_long_path(target.parent)).mkdir(parents=True, exist_ok=True)
            # 长路径复制：超过 Windows 260 字符限制的文件（如深层工程文件）
            # 加 \\?\ 前缀后可正常复制；个别仍失败的文件跳过，不打崩整包
            try:
                shutil.copy2(_windows_long_path(source.resolve()), _windows_long_path(target.resolve()))
            except OSError:
                continue
        marks["staged"] = time.time()

        # ---- 2. 考试校验 + 读取最新阅卷标准的对位条目 ----
        exam = None
        standard_items_for_alignment: list[dict[str, Any]] = []
        with get_db() as db:
            exam = _get_owned_exam_sync(db, user_id, subject_id, exam_id)
            # 11 系合并卷：标准条目（题干含要求标签）用于考生答卷文档的
            # 对位——每份答卷文档对位到一条标准条目，作为一道题目。
            latest_standard = db.execute(
                select(BizExamGradingStandard).where(
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user_id),
                ).order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
            ).scalars().first()
            if latest_standard is not None:
                # 该函数位于原 api 模块（A4 将迁至 standards_service），
                # 延迟导入避免 services 包内循环依赖。
                from app.api.teacher_scoring import _resolve_all_standard_items_for_versions
                _resolve_all_standard_items_for_versions(db, [latest_standard], subject_id, exam_id, user_id)
                for item in getattr(latest_standard, "_resolved_standard_items", None) or []:
                    if isinstance(item, dict) and str(item.get("question_no") or "").strip():
                        standard_items_for_alignment.append({
                            "question_no": str(item.get("question_no")),
                            "question_text": str(item.get("question_text") or ""),
                        })
        if not exam:
            raise ValueError("考试不存在或无权访问")

        # ---- 3. 空白试卷与输入文件分析 ----
        blank_path = None
        if exam.blank_paper_path:
            configured = (base_root / str(exam.blank_paper_path)).resolve()
            try:
                configured.relative_to(base_root)
            except ValueError:
                configured = None
            if configured and configured.is_file():
                blank_path = stage_dir / "supporting" / configured.name
                blank_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(configured, blank_path)
        if not blank_path or not blank_path.is_file():
            raise ValueError("当前考试还未上传空白试卷，请先到考试管理中上传空白试卷")

        all_inputs = [path for path in input_dir.rglob("*") if path.is_file()]
        inferred_paper = infer_paper_prefix(input_dir)
        answer_path = next((path for path in all_inputs if _is_answer_supporting_document(path)), None)
        student_documents = [path for path in all_inputs if _is_student_answer_document(path) and not _is_answer_supporting_document(path) and not _is_blank_supporting_document(path)]
        # 表格作答卷（11A/12G 等合并卷）：考生的 Excel 答卷文档也是作答
        # 文档，参与解析出题。是否表格作答卷按内容探测：考生 Word 文档里
        # 能抽到"要求/答案"字段表即视为表格作答卷（最多探测前 5 份，
        # 规则读取开销小），不再按试卷前缀（"11"）硬编码。
        table_answer_family = False
        try:
            from app.services.content_mcp_11a import _extract_fields_from_document as _probe_doc_fields

            probed = 0
            for probe_doc in (p for p in student_documents if p.suffix.lower() == ".docx"):
                if probed >= 5:
                    break
                probed += 1
                try:
                    if _probe_doc_fields(probe_doc):
                        table_answer_family = True
                        break
                except Exception:
                    continue
        except Exception:
            table_answer_family = False
        if table_answer_family or str(inferred_paper or "").strip().upper().startswith("11"):
            student_documents = student_documents + [
                path for path in all_inputs
                if path.suffix.lower() in EXCEL_ANSWER_SUFFIXES
                and _path_contains_student_id(path)
                and not _is_answer_supporting_document(path)
                and not _is_blank_supporting_document(path)
            ]
        existing_json = next((path for path in all_inputs if path.suffix.lower() == ".json"), None)
        blank_parsed = parse_blank_paper(blank_path, parsed_dir)
        blank_paper_document, blank_paper_images = blank_parsed.get("blank_paper_json"), blank_parsed.get("images") or []
        if structure_snapshot is not None:
            # 阅卷标准结构快照优先：覆盖落盘的 blank-paper.json，统一结构、
            # 解析报告题目数、空白考生模板与弱结构骨架都来自快照（含新增题）；
            # 参考图片仍取自空白卷解析产物（快照节点引用同名图片文件）。
            blank_paper_document = structure_snapshot
            (parsed_dir / "blank-paper.json").write_text(
                json.dumps(structure_snapshot, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        # 目录清单只保留实际考生目录，不能递归把考生提交的工程子目录
        # （例如 Unity/Library 下的目录）当成新的考生。
        # 不只从有文件的文档反推考生目录：空的 KS 目录也属于试卷包解析结果，
        # 需要保留在解析报告中供教师核对。上传阶段已经保存了这些目录，
        # 这里从恢复后的 input 目录重新收集学号目录。
        folder_paths = _collect_candidate_folder_paths(input_dir, inferred_paper)
        known_answer_key_rel = answer_path.relative_to(stage_dir).as_posix() if answer_path else None
        known_blank_paper_rel = blank_path.relative_to(stage_dir).as_posix()

        # ---- 4. 批量文档转换 + 报告序列化（本进程内直接执行） ----
        parsed = process_package_documents(
            student_documents=student_documents, existing_json=existing_json, input_files=all_inputs,
            output_dir=parsed_dir, input_root=input_dir, folder_paths=folder_paths,
            blank_paper_document=blank_paper_document, paper=inferred_paper,
            standard_items_for_alignment=standard_items_for_alignment,
            structure_from_standard=structure_snapshot is not None,
            llm_options=llm_options,
        )
        marks["converted"] = time.time()
        serialized = serialize_package(stage_dir, paper=inferred_paper, known_answer_key=known_answer_key_rel, known_blank_paper=known_blank_paper_rel, structure_source="paper_structure" if structure_snapshot else None)
        marks["serialized"] = time.time()
        image_manifest = []
        for item in [*parsed["images"], *blank_paper_images]:
            copied = dict(item)
            copied["storage_path"] = str(Path(copied["storage_path"]).relative_to(stage_dir)).replace("\\", "/")
            image_manifest.append(copied)
        word_document_count = sum(
            1 for path in student_documents if path.suffix.lower() in DOCUMENT_WORD_SUFFIXES
        )

        # ---- 5. 落库：小字段走 ORM，几十 MB 的考生 JSON 用协作式编码 + CAST 写入 ----
        with get_db() as db:
            package = None
            if existing_local_package_id:
                package = db.execute(
                    select(BizLocalExamPackage).where(
                        BizLocalExamPackage.local_package_id == existing_local_package_id,
                        BizLocalExamPackage.subject_id == subject_id,
                        BizLocalExamPackage.exam_id == exam_id,
                        _record_access_condition(BizLocalExamPackage, user_id),
                    )
                ).scalar_one_or_none()
            if package is None:
                package = BizLocalExamPackage(
                    subject_id=subject_id,
                    exam_id=exam_id,
                    creator_id=user_id,
                )
                db.add(package)
            # 同一上传记录重复解析时覆盖原本地解析记录，保持 local_package_id 不变，
            # 避免任务选择列表产生重复试卷包。
            package.package_name = _parsed_package_name(package_name)
            package.package_fingerprint = f"uploaded_{upload_id}_{token}"
            package.quick_fingerprint = None
            package.file_fingerprint = None
            package.student_no_hash = None
            package.folder_name = None
            package.json_file_name = None
            package.json_file_size = None
            package.student_count = len(parsed["students"])
            package.image_count = len(image_manifest)
            package.word_document_count = word_document_count
            package.total_file_size = None
            package.total_image_size = None
            package.total_word_size = None
            package.structure_summary = {
                "folder_name": package_name,
                "answer_key_name": answer_path.name if answer_path else None,
                "blank_paper_name": blank_path.name,
            }
            package.answer_index = []
            package.file_manifest = []
            package.reference_answers = None
            package.answer_key_json = None
            package.blank_paper_json = blank_paper_document
            package.status = "active"
            db.flush()
            # parsed_students/parsed_image_manifest 达几十 MB，SQLAlchemy 的 JSON
            # 绑定参数用 C 版 json.dumps 一次编码完才释放 GIL。协作式 iterencode
            # 每生成一小块就交还 GIL，配合 HEX 传参跳过驱动层 C 转义，
            # 大字段写入期间不影响同进程内其他线程。
            def _cooperative_json(payload_json) -> str:
                encoder = json.JSONEncoder(ensure_ascii=False, separators=(", ", ": "))
                return "".join(encoder.iterencode(payload_json))

            students_hex = _cooperative_json(parsed["students"]).encode("utf-8").hex()
            manifest_hex = _cooperative_json(image_manifest).encode("utf-8").hex()
            db.execute(
                text(
                    "UPDATE biz_local_exam_package "
                    "SET parsed_students = CAST(CONVERT(UNHEX(:students) USING utf8mb4) AS JSON), "
                    "parsed_image_manifest = CAST(CONVERT(UNHEX(:manifest) USING utf8mb4) AS JSON) "
                    "WHERE local_package_id = :pid"
                ),
                {"students": students_hex, "manifest": manifest_hex, "pid": int(package.local_package_id)},
            )
            db.commit()
            local_package_id = int(package.local_package_id)
        marks["persisted"] = time.time()

        # ---- 6. 暂存目录搬移为最终解析目录，并更新上传记录状态 ----
        # 目录名按 <考试名>/<试卷包名>_<包ID> 组织（人工可读）；路径解析
        # 始终以 parsed_storage_path 字段为准，命名不影响评分。
        with get_db() as db:
            final_dir = _build_local_package_final_dir(db, local_package_id)
        final_dir.parent.mkdir(parents=True, exist_ok=True)
        if final_dir.exists():
            shutil.rmtree(final_dir)
        shutil.move(str(stage_dir), str(final_dir))
        final_storage_path = final_dir.relative_to(base_root).as_posix()
        with get_db() as db:
            db.execute(
                update(BizLocalExamPackage)
                .where(BizLocalExamPackage.local_package_id == local_package_id)
                .values(parsed_storage_path=final_storage_path)
            )
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row is not None:
                row.status, row.local_package_id, row.parse_error = "parsed", local_package_id, None
                row.assignment_status, row.assignment_error = "pending", None
                db.commit()
        marks["moved"] = time.time()
        mcp_logger.info(
            "[解析计时] 各阶段相对起点(秒): "
            + ", ".join(f"{name}={round(value - marks['start'], 1)}" for name, value in marks.items())
        )
        return {
            "upload_id": upload_id,
            "local_package_id": local_package_id,
            "package": {
                "local_package_id": local_package_id,
                "package_id": f"local_{local_package_id}",
                "subject_id": subject_id,
                "exam_id": exam_id,
                "package_name": _parsed_package_name(package_name),
                "student_count": len(parsed["students"]),
                "image_count": len(image_manifest),
                "word_document_count": word_document_count,
                "status": "active",
                "parsed_storage_path": final_storage_path,
            },
            "parse_report": (serialized.get("report") or {}).get("summary"),
        }
    except Exception:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise
