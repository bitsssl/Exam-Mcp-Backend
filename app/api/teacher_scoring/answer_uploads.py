"""教师评分工作台答卷上传与解析端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExam,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizPackageUpload,
    BizSubject,
)
from app.services.assignment_strategies import resolve_exam_strategy
from app.services.candidate_assignment_pipeline import (
    parse_candidate_assignments,
    persist_candidate_assignments,
)
from app.services.candidate_assignment_store import delete_candidate_assignments
from app.services.package_structure_recognition import infer_paper_prefix
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_owned_exam,
    _record_access_condition,
    _subject_access_condition,
)
from app.services.teacher_scoring.common import (
    _save_upload_file_stream,
    _to_int_or_none,
)
from app.services.teacher_scoring.parse_pipeline import (
    _get_parse_pipeline_pool,
    _reset_parse_pipeline_pool,
    run_parse_pipeline,
)
from app.services.teacher_scoring.serializers import _resolve_local_package_storage_root
from app.services.teacher_scoring.storage import _windows_long_path
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from uuid import uuid4
import asyncio
import json
import shutil
import zipfile


async def answer_uploads(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    if request.method == "GET":
        with get_db() as db:
            rows = db.execute(
                select(BizPackageUpload, BizSubject, BizExam)
                .join(BizSubject, BizSubject.subject_id == BizPackageUpload.subject_id)
                .join(BizExam, BizExam.id == BizPackageUpload.exam_id)
                .where(
                    _subject_access_condition(user["user_id"]),
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )
                .order_by(BizPackageUpload.upload_id.desc())
            ).all()
            return success_response([{
                "upload_id": row.upload_id, "package_name": row.package_name,
                "subject_id": row.subject_id, "subject_name": subject.subject_name,
                "exam_id": row.exam_id, "exam_name": exam.exam_name,
                "status": row.status, "parse_error": row.parse_error,
                "assignment_status": row.assignment_status,
                "assignment_error": row.assignment_error,
                "local_package_id": row.local_package_id,
                "storage_path": row.storage_path,
                "uploaded_at": row.created_at.strftime("%Y-%m-%d %H:%M:%S"),
            } for row, subject, exam in rows])

    if request.method == "DELETE":
        try:
            upload_id = int(request.query_params.get("upload_id") or request.path_params.get("upload_id"))
        except (TypeError, ValueError):
            return error_response("上传记录ID不正确", code=400, http_status_code=400)
        try:
            with get_db() as db:
                item = db.execute(select(BizPackageUpload).where(
                    BizPackageUpload.upload_id == upload_id,
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )).scalar_one_or_none()
                if not item:
                    return error_response("上传记录不存在或无权删除", code=404, http_status_code=404)
                storage_path = str(item.storage_path or "")
                local_package_id = _to_int_or_none(item.local_package_id)
                local_storage_path = None
                if local_package_id:
                    local_package = db.execute(select(BizLocalExamPackage).where(
                        BizLocalExamPackage.local_package_id == local_package_id,
                        BizLocalExamPackage.subject_id == item.subject_id,
                        BizLocalExamPackage.exam_id == item.exam_id,
                    )).scalar_one_or_none()
                    if local_package:
                        local_storage_path = str(local_package.parsed_storage_path or "")
                        delete_candidate_assignments(
                            db,
                            local_package_id=local_package_id,
                        )
                        db.execute(BizLocalGradingRecord.__table__.delete().where(
                            BizLocalGradingRecord.local_package_id == local_package_id,
                        ))
                        db.delete(local_package)
                db.delete(item)
                db.commit()
            if storage_path:
                stored_root = (Path(settings.MCP_BASE_DIR) / storage_path).resolve()
                base_root = Path(settings.MCP_BASE_DIR).resolve()
                try:
                    stored_root.relative_to(base_root)
                except ValueError:
                    stored_root = None
                if stored_root and stored_root.exists():
                    shutil.rmtree(stored_root, ignore_errors=True)
                if local_storage_path:
                    local_root = (Path(settings.MCP_BASE_DIR) / local_storage_path).resolve()
                    try:
                        local_root.relative_to(base_root)
                    except ValueError:
                        local_root = None
                    if local_root and local_root.exists():
                        shutil.rmtree(local_root, ignore_errors=True)
        except SQLAlchemyError as exc:
            mcp_logger.error(f"删除答卷上传记录失败: {str(exc)}")
            return error_response(f"删除答卷上传记录失败: {str(exc)}", code=500, http_status_code=500)
        return success_response(None, message="答卷上传记录已删除", code=0)

    try:
        form = await request.form(max_files=20000, max_fields=10000, max_part_size=512 * 1024 * 1024)
    except Exception as exc:
        mcp_logger.warning(f"解析答卷上传请求失败: {str(exc)}")
        return error_response(f"上传数据解析失败: {str(exc)}", code=400, http_status_code=400)
    subject_id = _to_int_or_none(form.get("subject_id"))
    exam_id = _to_int_or_none(form.get("exam_id"))
    package_name = str(form.get("package_name") or "").strip()
    files = form.getlist("files")
    if not subject_id or not exam_id or not package_name or not files:
        return error_response("请选择科目、考试并上传试卷包", code=400, http_status_code=400)
    folder_paths: list[str] = []
    raw_folder_paths = form.get("folder_paths")
    if raw_folder_paths:
        try:
            parsed_folder_paths = json.loads(str(raw_folder_paths))
        except (TypeError, ValueError, json.JSONDecodeError):
            return error_response("试卷包目录清单格式不正确", code=400, http_status_code=400)
        if not isinstance(parsed_folder_paths, list):
            return error_response("试卷包目录清单格式不正确", code=400, http_status_code=400)
        for value in parsed_folder_paths:
            relative = str(value or "").replace("\\", "/").strip("/")
            path = Path(relative)
            if not relative or path.is_absolute() or ".." in path.parts:
                return error_response("试卷包包含无效目录路径", code=400, http_status_code=400)
            folder_paths.append("/".join(path.parts))
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        root = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "uploads" / uuid4().hex
        root.mkdir(parents=True, exist_ok=False)
        try:
            for upload in files:
                filename = str(getattr(upload, "filename", "") or "").replace("\\", "/")
                relative = Path(filename)
                if not relative.parts or relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("试卷包包含无效文件路径")
                target = root.joinpath(*relative.parts)
                # Windows 260 字符路径限制：深层父目录同样加 \\?\ 前缀创建
                Path(_windows_long_path(target.parent)).mkdir(parents=True, exist_ok=True)
                await _save_upload_file_stream(upload, target)
            # 浏览器上传只会提交文件，不会把空目录作为 multipart 部分发送。
            # 额外保存目录清单，确保没有任何作答文件的考生目录在解析时
            # 仍能被识别为“空白试卷考生”。
            for relative in sorted(set(folder_paths), key=lambda item: (item.count("/"), item)):
                (root / relative).mkdir(parents=True, exist_ok=True)
            item = BizPackageUpload(subject_id=subject_id, exam_id=exam_id, creator_id=int(user["user_id"]),
                                    package_name=package_name, storage_path=root.relative_to(settings.MCP_BASE_DIR).as_posix())
            db.add(item)
            db.commit()
            return success_response({"upload_id": item.upload_id}, "上传成功", code=0)
        except (OSError, ValueError, SQLAlchemyError) as exc:
            db.rollback()
            shutil.rmtree(root, ignore_errors=True)
            mcp_logger.error(f"保存答卷上传失败: {str(exc)}")
            return error_response(f"保存答卷上传失败: {str(exc)}", code=400, http_status_code=400)


async def parse_answer_upload(request: Request):
    """从答卷上传记录启动完整解析，并生成本地试卷包及 33A 归属结果。"""
    user, error = _current_teacher(request)
    if error:
        return error
    upload_id = _to_int_or_none(request.path_params.get("upload_id"))
    if not upload_id:
        return error_response("上传记录ID不正确", code=400, http_status_code=400)
    # 前端解析请求可携带阅卷标准结构快照（paper_structure_json，含教师
    # 新增/修正的题目）：有效时优先于空白卷解析结果作为试卷结构来源，
    # 解析报告题目数、空白考生模板与弱结构骨架随之反映快照。
    try:
        body = await request.json()
    except Exception:
        body = {}
    structure_snapshot = body.get("paper_structure_json") if isinstance(body, dict) else None
    if not (isinstance(structure_snapshot, dict) and structure_snapshot.get("大题")):
        structure_snapshot = None

    with get_db() as db:
        upload = db.execute(select(BizPackageUpload).where(
            BizPackageUpload.upload_id == upload_id,
            _record_access_condition(BizPackageUpload, user["user_id"]),
        )).scalar_one_or_none()
        if not upload:
            return error_response("上传记录不存在或无权解析", code=404, http_status_code=404)
        if upload.status == "parsing":
            return error_response("该答卷包正在解析中", code=409, http_status_code=409)
        subject_id, exam_id = upload.subject_id, upload.exam_id
        existing_local_package_id = _to_int_or_none(upload.local_package_id)
        package_name, storage_path = upload.package_name, str(upload.storage_path or "").strip()
        upload.status, upload.parse_error = "parsing", None
        db.commit()

    base_root = Path(settings.MCP_BASE_DIR).resolve()
    package_root = (base_root / storage_path).resolve()
    try:
        package_root.relative_to(base_root)
    except ValueError:
        package_root = None
    if package_root is None or not package_root.is_dir():
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", "已上传的试卷包目录不存在"
                db.commit()
        return error_response("已上传的试卷包目录不存在", code=404, http_status_code=404)

    # 解析管线在独立子进程执行（见 run_parse_pipeline）：解压、文档转换、
    # 报告序列化与大 JSON 落库全部发生在子进程，C 扩展持 GIL 不再影响 API
    # 进程，解析期间科目/考试等所有接口保持流畅响应。
    payload = {
        "upload_id": upload_id,
        "subject_id": subject_id,
        "exam_id": exam_id,
        "user_id": int(user["user_id"]),
        "package_name": package_name,
        "storage_path": storage_path,
        "existing_local_package_id": existing_local_package_id,
        "structure_snapshot": structure_snapshot,
        "llm_options": {
            "enabled": bool(settings.REFERENCE_PARSER_LLM_ENABLED and str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip()),
            "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
            "model": settings.REFERENCE_PARSER_LLM_MODEL,
            "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
            "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
        },
    }
    try:
        result = await asyncio.get_running_loop().run_in_executor(
            _get_parse_pipeline_pool(), run_parse_pipeline, payload
        )
    except BrokenProcessPool:
        # 子进程异常退出会把进程池打穿，重置让下次解析重新拉起进程
        _reset_parse_pipeline_pool()
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", "解析进程异常退出，请重新发起解析"
                db.commit()
        mcp_logger.exception("答卷包解析进程异常退出")
        return error_response("答卷包解析进程异常退出，请重新发起解析", code=500, http_status_code=500)
    except Exception as exc:
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", str(exc)
                db.commit()
        mcp_logger.exception(f"从已上传答卷包解析失败: {exc}")
        bad = isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile))
        return error_response(f"答卷包解析失败: {exc}", code=400 if bad else 500, http_status_code=400 if bad else 500)
    return success_response(result, message="答卷包解析成功", code=0)


async def extract_answer_upload_assignments(request: Request):
    """独立执行已解析答卷包的考生题目归属抽取。"""
    user, error = _current_teacher(request)
    if error:
        return error
    upload_id = _to_int_or_none(request.path_params.get("upload_id"))
    if not upload_id:
        return error_response("上传记录ID不正确", code=400, http_status_code=400)

    with get_db() as db:
        upload = db.execute(select(BizPackageUpload).where(
            BizPackageUpload.upload_id == upload_id,
            _record_access_condition(BizPackageUpload, user["user_id"]),
        )).scalar_one_or_none()
        if not upload:
            return error_response("上传记录不存在或无权抽取", code=404, http_status_code=404)
        if upload.status != "parsed" or not upload.local_package_id:
            return error_response("请先完成答卷上传解析", code=409, http_status_code=409)
        if upload.assignment_status == "extracting":
            return error_response("该答卷包正在答案抽取", code=409, http_status_code=409)
        upload.assignment_status, upload.assignment_error = "extracting", None
        local_package_id = int(upload.local_package_id)
        subject_id, exam_id = int(upload.subject_id), int(upload.exam_id)
        package_name = upload.package_name
        db.commit()

    package_dir = None
    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            package = db.execute(select(BizLocalExamPackage).where(
                BizLocalExamPackage.local_package_id == local_package_id,
                BizLocalExamPackage.subject_id == subject_id,
                BizLocalExamPackage.exam_id == exam_id,
                _record_access_condition(BizLocalExamPackage, user["user_id"]),
            )).scalar_one_or_none()
            if not exam or not package:
                raise ValueError("已解析的试卷包不存在或无权访问")
            package_dir = _resolve_local_package_storage_root(package)
            if not package_dir:
                raise ValueError("已解析的试卷包文件不存在")
            parsed_students = package.parsed_students or []
            paper_code = await run_in_threadpool(lambda: infer_paper_prefix(package_dir / "input"))
            strategy = resolve_exam_strategy(
                getattr(exam, "assignment_strategy", None),
                paper_code=paper_code,
                exam_name=getattr(exam, "exam_name", None),
            )

        # 答案抽取遍历全部考生目录并解压内容提取，是阻塞重活，线程池执行，
        # 避免抽取期间事件循环被占死、其他接口无响应
        assignment_result = await run_in_threadpool(lambda: parse_candidate_assignments(
            package_dir / "input",
            package_dir / "parsed" / "candidate-assignment",
            paper_code=paper_code,
            strategy=strategy,
            parsed_students=parsed_students,
            content_extract_suffix=Path(str(exam.blank_paper_path or "")).suffix.lower() or None,
        ))
        if not isinstance(assignment_result, dict) or assignment_result.get("status") == "failed":
            raise ValueError((assignment_result or {}).get("error") or "答案抽取未生成有效结果")

        with get_db() as db:
            persist_candidate_assignments(
                db,
                local_package_id=local_package_id,
                subject_id=subject_id,
                exam_id=exam_id,
                creator_id=int(user["user_id"]),
                assignment_result=assignment_result,
            )
            db.commit()
            summary = assignment_result.get("summary") or {}

        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one()
            row.assignment_status, row.assignment_error = "extracted", None
            db.commit()
        return success_response({"upload_id": upload_id, "local_package_id": local_package_id, "summary": summary}, message=f"{package_name}答案抽取完成", code=0)
    except Exception as exc:
        mcp_logger.exception(f"答卷答案抽取失败: {exc}")
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.assignment_status, row.assignment_error = "failed", str(exc)
                db.commit()
        bad = isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile))
        return error_response(f"答案抽取失败: {exc}", code=400 if bad else 500, http_status_code=400 if bad else 500)
