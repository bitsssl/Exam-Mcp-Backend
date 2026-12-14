"""教师评分工作台 MCP 评分端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.core.config import settings
from app.models.engine import get_db
from app.services.grading_context import build_grading_context
from app.services.teacher_scoring.access import (
    _current_teacher,
    _resolve_owned_local_package_for_grading,
)
from app.services.teacher_scoring.common import (
    _normalize_local_package_id,
    _normalize_max_score,
    _safe_upload_name,
    _to_int_or_none,
)
from app.services.teacher_scoring.constants import IMAGE_SUFFIXES
from app.services.teacher_scoring.exam_materials import _build_expected_sources_json
from app.services.teacher_scoring.grading_jobs import (
    _GRADING_JOBS,
    _GRADING_JOBS_LOCK,
    _parse_grade_batch_form,
    _process_batch_grading_target,
    _purge_stale_grading_jobs,
    _run_grading_batch_job,
)
from app.services.teacher_scoring.mcp_grading import (
    _execute_evaluate_paper,
    _extract_setup_sql,
    _load_standard_item_mcp_params,
    _load_standard_item_mcp_params_for_exam,
    _resolve_grading_service,
    _resolve_grading_version_metadata,
    _resolved_standard_label,
    _select_grading_base_folder,
    _split_grading_context,
)
from app.services.teacher_scoring.package_parsing import _resolve_student_answer_folder
from app.services.teacher_scoring.result_processing import (
    _apply_database_q4_route_selection,
    _apply_part3_subject_selection,
    _extract_score_point_for_question,
    _patch_q4_route_results,
    _save_local_grading_record,
    _set_formal_score_on_student_json,
)
from app.services.teacher_scoring.schema_patches import _ensure_grading_record_schema
from app.services.teacher_scoring.serializers import _grading_record_to_dict
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from datetime import datetime
from pathlib import Path
from starlette.requests import Request
from typing import Any
from uuid import uuid4
import threading


async def grade_with_mcp(request: Request):
    """可选上传当前题目图片，并调用所选MCP的 evaluate_paper 完成评分。"""
    user, error = _current_teacher(request)
    if error:
        return error

    form = await request.form(max_fields=1000, max_part_size=64 * 1024 * 1024)
    service_uuid = form.get("service_uuid")
    student_no = (form.get("student_no") or "").strip()
    question_text = (form.get("question_text") or "").strip()
    answer_text = (form.get("answer_text") or "").strip()
    max_score = _normalize_max_score(form.get("max_score"))
    image = form.get("image")
    subject_id_value = _to_int_or_none(form.get("subject_id"))
    exam_id_value = _to_int_or_none(form.get("exam_id"))
    local_package_id = _normalize_local_package_id(form.get("local_package_id"))
    package_fingerprint = (form.get("package_fingerprint") or "").strip()
    quick_fingerprint = (form.get("quick_fingerprint") or "").strip()
    student_no_hash = (form.get("student_no_hash") or "").strip()
    question_no = (form.get("question_no") or "").strip()
    question_label = (form.get("question_label") or question_no or "").strip()
    grading_mode = (form.get("grading_mode") or "").strip()
    is_trial = str(form.get("is_trial") or "").lower() in {"1", "true", "yes"}
    standard_id = _to_int_or_none(form.get("standard_id"))
    standard_version_no = _to_int_or_none(form.get("standard_version_no"))
    question_version_no = _to_int_or_none(form.get("question_version_no"))
    template_id = _to_int_or_none(form.get("template_id"))
    template_name = (form.get("template_name") or "").strip()
    standard_label = (form.get("standard_label") or "").strip()

    if not service_uuid:
        return error_response("请选择MCP服务", code=400, http_status_code=400)
    if not student_no:
        return error_response("缺少学生ID", code=400, http_status_code=400)
    if not question_text:
        return error_response("缺少题目内容", code=400, http_status_code=400)
    safe_student_no = _safe_upload_name(student_no)
    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    image_name = ""
    saved_image_path = ""
    if image and getattr(image, "filename", None):
        suffix = Path(image.filename).suffix.lower()
        if suffix not in IMAGE_SUFFIXES:
            suffix = ".png"
        image_name = f"{uuid4().hex}{suffix}"
        student_dir = Path(settings.MCP_BASE_DIR) / relative_base_folder / f"{safe_student_no}_KS"
        student_dir.mkdir(parents=True, exist_ok=True)
        image_path = student_dir / image_name
        image_path.write_bytes(await image.read())
        saved_image_path = str(image_path)

    with get_db() as db:
        _ensure_grading_record_schema()
        service, module = _resolve_grading_service(db, service_uuid)
        if not module:
            return error_response("所选MCP不存在", code=404, http_status_code=400)
        resolved_versions = _resolve_grading_version_metadata(
            db,
            user["user_id"],
            subject_id_value,
            exam_id_value,
            standard_id,
            question_no,
        )
        if resolved_versions:
            standard_version_no, resolved_question_version_no = resolved_versions
            if resolved_question_version_no:
                question_version_no = resolved_question_version_no
            standard_label = _resolved_standard_label(
                question_no,
                standard_version_no,
                question_version_no,
                standard_label,
            )
        # 大题级评分模块（如第四大题项目评分）需要遍历考生提交的文件目录
        grading_package = None
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            grading_package, _ = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
        student_answer_folder = _resolve_student_answer_folder(grading_package, student_no)
        # SQL 评分需要沙盒建表语句：优先取评分标准项 mcp_params 配置
        # （当前标准缺这道题时回退同科目/考试中含此题号的最新标准项）
        item_mcp_params = _load_standard_item_mcp_params(db, standard_id, question_no, question_version_no) \
            or _load_standard_item_mcp_params_for_exam(db, subject_id_value, exam_id_value, standard_id, question_no, question_version_no)
        grading_context = build_grading_context(
            grading_package,
            student_no,
            question_no,
            mcp_params=item_mcp_params,
            base_dir=settings.MCP_BASE_DIR,
            question_text=_split_grading_context(question_text)[0],
            reference_answer=_split_grading_context(question_text)[1],
            scoring_rubric=_split_grading_context(question_text)[2],
            max_score=max_score,
        )
        grading_context["question_no"] = question_no
        # 考试素材文件夹 → 期望素材名单（JSON）：音频等服务用它与考生
        # 工程/会话文件内记录的素材引用做证据比对，缺素材进复核评语
        grading_context["expected_sources_json"] = _build_expected_sources_json(
            db, subject_id_value, exam_id_value
        )

    if grading_context is None:
        grading_context = {"question_no": question_no}

    try:
        result = _execute_evaluate_paper(
            module=module,
            service=service,
            student_no=safe_student_no,
            media_path=saved_image_path or image_name,
            base_media_folder=_select_grading_base_folder(
                Path(settings.MCP_BASE_DIR) / relative_base_folder,
                student_answer_folder, safe_student_no, image_name
            ),
            question_text=question_text,
            answer_text=answer_text,
            max_score=max_score,
            multi_service=str(form.get("multi_service") or "").lower() in {"1", "true", "yes"},
            answer_folder=student_answer_folder,
            setup_sql=_extract_setup_sql(question_text, item_mcp_params),
            adaptation_rules=item_mcp_params.get("adaptation_rules") if isinstance(item_mcp_params, dict) else None,
            grading_context=grading_context,
            mcp_params=item_mcp_params,
        )
        # 大题级评分服务返回整题结果：单题评阅只取本小问的得分点
        result = _extract_score_point_for_question(result, question_no, max_score)
        # 大题级评分服务返回整题结果：单题评阅只取本小问的得分点
        result = _apply_part3_subject_selection(result, question_no, question_text)
    except Exception as exc:
        mcp_logger.error(f"MCP评分失败: {str(exc)}")
        return error_response(
            f"MCP评分失败: {str(exc)}",
            code=400 if isinstance(exc, ValueError) else 500,
            http_status_code=400 if isinstance(exc, ValueError) else 500
        )

    response_payload = {
        "status": "success",
        "student_no": student_no,
        "service_uuid": str(service_uuid),
        "image_name": image_name,
        "question_text": question_text,
        "answer_text": answer_text,
        "answer_file_names": list(form.getlist("answer_file_names") or []),
        "max_score": max_score,
        "question_no": question_no,
        "question_label": question_label,
        "grading_mode": grading_mode,
        "standard_id": standard_id,
        "standard_version_no": standard_version_no,
        "question_version_no": question_version_no,
        "template_id": template_id,
        "template_name": template_name,
        "standard_label": standard_label,
        "result": result,
    }

    if (
        not is_trial and subject_id_value and exam_id_value
        and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash)
        and not (isinstance(result, dict) and result.get("status") in {"error", "manual"})
    ):
        try:
            with get_db() as db:
                local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                    db,
                    user["user_id"],
                    subject_id_value,
                    exam_id_value,
                    local_package_id,
                    package_fingerprint=package_fingerprint,
                    quick_fingerprint=quick_fingerprint,
                    student_no_hash=student_no_hash,
                )
                if local_package:
                    record = _save_local_grading_record(
                        db,
                        user_id=user["user_id"],
                        subject_id=subject_id_value,
                        exam_id=exam_id_value,
                        local_package=local_package,
                        payload={
                            **response_payload,
                            "mcp_service_id": str(service_uuid),
                            "is_trial": is_trial,
                        },
                    )
                    final_updates, _zeroed = _apply_database_q4_route_selection(
                        db, local_package, student_no
                    )
                    if final_updates:
                        for update in final_updates:
                            _set_formal_score_on_student_json(local_package, **update)
                    db.commit()
                    response_payload["grading_record"] = _grading_record_to_dict(record)
                elif save_lookup_message:
                    response_payload["save_error"] = save_lookup_message
        except Exception as exc:
            mcp_logger.error(f"保存本地评分结果失败: {str(exc)}")
            response_payload["save_error"] = str(exc)

    return success_response(response_payload)


async def grade_batch_with_mcp(request: Request):
    """Batch grade multiple selected questions with per-question MCP config."""
    user, error = _current_teacher(request)
    if error:
        return error

    parsed, parse_error = await _parse_grade_batch_form(request)
    if parse_error:
        return parse_error
    form = parsed["form"]
    mode = parsed["mode"]
    subject_id_value = parsed["subject_id_value"]
    exam_id_value = parsed["exam_id_value"]
    local_package_id = parsed["local_package_id"]
    package_fingerprint = parsed["package_fingerprint"]
    quick_fingerprint = parsed["quick_fingerprint"]
    student_no_hash = parsed["student_no_hash"]
    is_trial = parsed["is_trial"]
    targets = parsed["targets"]

    # 预读作答截图字节（UploadFile 读取是异步的；单题处理只使用字节）
    images: dict[str, dict[str, Any]] = {}
    for target in targets:
        field = str(target.get("image_field") or "")
        if not field or field in images:
            continue
        image = form.get(field)
        if image and getattr(image, "filename", None):
            images[field] = {"bytes": await image.read(), "filename": image.filename}

    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    absolute_base_folder = Path(settings.MCP_BASE_DIR) / relative_base_folder
    pending_student_json_updates: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []

    with get_db() as db:
        _ensure_grading_record_schema()
        local_package, save_lookup_message = None, ""
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
        else:
            save_lookup_message = "缺少 subject_id、exam_id、本地试卷包ID或指纹，无法保存本地评分记录"
        ctx = {
            "db": db,
            "user_id": user["user_id"],
            "mode": mode,
            "is_trial": is_trial,
            "subject_id": subject_id_value,
            "exam_id": exam_id_value,
            "local_package": local_package,
            "save_lookup_message": save_lookup_message,
            "images": images,
            "absolute_base_folder": str(absolute_base_folder),
            "pending_updates": pending_student_json_updates,
        }
        for index, target in enumerate(targets):
            results.extend(_process_batch_grading_target(target, index, ctx))
        zeroed_map = {}
        try:
            if local_package_id and subject_id_value and exam_id_value:
                # 正式评阅的分数写回：整批结束后统一应用到学生 JSON，
                # 避免每条记录整体重写 parsed_students（3MB+）导致 GB 级写放大
                if pending_student_json_updates and local_package is not None:
                    student_nos = list(dict.fromkeys(
                        str(update.get("student_no") or "").strip()
                        for update in pending_student_json_updates
                    ))
                    for student_no in [item for item in student_nos if item]:
                        # 数据库第四大题二选一：先收口，再写回最终分数
                        final_updates, zeroed = _apply_database_q4_route_selection(
                            db, local_package, student_no
                        )
                        if not final_updates:
                            final_updates = [
                                update for update in pending_student_json_updates
                                if str(update.get("student_no") or "").strip() == student_no
                            ]
                        for update in final_updates:
                            try:
                                _set_formal_score_on_student_json(
                                    local_package,
                                    student_no=update["student_no"],
                                    question_no=update["question_no"],
                                    score=update["score"],
                                    comment=update["comment"],
                                )
                            except Exception as update_exc:
                                mcp_logger.error(
                                    f"写回考生 JSON 分数失败: student_no={update.get('student_no')}, "
                                    f"question_no={update.get('question_no')}, error={str(update_exc)}"
                                )
                        for question_no, score, comment in zeroed:
                            zeroed_map[(student_no, question_no)] = (score, comment)
                db.commit()
        except Exception as exc:
            mcp_logger.error(f"保存批量本地评分结果失败: {str(exc)}")
            db.rollback()
        _patch_q4_route_results(results, zeroed_map)
    success_count = len([item for item in results if item.get("status") != "failed"])
    failed_count = len(results) - success_count
    return success_response({
        "status": "success" if failed_count == 0 else "partial_success",
        "mode": mode,
        "total": len(results),
        "success_count": success_count,
        "failed_count": failed_count,
        "results": results,
    })


async def grade_batch_with_mcp_async(request: Request):
    """异步批量评阅：解析请求后立即返回任务 ID，评分在线程池中并发执行。

    请求体与 /grade-batch-with-mcp 完全一致。并发线程数自动等于本次提交
    的目标数（整卷提交即试卷题目数，题与题并行、卷与卷并行），无需配置。
    前端通过 GET /grade-batch-jobs/{job_id} 轮询进度；任务完成后 results
    字段与同步接口的返回完全同形。
    """
    user, error = _current_teacher(request)
    if error:
        return error
    parsed, parse_error = await _parse_grade_batch_form(request)
    if parse_error:
        return parse_error
    form = parsed["form"]
    mode = parsed["mode"]
    subject_id_value = parsed["subject_id_value"]
    exam_id_value = parsed["exam_id_value"]
    local_package_id = parsed["local_package_id"]
    package_fingerprint = parsed["package_fingerprint"]
    quick_fingerprint = parsed["quick_fingerprint"]
    student_no_hash = parsed["student_no_hash"]
    is_trial = parsed["is_trial"]
    targets = parsed["targets"]

    # 预读作答截图字节（UploadFile 读取是异步的；工作线程只使用字节）
    images: dict[str, dict[str, Any]] = {}
    for target in targets:
        field = str(target.get("image_field") or "")
        if not field or field in images:
            continue
        image = form.get(field)
        if image and getattr(image, "filename", None):
            images[field] = {"bytes": await image.read(), "filename": image.filename}

    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    absolute_base_folder = str(Path(settings.MCP_BASE_DIR) / relative_base_folder)

    _purge_stale_grading_jobs()
    job_id = f"grade-{user['user_id']}-{uuid4().hex[:12]}"
    ctx: dict[str, Any] = {
        "user_id": user["user_id"],
        "mode": mode,
        "is_trial": is_trial,
        "subject_id": subject_id_value,
        "exam_id": exam_id_value,
        "local_package_id": local_package_id,
        "package_fingerprint": package_fingerprint,
        "quick_fingerprint": quick_fingerprint,
        "student_no_hash": student_no_hash,
        "local_package": None,
        "save_lookup_message": "",
        "images": images,
        "absolute_base_folder": absolute_base_folder,
        "pending_updates": [],
    }

    with get_db() as db:
        _ensure_grading_record_schema()
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
            ctx["local_package"] = local_package
            ctx["save_lookup_message"] = save_lookup_message or ""

    with _GRADING_JOBS_LOCK:
        _GRADING_JOBS[job_id] = {
            "job_id": job_id,
            "status": "running",
            "mode": mode,
            "is_trial": is_trial,
            "total": len(targets),
            "completed": 0,
            # 按考生聚合的进度（一个考生的全部评分单元完成才算该考生完成）
            "student_total": len({str(t.get("student_no") or "").strip() for t in targets if str(t.get("student_no") or "").strip()}),
            "completed_students": 0,
            "success_count": 0,
            "failed_count": 0,
            "results": [],
            "warnings": [],
            "error": None,
            "created_at": datetime.now().timestamp(),
            "created_at_text": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "user_id": user["user_id"],
        }

    threading.Thread(target=_run_grading_batch_job, args=(job_id, ctx, targets), daemon=True).start()
    return success_response({
        "job_id": job_id,
        "status": "running",
        "total": len(targets),
        "student_total": len({str(t.get("student_no") or "").strip() for t in targets if str(t.get("student_no") or "").strip()}),
    }, message="批量评阅任务已提交", code=0)


async def grade_batch_job_status(request: Request):
    """查询异步批量评阅任务的进度；status=completed 时 results 与同步接口同形。"""
    user, error = _current_teacher(request)
    if error:
        return error
    job_id = str(request.path_params.get("job_id") or "")
    _purge_stale_grading_jobs()
    with _GRADING_JOBS_LOCK:
        job = _GRADING_JOBS.get(job_id)
        if not job or job.get("user_id") != user["user_id"]:
            return error_response("评阅任务不存在或已过期", code=404, http_status_code=404)
        snapshot = dict(job)
        snapshot["results"] = list(job.get("results") or [])
    return success_response(snapshot, code=0)
