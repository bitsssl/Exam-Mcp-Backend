"""教师评分工作台批量评分任务（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：批量评分表单解析、逐目标评分处理、后台任务注册表
（TTL 清理、锁、执行线程）。
"""
import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor, wait as futures_wait
from uuid import uuid4
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from starlette.requests import Request

from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import BizLocalExamPackage
from app.services.grading_context import build_grading_context
from app.services.teacher_scoring.common import (
    _extract_result_score,
    _get_form_text,
    _normalize_local_package_id,
    _normalize_max_score,
    _question_no_from_label,
    _safe_upload_name,
    _to_int_or_none,
)
from app.services.teacher_scoring.constants import IMAGE_SUFFIXES
from app.services.teacher_scoring.exam_materials import _build_expected_sources_json
from app.services.teacher_scoring.mcp_grading import (
    _append_major_question_return_rule,
    _build_grading_payload_response,
    _execute_evaluate_paper,
    _extract_setup_sql,
    _load_standard_item_for_exam,
    _resolve_grading_service,
    _resolve_grading_version_metadata,
    _resolved_standard_label,
    _select_grading_base_folder,
    _split_grading_context,
)
from app.services.teacher_scoring.package_parsing import (
    _resolve_student_answer_folder,
    _resolve_student_answer_images,
)
from app.services.teacher_scoring.result_processing import (
    _apply_database_q4_route_selection,
    _apply_part3_subject_selection,
    _clamp_score_result,
    _extract_score_point_for_question,
    _extract_sub_question_result,
    _normalize_result_question_no,
    _part3_subject_matches,
    _part3_unselected_result,
    _patch_q4_route_results,
    _save_local_grading_record,
    _set_formal_score_on_student_json,
)
from app.services.teacher_scoring.serializers import _grading_record_to_dict
from app.utils.logging import mcp_logger
from app.utils.response import error_response


async def _parse_grade_batch_form(request: Request):
    """解析批量评阅请求的表单与目标列表。

    返回 (parsed, None) 或 (None, 错误响应)；parsed 携带 form（用于按字段
    预读作答截图）与全部解析后的字段。
    """
    # 整卷批量评阅时 targets JSON 可达数十 MB、图片附件也可能超过 1MB，
    # 放宽 Starlette multipart 默认限制（单字段 1MB）
    form = await request.form(max_fields=50000, max_part_size=256 * 1024 * 1024)
    mode = _get_form_text(form, "mode", "batch-grade")
    subject_id_value = _to_int_or_none(form.get("subject_id"))
    exam_id_value = _to_int_or_none(form.get("exam_id"))
    local_package_id = _normalize_local_package_id(form.get("local_package_id"))
    package_fingerprint = (form.get("package_fingerprint") or "").strip()
    quick_fingerprint = (form.get("quick_fingerprint") or "").strip()
    student_no_hash = (form.get("student_no_hash") or "").strip()
    is_trial = str(form.get("is_trial") or "").lower() in {"1", "true", "yes"}
    standard_id = _to_int_or_none(form.get("standard_id"))
    standard_version_no = _to_int_or_none(form.get("standard_version_no"))
    question_version_no = _to_int_or_none(form.get("question_version_no"))
    template_id = _to_int_or_none(form.get("template_id"))
    template_name = (form.get("template_name") or "").strip()
    standard_label = (form.get("standard_label") or "").strip()
    targets_text = _get_form_text(form, "targets")
    if not targets_text:
        return None, error_response("缺少批量评阅题目", code=400, http_status_code=400)

    try:
        targets = json.loads(targets_text)
    except json.JSONDecodeError:
        return None, error_response("批量评阅题目格式不正确", code=400, http_status_code=400)

    if not isinstance(targets, list) or not targets:
        return None, error_response("请先选择需要批量评阅的题目", code=400, http_status_code=400)
    return {
        "form": form,
        "mode": mode,
        "subject_id_value": subject_id_value,
        "exam_id_value": exam_id_value,
        "local_package_id": local_package_id,
        "package_fingerprint": package_fingerprint,
        "quick_fingerprint": quick_fingerprint,
        "student_no_hash": student_no_hash,
        "is_trial": is_trial,
        "targets": targets,
    }, None


def _process_batch_grading_target(target: Any, index: int, ctx: dict[str, Any]) -> list[dict[str, Any]]:
    """处理单个批量评阅目标（题 × 考生），返回响应条目（小题拆分后可能多条）。

    ctx 字段：
      db: 调用线程自己的数据库会话（同步路径=主会话；并发路径=工作线程自建）；
      user_id / mode / is_trial / subject_id / exam_id；
      local_package: 已解析的本地试卷包 ORM 对象（可为 None，只读已加载属性）；
      save_lookup_message: 包解析失败时的说明；
      images: {image_field: {"bytes": ..., "filename": ...}} 预读的作答截图字节；
      absolute_base_folder: 评分临时目录（str）；
      pending_updates: 正式评阅分数写回累积列表（调用方在全部完成后统一应用）。

    线程模型：函数内只使用 ctx["db"]（调用线程自己的会话）与 ctx 中的只读数据，
    可在线程池工作线程中并发执行；每个目标处理完成后由调用方提交其会话（逐题落库）。
    """
    db = ctx["db"]
    user_id = ctx["user_id"]
    mode = ctx["mode"]
    is_trial = ctx["is_trial"]
    subject_id_value = ctx["subject_id"]
    exam_id_value = ctx["exam_id"]
    local_package = ctx.get("local_package")
    save_lookup_message = ctx.get("save_lookup_message") or ""
    images = ctx.get("images") or {}
    absolute_base_folder = Path(ctx["absolute_base_folder"])
    pending_student_json_updates = ctx["pending_updates"]
    results: list[dict[str, Any]] = []

    def _save_batch_record(**kwargs):
        # 试阅结果只用于当前前端临时展示，不写入正式评分记录表。
        if is_trial:
            return None
        record = _save_local_grading_record(db, apply_student_json=False, **kwargs)
        if record is not None and not record.is_trial:
            pending_student_json_updates.append({
                "student_no": record.student_no,
                "question_no": record.question_no,
                "score": record.score,
                "comment": record.grading_desc,
            })
        return record
    if not isinstance(target, dict):
        results.append(_build_grading_payload_response(
            key=f"target-{index + 1}",
            question_label="未知题目",
            student_no="",
            service_uuid="",
            image_name="",
            question_text="",
            answer_text="",
            max_score=None,
            result=None,
            status="failed",
            error="评阅题目无效",
        ))
        return results

    key = str(target.get("key") or f"target-{index + 1}")
    question_label = str(target.get("question_label") or key)
    question_no = str(target.get("question_no") or _question_no_from_label(question_label)).strip()
    service_uuid = target.get("service_uuid")
    student_no = str(target.get("student_no") or "").strip()
    question_text = str(target.get("question_text") or "").strip()
    answer_text = str(target.get("answer_text") or "").strip()
    max_score = _normalize_max_score(target.get("max_score"))
    sub_questions = target.get("sub_questions")
    if not isinstance(sub_questions, list):
        sub_questions = []
    image_field = str(target.get("image_field") or "")
    image_data = images.get(image_field) or {}
    image_bytes = image_data.get("bytes")
    image_filename = image_data.get("filename") or ""
    standard_id = _to_int_or_none(target.get("standard_id"))
    standard_version_no = _to_int_or_none(target.get("standard_version_no"))
    question_version_no = _to_int_or_none(target.get("question_version_no"))
    template_id = _to_int_or_none(target.get("template_id"))
    template_name = str(target.get("template_name") or "").strip()
    standard_label = str(target.get("standard_label") or "").strip()

    resolved_versions = _resolve_grading_version_metadata(
        db,
        user_id,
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

    if not service_uuid or not student_no or not question_text:
        results.append(_build_grading_payload_response(
            key=key,
            question_label=question_label,
            student_no=student_no,
            service_uuid=service_uuid or "",
            image_name="",
            question_text=question_text,
            answer_text=answer_text,
            max_score=max_score,
            result=None,
            status="failed",
            error="缺少 MCP 服务、学生编号或题目内容",
        ))
        return results
    try:
        service, module = _resolve_grading_service(db, service_uuid)
        if not module:
            raise ValueError("所选 MCP 服务不存在")

        safe_student_no = _safe_upload_name(student_no)
        image_name = ""
        saved_image_path = ""
        if image_bytes:
            suffix = Path(str(image_filename)).suffix.lower()
            if suffix not in IMAGE_SUFFIXES:
                suffix = ".png"
            image_name = f"{uuid4().hex}{suffix}"
            student_dir = absolute_base_folder / f"{safe_student_no}_KS"
            student_dir.mkdir(parents=True, exist_ok=True)
            image_path = student_dir / image_name
            image_path.write_bytes(image_bytes)
            saved_image_path = str(image_path)

        local_package = ctx.get("local_package")
        save_lookup_message = ctx.get("save_lookup_message") or ""

        # 大题级评分模块（如第四大题项目评分）需要遍历考生提交的文件目录
        student_answer_folder = _resolve_student_answer_folder(local_package, student_no)

        # 大题各小题的作答截图（如第二大题的关系图/表设计截图）
        topic_index = None
        try:
            topic_index = int(str(question_no).split(".", 1)[0]) - 1
        except (TypeError, ValueError):
            topic_index = None
        student_answer_images = _resolve_student_answer_images(
            local_package, student_no, topic_index
        )

        # 未作答兜底：小题级目标既无文本答案、又无上传图片、也无作答截图、
        # 且考生答案目录为空时，直接记 0 分，不再调用评分服务（避免大模型凭参考答案给空卷送分）。
        # 大题级目标（题号不带小数点，如第四大题项目评分）依赖答案目录扫描，不做此拦截。
        # 文件作答类小题（.sesx/.fla/.max/Unity 工程等）答案在考生目录中，目录有内容则放行，
        # 由评分服务自行定位文件并按文件类型判分（找不到对应文件时服务自身会记 0 并说明）。
        normalized_target_question_no = _normalize_result_question_no(question_no)
        has_uploaded_image = bool(image_bytes)
        sub_answer_images = (student_answer_images or {}).get(normalized_target_question_no) or []
        has_answer_folder_files = False
        if student_answer_folder:
            try:
                with os.scandir(student_answer_folder) as entries:
                    has_answer_folder_files = any(True for _ in entries)
            except OSError:
                has_answer_folder_files = False
        if "." in normalized_target_question_no and module.id not in {30, 32, 36, 37} and not answer_text.strip() and not has_uploaded_image and not sub_answer_images and not has_answer_folder_files:
            result = {
                "total_score": 0,
                "max_score": max_score,
                "grading_desc": "未作答：未提交答案文本或截图，记0分",
                "comment": "未作答：未提交答案文本或截图，记0分",
            }
        else:
            effective_question_text = _append_major_question_return_rule(question_text, sub_questions)
            question_standard_items = []
            if sub_questions:
                for sub_question in sub_questions:
                    if not isinstance(sub_question, dict):
                        continue
                    standard_item = _load_standard_item_for_exam(
                        db,
                        subject_id_value,
                        exam_id_value,
                        _to_int_or_none(sub_question.get("standard_id")),
                        sub_question.get("question_no"),
                        _to_int_or_none(sub_question.get("question_version_no")),
                    )
                    if standard_item:
                        question_standard_items.append((sub_question, standard_item))
            if not question_standard_items:
                standard_item = _load_standard_item_for_exam(
                    db, subject_id_value, exam_id_value,
                    standard_id, question_no, question_version_no
                )
                if standard_item:
                    question_standard_items.append((None, standard_item))

            # 批量试阅将多个小题合并为一个大题请求。参数仍从每道小题
            # 自己绑定的阅卷标准版本读取，不能只按父级大题号查询。
            item_mcp_params = {}
            reference_parts = []
            rubric_parts = []
            setup_sql_parts = []
            for sub_question, standard_item in question_standard_items:
                sub_no = str((sub_question or {}).get("question_no") or standard_item.question_no)
                params = standard_item.mcp_params if isinstance(standard_item.mcp_params, dict) else {}
                for param_key, value in params.items():
                    if value in (None, ""):
                        continue
                    if param_key == "setup_sql":
                        if str(value).strip() not in setup_sql_parts:
                            setup_sql_parts.append(str(value).strip())
                    else:
                        item_mcp_params.setdefault(param_key, value)
                reference = str(standard_item.reference_answer or "").strip()
                rubric = str(standard_item.grading_criteria or "").strip()
                if reference:
                    reference_parts.append(f"Q{sub_no}: {reference}" if sub_question else reference)
                if rubric:
                    rubric_parts.append(f"Q{sub_no}: {rubric}" if sub_question else rubric)
            if setup_sql_parts:
                item_mcp_params["setup_sql"] = ";\n".join(setup_sql_parts)

            question_content, parsed_reference, parsed_rubric = _split_grading_context(effective_question_text)
            reference_answer = "\n\n".join(reference_parts) or parsed_reference
            scoring_rubric = "\n\n".join(rubric_parts) or parsed_rubric
            setup_sql = _extract_setup_sql(effective_question_text, item_mcp_params)
            grading_context = build_grading_context(
                local_package,
                student_no,
                question_no,
                mcp_params=item_mcp_params,
                base_dir=settings.MCP_BASE_DIR,
                question_text=question_content,
                reference_answer=reference_answer,
                scoring_rubric=scoring_rubric,
                max_score=max_score,
            )
            grading_context["question_no"] = question_no
            grading_context["reference_answer"] = reference_answer
            grading_context["scoring_rubric"] = scoring_rubric
            # 考试素材文件夹 → 期望素材名单（JSON）：音频等服务用它与考生
            # 工程/会话文件内记录的素材引用做证据比对，缺素材进复核评语
            grading_context["expected_sources_json"] = _build_expected_sources_json(
                db, subject_id_value, exam_id_value
            )
            result = _execute_evaluate_paper(
                module=module,
                service=service,
                student_no=safe_student_no,
                media_path=image_name,
                base_media_folder=_select_grading_base_folder(
                    absolute_base_folder, student_answer_folder, safe_student_no, image_name
                ),
                question_text=effective_question_text,
                answer_text=answer_text,
                max_score=max_score,
                multi_service=str(target.get("multi_service") or "").lower() in {"1", "true", "yes", True},
                answer_folder=student_answer_folder,
                answer_images=student_answer_images,
                setup_sql=setup_sql,
                adaptation_rules=item_mcp_params.get("adaptation_rules") if isinstance(item_mcp_params, dict) else None,
                grading_context=grading_context,
                mcp_params=item_mcp_params,
            )

        if sub_questions:
            # 三选一路由服务若被按大题合并调用：整题结果只属于路由识别出的
            # 那道小题，其余小题记“未选择本题”，不参与小题结果提取。
            part3_subject = ""
            part3_label = ""
            if isinstance(result, dict):
                part3_subject = str(result.get("part3_subject") or "").strip().lower()
                part3_label = str(result.get("part3_subject_label") or "").strip()
            part3_matched_indexes = []
            if part3_subject:
                part3_matched_indexes = [
                    sub_index
                    for sub_index, sub_question in enumerate(sub_questions)
                    if isinstance(sub_question, dict)
                    and _part3_subject_matches(
                        part3_subject,
                        f"{sub_question.get('question_label') or ''} "
                        f"{sub_question.get('question_text') or ''}",
                    )
                ]
                if len(part3_matched_indexes) != 1:
                    # 匹配到 0 道或多道（题面同时含多个软件名）时不做过滤，
                    # 保留原提取行为，避免误判。
                    part3_matched_indexes = []
            extracted_subs = []
            for sub_index, sub_question in enumerate(sub_questions):
                if not isinstance(sub_question, dict):
                    continue
                sub_question_no = str(sub_question.get("question_no") or "").strip()
                if part3_matched_indexes:
                    if sub_index == part3_matched_indexes[0]:
                        sub_result = dict(result) if isinstance(result, dict) else result
                    else:
                        sub_result = _part3_unselected_result(
                            sub_question_no,
                            part3_subject,
                            part3_label,
                            _normalize_max_score(sub_question.get("max_score")),
                        )
                else:
                    sub_result = _extract_sub_question_result(
                        result,
                        sub_question_no,
                        index=sub_index,
                        total_count=len(sub_questions),
                    )
                extracted_subs.append((sub_question, sub_result))

            def _has_sub_breakdown(sub_result):
                return not (isinstance(sub_result, dict) and sub_result.get("extract_error"))

            # 大题级评分服务（如创意设计海报评分）对整道大题返回一个
            # 总分和得分点明细，没有按小题的细分。此时不得把大题总分
            # 复制到每个小题（会导致小题分数相加、总分翻倍），
            # 只在大题层级保存一条记录，前端按大题分数展示。
            # 例外：本大题实际由多道小题合并评阅（如数媒第四大题 4.1/4.2
            # 共用模块36），且整题没有有效得分（考生未提交作品，服务返回
            # 0 分“未找到本题答案”信封、无分项明细）时，按小题拆分保存，
            # 每道小题一条 0 分记录——与其他考生的 4.1/4.2 结构一致，
            # 导出 Excel 不再出现单个“4”格；整题有真实得分时仍保持
            # 单条大题记录，避免小题分数相加翻倍。
            if (isinstance(result, dict) and result.get("status") in {"error", "manual"}) or (extracted_subs and not any(_has_sub_breakdown(item[1]) for item in extracted_subs)):
                whole_score = _extract_result_score(result)
                split_blank_whole = (
                    bool(sub_questions)
                    and isinstance(result, dict)
                    and result.get("status") not in {"error", "manual"}
                    and not whole_score
                )
                for split_sub in (sub_questions if split_blank_whole else [None]):
                    if split_sub is None:
                        item_key = key
                        item_question_no = question_no
                        item_question_label = question_label
                        item_question_text = question_text
                        item_answer_text = answer_text
                        item_answer_files = list(target.get("answer_file_names") or [])
                        item_max_score = max_score
                        item_standard_id = standard_id
                        item_standard_version_no = standard_version_no
                        item_question_version_no = question_version_no
                        item_template_id = template_id
                        item_template_name = template_name
                        item_standard_label = standard_label
                        whole_result_row = True
                    else:
                        sub_question_no = str(split_sub.get("question_no") or "").strip() or question_no
                        item_key = str(split_sub.get("key") or f"{key}__sub{sub_question_no}")
                        item_question_no = sub_question_no
                        item_question_label = str(split_sub.get("question_label") or sub_question_no or question_label).strip()
                        item_question_text = str(split_sub.get("question_text") or question_text or "").strip()
                        item_answer_text = str(split_sub.get("answer_text") or "").strip()
                        item_answer_files = list(split_sub.get("answer_file_names") or target.get("answer_file_names") or [])
                        item_max_score = _normalize_max_score(split_sub.get("max_score"))
                        if item_max_score is None and max_score is not None:
                            try:
                                item_max_score = _normalize_max_score(round(float(max_score) / len(sub_questions), 2))
                            except (TypeError, ValueError, ZeroDivisionError):
                                item_max_score = max_score
                        item_standard_id = _to_int_or_none(split_sub.get("standard_id")) or standard_id
                        item_standard_version_no = _to_int_or_none(split_sub.get("standard_version_no")) or standard_version_no
                        item_question_version_no = _to_int_or_none(split_sub.get("question_version_no")) or question_version_no
                        sub_resolved_versions = _resolve_grading_version_metadata(
                            db,
                            user_id,
                            subject_id_value,
                            exam_id_value,
                            item_standard_id,
                            item_question_no,
                        )
                        if sub_resolved_versions:
                            item_standard_version_no, resolved_sub_question_version_no = sub_resolved_versions
                            if resolved_sub_question_version_no:
                                item_question_version_no = resolved_sub_question_version_no
                        item_standard_label = _resolved_standard_label(
                            item_question_no,
                            item_standard_version_no,
                            item_question_version_no,
                            str(split_sub.get("standard_label") or standard_label or "").strip(),
                        )
                        item_template_id = _to_int_or_none(split_sub.get("template_id")) or template_id
                        item_template_name = str(split_sub.get("template_name") or template_name or "").strip()
                        whole_result_row = False
                    response_item = _build_grading_payload_response(
                        key=item_key,
                        question_label=item_question_label,
                        student_no=student_no,
                        service_uuid=service_uuid,
                        image_name=image_name,
                        question_text=item_question_text,
                        answer_text=item_answer_text,
                        max_score=item_max_score,
                        result=result,
                    )
                    response_item["answer_file_names"] = item_answer_files
                    response_item["question_no"] = item_question_no
                    response_item["standard_id"] = item_standard_id
                    response_item["standard_version_no"] = item_standard_version_no
                    response_item["question_version_no"] = item_question_version_no
                    response_item["template_id"] = item_template_id
                    response_item["template_name"] = item_template_name
                    response_item["standard_label"] = item_standard_label
                    if whole_result_row:
                        response_item["whole_question_result"] = True
                    else:
                        response_item["major_question_no"] = question_no
                    if local_package and not is_trial:
                        try:
                            record = _save_batch_record(
                                user_id=user_id,
                                subject_id=subject_id_value,
                                exam_id=exam_id_value,
                                local_package=local_package,
                                payload={
                                    **response_item,
                                    "mcp_service_id": str(service_uuid),
                                    "grading_mode": mode,
                                    "is_trial": is_trial,
                                },
                            )
                            response_item["grading_record"] = _grading_record_to_dict(record)
                        except Exception as save_exc:
                            mcp_logger.error(f"保存试阅评分记录失败: key={item_key}, error={str(save_exc)}")
                            response_item["save_error"] = f"保存评分记录失败: {str(save_exc)}"
                    elif save_lookup_message:
                        response_item["save_error"] = save_lookup_message
                    results.append(response_item)
            else:
                for sub_question, sub_result in extracted_subs:
                    sub_question_no = str(sub_question.get("question_no") or "").strip()
                    sub_question_label = str(sub_question.get("question_label") or sub_question_no or question_label).strip()
                    sub_standard_id = _to_int_or_none(sub_question.get("standard_id")) or standard_id
                    sub_standard_version_no = _to_int_or_none(sub_question.get("standard_version_no")) or standard_version_no
                    sub_question_version_no = _to_int_or_none(sub_question.get("question_version_no")) or question_version_no
                    sub_resolved_versions = _resolve_grading_version_metadata(
                        db,
                        user_id,
                        subject_id_value,
                        exam_id_value,
                        sub_standard_id,
                        sub_question_no,
                    )
                    if sub_resolved_versions:
                        sub_standard_version_no, resolved_sub_question_version_no = sub_resolved_versions
                        if resolved_sub_question_version_no:
                            sub_question_version_no = resolved_sub_question_version_no
                    sub_standard_label = _resolved_standard_label(
                        sub_question_no,
                        sub_standard_version_no,
                        sub_question_version_no,
                        str(sub_question.get("standard_label") or standard_label or "").strip(),
                    )
                    sub_max_score = _normalize_max_score(sub_question.get("max_score"))
                    # 设计类服务按部分返回 “得分/部分满分”（如 4.5/8、12/12）。
                    # 平台严格按试卷结构的每小题总分展示：得分按
                    # 部分满分 → 小题总分 等比折算，记录满分用结构分值。
                    service_part_max = (
                        _normalize_max_score(sub_result.get("max_score"))
                        if isinstance(sub_result, dict)
                        else None
                    )
                    effective_max = sub_max_score if sub_max_score is not None else max_score
                    if (
                        isinstance(sub_result, dict)
                        and service_part_max
                        and effective_max
                        and service_part_max != effective_max
                    ):
                        raw_score = _normalize_max_score(sub_result.get("score"))
                        if raw_score is not None:
                            scaled_score = round(float(raw_score) * float(effective_max) / float(service_part_max), 2)
                            sub_result["score"] = scaled_score
                            sub_result["max_score"] = effective_max
                            raw_comment = str(sub_result.get("comment") or "")
                            if raw_comment == f"{raw_score}/{service_part_max}":
                                sub_result["comment"] = f"{scaled_score}/{effective_max}"
                    sub_result = _clamp_score_result(
                        sub_result,
                        effective_max if effective_max is not None else max_score,
                    )
                    response_item = _build_grading_payload_response(
                        key=str(sub_question.get("key") or f"{key}__sub{sub_question.get('question_no') or ''}"),
                        question_label=sub_question_label,
                        student_no=student_no,
                        service_uuid=service_uuid,
                        image_name=image_name,
                        question_text=str(sub_question.get("question_text") or "").strip() or question_text,
                        answer_text=str(sub_question.get("answer_text") or "").strip(),
                        max_score=effective_max,
                        result=sub_result,
                    )
                    response_item["answer_file_names"] = list(sub_question.get("answer_file_names") or target.get("answer_file_names") or [])
                    response_item["question_no"] = sub_question_no
                    response_item["standard_id"] = sub_standard_id
                    response_item["standard_version_no"] = sub_standard_version_no
                    response_item["question_version_no"] = sub_question_version_no
                    response_item["template_id"] = _to_int_or_none(sub_question.get("template_id")) or template_id
                    response_item["template_name"] = str(sub_question.get("template_name") or template_name or "").strip()
                    response_item["standard_label"] = sub_standard_label
                    response_item["major_question_no"] = question_no
                    response_item["major_result"] = result
                    if local_package and not is_trial:
                        try:
                            record = _save_batch_record(
                                user_id=user_id,
                                subject_id=subject_id_value,
                                exam_id=exam_id_value,
                                local_package=local_package,
                                payload={
                                    **response_item,
                                    "mcp_service_id": str(service_uuid),
                                    "grading_mode": mode,
                                    "is_trial": is_trial,
                                },
                            )
                            response_item["grading_record"] = _grading_record_to_dict(record)
                        except Exception as save_exc:
                            mcp_logger.error(f"保存试阅评分记录失败: key={response_item.get('key')}, error={str(save_exc)}")
                            response_item["save_error"] = f"保存评分记录失败: {str(save_exc)}"
                    elif save_lookup_message:
                        response_item["save_error"] = save_lookup_message
                    results.append(response_item)
        else:
            response_item = _build_grading_payload_response(
                key=key,
                question_label=question_label,
                student_no=student_no,
                service_uuid=service_uuid,
                image_name=image_name,
                question_text=question_text,
                answer_text=answer_text,
                max_score=max_score,
                # 大题级评分服务返回整题结果：单目标评阅只取本小问的得分点
                result=_apply_part3_subject_selection(
                    _extract_score_point_for_question(result, question_no, max_score),
                    question_no,
                    question_text,
                ),
            )
            response_item["answer_file_names"] = list(target.get("answer_file_names") or [])
            response_item["question_no"] = question_no
            response_item["standard_id"] = standard_id
            response_item["standard_version_no"] = standard_version_no
            response_item["question_version_no"] = question_version_no
            response_item["template_id"] = template_id
            response_item["template_name"] = template_name
            response_item["standard_label"] = standard_label
            if local_package and not is_trial:
                try:
                    record = _save_batch_record(
                        user_id=user_id,
                        subject_id=subject_id_value,
                        exam_id=exam_id_value,
                        local_package=local_package,
                        payload={
                            **response_item,
                            "mcp_service_id": str(service_uuid),
                            "grading_mode": mode,
                            "is_trial": is_trial,
                        },
                    )
                    response_item["grading_record"] = _grading_record_to_dict(record)
                except Exception as save_exc:
                    mcp_logger.error(f"保存本地评分记录失败: key={key}, error={str(save_exc)}")
                    response_item["save_error"] = f"保存评分记录失败: {str(save_exc)}"
            elif save_lookup_message:
                response_item["save_error"] = save_lookup_message
            results.append(response_item)
    except Exception as exc:
        mcp_logger.error(f"批量 MCP 评分失败: key={key}, error={str(exc)}")
        results.append(_build_grading_payload_response(
            key=key,
            question_label=question_label,
            student_no=student_no,
            service_uuid=service_uuid,
            image_name="",
            question_text=question_text,
            answer_text=answer_text,
            max_score=max_score,
            result=None,
            status="failed",
            error=f"MCP 评分失败: {str(exc)}",
        ))

    return results



# ==================== 异步批量评阅任务 ====================
# 批量评阅按“题 × 考生”拆分目标，在线程池中并发调用评分服务（阻塞的 MCP
# 调用不占用事件循环），每完成一个目标立即落一条评分记录；全部完成后
# 统一把分数写回考生 JSON。任务状态保存在进程内存中（评阅记录本身已逐题
# 落库，进程重启只会丢失进度展示，不会丢失已完成的评分）。

_GRADING_JOB_TTL_SECONDS = 2 * 60 * 60
_GRADING_JOBS: dict[str, dict[str, Any]] = {}
_GRADING_JOBS_LOCK = threading.Lock()


_GRADING_JOB_TTL_SECONDS = 2 * 60 * 60
_GRADING_JOBS: dict[str, dict[str, Any]] = {}
_GRADING_JOBS_LOCK = threading.Lock()


def _purge_stale_grading_jobs() -> None:
    """清理已结束且超过 TTL 的任务快照，避免注册表无限增长。"""
    now = datetime.now().timestamp()
    with _GRADING_JOBS_LOCK:
        stale = [
            job_id for job_id, job in _GRADING_JOBS.items()
            if job.get("status") != "running"
            and job.get("created_at") is not None
            and (now - float(job["created_at"])) > _GRADING_JOB_TTL_SECONDS
        ]
        for job_id in stale:
            _GRADING_JOBS.pop(job_id, None)


def _run_grading_batch_job(job_id: str, ctx: dict[str, Any], targets: list[Any]) -> None:
    """批量评阅协调线程：并发执行各目标，全部完成后统一写回考生 JSON 分数。

    并发线程数 = 本次提交的目标数（整卷提交即试卷题目数，33A=9、11A=2）：
    题与题并行、卷与卷并行，不需要人工配置并发数。"""
    lock = threading.Lock()

    def _run_one(index: int, target: Any) -> None:
        worker_commit_error = None
        try:
            with get_db() as worker_db:
                worker_ctx = dict(ctx, db=worker_db)
                items = _process_batch_grading_target(target, index, worker_ctx)
                # 逐题提交：每完成一题立即落库
                try:
                    worker_db.commit()
                except SQLAlchemyError as commit_exc:
                    worker_commit_error = f"评分记录提交失败: {str(commit_exc)}"
        except Exception as exc:
            mcp_logger.error(f"批量 MCP 评分失败: index={index}, error={str(exc)}")
            safe_target = target if isinstance(target, dict) else {}
            items = [_build_grading_payload_response(
                key=str(safe_target.get("key") or f"target-{index + 1}"),
                question_label=str(safe_target.get("question_label") or f"target-{index + 1}"),
                student_no=str(safe_target.get("student_no") or ""),
                service_uuid=str(safe_target.get("service_uuid") or ""),
                image_name="",
                question_text=str(safe_target.get("question_text") or ""),
                answer_text="",
                max_score=_normalize_max_score(safe_target.get("max_score")),
                result=None,
                status="failed",
                error=f"MCP 评分失败: {str(exc)}",
            )]
        with _GRADING_JOBS_LOCK:
            job = _GRADING_JOBS.get(job_id)
            if job is None:
                return
            job["results"].extend(items)
            job["completed"] = int(job.get("completed") or 0) + 1
            # 按考生聚合完成数：该考生的全部评分单元都完成才算“已完成考生”
            unit_totals: dict[str, int] = {}
            for batch_target in targets:
                target_student = str(batch_target.get("student_no") or "").strip()
                if target_student:
                    unit_totals[target_student] = unit_totals.get(target_student, 0) + 1
            done_by_student: dict[str, int] = {}
            for item in job["results"]:
                result_student = str(item.get("student_no") or "").strip()
                if result_student:
                    done_by_student[result_student] = done_by_student.get(result_student, 0) + 1
            job["completed_students"] = sum(
                1 for sno, unit_total in unit_totals.items() if done_by_student.get(sno, 0) >= unit_total
            )
            failed_count = sum(1 for item in job["results"] if item.get("status") == "failed")
            job["failed_count"] = failed_count
            job["success_count"] = len(job["results"]) - failed_count
            if worker_commit_error:
                job["warnings"] = list(job.get("warnings") or []) + [f"评分记录提交失败: {worker_commit_error}"]

    # 并发数按数据库连接池上限收敛（池 5 + 溢出 10）：
    # 每个目标线程都会占用数据库连接，无上限并发会把连接池耗尽
    # （QueuePool limit reached → 30 秒超时 → 大面积评分失败）。
    executor = ThreadPoolExecutor(max_workers=min(max(1, len(targets)), 8))
    try:
        futures = [executor.submit(_run_one, index, target) for index, target in enumerate(targets)]
        futures_wait(futures)
    finally:
        executor.shutdown(wait=False)

    # 正式评阅的分数写回：全部题目完成后统一应用到学生 JSON，
    # 避免每条记录整体重写 parsed_students（3MB+）导致 GB 级写放大
    write_back_error = None
    zeroed_map = {}
    try:
        if ctx.get("local_package_id") and ctx.get("subject_id") and ctx.get("exam_id"):
            with get_db() as db:
                local_package = db.execute(select(BizLocalExamPackage).where(
                    BizLocalExamPackage.local_package_id == int(ctx["local_package_id"]),
                )).scalar_one_or_none()
                pending_updates = ctx.get("pending_updates") or []
                if pending_updates and local_package is not None:
                    student_nos = list(dict.fromkeys(
                        str(update.get("student_no") or "").strip()
                        for update in pending_updates
                    ))
                    for student_no in [item for item in student_nos if item]:
                        # 数据库第四大题二选一：先收口，再写回最终分数
                        final_updates, zeroed = _apply_database_q4_route_selection(
                            db, local_package, student_no
                        )
                        if not final_updates:
                            final_updates = [
                                update for update in pending_updates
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
        write_back_error = str(exc)
        mcp_logger.error(f"保存批量本地评分结果失败: {str(exc)}")

    with _GRADING_JOBS_LOCK:
        job = _GRADING_JOBS.get(job_id)
        if job is not None:
            _patch_q4_route_results(job.get("results") or [], zeroed_map)
            failed_count = sum(1 for item in job["results"] if item.get("status") == "failed")
            job.update(
                status="completed",
                failed_count=failed_count,
                success_count=len(job["results"]) - failed_count,
            )
            if write_back_error:
                job["error"] = f"评分完成，但分数写回考生 JSON 失败: {write_back_error}"
