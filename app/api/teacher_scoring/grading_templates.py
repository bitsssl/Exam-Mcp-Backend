"""教师评分工作台评分模板端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExamGradingStandard,
    BizExamGradingTemplate,
)
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_owned_exam,
    _get_subject_id,
    _record_access_condition,
)
from app.services.teacher_scoring.common import _to_int_or_none
from app.services.teacher_scoring.serializers import _grading_template_to_dict
from app.services.teacher_scoring.standards_service import (
    _build_standard_item_index,
    _fill_template_question_versions,
    _resolve_all_standard_items_for_versions,
    _standard_items_for_standard,
)
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from starlette.requests import Request
import json


async def list_grading_templates(request: Request):
    """获取当前考试已组装的阅卷模板。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        templates = db.execute(
            select(BizExamGradingTemplate)
            .where(
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
            .order_by(BizExamGradingTemplate.created_at.desc(), BizExamGradingTemplate.template_id.desc())
        ).scalars().all()
        standards = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])

    return success_response(_fill_template_question_versions(templates, standards))


async def create_grading_template(request: Request):
    """选择各题阅卷标准版本并组装成考试阅卷模板。"""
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
        return error_response("阅卷模板数据格式不正确", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "科目考试阅卷模板").strip() or "科目考试阅卷模板"
    description = str(data.get("description") or "").strip() or None
    template_items = data.get("template_items")
    if not isinstance(template_items, list) or not template_items:
        return error_response("请至少选择一条题目评阅标准", code=400, http_status_code=400)

    normalized_requests = []
    seen_questions = set()
    standard_ids = set()
    for index, item in enumerate(template_items, start=1):
        if not isinstance(item, dict):
            return error_response(f"第 {index} 条模板明细格式不正确", code=400, http_status_code=400)
        question_no = str(item.get("question_no") or "").strip()
        standard_id = _to_int_or_none(item.get("standard_id"))
        item_id = _to_int_or_none(item.get("item_id"))
        if not question_no:
            return error_response(f"第 {index} 条模板明细缺少试题号", code=400, http_status_code=400)
        if not standard_id:
            return error_response(f"第 {index} 条模板明细缺少阅卷标准版本", code=400, http_status_code=400)
        if question_no in seen_questions:
            return error_response(f"试题 {question_no} 重复选择", code=400, http_status_code=400)
        seen_questions.add(question_no)
        standard_ids.add(standard_id)
        normalized_requests.append({"question_no": question_no, "standard_id": standard_id, "item_id": item_id})

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id.in_(standard_ids),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])
        if len(standards) != len(standard_ids):
            return error_response("存在无效的阅卷标准版本", code=400, http_status_code=400)

        standard_map = {standard.standard_id: standard for standard in standards}
        item_index = _build_standard_item_index(standards)
        normalized_items = []
        for request_item in normalized_requests:
            standard_id = request_item["standard_id"]
            question_no = request_item["question_no"]
            item_id = request_item.get("item_id")
            standard = standard_map[standard_id]
            standard_item = None
            if item_id:
                standard_item = next(
                    (
                        item for item in _standard_items_for_standard(standard)
                        if _to_int_or_none(item.get("item_id")) == item_id
                    ),
                    None,
                )
            if not standard_item:
                standard_item = item_index.get((standard_id, question_no))
            if not standard_item:
                return error_response(
                    f"V{standard.version_no} 中未找到试题 {question_no} 的评阅标准",
                    code=400,
                    http_status_code=400,
                )
            normalized_items.append({
                "question_no": question_no,
                "standard_id": standard.standard_id,
                "standard_version_no": standard.version_no,
                "question_version_no": standard_item.get("question_version_no") or 1,
                "standard_item": standard_item,
            })

        template = BizExamGradingTemplate(
            subject_id=subject_id,
            exam_id=exam_id,
            creator_id=int(user["user_id"]),
            template_name=template_name,
            description=description,
            template_items=normalized_items,
        )
        db.add(template)
        db.commit()
        db.refresh(template)
        result = _grading_template_to_dict(template)

    return success_response(result, message="科目考试阅卷模板保存成功", code=0)


async def update_grading_template(request: Request):
    """更新教师已组装的阅卷模板，不创建新的模板记录。"""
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
        template_id = int(request.path_params["template_id"])
        data = await request.json()
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID或数据格式不正确", code=400, http_status_code=400)
    except Exception:
        return error_response("阅卷模板数据格式不正确", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "科目考试阅卷模板").strip() or "科目考试阅卷模板"
    description = str(data.get("description") or "").strip() or None
    template_items = data.get("template_items")
    if not isinstance(template_items, list) or not template_items:
        return error_response("请至少选择一条题目评阅标准", code=400, http_status_code=400)

    normalized_requests = []
    seen_questions = set()
    standard_ids = set()
    for index, item in enumerate(template_items, start=1):
        if not isinstance(item, dict):
            return error_response(f"第 {index} 条模板明细格式不正确", code=400, http_status_code=400)
        question_no = str(item.get("question_no") or "").strip()
        standard_id = _to_int_or_none(item.get("standard_id"))
        item_id = _to_int_or_none(item.get("item_id"))
        if not question_no:
            return error_response(f"第 {index} 条模板明细缺少试题号", code=400, http_status_code=400)
        if not standard_id:
            return error_response(f"第 {index} 条模板明细缺少阅卷标准版本", code=400, http_status_code=400)
        if question_no in seen_questions:
            return error_response(f"试题 {question_no} 重复选择", code=400, http_status_code=400)
        seen_questions.add(question_no)
        standard_ids.add(standard_id)
        normalized_requests.append({"question_no": question_no, "standard_id": standard_id, "item_id": item_id})

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        template = db.execute(
            select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.template_id == template_id,
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
        ).scalar_one_or_none()
        if not template:
            return error_response("阅卷模板不存在或无权编辑", code=404, http_status_code=404)

        standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id.in_(standard_ids),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])
        if len(standards) != len(standard_ids):
            return error_response("存在无效的阅卷标准版本", code=400, http_status_code=400)

        standard_map = {standard.standard_id: standard for standard in standards}
        item_index = _build_standard_item_index(standards)
        normalized_items = []
        for request_item in normalized_requests:
            standard_id = request_item["standard_id"]
            question_no = request_item["question_no"]
            item_id = request_item.get("item_id")
            standard = standard_map[standard_id]
            standard_item = None
            if item_id:
                standard_item = next(
                    (
                        item for item in _standard_items_for_standard(standard)
                        if _to_int_or_none(item.get("item_id")) == item_id
                    ),
                    None,
                )
            if not standard_item:
                standard_item = item_index.get((standard_id, question_no))
            if not standard_item:
                return error_response(
                    f"V{standard.version_no} 中未找到试题 {question_no} 的评阅标准",
                    code=400,
                    http_status_code=400,
                )
            normalized_items.append({
                "question_no": question_no,
                "standard_id": standard.standard_id,
                "standard_version_no": standard.version_no,
                "question_version_no": standard_item.get("question_version_no") or 1,
                "standard_item": standard_item,
            })

        template.template_name = template_name
        template.description = description
        template.template_items = normalized_items
        db.commit()
        db.refresh(template)
        result = _grading_template_to_dict(template)

    return success_response(result, message="科目考试阅卷模板更新成功", code=0)


async def delete_grading_template(request: Request):
    """删除教师已组装的阅卷模板。"""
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
        template_id = int(request.path_params["template_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID不正确", code=400, http_status_code=400)

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权访问", code=404, http_status_code=404)

            template = db.execute(
                select(BizExamGradingTemplate).where(
                    BizExamGradingTemplate.template_id == template_id,
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar_one_or_none()
            if not template:
                return error_response("阅卷模板不存在或无权删除", code=404, http_status_code=404)

            db.delete(template)
            db.commit()
    except SQLAlchemyError as exc:
        mcp_logger.error(f"删除阅卷模板失败: {str(exc)}")
        return error_response(f"删除阅卷模板失败: {str(exc)}", code=500, http_status_code=500)

    return success_response({"template_id": template_id}, message="阅卷模板已删除", code=0)


async def copy_grading_template(request: Request):
    """将一场考试的阅卷模板复制到同科目下另一场考试。"""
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
        template_id = int(request.path_params["template_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求体格式不正确", code=400, http_status_code=400)

    target_exam_id = _to_int_or_none(data.get("target_exam_id"))
    if not target_exam_id:
        return error_response("目标考试ID不能为空", code=400, http_status_code=400)
    if target_exam_id == exam_id:
        return error_response("目标考试与源考试相同", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "").strip() or None

    try:
        with get_db() as db:
            source_exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not source_exam:
                return error_response("源考试不存在或无权访问", code=404, http_status_code=404)

            source_template = db.execute(
                select(BizExamGradingTemplate).where(
                    BizExamGradingTemplate.template_id == template_id,
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar_one_or_none()
            if not source_template:
                return error_response("源阅卷模板不存在或无权访问", code=404, http_status_code=404)

            target_exam = await _get_owned_exam(db, user["user_id"], subject_id, target_exam_id)
            if not target_exam:
                return error_response("目标考试不存在或无权访问", code=404, http_status_code=404)

            # 加载目标考试下的所有标准，按 question_no 分组，每组取最新版本
            target_standards = db.execute(
                select(BizExamGradingStandard).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == target_exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalars().all()
            _resolve_all_standard_items_for_versions(
                db, target_standards, subject_id, target_exam_id, user["user_id"]
            )

            latest_by_question = {}
            for std in target_standards:
                items = _standard_items_for_standard(std)
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    qno = str(item.get("question_no") or "").strip()
                    if not qno:
                        continue
                    current = latest_by_question.get(qno)
                    if current is None or int(std.version_no or 0) > int(current[0] or 0):
                        latest_by_question[qno] = (int(std.version_no or 0), std, item)

            source_items = source_template.template_items or []
            if isinstance(source_items, str):
                try:
                    source_items = json.loads(source_items)
                except Exception:
                    source_items = []

            missing = []
            new_items = []
            for item in source_items:
                if not isinstance(item, dict):
                    continue
                qno = str(item.get("question_no") or "").strip()
                if not qno:
                    continue
                mapped = latest_by_question.get(qno)
                if not mapped:
                    missing.append(qno)
                    continue
                _, std, std_item = mapped
                new_items.append({
                    "question_no": qno,
                    "standard_id": std.standard_id,
                    "standard_version_no": std.version_no,
                    "question_version_no": std_item.get("question_version_no") or 1,
                    "standard_item": std_item,
                })

            if missing:
                return error_response(
                    f"目标考试缺少题号 {', '.join(missing)} 的评分标准，请先为目标考试配置阅卷标准",
                    code=400,
                    http_status_code=400,
                )

            final_name = template_name or f"{source_template.template_name}（副本）"
            new_template = BizExamGradingTemplate(
                subject_id=subject_id,
                exam_id=target_exam_id,
                creator_id=int(user["user_id"]),
                template_name=final_name,
                description=source_template.description,
                template_items=new_items,
            )
            db.add(new_template)
            db.commit()
            db.refresh(new_template)
            result = _grading_template_to_dict(new_template)
    except SQLAlchemyError as exc:
        mcp_logger.error(f"复制阅卷模板失败: {str(exc)}")
        return error_response(f"复制阅卷模板失败: {str(exc)}", code=500, http_status_code=500)

    return success_response(result, message="阅卷模板已复制", code=0)


async def exam_grading_templates(request: Request):
    if request.method == "GET":
        return await list_grading_templates(request)
    if request.method == "POST":
        return await create_grading_template(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)
