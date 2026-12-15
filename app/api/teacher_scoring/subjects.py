"""教师评分工作台学科管理端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExam,
    BizExamGradingStandard,
    BizExamGradingTemplate,
    BizExamPackage,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizSubject,
    BizSubjectTeacher,
)
from app.models.modules.users import User
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_subject_id,
    _record_access_condition,
    _subject_access_condition,
)
from app.services.teacher_scoring.common import _to_int_or_none
from app.services.teacher_scoring.serializers import _subject_to_dict
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from datetime import datetime
from sqlalchemy import (
    func,
    or_,
    select,
)
from sqlalchemy.exc import (
    IntegrityError,
    SQLAlchemyError,
)
from starlette.requests import Request


def _parse_subject_payload(data):
    subject_no = (data.get("subject_no") or "").strip()
    subject_name = (data.get("subject_name") or "").strip()
    created_at = (data.get("created_at") or "").strip()
    remark = (data.get("remark") or "").strip() or None

    if not subject_no:
        return None, error_response("科目号不能为空")
    if not subject_name:
        return None, error_response("科目名不能为空")
    if not created_at:
        return None, error_response("创建日期不能为空")

    try:
        created_date = datetime.strptime(created_at, "%Y-%m-%d")
    except ValueError:
        return None, error_response("创建日期格式不正确")

    return {
        "subject_no": subject_no,
        "subject_name": subject_name,
        "created_at": created_date,
        "remark": remark,
    }, None


async def manage_subject_assignments(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    if not user.get("is_admin"):
        return error_response("仅管理员可分配科目", code=403, http_status_code=403)

    if request.method == "GET":
        user_id = _to_int_or_none(request.query_params.get("user_id"))
        if not user_id:
            return error_response("用户ID无效", code=400, http_status_code=400)
        with get_db() as db:
            rows = db.execute(
                select(BizSubjectTeacher.subject_id).where(BizSubjectTeacher.teacher_id == user_id)
            ).scalars().all()
        return success_response([int(subject_id) for subject_id in rows])

    try:
        payload = await request.json()
        user_id = int(payload.get("user_id"))
        subject_ids = sorted({int(value) for value in payload.get("subject_ids", [])})
    except (TypeError, ValueError, AttributeError):
        return error_response("用户或科目列表格式不正确", code=400, http_status_code=400)

    with get_db() as db:
        teacher = db.get(User, user_id)
        if not teacher or teacher.is_admin:
            return error_response("请选择有效的普通教师账号", code=400, http_status_code=400)
        found_ids = set(db.execute(select(BizSubject.subject_id).where(BizSubject.subject_id.in_(subject_ids))).scalars()) if subject_ids else set()
        if found_ids != set(subject_ids):
            return error_response("包含不存在的科目", code=400, http_status_code=400)
        db.query(BizSubjectTeacher).filter(BizSubjectTeacher.teacher_id == user_id).delete(synchronize_session=False)
        db.add_all(BizSubjectTeacher(subject_id=subject_id, teacher_id=user_id) for subject_id in subject_ids)
        db.commit()
    return success_response(subject_ids, "教师科目权限已更新", code=0)


async def list_subjects(request: Request):
    """获取当前教师创建的科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    keyword = (request.query_params.get("keyword") or "").strip()

    with get_db() as db:
        query = select(BizSubject).where(_subject_access_condition(user["user_id"]))
        if keyword:
            pattern = f"%{keyword}%"
            query = query.where(
                or_(
                    BizSubject.subject_no.like(pattern),
                    BizSubject.subject_name.like(pattern),
                )
            )
        query = query.order_by(BizSubject.created_at.desc(), BizSubject.subject_id.desc())
        subjects = db.execute(query).scalars().all()

    return success_response([_subject_to_dict(subject) for subject in subjects])


async def get_subject(request: Request):
    """获取当前教师创建的单个科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error

    with get_db() as db:
        subject = db.execute(
            select(BizSubject).where(
                BizSubject.subject_id == subject_id,
                _subject_access_condition(user["user_id"]),
            )
        ).scalar_one_or_none()

    if not subject:
        return error_response("科目不存在或无权访问", code=404, http_status_code=404)

    return success_response(_subject_to_dict(subject))


async def subject_detail(request: Request):
    if request.method == "GET":
        return await get_subject(request)
    if request.method == "PUT":
        return await update_subject(request)
    if request.method == "DELETE":
        return await delete_subject(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def create_subject(request: Request):
    """创建科目（仅管理员）。"""
    user, error = _current_teacher(request)
    if error:
        return error
    if not user.get("is_admin"):
        return error_response("仅管理员可创建科目", code=403, http_status_code=403)

    data = await request.json()
    payload, payload_error = _parse_subject_payload(data)
    if payload_error:
        return payload_error

    try:
        with get_db() as db:
            existing = db.execute(
                select(BizSubject).where(
                    _subject_access_condition(user["user_id"]),
                    BizSubject.subject_no == payload["subject_no"],
                )
            ).scalar_one_or_none()
            if existing:
                return error_response("当前教师已创建相同科目号")

            subject = BizSubject(
                subject_no=payload["subject_no"],
                subject_name=payload["subject_name"],
                creator_id=int(user["user_id"]),
                created_at=payload["created_at"],
                remark=payload["remark"],
            )
            db.add(subject)
            # 科目与创建者授权必须在同一事务中写入，避免出现“科目已创建但
            # 创建者没有权限看到”的半成功状态。
            db.flush()
            db.add(BizSubjectTeacher(subject_id=subject.subject_id, teacher_id=int(user["user_id"])))
            db.commit()
            db.refresh(subject)
            result = _subject_to_dict(subject)
    except SQLAlchemyError as e:
        mcp_logger.error(f"创建科目数据库错误: {str(e)}")
        return error_response(
            f"创建科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "科目创建成功", code=0)


async def update_subject(request: Request):
    """修改科目（仅管理员）。"""
    user, error = _current_teacher(request)
    if error:
        return error
    if not user.get("is_admin"):
        return error_response("仅管理员可修改科目", code=403, http_status_code=403)

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    data = await request.json()
    payload, payload_error = _parse_subject_payload(data)
    if payload_error:
        return payload_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权修改", code=404, http_status_code=404)

            existing = db.execute(
                select(BizSubject).where(
                    _subject_access_condition(user["user_id"]),
                    BizSubject.subject_no == payload["subject_no"],
                    BizSubject.subject_id != subject_id,
                )
            ).scalar_one_or_none()
            if existing:
                return error_response("当前教师已创建相同科目号")

            subject.subject_no = payload["subject_no"]
            subject.subject_name = payload["subject_name"]
            subject.created_at = payload["created_at"]
            subject.remark = payload["remark"]
            db.commit()
            db.refresh(subject)
            result = _subject_to_dict(subject)
    except SQLAlchemyError as e:
        mcp_logger.error(f"修改科目数据库错误: {str(e)}")
        return error_response(
            f"修改科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "科目修改成功", code=0)


async def delete_subject(request: Request):
    """删除科目（仅管理员）。"""
    user, error = _current_teacher(request)
    if error:
        return error
    if not user.get("is_admin"):
        return error_response("仅管理员可删除科目", code=403, http_status_code=403)

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权删除", code=404, http_status_code=404)

            local_package_count = db.execute(
                select(func.count(BizLocalExamPackage.local_package_id)).where(
                    BizLocalExamPackage.subject_id == subject_id,
                    _record_access_condition(BizLocalExamPackage, user["user_id"]),
                )
            ).scalar() or 0
            package_count = db.execute(
                select(func.count(BizExamPackage.package_id))
                .select_from(BizExamPackage)
                .join(BizExam, BizExamPackage.exam_id == BizExam.id)
                .where(
                    BizExam.subject_id == subject_id,
                    _record_access_condition(BizExam, user["user_id"]),
                )
            ).scalar() or 0
            grading_standard_count = db.execute(
                select(func.count(BizExamGradingStandard.standard_id)).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalar() or 0
            grading_template_count = db.execute(
                select(func.count(BizExamGradingTemplate.template_id)).where(
                    BizExamGradingTemplate.subject_id == subject_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar() or 0
            local_grading_record_count = db.execute(
                select(func.count(BizLocalGradingRecord.record_id)).where(
                    BizLocalGradingRecord.subject_id == subject_id,
                    _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                )
            ).scalar() or 0
            if (
                local_package_count > 0
                or package_count > 0
                or grading_standard_count > 0
                or grading_template_count > 0
                or local_grading_record_count > 0
            ):
                return error_response(
                    "当前科目已关联试卷包，不能删除。请先删除该科目下的试卷包。",
                    code=400,
                    http_status_code=400,
                )

            exam_count = db.execute(
                select(func.count(BizExam.id)).where(
                    BizExam.subject_id == subject_id,
                    _record_access_condition(BizExam, user["user_id"]),
                )
            ).scalar() or 0
            if exam_count > 0:
                return error_response(
                    "当前科目已关联考试，不能删除。请先删除该科目下的考试。",
                    code=400,
                    http_status_code=400,
                )

            db.delete(subject)
            db.commit()
    except IntegrityError as e:
        mcp_logger.error(f"删除科目存在关联数据: {str(e)}")
        return error_response(
            "当前科目仍有关联数据，不能删除。请先删除关联考试或试卷包。",
            code=400,
            http_status_code=400,
        )
    except SQLAlchemyError as e:
        mcp_logger.error(f"删除科目数据库错误: {str(e)}")
        return error_response(
            f"删除科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(None, "科目删除成功", code=0)
