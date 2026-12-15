"""教师评分工作台权限与资源归属（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：当前教师读取、科目/管理员访问条件、行级授权条件、
路径参数 ID 解析、以及科目/考试/试卷包的归属校验查询。
"""
from sqlalchemy import and_, or_, select
from starlette.requests import Request

from app.models.exam.biz_models import (
    BizExam,
    BizExamPackage,
    BizLocalExamPackage,
    BizSubject,
    BizSubjectTeacher,
)
from app.models.modules.users import User
from app.utils.response import error_response


def _current_teacher(request: Request):
    user = getattr(request.state, "user", None)
    if not user:
        return None, error_response("未登录", code=401, http_status_code=401)
    return user, None


def _subject_access_condition(user_id):
    """管理员查看全部科目；教师只能访问明确分配给自己的科目。"""
    admin = select(User.id).where(User.id == int(user_id), User.is_admin.is_(True)).exists()
    assigned = select(BizSubjectTeacher.assignment_id).where(
        BizSubjectTeacher.subject_id == BizSubject.subject_id,
        BizSubjectTeacher.teacher_id == int(user_id),
    ).exists()
    return or_(admin, assigned)


def _is_admin_condition(user_id):
    return select(User.id).where(User.id == int(user_id), User.is_admin.is_(True)).exists()


def _record_access_condition(model, user_id, subject_id_column=None):
    """业务行按所属科目分配授权，并在科目内按创建者隔离：
    教师只能看到自己在已分配科目下创建的数据；没有科目字段的
    任务回退到创建者授权。"""
    conditions = [_is_admin_condition(user_id)]
    subject_column = subject_id_column or getattr(model, "subject_id", None)
    creator_column = getattr(model, "creator_id", None)
    if subject_column is not None:
        assigned_subjects = select(BizSubjectTeacher.subject_id).where(
            BizSubjectTeacher.teacher_id == int(user_id)
        )
        if creator_column is not None:
            conditions.append(
                and_(
                    subject_column.in_(assigned_subjects),
                    creator_column == int(user_id),
                )
            )
        else:
            conditions.append(subject_column.in_(assigned_subjects))
    elif creator_column is not None:
        conditions.append(creator_column == int(user_id))
    return or_(*conditions)


def _get_subject_id(request: Request):
    try:
        return int(request.path_params["subject_id"]), None
    except (KeyError, TypeError, ValueError):
        return None, error_response("科目ID不正确", code=400, http_status_code=400)


def _get_exam_id(request: Request):
    try:
        return int(request.path_params["exam_id"]), None
    except (KeyError, TypeError, ValueError):
        return None, error_response("考试ID不正确", code=400, http_status_code=400)


def _get_package_id(request: Request):
    try:
        return int(request.path_params["package_id"]), None
    except (KeyError, TypeError, ValueError):
        return None, error_response("试卷包ID不正确", code=400, http_status_code=400)


def _get_answer_id(request: Request):
    try:
        return int(request.path_params["answer_id"]), None
    except (KeyError, TypeError, ValueError):
        return None, error_response("答卷ID不正确", code=400, http_status_code=400)


async def _get_owned_exam(db, user_id, subject_id, exam_id):
    subject = db.execute(
        select(BizSubject).where(
            BizSubject.subject_id == subject_id,
            _subject_access_condition(user_id),
        )
    ).scalar_one_or_none()
    if not subject:
        return None

    return db.execute(
        select(BizExam).where(
            BizExam.id == exam_id,
            BizExam.subject_id == subject_id,
            or_(_is_admin_condition(user_id), BizExam.creator_id == int(user_id)),
        )
    ).scalar_one_or_none()


def _get_owned_exam_sync(db, user_id, subject_id, exam_id):
    """_get_owned_exam 的同步版本：解析子进程内没有事件循环，直接同步查询。"""
    subject = db.execute(
        select(BizSubject).where(
            BizSubject.subject_id == subject_id,
            _subject_access_condition(user_id),
        )
    ).scalar_one_or_none()
    if not subject:
        return None

    return db.execute(
        select(BizExam).where(
            BizExam.id == exam_id,
            BizExam.subject_id == subject_id,
            or_(_is_admin_condition(user_id), BizExam.creator_id == int(user_id)),
        )
    ).scalar_one_or_none()


async def _get_owned_package(db, user_id, subject_id, exam_id, package_id):
    exam = await _get_owned_exam(db, user_id, subject_id, exam_id)
    if not exam:
        return None

    return db.execute(
        select(BizExamPackage).where(
            BizExamPackage.package_id == package_id,
            BizExamPackage.exam_id == exam_id,
        )
    ).scalar_one_or_none()


async def _get_owned_local_package(db, user_id, subject_id, exam_id, local_package_id):
    exam = await _get_owned_exam(db, user_id, subject_id, exam_id)
    if not exam:
        return None

    return db.execute(
        select(BizLocalExamPackage).where(
            BizLocalExamPackage.local_package_id == int(local_package_id),
            BizLocalExamPackage.subject_id == subject_id,
            BizLocalExamPackage.exam_id == exam_id,
            BizLocalExamPackage.status == "active",
        )
    ).scalar_one_or_none()


async def _resolve_owned_local_package_for_grading(
    db,
    user_id,
    subject_id,
    exam_id,
    local_package_id=None,
    *,
    package_fingerprint="",
    quick_fingerprint="",
    student_no_hash="",
):
    package = await _get_owned_local_package(db, user_id, subject_id, exam_id, local_package_id) if local_package_id else None
    if package:
        return package, ""

    base_filters = [
        BizLocalExamPackage.subject_id == subject_id,
        BizLocalExamPackage.exam_id == exam_id,
        _record_access_condition(BizLocalExamPackage, user_id),
        BizLocalExamPackage.status == "active",
    ]
    lookup_options = [
        ("package_fingerprint", str(package_fingerprint or "").strip()),
        ("quick_fingerprint", str(quick_fingerprint or "").strip()),
        ("student_no_hash", str(student_no_hash or "").strip()),
    ]
    for field_name, field_value in lookup_options:
        if not field_value:
            continue
        column = getattr(BizLocalExamPackage, field_name)
        package = db.execute(
            select(BizLocalExamPackage)
            .where(*base_filters, column == field_value)
            .order_by(BizLocalExamPackage.updated_at.desc(), BizLocalExamPackage.local_package_id.desc())
        ).scalars().first()
        if package:
            return package, f"已通过 {field_name} 匹配本地试卷包"

    reason_parts = []
    if local_package_id:
        reason_parts.append(f"local_package_id={local_package_id}")
    for field_name, field_value in lookup_options:
        if field_value:
            reason_parts.append(f"{field_name}={field_value[:16]}...")
    detail = "，".join(reason_parts) or "未提供本地试卷包ID或指纹"
    return None, f"未找到可保存的本地试卷包（{detail}）"
