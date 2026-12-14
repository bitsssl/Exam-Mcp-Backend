"""教师评分工作台考试管理端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizAnswerFile,
    BizAnswerSheet,
    BizExam,
    BizExamGradingStandard,
    BizExamGradingTemplate,
    BizExamPackage,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizSubject,
)
from app.services.assignment_strategies import normalize_strategy
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_owned_exam,
    _get_subject_id,
    _record_access_condition,
    _subject_access_condition,
)
from app.services.teacher_scoring.common import _parse_exam_time
from app.services.teacher_scoring.exam_materials import (
    _bound_exam_blank_paper_json,
    _remove_exam_material_folder,
    _save_exam_material_files,
)
from app.services.teacher_scoring.serializers import _exam_to_dict
from app.services.teacher_scoring.storage import (
    _remove_exam_file,
    _save_exam_file,
)
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from sqlalchemy import (
    func,
    select,
)
from sqlalchemy.exc import (
    IntegrityError,
    SQLAlchemyError,
)
from starlette.requests import Request


async def list_exams(request: Request):
    """获取当前教师在指定科目下创建的考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    keyword = (request.query_params.get("keyword") or "").strip()

    with get_db() as db:
        subject = db.execute(
            select(BizSubject).where(
                BizSubject.subject_id == subject_id,
                _subject_access_condition(user["user_id"]),
            )
        ).scalar_one_or_none()
        if not subject:
            return error_response("科目不存在或无权访问", code=404, http_status_code=404)

        query = select(BizExam).where(
            BizExam.subject_id == subject_id,
            _record_access_condition(BizExam, user["user_id"]),
        )
        if keyword:
            query = query.where(BizExam.exam_name.like(f"%{keyword}%"))
        query = query.order_by(BizExam.exam_time.desc(), BizExam.id.desc())
        exams = db.execute(query).scalars().all()

    return success_response([_exam_to_dict(exam) for exam in exams])


async def list_all_exams(request: Request):
    """获取当前教师创建的全部考试，并附带所属科目信息。"""
    user, error = _current_teacher(request)
    if error:
        return error

    keyword = (request.query_params.get("keyword") or "").strip()
    with get_db() as db:
        query = (
            select(BizExam, BizSubject.subject_no, BizSubject.subject_name)
            .join(BizSubject, BizSubject.subject_id == BizExam.subject_id)
            .where(
                _record_access_condition(BizExam, user["user_id"]),
                _subject_access_condition(user["user_id"]),
            )
        )
        if keyword:
            query = query.where(BizExam.exam_name.like(f"%{keyword}%"))
        query = query.order_by(BizExam.exam_time.desc(), BizExam.id.desc())
        rows = db.execute(query).all()

    exams = []
    for exam, subject_no, subject_name in rows:
        item = _exam_to_dict(exam)
        item["subject_no"] = subject_no
        item["subject_name"] = subject_name
        exams.append(item)
    return success_response(exams)


async def create_exam(request: Request):
    """在指定科目下创建考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    form = await request.form()
    exam_name = (form.get("exam_name") or "").strip()
    exam_time, time_error = _parse_exam_time(form.get("exam_time") or "")
    blank_paper = form.get("blank_paper")
    answer_key = form.get("answer_key")
    assignment_strategy = normalize_strategy(form.get("assignment_strategy"))

    if not exam_name:
        return error_response("考试名称不能为空")
    if time_error:
        return time_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权访问", code=404, http_status_code=404)

            blank_paper_path = await _save_exam_file(
                blank_paper,
                user["user_id"],
                subject_id,
                "blank_paper",
            )
            answer_key_path = await _save_exam_file(
                answer_key,
                user["user_id"],
                subject_id,
                "answer_key",
            )
            material_path = await _save_exam_material_files(form, user["user_id"], subject_id)

            exam = BizExam(
                subject_id=subject_id,
                exam_name=exam_name,
                exam_time=exam_time,
                answer_key_path=answer_key_path,
                blank_paper_path=blank_paper_path,
                material_path=material_path,
                assignment_strategy=assignment_strategy,
                creator_id=int(user["user_id"]),
            )
            db.add(exam)
            db.commit()
            db.refresh(exam)
            result = _exam_to_dict(exam)
    except SQLAlchemyError as e:
        mcp_logger.error(f"创建考试数据库错误: {str(e)}")
        return error_response(
            f"创建考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "考试创建成功", code=0)


async def get_exam(request: Request):
    """获取当前教师创建的单个考试。"""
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

    result = _exam_to_dict(exam)
    # 阅卷标准只依赖考试绑定的空白试卷，答卷包是否解析完成不应影响标准配置。
    result["blank_paper_json"] = _bound_exam_blank_paper_json(exam)
    return success_response(result)


async def update_exam(request: Request):
    """修改当前教师创建的考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    form = await request.form()
    exam_name = (form.get("exam_name") or "").strip()
    exam_time, time_error = _parse_exam_time(form.get("exam_time") or "")
    blank_paper = form.get("blank_paper")
    answer_key = form.get("answer_key")
    assignment_strategy_value = form.get("assignment_strategy")
    remove_blank_paper = str(form.get("remove_blank_paper") or "").strip().lower() in {"1", "true", "yes"}
    remove_material_folder = str(form.get("remove_material_folder") or "").strip().lower() in {"1", "true", "yes"}

    if not exam_name:
        return error_response("考试名称不能为空")
    if time_error:
        return time_error

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权修改", code=404, http_status_code=404)
            old_blank_paper_path = exam.blank_paper_path
            if assignment_strategy_value is not None:
                assignment_strategy = normalize_strategy(assignment_strategy_value)
            else:
                assignment_strategy = normalize_strategy(
                    getattr(exam, "assignment_strategy", None),
                    paper_code=None,
                )

            blank_paper_path = await _save_exam_file(
                blank_paper,
                user["user_id"],
                subject_id,
                "blank_paper",
            )
            answer_key_path = await _save_exam_file(
                answer_key,
                user["user_id"],
                subject_id,
                "answer_key",
            )

            exam.exam_name = exam_name
            exam.exam_time = exam_time
            if blank_paper_path:
                exam.blank_paper_path = blank_paper_path
                # 保存名带 uuid，替换必然产生新路径；旧结构缓存随之失效
                exam.blank_paper_json = None
                if old_blank_paper_path and old_blank_paper_path != blank_paper_path:
                    _remove_exam_file(old_blank_paper_path)
            elif remove_blank_paper:
                exam.blank_paper_path = None
                exam.blank_paper_json = None
                _remove_exam_file(old_blank_paper_path)
            if answer_key_path:
                exam.answer_key_path = answer_key_path
            # 素材文件夹：表单携带 material_files 时整体替换（旧目录删除）；
            # 带 remove_material_folder 标志时移除已保存素材；都未携带时保持不变
            material_path = await _save_exam_material_files(form, user["user_id"], subject_id)
            if material_path:
                old_material_path = getattr(exam, "material_path", None)
                exam.material_path = material_path
                if old_material_path and old_material_path != material_path:
                    _remove_exam_material_folder(old_material_path)
            elif remove_material_folder:
                old_material_path = getattr(exam, "material_path", None)
                exam.material_path = None
                _remove_exam_material_folder(old_material_path)
            exam.assignment_strategy = assignment_strategy

            db.commit()
            db.refresh(exam)
            result = _exam_to_dict(exam)
    except SQLAlchemyError as e:
        mcp_logger.error(f"修改考试数据库错误: {str(e)}")
        return error_response(
            f"修改考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "考试修改成功", code=0)


async def delete_exam(request: Request):
    """删除当前教师创建的考试。"""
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
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权删除", code=404, http_status_code=404)

            answer_count = db.execute(
                select(func.count(BizAnswerSheet.answer_id)).where(
                    BizAnswerSheet.exam_id == exam_id,
                )
            ).scalar() or 0
            answer_file_count = db.execute(
                select(func.count(BizAnswerFile.id)).where(
                    BizAnswerFile.exam_id == exam_id,
                )
            ).scalar() or 0
            if answer_count > 0 or answer_file_count > 0:
                return error_response(
                    "当前考试已关联答卷，不能删除。请先删除该考试下的试卷包或答卷。",
                    code=400,
                    http_status_code=400,
                )

            package_count = db.execute(
                select(func.count(BizExamPackage.package_id)).where(
                    BizExamPackage.exam_id == exam_id,
                )
            ).scalar() or 0
            local_package_count = db.execute(
                select(func.count(BizLocalExamPackage.local_package_id)).where(
                    BizLocalExamPackage.subject_id == subject_id,
                    BizLocalExamPackage.exam_id == exam_id,
                    _record_access_condition(BizLocalExamPackage, user["user_id"]),
                )
            ).scalar() or 0
            if package_count > 0 or local_package_count > 0:
                return error_response(
                    "当前考试已关联试卷包，不能删除。请先删除该考试下的试卷包。",
                    code=400,
                    http_status_code=400,
                )

            grading_standard_count = db.execute(
                select(func.count(BizExamGradingStandard.standard_id)).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalar() or 0
            local_grading_record_count = db.execute(
                select(func.count(BizLocalGradingRecord.record_id)).where(
                    BizLocalGradingRecord.subject_id == subject_id,
                    BizLocalGradingRecord.exam_id == exam_id,
                    _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                )
            ).scalar() or 0
            grading_template_count = db.execute(
                select(func.count(BizExamGradingTemplate.template_id)).where(
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar() or 0
            if grading_standard_count > 0 or local_grading_record_count > 0 or grading_template_count > 0:
                return error_response(
                    "当前考试已关联评分数据，不能删除。请先删除该考试下的试卷包或评分记录。",
                    code=400,
                    http_status_code=400,
                )

            db.delete(exam)
            db.commit()
    except IntegrityError as e:
        mcp_logger.error(f"删除考试存在关联数据: {str(e)}")
        return error_response(
            "当前考试仍有关联数据，不能删除。请先删除关联答卷、试卷包或评分数据。",
            code=400,
            http_status_code=400,
        )
    except SQLAlchemyError as e:
        mcp_logger.error(f"删除考试数据库错误: {str(e)}")
        return error_response(
            f"删除考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(None, "考试删除成功", code=0)


async def exam_detail(request: Request):
    if request.method == "GET":
        return await get_exam(request)
    if request.method == "PUT":
        return await update_exam(request)
    if request.method == "DELETE":
        return await delete_exam(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def subject_exams(request: Request):
    if request.method == "GET":
        return await list_exams(request)
    if request.method == "POST":
        return await create_exam(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)
