"""教师评分工作台阅卷任务端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizCandidateAssignment,
    BizExam,
    BizExamGradingStandard,
    BizExamGradingTask,
    BizExamGradingTemplate,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizSubject,
)
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_owned_exam,
    _get_owned_local_package,
    _record_access_condition,
)
from app.services.teacher_scoring.common import (
    _display_parsed_package_name,
    _ensure_list_payload,
    _to_int_or_none,
)
from app.services.teacher_scoring.schema_patches import (
    _ensure_grading_task_list_indexes,
    _ensure_grading_task_schema,
    _ensure_local_package_schema,
)
from app.services.teacher_scoring.standards_service import _standard_items_for_standard
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from app.utils.sql_functions import mysql_group_concat
from sqlalchemy import (
    func,
    select,
    text,
)
from sqlalchemy.exc import SQLAlchemyError
from starlette.requests import Request


async def grading_tasks(request: Request):
    """读取或创建阅卷任务；评分结果仍写入既有本地阅卷记录。"""
    user, error = _current_teacher(request)
    if error:
        return error

    _ensure_local_package_schema()
    _ensure_grading_task_schema()

    if request.method == "GET":
        with get_db() as db:
            rows = db.execute(
                # 列表只需要轻量摘要字段。不能直接 select
                # BizLocalExamPackage：其中包含 parsed_students、file_manifest
                # 等大 JSON，配合排序会触发 MySQL 1038 Out of sort memory。
                select(
                    BizExamGradingTask,
                    BizLocalExamPackage.local_package_id,
                    BizLocalExamPackage.package_name,
                    BizLocalExamPackage.student_count,
                    BizLocalExamPackage.package_fingerprint,
                    BizExam.id,
                    BizExam.exam_name,
                    BizSubject.subject_id,
                    BizSubject.subject_no,
                    BizSubject.subject_name,
                    BizExamGradingTemplate.template_id,
                    BizExamGradingTemplate.template_name,
                    BizExamGradingTemplate.template_items,
                    BizExamGradingStandard.version_no,
                )
                .join(BizLocalExamPackage, BizLocalExamPackage.local_package_id == BizExamGradingTask.local_package_id)
                .join(BizExam, BizExam.id == BizExamGradingTask.exam_id)
                .join(BizSubject, BizSubject.subject_id == BizExamGradingTask.subject_id)
                .join(BizExamGradingTemplate, BizExamGradingTemplate.template_id == BizExamGradingTask.template_id)
                .outerjoin(BizExamGradingStandard, BizExamGradingStandard.standard_id == BizExamGradingTask.standard_id)
                .where(_record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id))
                .order_by(BizExamGradingTask.created_at.desc(), BizExamGradingTask.task_id.desc())
            ).all()
            _ensure_grading_task_list_indexes()
            # 批量聚合预取：原先每个任务在循环内各发 2~3 条查询（评分记录
            # GROUP BY 计数、DISTINCT 全量拉取、考生归属计数），任务多时单
            # 请求纯 SQL 就要秒级。这里合并为 3 条按包聚合的查询一次取回，
            # 循环内的覆盖匹配逻辑保持不变。
            package_ids = sorted({row[1] for row in rows if row[1] is not None})
            result_counts_by_package: dict = {}
            formal_record_rows_by_package: dict = {}
            assignment_counts_by_package: dict = {}
            if package_ids:
                counts_rows = db.execute(
                    select(
                        BizLocalGradingRecord.local_package_id,
                        BizLocalGradingRecord.is_trial,
                        func.count(BizLocalGradingRecord.record_id),
                    ).where(
                        BizLocalGradingRecord.local_package_id.in_(package_ids),
                    ).group_by(
                        BizLocalGradingRecord.local_package_id,
                        BizLocalGradingRecord.is_trial,
                    )
                ).all()
                for record_package_id, record_is_trial, record_count in counts_rows:
                    result_counts_by_package.setdefault(record_package_id, {})[record_is_trial] = int(record_count)
                # 正式评分记录 (学号, 题号)：聚合为每包一条 GROUP_CONCAT 串，
                # 把约 3 万行的行级传输压缩为每包一个字符串；\x1e 分隔条目、
                # \x1f 分隔学号与题号（两个控制字符不会出现在学号/题号中）。
                # student_no/question_no 均为非空列，CONCAT_WS 不会丢对。
                # 32MB 上限约为 200 万对记录，远超当前规模（约 3 万对）。
                db.execute(text("SET SESSION group_concat_max_len = 33554432"))
                pair_rows = db.execute(
                    select(
                        BizLocalGradingRecord.local_package_id,
                        mysql_group_concat(
                            func.concat_ws("\x1f", BizLocalGradingRecord.student_no, BizLocalGradingRecord.question_no),
                            separator="\x1e",
                        ),
                    ).where(
                        BizLocalGradingRecord.local_package_id.in_(package_ids),
                        _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                        BizLocalGradingRecord.is_trial.is_(False),
                    ).group_by(BizLocalGradingRecord.local_package_id)
                ).all()
                for record_package_id, pairs_blob in pair_rows:
                    pairs = []
                    if pairs_blob:
                        for chunk in str(pairs_blob).split("\x1e"):
                            if chunk:
                                pairs.append(tuple(chunk.split("\x1f", 1)))
                    formal_record_rows_by_package[record_package_id] = pairs
                assignment_rows = db.execute(
                    select(
                        BizCandidateAssignment.local_package_id,
                        func.count(BizCandidateAssignment.assignment_id),
                    ).where(
                        BizCandidateAssignment.local_package_id.in_(package_ids),
                        BizCandidateAssignment.status.in_(("success", "partial")),
                    ).group_by(BizCandidateAssignment.local_package_id)
                ).all()
                for assignment_package_id, assignment_count_value in assignment_rows:
                    assignment_counts_by_package[assignment_package_id] = int(assignment_count_value)
            result = []
            for (
                task,
                package_id,
                package_name,
                student_count,
                package_fingerprint,
                exam_id,
                exam_name,
                subject_id,
                subject_no,
                subject_name,
                template_id,
                template_name,
                template_items_value,
                standard_version_no,
            ) in rows:
                template_items = _ensure_list_payload(template_items_value)
                # 考生归属计数与有效考生数：取批量聚合结果（语义与
                # _effective_local_package_student_count 一致，该函数仍供其他接口使用）
                assignment_count = assignment_counts_by_package.get(package_id, 0)
                try:
                    stored_student_count = max(0, int(student_count or 0))
                except (TypeError, ValueError):
                    stored_student_count = 0
                effective_student_count = assignment_count if assignment_count > 0 else stored_student_count
                question_nos = sorted({
                    str(item.get("question_no") or "").strip()
                    for item in template_items
                    if isinstance(item, dict) and str(item.get("question_no") or "").strip()
                })
                completed_student_nos = []
                graded_question_count = 0
                result_counts = result_counts_by_package.get(package_id, {})
                if question_nos:
                    # 进度只看考生是否评完，不按阅卷标准过滤：切换标准后，
                    # 重评的题覆盖原记录、未重评的保留原进度。"必须完成"的
                    # 题号只统计已经产生过评分记录的
                    # 题目——背景资料等永远无记录的子题不阻塞考生完成判定。
                    # 有评分记录但分数为空的题（评分失败待人工录入）计入进度。
                    # 题号口径兼容：同一道题在评分记录里可能存成标准项的
                    # 题号本身、大题号 N（整题记录）或历史小题号 N.1
                    # （标准项 1 ← 记录 1.1），按覆盖规则归一后再判断——
                    # 只要每位考生对所有"有评分记录"的题都有记录即算完成。
                    formal_record_rows = formal_record_rows_by_package.get(package_id, [])

                    def _record_covers_standard_question(record_no: str, standard_no: str) -> bool:
                        record_no = (record_no or "").strip()
                        standard_no = (standard_no or "").strip()
                        if not record_no or not standard_no:
                            return False
                        if record_no == standard_no:
                            return True
                        # 大题级整题记录覆盖其下小题（标准项 4.1/4.2 ← 记录 4）
                        if standard_no.startswith(f"{record_no}."):
                            return True
                        # 历史口径：无小题大题的记录按 N.1 保存（标准项 1 ← 记录 1.1）
                        return record_no.startswith(f"{standard_no}.")

                    students_with_records = {row[0] for row in formal_record_rows}
                    covered_students_by_question = {
                        standard_no: {
                            student_no for student_no, record_no in formal_record_rows
                            if _record_covers_standard_question(record_no, standard_no)
                        }
                        for standard_no in question_nos
                    }
                    required_question_nos = [
                        standard_no for standard_no in question_nos
                        if covered_students_by_question[standard_no]
                    ]
                    graded_question_count = sum(
                        len(covered_students_by_question[standard_no])
                        for standard_no in required_question_nos
                    )
                    completed_student_nos = [
                        student_no for student_no in sorted(students_with_records)
                        if required_question_nos and all(
                            student_no in covered_students_by_question[standard_no]
                            for standard_no in required_question_nos
                        )
                    ]
                result.append({
                    "task_id": task.task_id,
                    "subject_id": subject_id,
                    "subject_no": subject_no,
                    "subject_name": subject_name,
                    "exam_id": exam_id,
                    "exam_name": exam_name,
                    "local_package_id": package_id,
                    "package_name": _display_parsed_package_name(package_name, getattr(task, "created_at", None)),
                    "student_count": effective_student_count,
                    "package_fingerprint": package_fingerprint,
                    "standard_id": task.standard_id,
                    "standard_version_no": standard_version_no,
                    "template_id": task.template_id or template_id,
                    "template_name": template_name,
                    "template_items": template_items,
                    "completed_count": min(effective_student_count, len(completed_student_nos)),
                    "completed_student_nos": completed_student_nos,
                    "graded_question_count": graded_question_count,
                    "trial_result_count": int(result_counts.get(True, 0)),
                    "formal_result_count": int(result_counts.get(False, 0)),
                    "total_question_count": effective_student_count * len(question_nos),
                    "created_at": task.created_at.strftime("%Y-%m-%d %H:%M:%S") if task.created_at else None,
                })
        return success_response(result)

    if request.method == "DELETE":
        try:
            task_id = int(request.path_params.get("task_id"))
        except (TypeError, ValueError):
            return error_response("阅卷任务ID不正确", code=400, http_status_code=400)
        try:
            with get_db() as db:
                task = db.execute(
                    select(BizExamGradingTask).where(
                        BizExamGradingTask.task_id == task_id,
                        _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
                    )
                ).scalar_one_or_none()
                if not task:
                    return error_response("阅卷任务不存在或无权删除", code=404, http_status_code=404)
                # 试阅和正式评阅结果都按本地试卷包归属，删除任务时一并清理。
                db.execute(
                    BizLocalGradingRecord.__table__.delete().where(
                        BizLocalGradingRecord.local_package_id == task.local_package_id,
                        BizLocalGradingRecord.subject_id == task.subject_id,
                        BizLocalGradingRecord.exam_id == task.exam_id,
                        BizLocalGradingRecord.standard_id == task.standard_id,
                    )
                )
                db.delete(task)
                db.commit()
        except SQLAlchemyError as exc:
            mcp_logger.error(f"删除阅卷任务失败: {str(exc)}")
            return error_response(f"删除阅卷任务失败: {str(exc)}", code=500, http_status_code=500)
        return success_response(None, message="阅卷任务及其试阅、正式评阅结果已删除", code=0)

    if request.method == "PUT":
        # 切换任务绑定的阅卷标准：后续评分按新标准执行。已产生的评阅记录
        # 保留在原标准下（不静默清除），任务进度改为按新标准统计。
        try:
            task_id = int(request.path_params.get("task_id"))
        except (TypeError, ValueError):
            return error_response("阅卷任务ID不正确", code=400, http_status_code=400)
        try:
            data = await request.json()
            new_standard_id = int(data.get("standard_id"))
        except (TypeError, ValueError, AttributeError):
            return error_response("请选择要切换的阅卷标准", code=400, http_status_code=400)

        with get_db() as db:
            task = db.execute(select(BizExamGradingTask).where(
                BizExamGradingTask.task_id == task_id,
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            )).scalar_one_or_none()
            if not task:
                return error_response("阅卷任务不存在或无权访问", code=404, http_status_code=404)
            if int(task.standard_id or 0) == new_standard_id:
                return success_response({"task_id": task.task_id, "standard_id": task.standard_id}, message="阅卷任务已使用该标准", code=0)
            standard = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.standard_id == new_standard_id,
                BizExamGradingStandard.subject_id == task.subject_id,
                BizExamGradingStandard.exam_id == task.exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )).scalar_one_or_none()
            if not standard:
                return error_response("阅卷标准不存在或无权访问", code=404, http_status_code=404)
            # 同一试卷包 + 同一标准只允许一个任务（见任务表唯一索引）：
            # 若已存在使用目标标准的任务，切换会造成重复，直接拒绝。
            duplicate_task = db.execute(select(BizExamGradingTask.task_id).where(
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
                BizExamGradingTask.local_package_id == task.local_package_id,
                BizExamGradingTask.standard_id == new_standard_id,
                BizExamGradingTask.task_id != task.task_id,
            )).scalar_one_or_none()
            if duplicate_task:
                return error_response("该试卷包已存在使用此阅卷标准的任务，不能重复切换", code=409, http_status_code=409)
            # 换绑任务内部兼容的系统模板（__system_standard_*，与创建任务同一套
            # 生成/复用逻辑），模板明细携带每题绑定的标准条目。
            system_template_name = f"__system_standard_{standard.standard_id}"
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.subject_id == task.subject_id,
                BizExamGradingTemplate.exam_id == task.exam_id,
                BizExamGradingTemplate.template_name == system_template_name,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            standard_items = _standard_items_for_standard(standard)
            template_items = []
            for item in standard_items:
                if not isinstance(item, dict):
                    continue
                question_no = str(item.get("question_no") or "").strip()
                if not question_no:
                    continue
                template_items.append({
                    "question_no": question_no,
                    "standard_id": standard.standard_id,
                    "standard_version_no": standard.version_no,
                    "question_version_no": item.get("question_version_no") or 1,
                    "standard_item": item,
                })
            if not template_items:
                return error_response("当前阅卷标准没有可评阅的题目", code=400, http_status_code=400)
            if template is None:
                template = BizExamGradingTemplate(
                    subject_id=task.subject_id,
                    exam_id=task.exam_id,
                    creator_id=int(user["user_id"]),
                    template_name=system_template_name,
                    description="系统根据当前阅卷标准自动生成",
                    template_items=template_items,
                )
                db.add(template)
                db.flush()
            else:
                template.template_items = template_items
            previous_standard_id = int(task.standard_id or 0)
            task.standard_id = standard.standard_id
            task.template_id = template.template_id
            # 响应值必须在 commit 前捕获：commit 会过期 ORM 实例，
            # 会话关闭后再读属性会抛 DetachedInstanceError。
            new_standard_id = int(standard.standard_id)
            new_standard_version_no = int(standard.version_no or 0)
            new_template_id = int(template.template_id)
            db.commit()
        return success_response({
            "task_id": task_id,
            "previous_standard_id": previous_standard_id,
            "standard_id": new_standard_id,
            "standard_version_no": new_standard_version_no,
            "template_id": new_template_id,
        }, message="阅卷任务已切换阅卷标准", code=0)

    if request.method != "POST":
        return error_response("请求方法不支持", code=405, http_status_code=405)

    try:
        data = await request.json()
        subject_id = int(data.get("subject_id"))
        exam_id = int(data.get("exam_id"))
        local_package_id = int(data.get("local_package_id"))
        standard_id = int(data.get("standard_id"))
    except (TypeError, ValueError, AttributeError):
        return error_response("科目、考试、试卷和阅卷标准均为必选项", code=400, http_status_code=400)
    template_id = _to_int_or_none(data.get("template_id"))

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权访问", code=404, http_status_code=404)
        existing_task = db.execute(select(BizExamGradingTask.task_id).where(
            _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            BizExamGradingTask.local_package_id == local_package_id,
            BizExamGradingTask.standard_id == standard_id,
        )).scalar_one_or_none()
        if existing_task:
            return error_response("该试卷包已使用此阅卷标准创建任务，请在阅卷管理列表中查看", code=409, http_status_code=409)
        if template_id:
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.template_id == template_id,
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            if not template:
                return error_response("阅卷模板不存在或无权访问", code=404, http_status_code=404)
        else:
            # 模板已从教师操作中移除，但旧任务表仍以 template_id 作为内部
            # 兼容字段。根据当前阅卷标准自动生成/复用系统模板，不向教师暴露。
            system_template_name = f"__system_standard_{standard.standard_id}"
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                BizExamGradingTemplate.template_name == system_template_name,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            standard_items = _standard_items_for_standard(standard)
            template_items = []
            for item in standard_items:
                if not isinstance(item, dict):
                    continue
                question_no = str(item.get("question_no") or "").strip()
                if not question_no:
                    continue
                template_items.append({
                    "question_no": question_no,
                    "standard_id": standard.standard_id,
                    "standard_version_no": standard.version_no,
                    "question_version_no": item.get("question_version_no") or 1,
                    "standard_item": item,
                })
            if not template_items:
                return error_response("当前阅卷标准没有可评阅的题目", code=400, http_status_code=400)
            if template is None:
                template = BizExamGradingTemplate(
                    subject_id=subject_id,
                    exam_id=exam_id,
                    creator_id=int(user["user_id"]),
                    template_name=system_template_name,
                    description="系统根据当前阅卷标准自动生成",
                    template_items=template_items,
                )
                db.add(template)
                db.flush()
            else:
                template.template_items = template_items
            template_id = template.template_id

        task = BizExamGradingTask(
            subject_id=subject_id,
            exam_id=exam_id,
            local_package_id=local_package_id,
            standard_id=standard_id,
            template_id=template_id,
            creator_id=int(user["user_id"]),
        )
        db.add(task)
        db.commit()
        db.refresh(task)
        result = {
            "task_id": task.task_id,
            "subject_id": subject_id,
            "exam_id": exam_id,
            "local_package_id": local_package_id,
            "standard_id": standard_id,
            "standard_version_no": standard.version_no,
            "template_id": template_id,
            "package_name": package.package_name,
            "template_name": template.template_name,
            "created_at": task.created_at.strftime("%Y-%m-%d %H:%M:%S") if task.created_at else None,
        }

    return success_response(result, message="阅卷任务已创建", code=0)
