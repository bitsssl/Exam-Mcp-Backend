"""教师评分工作台本地包结果数据服务（Phase C 自 get_local_package_results_data 下沉）。

collect_local_package_results_data：为试阅/正式结果页组装轻量载荷
（名册、评分记录、模板与空白卷结构）。查询与载荷口径与拆分前的
端点内联实现逐字一致（仅 user_id 参量化、错误出口改抛 ScoringActionError）。
"""
from sqlalchemy import select

from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExamGradingTask,
    BizExamGradingTemplate,
    BizLocalExamPackage,
    BizLocalGradingRecord,
)
from app.models.modules.users import User
from app.services.package_student_store import (
    get_student_answer_json,
    list_student_nos,
)
from app.services.candidate_assignment_store import list_candidate_assignments
from app.services.teacher_scoring.access import _get_owned_exam, _record_access_condition
from app.services.teacher_scoring.common import _extract_result_comment, _extract_result_score
from app.services.teacher_scoring.exam_materials import _bound_exam_blank_paper_json
from app.services.teacher_scoring.package_parsing import _resolve_student_answer_folder
from app.services.teacher_scoring.schema_patches import (
    _ensure_grading_record_schema,
    _ensure_local_package_schema,
)
from app.services.teacher_scoring.standards_service import _effective_local_package_student_count
from app.utils.logging import mcp_logger
from pathlib import Path
from app.services.teacher_scoring.errors import ScoringActionError


async def collect_local_package_results_data(
    user_id,
    subject_id,
    exam_id,
    local_package_id,
    mode,
    requested_student_no,
    requested_standard_id,
    include_answer_json: bool = False,
):
    """组装试阅/正式结果页载荷；考试或试卷包不存在时抛 ScoringActionError。"""
    _ensure_local_package_schema()
    _ensure_grading_record_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user_id, subject_id, exam_id)
        if not exam:
            raise ScoringActionError("考试不存在或无权访问", code=404, http_status_code=404)

        # 名册与样例作答改读中间表（见下方），SELECT 不再整列加载
        # parsed_students 大 JSON（大包可达 8MB，本接口被结果页每 3 秒轮询）
        package_row = db.execute(
            select(
                BizLocalExamPackage.local_package_id,
                BizLocalExamPackage.package_name,
                BizLocalExamPackage.student_count,
                BizLocalExamPackage.parsed_storage_path,
            ).where(
                BizLocalExamPackage.local_package_id == int(local_package_id),
                BizLocalExamPackage.subject_id == subject_id,
                BizLocalExamPackage.exam_id == exam_id,
                _record_access_condition(BizLocalExamPackage, user_id),
                BizLocalExamPackage.status == "active",
            )
        ).one_or_none()
        if not package_row:
            raise ScoringActionError("本地试卷包不存在或无权访问", code=404, http_status_code=404)

        effective_student_count = _effective_local_package_student_count(
            db, package_row.local_package_id, package_row.student_count
        )

        task_query = select(BizExamGradingTask).where(
                BizExamGradingTask.local_package_id == package_row.local_package_id,
                _record_access_condition(BizExamGradingTask, user_id, BizExamGradingTask.subject_id),
            )
        if requested_standard_id:
            task_query = task_query.where(BizExamGradingTask.standard_id == requested_standard_id)
        task = db.execute(task_query.order_by(BizExamGradingTask.created_at.desc(), BizExamGradingTask.task_id.desc())).scalars().first()
        template_id = task.template_id if task else None
        selected_standard_id = task.standard_id if task else requested_standard_id
        template_row = db.execute(
            select(BizExamGradingTemplate.template_name, BizExamGradingTemplate.template_items).where(
                BizExamGradingTemplate.template_id == template_id,
                _record_access_condition(BizExamGradingTemplate, user_id),
            )
        ).first() if template_id else None

        students = []
        sample_student = None
        assignment_records = list_candidate_assignments(
            db, local_package_id=package_row.local_package_id
        )
        assignment_student_json = {
            str(record.student_no or "").strip(): (
                (record.assignment_json or {}).get("student")
                if isinstance(record.assignment_json, dict)
                else None
            )
            for record in assignment_records
            if str(record.student_no or "").strip()
        }
        # 名册与样例作答优先读中间表 biz_package_student（每考生一行，名册
        # 只查学号列、样例按需取单行）；中间表无数据时回退 parsed_students
        # 旧列（兼容异常场景）。语义与旧循环口径一致：
        # requested 命中时名册只保留到该考生（原循环 break）、未命中时样例
        # 置空交给下方归属档案兜底、无 requested 时样例取首考生。
        roster_student_nos = list_student_nos(db, package_row.local_package_id)
        parsed_students = None
        if roster_student_nos:
            if requested_student_no and requested_student_no in roster_student_nos:
                match_index = roster_student_nos.index(requested_student_no)
                students = [
                    {"student_no": student_no}
                    for student_no in roster_student_nos[:match_index + 1]
                ]
                sample_student = {
                    "student_no": requested_student_no,
                    "answer_json": get_student_answer_json(
                        db, package_row.local_package_id, requested_student_no
                    ) or {},
                }
            else:
                if include_answer_json and not requested_student_no:
                    # 导出场景：一次性返回全部考生的解析树。轮询载荷只带首位
                    # 考生（见下方 sample_student），否则导出时非首位考生拿不到
                    # 本人解析、题目树回退共享结构导致 images/answer 串到首位
                    students = [
                        {
                            "student_no": student_no,
                            "answer_json": get_student_answer_json(
                                db, package_row.local_package_id, student_no
                            )
                            or {},
                        }
                        for student_no in roster_student_nos
                    ]
                else:
                    students = [{"student_no": student_no} for student_no in roster_student_nos]
                    if not requested_student_no:
                        # The first parsed answer provides question labels/text for the page.
                        sample_student = {
                            "student_no": roster_student_nos[0],
                            "answer_json": get_student_answer_json(
                                db, package_row.local_package_id, roster_student_nos[0]
                            ) or {},
                        }
        else:
            parsed_students = db.scalar(
                select(BizLocalExamPackage.parsed_students).where(
                    BizLocalExamPackage.local_package_id == int(local_package_id)
                )
            ) or []
            for item in parsed_students if isinstance(parsed_students, list) else []:
                if not isinstance(item, dict):
                    continue
                student_no = str(
                    item.get("id")
                    or item.get("studentId")
                    or item.get("student_no")
                    or item.get("studentNo")
                    or ""
                ).strip()
                if not student_no:
                    continue
                if include_answer_json and not requested_student_no:
                    # 导出场景：旧列兜底分支同样逐考生带解析树
                    students.append({"student_no": student_no, "answer_json": item})
                    continue
                students.append({"student_no": student_no})
                if requested_student_no and student_no == requested_student_no:
                    sample_student = {"student_no": student_no, "answer_json": item}
                    break
                if not requested_student_no and sample_student is None:
                    # The first parsed answer provides question labels/text for the page.
                    sample_student = {"student_no": student_no, "answer_json": item}

        # 33A 等 MCP 归属解析会识别出比 Word 内容解析更多的考生。结果页
        # 的试卷数量必须按完整归属集合展示，缺少可读答卷内容的考生仍保留
        # 一行，后续评分状态由评分记录决定。
        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted(assignment_student_json):
                if student_no and student_no not in known_student_nos:
                    entry = {"student_no": student_no}
                    if include_answer_json:
                        entry["answer_json"] = assignment_student_json.get(student_no) or {}
                    students.append(entry)
        elif not sample_student and requested_student_no in assignment_student_json:
            sample_student = {
                "student_no": requested_student_no,
                "answer_json": assignment_student_json.get(requested_student_no) or {},
            }
        elif requested_student_no:
            # 即使旧试卷包没有 parsed_students/归属报告，只要正式评分记录存在，
            # 详情页也必须能打开该考生并读取评分记录。
            mcp_logger.warning(
                f"[结果数据诊断] 考生 {requested_student_no} 未命中解析数据: "
                f"名册={len(students)} (数据源={'中间表' if parsed_students is None else '旧列'}), "
                f"归属记录={len(assignment_records)} 条, "
                f"归属档案命中={requested_student_no in assignment_student_json}"
            )
            sample_student = {"student_no": requested_student_no, "answer_json": {}}

        record_columns = [
            BizLocalGradingRecord.record_id,
            BizLocalGradingRecord.local_package_id,
            BizLocalGradingRecord.subject_id,
            BizLocalGradingRecord.exam_id,
            BizLocalGradingRecord.package_fingerprint,
            BizLocalGradingRecord.student_no,
            BizLocalGradingRecord.question_no,
            BizLocalGradingRecord.question_label,
            BizLocalGradingRecord.grading_mode,
            BizLocalGradingRecord.mcp_service_id,
            BizLocalGradingRecord.mcp_service_name,
            BizLocalGradingRecord.template_id,
            BizLocalGradingRecord.template_name,
            BizLocalGradingRecord.standard_label,
            BizLocalGradingRecord.standard_id,
            BizLocalGradingRecord.standard_version_no,
            BizLocalGradingRecord.question_version_no,
            BizLocalGradingRecord.score,
            BizLocalGradingRecord.max_score,
            BizLocalGradingRecord.grading_desc,
            BizLocalGradingRecord.question_text,
            BizLocalGradingRecord.answer_text,
            BizLocalGradingRecord.image_name,
            BizLocalGradingRecord.needs_manual,
            BizLocalGradingRecord.needs_review,
            BizLocalGradingRecord.review_summary,
            BizLocalGradingRecord.is_trial,
            BizLocalGradingRecord.round_note,
            BizLocalGradingRecord.round_starred,
            BizLocalGradingRecord.creator_id,
            BizLocalGradingRecord.graded_at,
            BizLocalGradingRecord.updated_at,
        ]
        # 旧评分记录可能只把分数和评语保存在 MCP 原始结果中。结果列表
        # 不需要读取大字段，考生详情请求则读取原始结果并按旧格式即时补齐。
        if requested_student_no:
            record_columns.append(BizLocalGradingRecord.mcp_raw_json)
        records_query = select(*record_columns).where(
            BizLocalGradingRecord.local_package_id == package_row.local_package_id,
            _record_access_condition(BizLocalGradingRecord, user_id),
            BizLocalGradingRecord.is_trial.is_(mode == "trial"),
            *([BizLocalGradingRecord.student_no == requested_student_no] if requested_student_no else []),
            # 切换阅卷标准后旧记录不清除：结果页展示全部记录，前端按
            # "每考生每题取最新一条"聚合，重新评阅会原地覆盖旧记录
        ).order_by(BizLocalGradingRecord.graded_at.desc(), BizLocalGradingRecord.record_id.desc())
        record_rows = db.execute(records_query).all()
        creator_ids = {row.creator_id for row in record_rows}
        creator_names = {}
        if creator_ids:
            user_rows = db.execute(
                select(User.id, User.fullname, User.username).where(User.id.in_(creator_ids))
            ).all()
            creator_names = {
                row[0]: (row[1] or row[2] or f"用户{row[0]}")
                for row in user_rows
            }

        records = []
        for row in record_rows:
            raw_result = getattr(row, "mcp_raw_json", None)
            score = (
                float(row.score)
                if row.score is not None
                else _extract_result_score(raw_result)
            )
            grading_desc = row.grading_desc or _extract_result_comment(raw_result)
            records.append({
                "record_id": row.record_id,
                "local_package_id": row.local_package_id,
                "package_id": f"local_{row.local_package_id}",
                "subject_id": row.subject_id,
                "exam_id": row.exam_id,
                "package_fingerprint": row.package_fingerprint,
                "student_no": row.student_no,
                "question_no": row.question_no,
                "question_label": row.question_label,
                "grading_mode": row.grading_mode,
                "mcp_service_id": row.mcp_service_id,
                "mcp_service_name": row.mcp_service_name,
                "template_id": row.template_id,
                "template_name": row.template_name,
                "standard_label": row.standard_label,
                "standard_id": row.standard_id,
                "standard_version_no": row.standard_version_no,
                "question_version_no": row.question_version_no,
                "score": score,
                "max_score": float(row.max_score) if row.max_score is not None else None,
                "grading_desc": grading_desc,
                "question_text": row.question_text,
                "answer_text": row.answer_text,
                "image_name": row.image_name,
                "needs_manual": int(row.needs_manual or 0),
                "needs_review": int(getattr(row, "needs_review", 0) or 0),
                "review_summary": str(getattr(row, "review_summary", "") or ""),
                "is_trial": bool(row.is_trial),
                "round_note": row.round_note,
                "round_starred": bool(row.round_starred),
                "creator_name": creator_names.get(row.creator_id, ""),
                "graded_at": row.graded_at.strftime("%Y-%m-%d %H:%M:%S") if row.graded_at else None,
                "updated_at": row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if row.updated_at else None,
            })

        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted({str(item.get("student_no") or "").strip() for item in records} - known_student_nos):
                if student_no:
                    students.append({"student_no": student_no})

        # 明细请求附带考生答题结果文件夹的绝对路径，供教师端打开查看
        answer_folder_path = ""
        if requested_student_no:
            try:
                folder = _resolve_student_answer_folder(package_row, requested_student_no)
                if folder and Path(folder).is_dir():
                    answer_folder_path = str(Path(folder).resolve())
            except Exception as folder_exc:
                mcp_logger.warning(f"定位考生答题文件夹失败: {folder_exc}")

    if requested_student_no:
        students = [sample_student] if sample_student else []
    elif sample_student:
        students[0] = sample_student
    return {
        "local_package_id": package_row.local_package_id,
        "package_id": f"local_{package_row.local_package_id}",
        "package_name": package_row.package_name,
        "student_count": effective_student_count,
        "template_id": template_id,
        "template_name": template_row[0] if template_row else "",
        "template_items": template_row[1] if template_row else [],
        "standard_id": selected_standard_id,
        # 明细请求只返回单个考生，不重复解析空白卷；首次结果页请求会携带结构，
        # 前端随后复用当前 package 的结构计算总分。
        # 详情请求也需要空白卷题干，用于补齐只有评分记录/文件归属而没有答卷文本的考生。
        "blank_paper_json": _bound_exam_blank_paper_json(exam),
        "answer_folder_path": answer_folder_path,
        "students": students,
        "records": records,
    }
