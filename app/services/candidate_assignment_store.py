"""考生题目归属解析结果持久化服务。

服务层不负责调用解析器，只保存两种解析策略统一产出的结果。
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import delete, select

from app.models.exam.biz_models import BizCandidateAssignment


SUPPORTED_PAPER_CODE = "33A"


def save_candidate_assignment(
    db,
    *,
    local_package_id: int,
    subject_id: int,
    exam_id: int,
    creator_id: int,
    student_no: str,
    assignment_json: dict[str, Any],
    status: str = "success",
    error_message: str | None = None,
    paper_code: str = SUPPORTED_PAPER_CODE,
    assignment_source: str = "legacy_question_assignment",
) -> BizCandidateAssignment:
    """按试卷包和考生号幂等保存一条统一归属结果。"""
    normalized_student_no = str(student_no or "").strip()
    if not normalized_student_no:
        raise ValueError("student_no 不能为空")
    if not isinstance(assignment_json, dict):
        raise ValueError("assignment_json 必须是 JSON 对象")

    record = db.execute(
        select(BizCandidateAssignment).where(
            BizCandidateAssignment.local_package_id == int(local_package_id),
            BizCandidateAssignment.student_no == normalized_student_no,
        )
    ).scalar_one_or_none()
    if record is None:
        record = BizCandidateAssignment(
            local_package_id=int(local_package_id),
            subject_id=int(subject_id),
            exam_id=int(exam_id),
            creator_id=int(creator_id),
            student_no=normalized_student_no,
            paper_code=str(paper_code or SUPPORTED_PAPER_CODE).strip() or SUPPORTED_PAPER_CODE,
        )
        db.add(record)

    record.subject_id = int(subject_id)
    record.exam_id = int(exam_id)
    record.creator_id = int(creator_id)
    record.paper_code = str(paper_code or SUPPORTED_PAPER_CODE).strip() or SUPPORTED_PAPER_CODE
    record.assignment_source = str(assignment_source or "legacy_question_assignment").strip()
    record.assignment_json = assignment_json
    record.status = str(status or "success").strip() or "success"
    record.error_message = str(error_message).strip() if error_message else None
    return record


def get_candidate_assignment(db, *, local_package_id: int, student_no: str):
    """读取指定试卷包下单个考生的归属结果。"""
    return db.execute(
        select(BizCandidateAssignment).where(
            BizCandidateAssignment.local_package_id == int(local_package_id),
            BizCandidateAssignment.student_no == str(student_no or "").strip(),
        )
    ).scalar_one_or_none()


def list_candidate_assignments(db, *, local_package_id: int) -> list[BizCandidateAssignment]:
    """读取试卷包下全部考生归属结果，按考生号稳定排序。

    纯数字考号按数值升序（12G 卷 858 < 6606 < 29869，数据库字符串序会把
    29xxx 排到最前、858 排到最后）；非数字考号（33A31003125A3301645 等
    长考号）按字符串排序，保持既有行为。
    """
    records = list(db.execute(
        select(BizCandidateAssignment)
        .where(BizCandidateAssignment.local_package_id == int(local_package_id))
        .order_by(BizCandidateAssignment.student_no.asc())
    ).scalars().all())

    def _student_no_sort_key(record: BizCandidateAssignment) -> tuple:
        student_no = str(record.student_no or "").strip()
        if student_no.isdigit():
            return (0, int(student_no), "")
        return (1, 0, student_no)

    records.sort(key=_student_no_sort_key)
    return records


def delete_candidate_assignments(db, *, local_package_id: int) -> int:
    """删除试卷包下全部考生归属结果并返回删除行数。"""
    result = db.execute(
        delete(BizCandidateAssignment).where(
            BizCandidateAssignment.local_package_id == int(local_package_id)
        )
    )
    return int(result.rowcount or 0)


def assignment_to_dict(record: BizCandidateAssignment) -> dict[str, Any]:
    """把数据库记录转成后续接口可直接使用的字典。"""
    def _datetime_text(value):
        return value.isoformat() if value is not None and hasattr(value, "isoformat") else value

    return {
        "assignment_id": record.assignment_id,
        "local_package_id": record.local_package_id,
        "subject_id": record.subject_id,
        "exam_id": record.exam_id,
        "creator_id": record.creator_id,
        "student_no": record.student_no,
        "paper_code": record.paper_code,
        "assignment_source": record.assignment_source,
        "assignment_json": record.assignment_json,
        "status": record.status,
        "error_message": record.error_message,
        "created_at": _datetime_text(record.created_at),
        "updated_at": _datetime_text(record.updated_at),
    }
