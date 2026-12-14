"""教师评分工作台模型序列化（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：科目/考试/评分标准/标准条目/模板/在线包/本地包/评分记录/
答卷/答卷文件的 *_to_dict，本地包文件 URL 与存储根解析。
"""
import json
from pathlib import Path
from urllib.parse import quote

from app.core.config import settings
from app.models.exam.biz_models import (
    BizAnswerFile,
    BizAnswerSheet,
    BizExam,
    BizExamGradingStandard,
    BizExamGradingStandardItem,
    BizExamGradingTemplate,
    BizExamPackage,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizSubject,
)
from app.services.candidate_assignment_pipeline import load_candidate_assignments_artifact
from app.services.teacher_scoring.common import (
    _display_parsed_package_name,
    _ensure_list_payload,
    _extract_result_comment,
    _extract_result_score,
)


def _subject_to_dict(subject: BizSubject):
    return {
        "subject_id": subject.subject_id,
        "subject_no": subject.subject_no,
        "subject_name": subject.subject_name,
        "creator_id": subject.creator_id,
        "created_at": (
            subject.created_at.strftime("%Y-%m-%d %H:%M:%S")
            if subject.created_at else None
        ),
        "remark": subject.remark,
    }


def _exam_to_dict(exam: BizExam):
    return {
        "id": exam.id,
        "subject_id": exam.subject_id,
        "exam_name": exam.exam_name,
        "exam_time": (
            exam.exam_time.strftime("%Y-%m-%d %H:%M:%S")
            if exam.exam_time else None
        ),
        "answer_key_path": exam.answer_key_path,
        "blank_paper_path": exam.blank_paper_path,
        "material_path": getattr(exam, "material_path", None),
        "creator_id": exam.creator_id,
    }


def _grading_standard_to_dict(standard: BizExamGradingStandard):
    standard_items = getattr(standard, "_resolved_standard_items", None)
    if standard_items is None:
        standard_items = standard.standard_items
    standard_items = _ensure_list_payload(standard_items)
    return {
        "standard_id": standard.standard_id,
        "subject_id": standard.subject_id,
        "exam_id": standard.exam_id,
        "creator_id": standard.creator_id,
        "version_no": standard.version_no,
        "standard_items": standard_items,
        "paper_structure_json": getattr(standard, "paper_structure_json", None),
        "remark": standard.remark,
        "created_at": (
            standard.created_at.strftime("%Y-%m-%d %H:%M:%S")
            if standard.created_at else None
        ),
        "updated_at": (
            standard.updated_at.strftime("%Y-%m-%d %H:%M:%S")
            if standard.updated_at else None
        ),
    }


def _grading_standard_item_to_dict(item: BizExamGradingStandardItem):
    return {
        "item_id": item.item_id,
        "question_no": item.question_no,
        "question_type": item.question_type,
        "mcp_service_id": item.mcp_service_id,
        "mcp_service_name": item.mcp_service_name or "",
        "question_text": item.question_text or "",
        "reference_answer": item.reference_answer or "",
        "grading_criteria": item.grading_criteria or "",
        "question_version_no": item.question_version_no,
        "source_standard_version_no": item.source_standard_version_no,
        "mcp_params": item.mcp_params or {},
        "max_score": float(item.max_score) if item.max_score is not None else None,
        "remark": item.remark or "",
    }


def _grading_template_to_dict(template: BizExamGradingTemplate):
    return {
        "template_id": template.template_id,
        "subject_id": template.subject_id,
        "exam_id": template.exam_id,
        "creator_id": template.creator_id,
        "template_name": template.template_name,
        "template_items": _ensure_list_payload(template.template_items),
        "description": template.description,
        "created_at": (
            template.created_at.strftime("%Y-%m-%d %H:%M:%S")
            if template.created_at else None
        ),
        "updated_at": (
            template.updated_at.strftime("%Y-%m-%d %H:%M:%S")
            if template.updated_at else None
        ),
    }


def _package_to_dict(package: BizExamPackage):
    return {
        "package_id": package.package_id,
        "exam_id": package.exam_id,
        "package_name": package.package_name,
        "file_path": package.file_path,
        "extract_path": package.extract_path,
        "uploaded_at": (
            package.uploaded_at.strftime("%Y-%m-%d %H:%M:%S")
            if package.uploaded_at else None
        ),
    }


def _local_package_file_url(package: BizLocalExamPackage, relative_path: str) -> str:
    path_text = str(relative_path or "").replace("\\", "/").lstrip("/")
    return (
        f"/api/v1/mcp/teacher-scoring/subjects/{package.subject_id}/"
        f"exams/{package.exam_id}/local-packages/{package.local_package_id}/files"
        f"?path={quote(path_text, safe='')}"
    )


def _resolve_local_package_storage_root(package: BizLocalExamPackage):
    """Resolve local-package files from the current backend storage root only."""
    stored_path = str(getattr(package, "parsed_storage_path", None) or "").strip()
    if not stored_path:
        return None

    relative_path = Path(stored_path)
    if relative_path.is_absolute() or ".." in relative_path.parts:
        return None

    try:
        base_dir = Path(settings.MCP_BASE_DIR).resolve()
        candidate = (base_dir / relative_path).resolve()
        candidate.relative_to(base_dir)
    except (OSError, ValueError):
        return None
    return candidate if candidate.is_dir() else None


def _enrich_local_package_file_links(package: BizLocalExamPackage, value):
    if isinstance(value, list):
        return [_enrich_local_package_file_links(package, item) for item in value]
    if not isinstance(value, dict):
        return value

    copied = {
        key: _enrich_local_package_file_links(package, item)
        for key, item in value.items()
    }
    storage_path = copied.get("storage_path")
    relative_path = copied.get("relative_path")
    if (storage_path or relative_path) and copied.get("file_name"):
        file_path = storage_path or relative_path
        copied["url"] = _local_package_file_url(package, file_path)
    return copied


def _local_package_to_dict(package: BizLocalExamPackage):
    image_manifest = []
    for item in package.parsed_image_manifest or []:
        if not isinstance(item, dict):
            continue
        copied = dict(item)
        relative_path = copied.get("relative_path") or copied.get("path") or copied.get("name")
        file_path = copied.get("storage_path") or relative_path
        copied["url"] = _local_package_file_url(package, file_path)
        image_manifest.append(copied)
    # 33A 的考生集合以 MCP 归属解析结果为准。历史试卷包可能仍保存着
    # 旧文档解析得到的较小 student_count，这里读取已落盘的归属产物，
    # 让详情页和后续报告立即反映真实考生数，无需重新上传试卷包。
    student_count = package.student_count
    assignment_result = load_candidate_assignments_artifact(
        _resolve_local_package_storage_root(package)
    )
    if isinstance(assignment_result, dict) and str(assignment_result.get("paperCode") or "").upper() == "33A":
        assignment_summary = assignment_result.get("summary") or {}
        assignment_count = assignment_summary.get("assignedCandidateCount")
        if assignment_count is None:
            assignment_count = assignment_summary.get("candidateCount")
        if assignment_count is not None:
            try:
                student_count = int(assignment_count)
            except (TypeError, ValueError):
                pass
    return {
        "local_package_id": package.local_package_id,
        "package_id": f"local_{package.local_package_id}",
        "subject_id": package.subject_id,
        "exam_id": package.exam_id,
        "creator_id": package.creator_id,
        "package_name": _display_parsed_package_name(package.package_name, package.created_at),
        "package_fingerprint": package.package_fingerprint,
        "quick_fingerprint": package.quick_fingerprint,
        "file_fingerprint": package.file_fingerprint,
        "folder_name": package.folder_name,
        "json_file_name": package.json_file_name,
        "json_file_size": package.json_file_size,
        "student_count": student_count,
        "image_count": package.image_count,
        "word_document_count": package.word_document_count,
        "total_file_size": package.total_file_size,
        "total_image_size": package.total_image_size,
        "total_word_size": package.total_word_size,
        "student_no_hash": package.student_no_hash,
        "structure_summary": package.structure_summary or {},
        "answer_index": package.answer_index or [],
        "file_manifest": package.file_manifest or [],
        "parsed_students": _enrich_local_package_file_links(package, package.parsed_students or []),
        "parsed_image_manifest": image_manifest,
        "reference_answers": package.reference_answers or [],
        "blank_paper_json": package.blank_paper_json,
        "answer_key_json": package.answer_key_json,
        "parsed_storage_path": package.parsed_storage_path,
        "status": package.status,
        "created_at": (
            package.created_at.strftime("%Y-%m-%d %H:%M:%S")
            if package.created_at else None
        ),
        "updated_at": (
            package.updated_at.strftime("%Y-%m-%d %H:%M:%S")
            if package.updated_at else None
        ),
        "isLocal": True,
    }


def _grading_record_to_dict(record: BizLocalGradingRecord, creator_name: str = "", include_raw: bool = True):
    # 兼容早期试阅记录：当时只保存了 MCP 原始结果，没有把分数和评语
    # 归一化到独立字段。读取时即时补齐，避免教师必须重新试阅。
    raw_result = record.mcp_raw_json if include_raw else None
    fallback_score = (
        _extract_result_score(raw_result)
        if record.score is None and include_raw
        else None
    )
    fallback_comment = (
        _extract_result_comment(raw_result)
        if not record.grading_desc and include_raw
        else None
    )
    return {
        "record_id": record.record_id,
        "local_package_id": record.local_package_id,
        "package_id": f"local_{record.local_package_id}",
        "subject_id": record.subject_id,
        "exam_id": record.exam_id,
        "package_fingerprint": record.package_fingerprint,
        "student_no": record.student_no,
        "question_no": record.question_no,
        "question_label": record.question_label,
        "grading_mode": record.grading_mode,
        "mcp_service_id": record.mcp_service_id,
        "mcp_service_name": record.mcp_service_name,
        "template_id": record.template_id,
        "template_name": record.template_name,
        "standard_label": record.standard_label,
        "standard_id": record.standard_id,
        "standard_version_no": record.standard_version_no,
        "question_version_no": record.question_version_no,
        "score": (
            float(record.score)
            if record.score is not None
            else fallback_score
        ),
        "max_score": float(record.max_score) if record.max_score is not None else None,
        "grading_desc": record.grading_desc or fallback_comment,
        "question_text": record.question_text,
        "answer_text": record.answer_text,
        "image_name": record.image_name,
        "needs_manual": int(getattr(record, "needs_manual", 0) or 0),
        "needs_review": int(getattr(record, "needs_review", 0) or 0),
        "review_summary": str(getattr(record, "review_summary", "") or ""),
        **({"mcp_raw_json": raw_result} if include_raw else {}),
        "is_trial": record.is_trial,
        "round_note": record.round_note,
        "round_starred": bool(record.round_starred),
        "creator_name": creator_name,
        "graded_at": (
            record.graded_at.strftime("%Y-%m-%d %H:%M:%S")
            if record.graded_at else None
        ),
        "updated_at": (
            record.updated_at.strftime("%Y-%m-%d %H:%M:%S")
            if record.updated_at else None
        ),
    }


def _answer_sheet_to_dict(answer: BizAnswerSheet):
    answer_json = answer.page_mapping
    if answer_json is None and answer.text_content:
        try:
            answer_json = json.loads(answer.text_content)
        except (TypeError, json.JSONDecodeError):
            answer_json = None

    return {
        "answer_id": answer.answer_id,
        "student_no": answer.student_no,
        "exam_id": answer.exam_id,
        "package_id": answer.package_id,
        "upload_type": answer.upload_type,
        "file_path": answer.file_path,
        "text_content": answer.text_content,
        "answer_json": answer_json,
        "uploaded_at": (
            answer.uploaded_at.strftime("%Y-%m-%d %H:%M:%S")
            if answer.uploaded_at else None
        ),
    }


def _answer_file_to_dict(file: BizAnswerFile):
    return {
        "id": file.id,
        "answer_id": file.answer_id,
        "exam_id": file.exam_id,
        "package_id": file.package_id,
        "student_no": file.student_no,
        "file_name": file.file_name,
        "file_path": file.file_path,
        "file_type": file.file_type,
        "relative_path": file.relative_path,
        "file_size": file.file_size,
        "created_at": (
            file.created_at.strftime("%Y-%m-%d %H:%M:%S")
            if file.created_at else None
        ),
    }
