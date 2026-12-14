"""教师评分工作台评分标准条目服务（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：本地包考生数口径、标准条目载荷规范化/版本分配/等价比较、
标准条目按需迁移与版本聚合解析、模板题目版本填充与合并。
"""
import json

from sqlalchemy import func, or_, select

from app.models.exam.biz_models import BizCandidateAssignment, BizExamGradingStandardItem
from app.services.teacher_scoring.access import _record_access_condition
from app.services.teacher_scoring.common import (
    _ensure_list_payload,
    _parent_question_no,
    _to_decimal_or_none,
    _to_int_or_none,
)
from app.services.teacher_scoring.schema_patches import _ensure_grading_standard_item_table
from app.services.teacher_scoring.serializers import (
    _grading_standard_item_to_dict,
    _grading_template_to_dict,
)


def _effective_local_package_student_count(db, package_id: int, stored_count) -> int:
    """返回试卷包当前可用于阅卷的考生数。

    旧解析记录的 ``student_count`` 可能来自文档解析结果（例如 33A
    只有 28 份可读文档），而题目归属解析已经识别出完整的考生集合。
    归属表是阅卷任务的统一口径；没有归属记录的普通试卷包继续使用
    原字段，避免改变旧解析器的行为。
    """
    try:
        package_id = int(package_id)
    except (TypeError, ValueError):
        package_id = 0
    if package_id:
        assignment_count = db.scalar(
            select(func.count(BizCandidateAssignment.assignment_id)).where(
                BizCandidateAssignment.local_package_id == package_id,
                BizCandidateAssignment.status.in_(("success", "partial")),
            )
        )
        if assignment_count is not None and int(assignment_count) > 0:
            return int(assignment_count)
    try:
        return max(0, int(stored_count or 0))
    except (TypeError, ValueError):
        return 0


def _normalize_standard_item_payload(item, index=1, allow_incomplete=False):
    if not isinstance(item, dict):
        raise ValueError(f"grading standard item {index} format invalid")
    question_no = str(item.get("question_no") or "").strip()
    question_type = str(item.get("question_type") or "").strip()
    mcp_service_id = item.get("mcp_service_id")
    if not question_no:
        raise ValueError(f"grading standard item {index} missing question_no")
    if not question_type:
        raise ValueError(f"grading standard item {index} missing question_type")
    if not mcp_service_id and not allow_incomplete:
        raise ValueError(f"grading standard item {index} missing mcp_service_id")
    question_version_no = _to_int_or_none(item.get("question_version_no")) or 1
    if question_version_no < 1:
        question_version_no = 1
    return {
        "item_id": _to_int_or_none(item.get("item_id")),
        "question_no": question_no,
        "question_type": question_type,
        "mcp_service_id": str(mcp_service_id),
        "mcp_service_name": str(item.get("mcp_service_name") or "").strip(),
        "question_text": str(item.get("question_text") or "").strip(),
        "reference_answer": str(item.get("reference_answer") or "").strip(),
        "grading_criteria": str(item.get("grading_criteria") or "").strip(),
        "question_version_no": question_version_no,
        "source_standard_version_no": _to_int_or_none(item.get("source_standard_version_no")),
        "mcp_params": item.get("mcp_params") if isinstance(item.get("mcp_params"), dict) else {},
        "max_score": _to_decimal_or_none(item.get("max_score")),
        "remark": str(item.get("remark") or "").strip(),
    }

def _standard_item_matches_payload(row: BizExamGradingStandardItem, item):
    return (
        str(row.question_no or "") == str(item.get("question_no") or "")
        and str(row.question_type or "") == str(item.get("question_type") or "")
        and str(row.mcp_service_id or "") == str(item.get("mcp_service_id") or "")
        and str(row.mcp_service_name or "") == str(item.get("mcp_service_name") or "")
        and str(row.question_text or "") == str(item.get("question_text") or "")
        and str(row.reference_answer or "") == str(item.get("reference_answer") or "")
        and str(row.grading_criteria or "") == str(item.get("grading_criteria") or "")
        and int(row.question_version_no or 0) == int(item.get("question_version_no") or 0)
        and (row.mcp_params or {}) == (item.get("mcp_params") or {})
    )


def _standard_item_content_signature(item):
    """Return the versioned content of one question, excluding identity/version fields."""
    if not isinstance(item, dict):
        return ""
    payload = {
        "question_no": str(item.get("question_no") or "").strip(),
        "question_type": str(item.get("question_type") or "").strip(),
        "mcp_service_id": str(item.get("mcp_service_id") or "").strip(),
        "mcp_service_name": str(item.get("mcp_service_name") or "").strip(),
        "question_text": str(item.get("question_text") or "").strip(),
        "reference_answer": str(item.get("reference_answer") or "").strip(),
        "grading_criteria": str(item.get("grading_criteria") or "").strip(),
        "mcp_params": item.get("mcp_params") if isinstance(item.get("mcp_params"), dict) else {},
        "max_score": str(item.get("max_score") if item.get("max_score") is not None else ""),
        "remark": str(item.get("remark") or "").strip(),
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _assign_question_versions(normalized_items, latest_items):
    """Keep unchanged question versions and increment only changed questions."""
    previous_by_question = {
        str(item.get("question_no") or ""): item
        for item in (latest_items or [])
        if isinstance(item, dict)
    }
    for item in normalized_items:
        previous = previous_by_question.get(str(item.get("question_no") or ""))
        if previous is None:
            item["question_version_no"] = 1
        elif _standard_item_content_signature(previous) == _standard_item_content_signature(item):
            item["question_version_no"] = _to_int_or_none(previous.get("question_version_no")) or 1
        else:
            item["question_version_no"] = (_to_int_or_none(previous.get("question_version_no")) or 1) + 1

def _standard_items_equivalent(existing_items, normalized_items):
    """比对两组标准题目内容是否完全一致（忽略 item_id 与版本来源字段），用于避免生成内容重复的版本。"""
    existing_list = list(existing_items or [])
    payload_list = list(normalized_items or [])
    if len(existing_list) != len(payload_list):
        return False

    def build(item):
        return (
            str(item.get("question_type") or ""),
            str(item.get("mcp_service_id") or ""),
            str(item.get("mcp_service_name") or ""),
            str(item.get("question_text") or ""),
            str(item.get("reference_answer") or ""),
            str(item.get("grading_criteria") or ""),
            # 题目版本号是按内容链推导的衍生值（见 _assign_question_versions），
            # 不参与内容等价比较：否则“重复保存相同内容”会因版本号被解析
            # 重置而误判为有变化，生成内容完全相同的重复版本。
            json.dumps(item.get("mcp_params") or {}, sort_keys=True, ensure_ascii=False, default=str),
            _to_decimal_or_none(item.get("max_score")),
        )

    existing_map = {str(item.get("question_no") or ""): build(item) for item in existing_list}
    payload_map = {str(item.get("question_no") or ""): build(item) for item in payload_list}
    return existing_map == payload_map


def _load_standard_items(db, standards):
    _ensure_grading_standard_item_table()
    standard_list = list(standards or [])
    if not standard_list:
        return {}
    standard_ids = [standard.standard_id for standard in standard_list if standard.standard_id]
    summary_item_ids = set()
    summary_order = {}
    for standard in standard_list:
        for index, summary in enumerate(standard.standard_items or []):
            if not isinstance(summary, dict):
                continue
            item_id = _to_int_or_none(summary.get("item_id"))
            if not item_id:
                continue
            summary_item_ids.add(item_id)
            summary_order.setdefault(standard.standard_id, []).append(item_id)

    filters = []
    if standard_ids:
        filters.append(BizExamGradingStandardItem.standard_id.in_(standard_ids))
    if summary_item_ids:
        filters.append(BizExamGradingStandardItem.item_id.in_(summary_item_ids))
    if not filters:
        return {}

    query = select(BizExamGradingStandardItem)
    query = query.where(or_(*filters)) if len(filters) > 1 else query.where(filters[0])
    rows = db.execute(
        query.order_by(
            BizExamGradingStandardItem.standard_id.asc(),
            BizExamGradingStandardItem.question_no.asc(),
            BizExamGradingStandardItem.question_version_no.asc(),
            BizExamGradingStandardItem.item_id.asc(),
        )
    ).scalars().all()

    rows_by_standard = {}
    rows_by_item_id = {}
    for row in rows:
        item_data = _grading_standard_item_to_dict(row)
        rows_by_standard.setdefault(row.standard_id, []).append(item_data)
        rows_by_item_id[row.item_id] = item_data

    item_map = {}
    for standard in standard_list:
        ordered_ids = summary_order.get(standard.standard_id) or []
        if ordered_ids:
            item_map[standard.standard_id] = [rows_by_item_id[item_id] for item_id in ordered_ids if item_id in rows_by_item_id]
        elif standard.standard_id in rows_by_standard:
            item_map[standard.standard_id] = rows_by_standard[standard.standard_id]
    return item_map

def _migrate_standard_items_if_needed(db, standards):
    standard_list = list(standards or [])
    item_map = _load_standard_items(db, standard_list)
    changed = False
    for standard in standard_list:
        if item_map.get(standard.standard_id):
            standard._resolved_standard_items = item_map[standard.standard_id]
            continue
        legacy_items = standard.standard_items if isinstance(standard.standard_items, list) else []
        migrated_items = []
        for index, item in enumerate(legacy_items, start=1):
            try:
                normalized = _normalize_standard_item_payload(item, index)
            except ValueError:
                continue
            if not normalized.get("source_standard_version_no"):
                normalized["source_standard_version_no"] = standard.version_no
            row = BizExamGradingStandardItem(
                standard_id=standard.standard_id,
                subject_id=standard.subject_id,
                exam_id=standard.exam_id,
                creator_id=standard.creator_id,
                question_no=normalized["question_no"],
                question_type=normalized["question_type"],
                mcp_service_id=normalized["mcp_service_id"],
                mcp_service_name=normalized["mcp_service_name"],
                question_text=normalized["question_text"],
                reference_answer=normalized["reference_answer"],
                grading_criteria=normalized["grading_criteria"],
                question_version_no=normalized["question_version_no"],
                source_standard_version_no=normalized["source_standard_version_no"],
                mcp_params=normalized["mcp_params"],
                max_score=normalized.get("max_score"),
                remark=normalized.get("remark"),
            )
            db.add(row)
            db.flush()
            item_data = _grading_standard_item_to_dict(row)
            migrated_items.append(item_data)
            changed = True
        standard._resolved_standard_items = migrated_items
        item_map[standard.standard_id] = migrated_items
    if changed:
        db.commit()
    return item_map


def _resolve_standards_for_response(db, standards):
    standard_list = list(standards or [])
    _migrate_standard_items_if_needed(db, standard_list)
    return standard_list


def _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user_id):
    standard_list = _resolve_standards_for_response(db, standards)
    if not standard_list:
        return standard_list

    _ensure_grading_standard_item_table()
    standards_by_id = {standard.standard_id: standard for standard in standard_list if standard.standard_id}
    rows = db.execute(
        select(BizExamGradingStandardItem)
        .where(
            BizExamGradingStandardItem.subject_id == subject_id,
            BizExamGradingStandardItem.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandardItem, user_id),
        )
        .order_by(
            BizExamGradingStandardItem.standard_id.asc(),
            BizExamGradingStandardItem.question_no.asc(),
            BizExamGradingStandardItem.question_version_no.asc(),
            BizExamGradingStandardItem.item_id.asc(),
        )
    ).scalars().all()

    seen_item_ids = {}
    for standard in standard_list:
        current_items = list(_standard_items_for_standard(standard))
        standard._resolved_standard_items = current_items
        seen_item_ids[standard.standard_id] = {
            _to_int_or_none(item.get("item_id"))
            for item in current_items
            if isinstance(item, dict) and _to_int_or_none(item.get("item_id"))
        }

    for row in rows:
        standard = standards_by_id.get(row.standard_id)
        if not standard:
            continue
        item_id = _to_int_or_none(row.item_id)
        if item_id and item_id in seen_item_ids.setdefault(row.standard_id, set()):
            continue
        standard._resolved_standard_items.append(_grading_standard_item_to_dict(row))
        if item_id:
            seen_item_ids[row.standard_id].add(item_id)

    version_lookup = _build_question_version_lookup(standard_list)
    _apply_question_version_lookup(standard_list, version_lookup)

    return standard_list


def _standard_item_key(item):
    return str(item.get("question_no") or "").strip()


def _standard_items_for_standard(standard):
    items = getattr(standard, "_resolved_standard_items", None)
    if items is None:
        items = standard.standard_items
    return _ensure_list_payload(items)


def _build_standard_item_index(standards):
    index = {}
    parent_candidates = {}
    for standard in standards:
        for item in _standard_items_for_standard(standard):
            if not isinstance(item, dict):
                continue
            question_no = _standard_item_key(item)
            if not question_no:
                continue
            standard_id = standard.standard_id
            index[(standard_id, question_no)] = item
            parent_question_no = _parent_question_no(question_no)
            if parent_question_no and parent_question_no != question_no:
                parent_candidates.setdefault((standard_id, parent_question_no), []).append(item)

    for key, candidates in parent_candidates.items():
        unique_candidates = {
            _to_int_or_none(candidate.get("item_id")) or _standard_item_key(candidate)
            for candidate in candidates
        }
        if key not in index and len(unique_candidates) == 1:
            index[key] = candidates[0]
    return index


def _standard_item_version_signature(item):
    if not isinstance(item, dict):
        return ""
    payload = {
        "question_type": str(item.get("question_type") or "").strip(),
        "mcp_service_id": str(item.get("mcp_service_id") or "").strip(),
        "mcp_service_name": str(item.get("mcp_service_name") or "").strip(),
        "question_text": str(item.get("question_text") or "").strip(),
        "reference_answer": str(item.get("reference_answer") or "").strip(),
        "grading_criteria": str(item.get("grading_criteria") or "").strip(),
        "mcp_params": item.get("mcp_params") if isinstance(item.get("mcp_params"), dict) else {},
        # 总分与备注也是题目的版本化内容：保存时的内容签名包含它们，
        # 版本 lookup 必须使用同一字段集，否则“改总分”不会递增版本号。
        "max_score": str(item.get("max_score") if item.get("max_score") is not None else ""),
        "remark": str(item.get("remark") or "").strip(),
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _build_question_version_lookup(standards):
    lookup = {}
    parent_candidates = {}
    version_state = {}
    sorted_standards = sorted(
        standards,
        key=lambda standard: (int(standard.version_no or 0), int(standard.standard_id or 0)),
    )
    for standard in sorted_standards:
        for item in _standard_items_for_standard(standard):
            if not isinstance(item, dict):
                continue
            question_no = _standard_item_key(item)
            if not question_no:
                continue
            signature = _standard_item_version_signature(item)
            current_state = version_state.get(question_no)
            if not current_state:
                version_no = 1
            elif current_state["signature"] == signature:
                version_no = current_state["version_no"]
            else:
                version_no = current_state["version_no"] + 1
            version_state[question_no] = {"signature": signature, "version_no": version_no}
            lookup[(standard.standard_id, question_no)] = version_no

            parent_question_no = _parent_question_no(question_no)
            if parent_question_no and parent_question_no != question_no:
                parent_candidates.setdefault((standard.standard_id, parent_question_no), set()).add(version_no)

    for key, versions in parent_candidates.items():
        if key not in lookup and len(versions) == 1:
            lookup[key] = next(iter(versions))
    return lookup


def _apply_question_version_lookup(standards, version_lookup):
    for standard in standards:
        standard_id = standard.standard_id
        if not standard_id:
            continue
        resolved_items = getattr(standard, "_resolved_standard_items", None)
        if isinstance(resolved_items, list):
            for item in resolved_items:
                if not isinstance(item, dict):
                    continue
                question_no = _standard_item_key(item)
                if not question_no:
                    continue
                version_no = version_lookup.get((standard_id, question_no))
                if version_no:
                    item["question_version_no"] = version_no
        summary_items = standard.standard_items if isinstance(standard.standard_items, list) else []
        for item in summary_items:
            if not isinstance(item, dict):
                continue
            question_no = _standard_item_key(item)
            if not question_no:
                continue
            version_no = version_lookup.get((standard_id, question_no))
            if version_no:
                item["question_version_no"] = version_no


def _merge_standard_item_payload(target, source):
    if not isinstance(target, dict) or not isinstance(source, dict):
        return target
    for key, value in source.items():
        if target.get(key) in (None, "", []):
            target[key] = value
    return target


def _fill_template_question_versions(templates, standards):
    version_lookup = _build_question_version_lookup(standards)
    _apply_question_version_lookup(standards, version_lookup)
    standard_item_index = _build_standard_item_index(standards)
    standard_version_lookup = {
        standard.standard_id: standard.version_no
        for standard in standards
        if standard.standard_id
    }
    results = []
    for template in templates:
        data = _grading_template_to_dict(template)
        for item in data.get("template_items") or []:
            if not isinstance(item, dict):
                continue
            question_no = _standard_item_key(item)
            standard_id = _to_int_or_none(item.get("standard_id"))
            standard_item = item.get("standard_item") if isinstance(item.get("standard_item"), dict) else {}
            resolved_standard_item = None
            if standard_id and question_no:
                resolved_standard_item = standard_item_index.get((standard_id, question_no))
            if resolved_standard_item:
                if standard_item:
                    item["standard_item"] = _merge_standard_item_payload(standard_item, resolved_standard_item)
                else:
                    item["standard_item"] = dict(resolved_standard_item)
                standard_item = item["standard_item"]

            if not _to_int_or_none(item.get("standard_version_no")) and standard_id in standard_version_lookup:
                item["standard_version_no"] = standard_version_lookup[standard_id]

            question_version_no = _to_int_or_none(item.get("question_version_no"))
            if not question_version_no:
                question_version_no = _to_int_or_none(standard_item.get("question_version_no"))
            if not question_version_no and standard_id and question_no:
                question_version_no = version_lookup.get((standard_id, question_no))
            if question_version_no:
                item["question_version_no"] = question_version_no
                if isinstance(standard_item, dict) and not _to_int_or_none(standard_item.get("question_version_no")):
                    standard_item["question_version_no"] = question_version_no
        results.append(data)
    return results
