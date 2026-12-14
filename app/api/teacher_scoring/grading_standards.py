"""教师评分工作台评分标准端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExamGradingStandard,
    BizExamGradingStandardItem,
    BizExamGradingTemplate,
    BizLocalGradingRecord,
)
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_owned_exam,
    _get_subject_id,
    _record_access_condition,
)
from app.services.teacher_scoring.common import (
    _ensure_list_payload,
    _success_response_with_data,
)
from app.services.teacher_scoring.exam_materials import _bound_exam_blank_paper_json
from app.services.teacher_scoring.schema_patches import _ensure_grading_standard_structure_column
from app.services.teacher_scoring.serializers import (
    _grading_standard_item_to_dict,
    _grading_standard_to_dict,
)
from app.services.teacher_scoring.standards_service import (
    _assign_question_versions,
    _migrate_standard_items_if_needed,
    _normalize_standard_item_payload,
    _resolve_all_standard_items_for_versions,
    _standard_item_matches_payload,
    _standard_items_equivalent,
)
from app.utils.response import (
    error_response,
    success_response,
)
from sqlalchemy import (
    delete,
    select,
)
from starlette.requests import Request


async def get_latest_grading_standard(request: Request):
    """获取当前考试最新阅卷标准版本。"""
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

        standard = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
            .order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
            .limit(1)
        ).scalars().first()
        if standard:
            # 题目版本号与“阅卷标准管理-查看”同一口径：按该考试全部标准版本
            # 链计算每道题的版本号，编辑页不再显示标准行里遗留的旧版本号。
            all_standards = db.execute(
                select(BizExamGradingStandard)
                .where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
                .order_by(BizExamGradingStandard.version_no.asc(), BizExamGradingStandard.standard_id.asc())
            ).scalars().all()
            _resolve_all_standard_items_for_versions(db, all_standards, subject_id, exam_id, user["user_id"])

    return _success_response_with_data(_grading_standard_to_dict(standard) if standard else None)


async def create_grading_standard(request: Request):
    """Create a new exam grading standard snapshot."""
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
        return error_response("invalid grading standard payload", code=400, http_status_code=400)

    standard_items = data.get("standard_items")
    draft = bool(data.get("draft"))
    remark = (data.get("remark") or "").strip() or None
    if not isinstance(standard_items, list) or not standard_items:
        return error_response("at least one grading standard item is required", code=400, http_status_code=400)

    normalized_items = []
    try:
        for index, item in enumerate(standard_items, start=1):
            normalized_items.append(_normalize_standard_item_payload(item, index, allow_incomplete=draft))
    except ValueError as exc:
        return error_response(str(exc), code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("exam not found", code=404, http_status_code=404)

        existing_standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
        ).scalars().all()
        _migrate_standard_items_if_needed(db, existing_standards)

        # 若内容与最新版本完全一致，则不再生成重复版本，直接沿用最新版本
        latest_existing = max(
            existing_standards,
            key=lambda standard: (int(standard.version_no or 0), int(standard.standard_id or 0)),
            default=None,
        )
        latest_items = []
        if latest_existing is not None:
            # 全版本链解析：题目版本号按考试内全部标准版本链计算。若只解析
            # 最新版本，lookup 会把题目版本号重置为 1，导致内容变化的题目
            # 递增基数错误（永远从 2 开始）。
            all_standards = db.execute(
                select(BizExamGradingStandard)
                .where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
                .order_by(BizExamGradingStandard.version_no.asc(), BizExamGradingStandard.standard_id.asc())
            ).scalars().all()
            _resolve_all_standard_items_for_versions(db, all_standards, subject_id, exam_id, user["user_id"])
            latest_items = getattr(latest_existing, "_resolved_standard_items", None) or []
        _assign_question_versions(normalized_items, latest_items)

        # 结构快照：新增阅卷标准时把空白试卷模板的整套结构完整复制一份
        # 绑定到本标准，之后冻结不再修改（前端增/删/排序只改题目内容层）。
        # 优先级：前端显式传入 > 上一版本的快照（版本迭代沿用）> 当前考试
        # 空白卷结构复制。
        _ensure_grading_standard_structure_column()
        snapshot = data.get("paper_structure_json") if isinstance(data.get("paper_structure_json"), dict) else None
        if snapshot is None and latest_existing is not None:
            inherited = getattr(latest_existing, "paper_structure_json", None)
            if isinstance(inherited, dict) and inherited.get("大题"):
                snapshot = inherited
        if snapshot is None:
            copied = _bound_exam_blank_paper_json(exam)
            if isinstance(copied, dict) and copied.get("大题"):
                snapshot = copied

        if latest_existing is not None and (remark or None) == (latest_existing.remark or None):
            if _standard_items_equivalent(latest_items, normalized_items):
                # 旧版本标准没有结构快照时补一份（沿用当前版本也要绑定结构）
                if snapshot is not None and not getattr(latest_existing, "paper_structure_json", None):
                    latest_existing.paper_structure_json = snapshot
                    db.commit()
                return success_response(_grading_standard_to_dict(latest_existing), message="内容无变化，沿用当前版本")

        max_version = max([int(standard.version_no or 0) for standard in existing_standards] or [0])
        next_version_no = int(max_version) + 1
        for item in normalized_items:
            if not item.get("source_standard_version_no"):
                item["source_standard_version_no"] = next_version_no

        standard = BizExamGradingStandard(
            subject_id=subject_id,
            exam_id=exam_id,
            creator_id=int(user["user_id"]),
            version_no=next_version_no,
            standard_items=[],
            paper_structure_json=snapshot,
            remark=remark,
        )
        db.add(standard)
        db.flush()

        resolved_items = []
        summary_items = []
        for item in normalized_items:
            existing_item = None
            item_id = item.get("item_id")
            if item_id:
                existing_item = db.execute(
                    select(BizExamGradingStandardItem).where(
                        BizExamGradingStandardItem.item_id == item_id,
                        BizExamGradingStandardItem.subject_id == subject_id,
                        BizExamGradingStandardItem.exam_id == exam_id,
                        _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
                        BizExamGradingStandardItem.question_no == item["question_no"],
                        BizExamGradingStandardItem.question_version_no == item["question_version_no"],
                    )
                ).scalar_one_or_none()
            if not existing_item:
                existing_item = db.execute(
                    select(BizExamGradingStandardItem)
                    .where(
                        BizExamGradingStandardItem.subject_id == subject_id,
                        BizExamGradingStandardItem.exam_id == exam_id,
                        _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
                        BizExamGradingStandardItem.question_no == item["question_no"],
                        BizExamGradingStandardItem.question_version_no == item["question_version_no"],
                    )
                    .order_by(BizExamGradingStandardItem.item_id.desc())
                ).scalar_one_or_none()

            if existing_item and not _standard_item_matches_payload(existing_item, item):
                existing_item = None

            if existing_item:
                existing_item.max_score = item.get("max_score")
                existing_item.remark = item.get("remark")
                item_dict = _grading_standard_item_to_dict(existing_item)
            else:
                existing_item = BizExamGradingStandardItem(
                    standard_id=standard.standard_id,
                    subject_id=subject_id,
                    exam_id=exam_id,
                    creator_id=int(user["user_id"]),
                    question_no=item["question_no"],
                    question_type=item["question_type"],
                    mcp_service_id=item["mcp_service_id"],
                    mcp_service_name=item["mcp_service_name"],
                    question_text=item["question_text"],
                    reference_answer=item["reference_answer"],
                    grading_criteria=item["grading_criteria"],
                    question_version_no=item["question_version_no"],
                    source_standard_version_no=item["source_standard_version_no"],
                    mcp_params=item["mcp_params"],
                    max_score=item.get("max_score"),
                    remark=item.get("remark"),
                )
                db.add(existing_item)
                db.flush()
                item_dict = _grading_standard_item_to_dict(existing_item)

            item_dict["source_standard_version_no"] = item_dict.get("source_standard_version_no") or item["source_standard_version_no"]
            resolved_items.append(item_dict)
            summary_items.append({
                "question_no": item_dict["question_no"],
                "item_id": item_dict["item_id"],
                "question_version_no": item_dict["question_version_no"],
                "source_standard_version_no": item_dict.get("source_standard_version_no"),
            })

        standard.standard_items = summary_items
        standard._resolved_standard_items = resolved_items
        db.commit()
        db.refresh(standard)
        standard._resolved_standard_items = resolved_items
        result = _grading_standard_to_dict(standard)

    return success_response(result, message="grading standard saved")


async def list_grading_standard_versions(request: Request):
    """获取考试下所有阅卷标准版本，用于组装阅卷模板。"""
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

        standards = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
            .order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])

    payload = [_grading_standard_to_dict(standard) for standard in standards]
    # 列表页摘要模式（?summary=1）：剥离题干/参考答案/评分细则长文本与结构
    # 快照，仅保留题号、题型、分值等轻量字段；默认（不带 summary）仍返回
    # 全量字段，标准编辑器与详情弹窗不受影响，详情由前端按需重新拉取。
    if str(request.query_params.get("summary") or "").strip().lower() in {"1", "true", "yes"}:
        summary_text_fields = {"question_text", "reference_answer", "grading_criteria"}
        for standard_payload in payload:
            standard_payload.pop("paper_structure_json", None)
            standard_payload["standard_items"] = [
                {key: value for key, value in item.items() if key not in summary_text_fields}
                for item in standard_payload.get("standard_items") or []
            ]
    return success_response(payload)


async def update_grading_standard(request: Request):
    """Update one complete grading-standard version without creating a new version."""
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
        standard_id = int(request.path_params["standard_id"])
        data = await request.json()
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷标准ID不正确", code=400, http_status_code=400)
    except Exception:
        return error_response("阅卷标准内容格式不正确", code=400, http_status_code=400)

    standard_items = data.get("standard_items")
    if not isinstance(standard_items, list) or not standard_items:
        return error_response("至少需要一道阅卷标准题目", code=400, http_status_code=400)
    try:
        normalized_items = [_normalize_standard_item_payload(item, index) for index, item in enumerate(standard_items, 1)]
    except ValueError as exc:
        return error_response(str(exc), code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权修改", code=404, http_status_code=404)

        # 覆盖保存（版本不变）时同样吸收教师修改后的结构快照：
        # 加题/改题干要同步进快照，答案抽取/试阅/评阅等下游页面以快照为结构来源
        _ensure_grading_standard_structure_column()
        snapshot = data.get("paper_structure_json") if isinstance(data.get("paper_structure_json"), dict) else None
        if snapshot is not None and snapshot.get("大题"):
            standard.paper_structure_json = snapshot

        current_items = db.execute(select(BizExamGradingStandardItem).where(
            BizExamGradingStandardItem.standard_id == standard_id,
            BizExamGradingStandardItem.subject_id == subject_id,
            BizExamGradingStandardItem.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
        )).scalars().all()
        current_by_id = {item.item_id: item for item in current_items}
        current_by_question = {item.question_no: item for item in current_items}
        keep_ids = set()
        summaries = []
        resolved = []
        for item in normalized_items:
            row = current_by_id.get(item.get("item_id")) or current_by_question.get(item["question_no"])
            if row:
                row.question_no = item["question_no"]
                row.question_type = item["question_type"]
                row.mcp_service_id = item["mcp_service_id"]
                row.mcp_service_name = item["mcp_service_name"]
                row.question_text = item["question_text"]
                row.reference_answer = item["reference_answer"]
                row.grading_criteria = item["grading_criteria"]
                row.question_version_no = item["question_version_no"]
                row.source_standard_version_no = standard.version_no
                row.mcp_params = item["mcp_params"]
                row.max_score = item["max_score"]
                row.remark = item["remark"]
            else:
                row = BizExamGradingStandardItem(
                    standard_id=standard_id, subject_id=subject_id, exam_id=exam_id,
                    creator_id=int(user["user_id"]), question_no=item["question_no"],
                    question_type=item["question_type"], mcp_service_id=item["mcp_service_id"],
                    mcp_service_name=item["mcp_service_name"], question_text=item["question_text"],
                    reference_answer=item["reference_answer"], grading_criteria=item["grading_criteria"],
                    question_version_no=item["question_version_no"], source_standard_version_no=standard.version_no,
                    mcp_params=item["mcp_params"], max_score=item["max_score"], remark=item["remark"],
                )
                db.add(row)
                db.flush()
            keep_ids.add(row.item_id)
            item_data = _grading_standard_item_to_dict(row)
            summaries.append({"question_no": row.question_no, "item_id": row.item_id,
                              "question_version_no": row.question_version_no,
                              "source_standard_version_no": row.source_standard_version_no})
            resolved.append(item_data)
        for item in current_items:
            if item.item_id not in keep_ids:
                db.delete(item)
        standard.standard_items = summaries
        standard._resolved_standard_items = resolved
        db.commit()
        db.refresh(standard)
        standard._resolved_standard_items = resolved
        result = _grading_standard_to_dict(standard)
    return success_response(result, message="阅卷标准已更新", code=0)


async def delete_grading_standard(request: Request):
    """Delete one complete standard version when no grading data depends on it.

    ?cascade=true：按考试级联删除全部标准版本。各版本的题目行是独立存储的，
    “复用”只是 item_id 值层面的共享——单版本删除会因共享 item 被拒，而版本链
    互相复用时谁也删不掉（死锁）。级联模式跳过该校验并清理该考试下的全部版本，
    但仍受两道保护：
    1. 任一待删版本存在阅卷记录 → 拒绝并列出版本（阅卷数据不静默清除）；
    2. 教师自建模板引用待删版本 → 拒绝并列出模板；系统模板
       （__system_standard_*，创建任务时的内部兼容数据，按需自动重建）
       随标准一并清理——单版本删除遇到系统模板引用时同样自动清理，
       避免“请先删除相关模板”对教师成为死胡同。
    """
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
        standard_id = int(request.path_params["standard_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷标准ID不正确", code=400, http_status_code=400)
    cascade = str(request.query_params.get("cascade") or "").strip().lower() in {"1", "true", "yes"}

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权删除", code=404, http_status_code=404)

        # 级联模式：待删集合 = 该考试下全部标准版本；否则仅目标版本
        targets = [standard]
        if cascade:
            targets = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            ).order_by(BizExamGradingStandard.version_no.desc())).scalars().all()

        # 阅卷记录检查：任何待删版本有记录都拒绝，阅卷数据不做静默清除
        blocked_records = []
        for target in targets:
            if db.execute(select(BizLocalGradingRecord.record_id).where(
                BizLocalGradingRecord.standard_id == target.standard_id
            ).limit(1)).first():
                blocked_records.append(target)
        if blocked_records:
            detail = "、".join(f"V{int(target.version_no or 0)}(ID {target.standard_id})" for target in blocked_records)
            return error_response(f"以下标准版本已有阅卷记录，不能删除：{detail}", code=409, http_status_code=409)

        # 模板检查：系统模板（__system_standard_*）随标准自动清理；
        # 教师自建模板引用待删版本时拒绝并列出模板名
        templates = db.execute(select(BizExamGradingTemplate).where(
            BizExamGradingTemplate.subject_id == subject_id,
            BizExamGradingTemplate.exam_id == exam_id,
            _record_access_condition(BizExamGradingTemplate, user["user_id"]),
        )).scalars().all()
        target_ids = {int(target.standard_id) for target in targets}
        system_templates = []
        blocked_templates = []
        for template in templates:
            referenced = any(int(item.get("standard_id") or 0) in target_ids
                             for item in _ensure_list_payload(template.template_items) if isinstance(item, dict))
            if not referenced:
                continue
            if str(template.template_name or "").startswith("__system_standard_"):
                system_templates.append(template)
            else:
                blocked_templates.append(template)
        if blocked_templates:
            detail = "、".join(str(template.template_name) for template in blocked_templates)
            return error_response(f"以下阅卷模板引用了待删标准，请先删除相关模板：{detail}", code=409, http_status_code=409)

        # item 复用校验：仅单版本删除保留。级联模式连全部版本一起删，不存在复用问题
        if not cascade:
            item_ids = {int(item.get("item_id")) for item in _ensure_list_payload(standard.standard_items)
                        if isinstance(item, dict) and item.get("item_id")}
            other_standards = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id != standard_id,
            )).scalars().all()
            if any(any(int(item.get("item_id") or 0) in item_ids for item in _ensure_list_payload(other.standard_items) if isinstance(item, dict)) for other in other_standards):
                return error_response("该标准题目已被其他版本复用，不能删除此版本", code=409, http_status_code=409)

        # 题目行必须先于标准行删除：两个模型之间没有 relationship 声明，
        # SQLAlchemy 不会按外键拓扑排序，直接 db.delete 会先发标准行的
        # DELETE 触发外键 1451（题目表引用 standard_id）。这里用批量
        # DELETE 语句立即执行题目行删除，再删标准行；系统模板一并清理。
        # 响应值在 commit 前捕获（commit 会过期 ORM 实例）。
        deleted_template_ids = [int(template.template_id) for template in system_templates]
        for template in system_templates:
            db.delete(template)
        deleted_standard_ids = []
        for target in targets:
            db.execute(delete(BizExamGradingStandardItem).where(
                BizExamGradingStandardItem.standard_id == target.standard_id,
                BizExamGradingStandardItem.subject_id == subject_id,
                BizExamGradingStandardItem.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
            ))
            db.delete(target)
            deleted_standard_ids.append(int(target.standard_id))
        db.commit()
    message = f"阅卷标准已级联删除（共 {len(deleted_standard_ids)} 个版本）" if cascade else "阅卷标准已删除"
    return success_response({
        "standard_id": standard_id,
        "cascade": cascade,
        "deleted_standard_ids": deleted_standard_ids,
        "deleted_template_ids": deleted_template_ids,
    }, message=message, code=0)


async def exam_grading_standards(request: Request):
    if request.method == "GET":
        return await get_latest_grading_standard(request)
    if request.method == "POST":
        return await create_grading_standard(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)
