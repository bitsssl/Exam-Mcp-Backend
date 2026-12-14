"""教师评分工作台评分结果处理（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：分数钳制与交接包结果归一化、题号匹配/评语过滤/小题归属、
第三大题选做收口、正式分写回考生 JSON、本地评分记录保存、
数据库第四大题“二选一”收口。
"""
import re
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm.attributes import flag_modified

from app.models.exam.biz_models import (
    BizExamGradingStandard,
    BizLocalExamPackage,
    BizLocalGradingRecord,
)
from app.services.teacher_scoring.access import _record_access_condition
from app.services.teacher_scoring.common import (
    _extract_needs_review,
    _extract_result_comment,
    _extract_result_score,
    _parse_result_json,
    _question_no_from_label,
    _to_decimal_or_none,
    _to_int_or_none,
    _to_result_score,
)


def _clamp_score_result(result, max_score, multi_service=False):
    if max_score is None or not isinstance(result, dict):
        return result

    score_data = result.get("score_data")
    target = score_data if isinstance(score_data, dict) else result
    if not isinstance(target, dict):
        return result

    for field in ("max_score", "full_score", "total_possible_score", "total_full_score"):
        target[field] = max_score
    result["max_score"] = max_score

    score_field = None
    if "total_score" in target:
        score_field = "total_score"
    elif "score" in target:
        score_field = "score"
    if score_field is None:
        return result

    try:
        score = float(target.get(score_field))
    except (TypeError, ValueError):
        return result

    # 多服务分工评阅时各服务按评分标准中自己部分的满分评分，
    # 不按题目总满分截断，由前端汇总求和。
    if multi_service:
        return result

    if score > max_score:
        target[score_field] = max_score
        target["score_adjusted"] = True
        target["score_adjust_reason"] = "模型返回分数超过本题满分，系统已按满分截断"

    return result


def _normalize_handoff_scoring_result(result):
    """Keep handoff failures and manual reviews out of automatic score totals."""
    if not isinstance(result, dict):
        return result
    grading = result.get("grading")
    forensics = result.get("forensics")
    score_data = result.get("score_data")
    failed = (
        result.get("status") == "error"
        or result.get("score_error")
        or (isinstance(grading, dict) and
            (grading.get("status") == "error" or grading.get("score_error")))
        or (isinstance(forensics, dict) and forensics.get("decision") == "parse_error")
    )
    manual = result.get("status") == "manual" or result.get("part3_manual")
    if not failed and not manual:
        return result
    if failed:
        result["status"] = "error"
        result["score_error"] = True
    else:
        result["status"] = "manual"
        result["part3_manual"] = True
    for target in (result, score_data, grading):
        if isinstance(target, dict):
            target.pop("score", None)
            target.pop("total_score", None)
    if isinstance(score_data, dict):
        score_data["status"] = result["status"]
        if failed:
            score_data["score_error"] = True
    return result


def _normalize_result_question_no(value):
    text = str(value or "").strip()
    if text.upper().startswith("Q"):
        text = text[1:].strip()
    return text


# 部分大题级评分模块（如“数据库第四大题评分”）按“得分点名称”返回各小题分数，
# 这里维护得分点名称 -> 小题题号的映射，供小题结果提取时匹配。
_RESULT_KEY_QUESTION_ALIASES = {
    "新建项目与界面设计": "4.1",
    "数据库连接与顾客下拉列表": "4.2",
    "顾客订单查询显示": "4.3",
    "新增消费券与清空控件": "4.4",
    "退出系统": "4.5",
    "创建模块与三个页面": "4.6",
    "添加数据与截图": "4.7",
    "订单管理页面查询功能": "4.8",
    "拷贝views文件夹": "4.9",
}


def _result_key_matches_question(key, question_no, index=None, exact_only=False):
    normalized_key = _normalize_result_question_no(key)
    normalized_question_no = _normalize_result_question_no(question_no)
    if not normalized_key or not normalized_question_no:
        return False
    if normalized_key == normalized_question_no:
        return True
    alias_question_no = _RESULT_KEY_QUESTION_ALIASES.get(
        re.sub(r"\s+", "", str(key or ""))
    )
    if alias_question_no and alias_question_no == normalized_question_no:
        return True
    # exact_only：只认“键就是本题题号”的显式细分。数媒类服务评单道小题时
    # 返回的是本题全部采分点（键如 “1-新建多轨会话”），若按序号前缀猜测
    # 归属，会把第一个采分点的 “N/M” 当成小题总分，分数与评语都会错。
    if exact_only:
        return False
    question_parts = normalized_question_no.split(".", 1)
    sub_no = question_parts[1] if len(question_parts) > 1 else question_parts[0]
    ordinal = str(index + 1) if isinstance(index, int) and index >= 0 else sub_no
    lowered_key = normalized_key.lower().replace(" ", "")
    if normalized_key == sub_no or lowered_key in {
        ordinal,
        f"小题{ordinal}",
        f"子题{ordinal}",
        f"第{ordinal}小题",
        f"第{ordinal}题",
        f"question{ordinal}",
        f"subquestion{ordinal}",
        f"item{ordinal}",
    }:
        return True
    # “2.1”这类本身就是小题题号的键只能精确匹配（相等已在上方判定）：
    # 序号前缀兜底是为 “2-海报”等“序号+分隔符+文字标签”的键准备的，
    # 不能让同一大题下的其他小题串题——提取 2.2 时 “2.1” 按序号 2 + "."
    # 分隔符命中兜底，两道小题会拿到同一份结果/评语
    if re.fullmatch(r"\d+\.\d+", normalized_key) and normalized_key != normalized_question_no:
        return False
    # 设计类服务的结果键以小题序号开头（如 “1-设计说明”“2-海报”）：
    # 序号 + 分隔符开头即视为该小题的结果键（值形如 “4.5/8”）
    if ordinal and re.match(rf"^{re.escape(ordinal)}\s*[-－.、·：:)）]", normalized_key):
        return True
    return False


def _is_fraction_only_comment(value):
    """形如 “2/10” 的比例文本是分数摘要，不是评语。"""
    text = str(value or "").strip()
    return bool(re.fullmatch(r"-?\d+(?:\.\d+)?\s*/\s*-?\d+(?:\.\d+)?", text))


_SUB_REVIEW_ITEM_PREFIX_RE = re.compile(r"^(?P<qno>\d+(?:\.\d+)?)\s*(?:[：:]\s*|\s)")


def _filter_review_items_for_question(review: str, question_no) -> str:
    """按小题题号前缀拆分父信封的复核总结。

    表格作答类服务（模块 36 等）把整题的复核条目按所属小题加前缀
    （"4.1：设计说明…"、"4.2：图片…"），平台按小题保存记录时只保留
    本题前缀的条目——4.1 的复核不串到 4.2，反之亦然。条目均无前缀
    （旧版信封/整题通用提示）时保持原样挂到每道小题，兼容既有行为。

    条目分隔符兼容半角/全角分号（服务信封 review_summary 用半角"；"混用）；
    条目内部含分号产生的"无前缀片段"续接到上一条，不丢失内容；
    无前缀的整题通用条目挂到每道小题。
    """
    text = str(review or "")
    fragments = [fragment.strip() for fragment in re.split(r"[;；]", text) if fragment.strip()]
    if not fragments:
        return text.strip()
    items: list[dict] = []
    for fragment in fragments:
        matched_prefix = _SUB_REVIEW_ITEM_PREFIX_RE.match(fragment)
        if matched_prefix:
            items.append({"qno": matched_prefix.group("qno"), "text": fragment})
        elif items:
            items[-1]["text"] += "；" + fragment
        else:
            items.append({"qno": None, "text": fragment})
    prefixed = [item for item in items if item["qno"]]
    if not prefixed:
        return text.strip()
    target = str(question_no or "").strip()
    if not target:
        return text.strip()
    matched = [
        item["text"] for item in items
        if item["qno"] is None or item["qno"] == target
    ]
    return "；".join(matched)


def _filter_comment_for_question(comment: str, question_no) -> str:
    """按小题题号前缀拆分整题评语（机制同 _filter_review_items_for_question）。

    数媒类评分服务的整题信封把扣分评语按所属小题加前缀（"4.1：字数…扣1分"、
    "4.2：海报视觉…"），平台按小题保存记录时只保留本题前缀的行——4.1 的扣分
    评语不串到 4.2，反之亦然；4.2 满分没有扣分行时评语为空（评语只列扣分项）。
    无前缀行（整题通用说明/旧版信封）保持挂到每道小题；全部行都没有前缀时
    整段原样保留，兼容既有行为。
    """
    text = str(comment or "")
    lines = [line.strip() for line in text.split("\n") if line.strip()]
    if not lines:
        return text.strip()
    items: list[dict] = []
    for line in lines:
        matched = _SUB_REVIEW_ITEM_PREFIX_RE.match(line)
        if matched:
            items.append({"qno": matched.group("qno"), "text": line})
        elif items:
            items[-1]["text"] += "\n" + line
        else:
            items.append({"qno": None, "text": line})
    prefixed = [item for item in items if item["qno"]]
    if not prefixed:
        return text.strip()
    target = str(question_no or "").strip()
    if not target:
        return text.strip()
    matched = [
        item["text"] for item in items
        if item["qno"] is None or item["qno"] == target
    ]
    return "\n".join(matched)


def _attach_parent_comment(sub_result, parent_result, question_no=None):
    """小题结果缺文字评语时回退整题评语，并透传复核总结。

    数媒类评分服务把评语放在信封的 score_data.comments（整题一份文字评语），
    按 “N/M” 比例提取出的子题结果只带分数；整题评语描述的正是本次服务
    评分的得分依据，回退给该小题展示，避免详情页出现“暂无评语”。
    review_summary（复核内容汇总）同理透传，并按小题题号前缀拆分：
    4.1 的复核条目只挂 4.1，4.2 的只挂 4.2。
    """
    if not isinstance(sub_result, dict):
        return sub_result
    existing = _extract_result_comment(sub_result)
    has_sub_comment = bool(existing and not _is_fraction_only_comment(existing))
    if isinstance(parent_result, dict):
        target_no = str(question_no or "").strip()
        if not has_sub_comment:
            raw_parent_deductions = parent_result.get("deductions")
            if not raw_parent_deductions and isinstance(parent_result.get("forensics"), dict):
                # 数媒创意设计（模块36）等编排信封把按题标注的 deductions 放在 forensics.deductions 下
                raw_parent_deductions = parent_result["forensics"].get("deductions")
            parent_deductions = [
                d for d in (raw_parent_deductions or [])
                if isinstance(d, dict)
            ]
            # 编排类信封（模块29/36等）的扣分项带 question_no 或 item 字段（"2.1"/"4.2"），
            # 单题简答信封（模块12）的扣分项与 sub_result 同用 "Q1" 标记：同时按小题题号与
            # sub_result["item"] 匹配；个别扣分项漏写题号字段时，从 reason 开头的题号前缀
            # （如 "2.1 未能取证…"）推断归属，避免某道小题的扣分评语串到另一道小题。
            def _deduction_item_key(deduction: dict) -> str:
                explicit_qno = str(deduction.get("question_no") or "").strip()
                if explicit_qno:
                    return _normalize_result_question_no(explicit_qno)
                explicit = str(deduction.get("item") or "").strip()
                if explicit:
                    return explicit
                reason_text = str(deduction.get("reason") or "").strip()
                prefix_match = re.match(r"^(?:Q)?(\d+\.\d+)(?=[\s:：，,、]|$)", reason_text, flags=re.IGNORECASE)
                return prefix_match.group(1) if prefix_match else ""

            def _format_deduction_line(deduction: dict) -> str:
                reason = str(deduction.get("reason") or "").strip()
                if not reason:
                    return ""
                deduct_val = deduction.get("deduct")
                if deduct_val is not None and "扣" not in reason:
                    try:
                        num = float(deduct_val)
                        if num > 0:
                            return f"{reason}：扣{num:g}分"
                    except (TypeError, ValueError):
                        pass
                return reason

            sub_item_key = str(sub_result.get("item") or "").strip()
            allowed_item_keys = {key for key in (target_no, sub_item_key) if key}
            marked_deductions = [d for d in parent_deductions if _deduction_item_key(d)]
            item_deductions = [
                d for d in parent_deductions
                if _deduction_item_key(d) in allowed_item_keys
            ] if allowed_item_keys else []
            if marked_deductions:
                sub_comment = "\n".join(
                    line for d in item_deductions
                    if (line := _format_deduction_line(d))
                )
                if sub_comment:
                    sub_result["comment"] = sub_comment
            else:
                parent_comment = _extract_result_comment(parent_result)
                if parent_comment and not _is_fraction_only_comment(parent_comment):
                    # 整题评语按小题题号前缀拆分：4.1 的扣分评语只挂 4.1，
                    # 4.2 满分无扣分行时不挂评语（评语只列扣分项）
                    filtered_comment = _filter_comment_for_question(parent_comment, question_no)
                    if filtered_comment:
                        sub_result["comment"] = filtered_comment
        review = str(parent_result.get("review_summary") or "").strip()
        if not review and isinstance(parent_result.get("needs_review"), list):
            # 编排类信封（模块29等）的复核条目在 needs_review 列表里
            # （模块36等是 review_summary 字符串，两者互为补充）
            review = "；".join(
                str(entry or "").strip()
                for entry in parent_result["needs_review"]
                if str(entry or "").strip()
            )
        if review and not str(sub_result.get("review_summary") or "").strip():
            sub_summary = _filter_review_items_for_question(review, question_no)
            if sub_summary:
                sub_result["review_summary"] = sub_summary
                # 复核标志与复核总结同源：本题分到了复核条目才置 needs_review。
                # 父信封的标志属于整题——4.1 满分、复核条目全在 4.2 时，
                # 4.1 不应带上 needs_review=1（否则会出现"有标志无内容"
                # 的不一致记录，导出 JSON/复核面板口径错乱）。
                parent_needs_review = parent_result.get("needs_review")
                if parent_needs_review and not sub_result.get("needs_review"):
                    # 编排信封的 needs_review 是条目列表：归一成 0/1 标志
                    sub_result["needs_review"] = (
                        1 if isinstance(parent_needs_review, list) else parent_needs_review
                    )
                # 识别失败（status=error）的小题没有扣分项、评语为空：
                # 分到本题的复核条目正是这道题为何 0 分的说明，作为评语展示，
                # 避免详情页出现"0 分 + 暂无评语"看不出原因
                if (
                    not str(sub_result.get("comment") or "").strip()
                    and str(sub_result.get("status") or "").strip().lower() == "error"
                ):
                    sub_result["comment"] = sub_summary
    return sub_result


# 三选一路由（模块37）识别出的子题 -> 小题题面关键词。
# 平台按小题独立调用路由服务，同一考生的每道小题都会路由到考生实际
# 作答的那个子题；用关键词判断当前小题是否就是被选中的子题。
_PART3_SUBJECT_KEYWORDS = {
    "animate": ("animate", "二维动画", "flash", "fla"),
    "max3d": ("3dsmax", "3ds max", "3dmax", "max3d", "三维动画"),
    "unity": ("unity",),
}


def _part3_subject_matches(subject, text):
    """判断小题题面是否属于路由识别出的三选一子题。"""
    normalized = re.sub(r"\s+", "", str(text or "")).lower()
    if not normalized:
        return False
    for keyword in _PART3_SUBJECT_KEYWORDS.get(str(subject or "").strip().lower(), ()):
        if re.sub(r"\s+", "", keyword).lower() in normalized:
            return True
    return False


def _part3_unselected_result(question_no, subject, label, max_score):
    """三选一中未被选中的小题：记 0 分并写明原因，不携带选中子题的评语。"""
    return {
        "question_no": str(question_no or "").strip(),
        "score": 0,
        "max_score": max_score,
        "comment": f"考生未选择本题（三选一，实际作答：{label or subject}），本题不计分。",
        "part3_unselected": True,
    }


def _apply_part3_subject_selection(result, question_no, question_text):
    """三选一路由结果只属于被选中的那道小题。

    模块37按考生答案文件识别实际选择的子题（信封 part3_subject /
    part3_subject_label），同一考生的每道小题独立调用都会得到同一个
    子题的结果。未选中的小题不得展示选中子题的分数与评语（串题），
    改记 0 分并写明未选择；选中的小题保留整题信封（总分与评语）。
    路由未识别出子题（part3_subject 为空，如三题都未提交）时不处理。
    """
    if not isinstance(result, dict):
        return result
    subject = str(result.get("part3_subject") or "").strip().lower()
    if not subject:
        return result
    if _part3_subject_matches(subject, question_text):
        return result
    label = str(result.get("part3_subject_label") or "").strip()
    return _part3_unselected_result(question_no, subject, label, result.get("max_score"))


def _extract_sub_question_result(result, question_no, index=None, total_count=None, exact_only=False):
    """从一次大题评分结果中取出指定小题结果，兼容常见 MCP 返回结构。

    exact_only=True 时只认“键/条目就是本题题号”的显式细分（单题评分路径用），
    不做序号前缀猜测；没有显式细分时落到函数末尾原样返回整题结果。
    """
    normalized = _parse_result_json(result)
    if isinstance(normalized, dict) and normalized.get("status") in {"error", "manual"}:
        return normalized
    target_question_no = _normalize_result_question_no(question_no)
    if not target_question_no:
        return normalized

    def from_mapping(mapping):
        if not isinstance(mapping, dict):
            return None
        fraction_result = None
        for key, value in mapping.items():
            if _result_key_matches_question(key, target_question_no, index=index, exact_only=exact_only):
                parsed_value = _parse_result_json(value)
                if isinstance(parsed_value, str):
                    # 形如 “2分 - 具体解析”或“6.5/8”的字符串得分，包装成统一结构
                    score_match = re.match(r"\s*(\d+(?:\.\d+)?)\s*分", parsed_value)
                    if score_match:
                        return {
                            "score": float(score_match.group(1)),
                            "comment": parsed_value,
                        }
                    fraction_match = re.fullmatch(
                        r"\s*(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)", parsed_value
                    )
                    if fraction_match:
                        fraction_result = {
                            "score": float(fraction_match.group(1)),
                            # 该小题在服务评分标准里的满分（分母），供记录满分使用
                            "max_score": float(fraction_match.group(2)),
                            "comment": None,
                        }
                        continue
                if isinstance(parsed_value, dict) and re.fullmatch(
                    r"-?\d+(?:\.\d+)?\s*/\s*-?\d+(?:\.\d+)?",
                    str(_extract_result_comment(parsed_value) or "").strip(),
                ):
                    score = _extract_result_score(parsed_value)
                    if score is not None:
                        fraction_result = dict(parsed_value)
                        fraction_result["comment"] = None
                        continue
                return parsed_value

        # Some grading services split one sub-question into score points and
        # return keys such as ``Q1.1(1)`` / ``Q1.1(2)``. Treat these as parts of
        # the requested question, then combine their scores instead of falling
        # back to the parent result (which would lose the sub-question score).
        compact_target = re.sub(r"\s+", "", target_question_no)
        component_pattern = re.compile(
            rf"^(?:q)?{re.escape(compact_target)}[\(\[（【]\d+[\)\]）】]$",
            flags=re.IGNORECASE,
        )
        component_values = [
            (key, _parse_result_json(value))
            for key, value in mapping.items()
            if component_pattern.fullmatch(re.sub(r"\s+", "", str(key or "")))
        ]
        if component_values:
            component_scores = []
            component_comments = []
            for _, component in component_values:
                score = None
                comment = None
                if isinstance(component, dict):
                    score = _extract_result_score(component)
                    comment = _extract_result_comment(component)
                elif isinstance(component, (int, float)) and not isinstance(component, bool):
                    score = _to_result_score(component)
                elif isinstance(component, str):
                    score_match = re.match(r"\s*(-?\d+(?:\.\d+)?)\s*分", component)
                    fraction_match = re.match(
                        r"\s*(-?\d+(?:\.\d+)?)\s*/\s*\d+(?:\.\d+)?",
                        component,
                    )
                    if score_match:
                        score = _to_decimal_or_none(score_match.group(1))
                    elif fraction_match:
                        score = _to_decimal_or_none(fraction_match.group(1))
                    if not fraction_match:
                        comment = component.strip() or None
                if score is not None:
                    component_scores.append(score)
                if comment:
                    component_comments.append(comment)

            combined = {
                "question_no": target_question_no,
                "comment": "\n".join(component_comments) or None,
            }
            # Only sum when every returned part has a numeric score. A partial
            # sum would look like a complete grade while silently omitting a
            # component whose response could not be interpreted.
            if len(component_scores) == len(component_values):
                combined["score"] = sum(component_scores)
            return combined

        for key in ("results", "question_results", "scores", "score_data", "data", "result"):
            value = _parse_result_json(mapping.get(key))
            if isinstance(value, dict):
                matched = from_mapping(value)
                if matched is not None:
                    return matched
            if isinstance(value, list):
                matched = from_list(value)
                if matched is not None:
                    return matched
        for key in ("sub_questions", "questions", "items", "details"):
            value = _parse_result_json(mapping.get(key))
            if isinstance(value, list):
                matched = from_list(value)
                if matched is not None:
                    return matched
        return fraction_result

    def item_question_no(item):
        if not isinstance(item, dict):
            return ""
        # "item" 是编排类信封（模块29等）items 条目的小题题号键；
        # 放在最后：条目同时带 question_no 等显式键时以显式键为准
        for key in ("question_no", "questionNo", "no", "qid", "label", "question_label", "item"):
            value = item.get(key)
            if value:
                return _normalize_result_question_no(value)
        return ""

    def from_list(items):
        if not isinstance(items, list):
            return None
        for item in items:
            parsed_item = _parse_result_json(item)
            if isinstance(parsed_item, dict) and _result_key_matches_question(
                item_question_no(parsed_item),
                target_question_no,
                index=index,
                exact_only=exact_only,
            ):
                return parsed_item
        # 创意海报/设计类服务的 details 明细按小题序号开头（“1-设计说明…”
        # “2-海报…”），按序号归集同一小题的多条明细：得分求和、说明合并。
        # 放在位置兜底之前：明细可能有多条同序号项，按位置取会拿错小题。
        ordinal_match = from_details_by_ordinal(items)
        if ordinal_match is not None:
            return ordinal_match
        if total_count == 1 and len(items) == 1:
            return _parse_result_json(items[0])
        if index is not None and 0 <= index < len(items):
            parsed_item = _parse_result_json(items[index])
            if isinstance(parsed_item, dict):
                return parsed_item
        return None

    def from_details_by_ordinal(items):
        """新版创意海报/设计类服务把整道大题的得分点放在 details 里，
        每项 step 以小题序号开头（如 “1-设计说明…”“2-海报…”）。
        按序号前缀归集同一小题的多条明细：得分求和、说明合并；
        归集不到（该小题无明细）返回 None，由调用方按大题级结果兜底。"""
        if exact_only:
            # 序号前缀归属属于猜测（数媒服务的采分点明细同样以序号开头），
            # 单题路径不做这种猜测，交由调用方按整题结果兜底。
            return None
        if index is not None:
            if index < 0:
                return None
            ordinal = index + 1
        else:
            question_parts = target_question_no.split(".", 1)
            ordinal = question_parts[1] if len(question_parts) > 1 else ""
            if not ordinal:
                return None
        matched_items = []
        for item in items:
            parsed_item = _parse_result_json(item)
            if not isinstance(parsed_item, dict):
                continue
            step_text = str(parsed_item.get("step") or parsed_item.get("name") or "").strip()
            if not re.match(rf"^{ordinal}\s*[-－.、·：:）)]", step_text):
                continue
            matched_items.append(parsed_item)
        if not matched_items:
            return None
        combined_score = 0.0
        has_score = False
        comments = []
        for parsed_item in matched_items:
            score = _extract_result_score(parsed_item)
            if score is not None:
                combined_score += float(score)
                has_score = True
            step_text = str(parsed_item.get("step") or "").strip()
            reason = str(parsed_item.get("reason") or "").strip()
            comments.append(f"{step_text}：{reason}" if reason else step_text)
        combined = {
            "question_no": target_question_no,
            "comment": "\n".join(comments) or None,
        }
        if has_score:
            combined["score"] = round(combined_score, 2)
        return combined

    matched = None
    if isinstance(normalized, dict):
        matched = from_mapping(normalized)
    elif isinstance(normalized, list):
        matched = from_list(normalized)
    if matched is not None:
        return _attach_parent_comment(matched, normalized, question_no=target_question_no)

    if total_count == 1:
        # 没有按题号细分的整题结果：服务评的就是本题本身，
        # 整题总分/评语直接可用（score_data.total_score / score_data.comments）。
        return _attach_parent_comment(normalized, normalized, question_no=target_question_no)
    return {
        "question_no": target_question_no,
        "raw_major_result": normalized,
        "extract_error": "未在大题评分结果中匹配到该小题题号",
    }


def _extract_score_point_for_question(result, question_no, max_score=None):
    """单题评分时从整题结果中提取该小题的得分点。

    大题级评分服务（如创意设计海报评分）无论评哪一小问都返回整道大题的
    结果（含各得分点分数）。单题接口（question_no 形如 "4.1"）只取按题号
    精确匹配（exact_only）的本小问结果，否则整题总分会原样记到每个小问
    头上、总分翻倍。

    数媒类服务（音频/图像/动画/海报等）评单道小题时返回的是本题整题信封：
    score_data.results 里是本题全部采分点（键如 “1-新建多轨会话”），
    score_data.total_score/comments 是本题总分与评语。这类结果没有按题号
    的细分，原样透传，由记录保存直接读取整题总分与评语——不能按序号
    前缀猜测归属，否则会把第一个采分点的 “N/M” 当成小题总分，
    且评语（score_data.comments）会丢失（详情页显示“暂无评语”）。
    """
    normalized = _normalize_result_question_no(question_no)
    if "." not in normalized:
        return result
    extracted = _extract_sub_question_result(
        result, question_no, index=None, total_count=1, exact_only=True
    )
    if isinstance(extracted, dict) and extracted.get("extract_error"):
        return result
    return _clamp_score_result(extracted, max_score)


def _set_formal_score_on_student_json(
    local_package: BizLocalExamPackage,
    *,
    student_no: str,
    question_no: str,
    score,
    comment: str | None,
):
    """把正式评分结果同步回持久化学生 JSON，供详情页和再次进入时使用。"""
    students = local_package.parsed_students
    if not isinstance(students, list):
        return

    normalized_question_no = str(question_no or "").strip().upper()
    if normalized_question_no.startswith("Q"):
        normalized_question_no = normalized_question_no[1:].strip()
    question_parts = normalized_question_no.split(".", 1)
    try:
        major_index = int(question_parts[0]) - 1
        sub_index = int(question_parts[1]) - 1 if len(question_parts) > 1 else None
    except (TypeError, ValueError):
        return
    if major_index < 0 or (sub_index is not None and sub_index < 0):
        return

    def student_number(student):
        if not isinstance(student, dict):
            return ""
        return str(
            student.get("id")
            or student.get("studentId")
            or student.get("student_no")
            or student.get("studentNo")
            or ""
        ).strip()

    target_student = next(
        (
            student for student in students
            if isinstance(student, dict) and student_number(student) == str(student_no).strip()
        ),
        None,
    )
    if not isinstance(target_student, dict):
        return
    result = target_student.get("result")
    if not isinstance(result, list) or major_index >= len(result):
        return
    major = result[major_index]
    if not isinstance(major, dict):
        return

    target = major
    sub_questions = major.get("sub_question")
    if sub_index is not None and isinstance(sub_questions, list) and sub_index < len(sub_questions):
        target = sub_questions[sub_index]
    elif sub_index is not None and isinstance(sub_questions, list):
        return
    if not isinstance(target, dict):
        return

    if score is not None:
        target["score"] = score
    if comment:
        target["comment"] = comment

    def numeric(value):
        try:
            number = float(value)
            return number if number == number else None
        except (TypeError, ValueError):
            return None

    total = 0.0
    has_score = False
    for item in result:
        if not isinstance(item, dict):
            continue
        children = item.get("sub_question")
        score_items = children if isinstance(children, list) and children else [item]
        for score_item in score_items:
            if not isinstance(score_item, dict):
                continue
            value = numeric(score_item.get("score"))
            if value is not None:
                total += value
                has_score = True
    if has_score:
        target_student["total_score"] = int(total) if total.is_integer() else round(total, 2)

    # 重新赋值而不是原地修改，确保 SQLAlchemy JSON 字段检测到变化。
    # 注意：SQLAlchemy flush 时对 JSON 列按“值相等”比较新旧属性——分数
    # 写的是共享的内层 dict（同一批对象），浅拷贝列表与原值相等，UPDATE
    # 会被静默跳过（分数写回从未落库）。必须再 flag_modified 强制标记。
    local_package.parsed_students = list(students)
    flag_modified(local_package, "parsed_students")
    answer_index = local_package.answer_index
    if isinstance(answer_index, list):
        updated_index = [dict(item) if isinstance(item, dict) else item for item in answer_index]
        for item in updated_index:
            if isinstance(item, dict) and str(item.get("student_no") or "").strip() == str(student_no).strip():
                item["total_score"] = target_student.get("total_score", item.get("total_score"))
                break
        local_package.answer_index = updated_index
        flag_modified(local_package, "answer_index")


def _latest_standard_for_exam(db, subject_id, exam_id, user_id):
    return db.execute(
        select(BizExamGradingStandard)
        .where(
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user_id),
        )
        .order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
    ).scalars().first()


def _save_local_grading_record(db, *, user_id, subject_id, exam_id, local_package, payload, apply_student_json=True):
    question_no = str(payload.get("question_no") or "").strip()
    question_label = str(payload.get("question_label") or question_no or "").strip()
    if not question_no:
        question_no = _question_no_from_label(question_label)
    student_no = str(payload.get("student_no") or "").strip()
    if not student_no:
        raise ValueError("缺少学生编号")

    result = payload.get("result")
    standard_id = _to_int_or_none(payload.get("standard_id"))
    standard_version_no = _to_int_or_none(payload.get("standard_version_no"))
    if not standard_id or not standard_version_no:
        standard = _latest_standard_for_exam(db, subject_id, exam_id, user_id)
        if standard:
            standard_id = standard_id or standard.standard_id
            standard_version_no = standard_version_no or standard.version_no

    is_trial = bool(payload.get("is_trial", False))
    # 正式评阅：同一考生同一题只保留一条正式记录——重新评阅（含切换阅卷
    # 标准后重评）原地覆盖旧记录的分数/评语/标准等；试阅仍按轮次追加。
    existing = None
    if not is_trial:
        existing = db.execute(
            select(BizLocalGradingRecord)
            .where(
                BizLocalGradingRecord.local_package_id == local_package.local_package_id,
                BizLocalGradingRecord.student_no == student_no,
                BizLocalGradingRecord.question_no == question_no,
                BizLocalGradingRecord.is_trial.is_(False),
            )
            .order_by(BizLocalGradingRecord.graded_at.desc(), BizLocalGradingRecord.record_id.desc())
        ).scalars().first()

    record = existing or BizLocalGradingRecord(
        local_package_id=local_package.local_package_id,
        subject_id=subject_id,
        exam_id=exam_id,
        creator_id=int(user_id),
        package_fingerprint=local_package.package_fingerprint,
        student_no=student_no,
        question_no=question_no,
    )

    record.question_label = question_label or question_no
    record.grading_mode = str(payload.get("grading_mode") or "").strip() or None
    record.mcp_service_id = str(payload.get("mcp_service_id") or payload.get("service_uuid") or "").strip() or None
    record.mcp_service_name = str(payload.get("mcp_service_name") or "").strip() or None
    record.template_id = _to_int_or_none(payload.get("template_id"))
    record.template_name = str(payload.get("template_name") or "").strip() or None
    record.standard_label = str(payload.get("standard_label") or "").strip() or None
    record.standard_id = standard_id
    record.standard_version_no = standard_version_no
    record.question_version_no = _to_int_or_none(payload.get("question_version_no"))
    record.score = _extract_result_score(result)
    if record.score is None and not (
        isinstance(result, dict) and (
            result.get("status") in {"error", "manual"}
            or result.get("score_error") or result.get("part3_manual")
        )
    ):
        record.score = _to_decimal_or_none(payload.get("score"))
    record.max_score = _to_decimal_or_none(payload.get("max_score"))
    # 复核信号与复核总结（对接评分服务信封的 needs_review / review_summary 字段，
    # v1.0.8 约定：needs_review=int 0/1，review_summary=复核内容汇总）：
    # needs_review 非空 或 没有分数（评分失败）→ 需复核(1)；教师人工复核录入 → 0。
    # 信封只给 review_summary 没给 needs_review 时（两者同源），summary
    # 非空同样代表需人工复核，避免出现"有复核内容却 needs_review=0"的记录。
    review_text = ""
    # 复核原因优先取服务信封顶层的 review_summary；小题提取失败的兜底结构
    # 把大题原始信封放在 raw_major_result 里，此时复核信息在那一层——
    # 只读顶层会把“服务返回了原因、落库后变空”的问题掩盖掉
    review_source = result if isinstance(result, dict) else {}
    if (
        not str(review_source.get("review_summary") or "").strip()
        and isinstance(review_source.get("raw_major_result"), dict)
    ):
        review_source = review_source["raw_major_result"]
    if isinstance(review_source, dict):
        review_text = str(review_source.get("review_summary") or "").strip()
    needs_review_signal = (
        _extract_needs_review(result)
        or _extract_needs_review(review_source if isinstance(review_source, dict) else None)
        or (review_text or None)
    )
    if str(payload.get("grading_mode") or "").strip() == "manual_review":
        record.needs_manual = 0
        record.needs_review = 0
    else:
        record.needs_manual = 1 if (needs_review_signal or record.score is None) else 0
        record.needs_review = 1 if (needs_review_signal or record.score is None) else 0
    # 长文本截断保护：单条记录超长会让 MySQL 报 DataError，
    # 并毒化整个事务导致同批所有评分记录一起回滚（界面显示成功但查无分数）
    def _clip_long_text(value, limit=4_000_000):
        text = str(value or "")
        return text[:limit] if len(text) > limit else (text or None)

    # 评语字段保持纯评语；复核内容单独存 review_summary 列，
    # 由完成报告/详情页/导出按字段展示，不再拼进评语文本
    record.grading_desc = _clip_long_text(str(payload.get("grading_desc") or _extract_result_comment(result) or "").strip())
    if not review_text and needs_review_signal:
        # 旧版信封没有 review_summary 时回退平台自行拼接
        review_text = needs_review_signal
        if isinstance(needs_review_signal, (list, tuple)):
            review_text = "；".join(str(item) for item in needs_review_signal if str(item).strip())
        elif isinstance(needs_review_signal, (int, float, bool)):
            # v1.0.8 信封约定：needs_review 为 0/1 开关，原因文本统一放 review_summary；
            # 纯数值开关不作为提示文本
            review_text = ""
        review_text = str(review_text).strip()
    record.review_summary = _clip_long_text(review_text) or None
    if not record.review_summary and record.needs_review:
        # 复核标志为 1 却没有任何原因时不允许留空（导出 Excel 曾出现
        # “需复核、原因为空”）：明确记录评分结果异常，附提取失败原因
        # （如有），提示评阅老师人工处理
        extract_hint = ""
        if isinstance(result, dict) and result.get("extract_error"):
            extract_hint = f"（{result.get('extract_error')}）"
        record.review_summary = (
            f"评分结果异常：服务未返回本题评分结果{extract_hint}，请人工复核"
        )
    record.question_text = _clip_long_text(str(payload.get("question_text") or "").strip())
    record.answer_text = _clip_long_text(str(payload.get("answer_text") or "").strip())
    record.image_name = str(payload.get("image_name") or "").strip() or None
    record.mcp_raw_json = result if isinstance(result, (dict, list)) else {"value": result}
    record.is_trial = is_trial

    if not existing:
        db.add(record)
    else:
        # 覆盖旧记录：刷新评分时间，保证前端"最新记录"聚合取到本次结果
        now = datetime.now()
        record.graded_at = now
        record.updated_at = now
    db.flush()
    # 批量评阅时（apply_student_json=False）跳过逐条写回：
    # 每条记录都整体重写 3MB+ 的 parsed_students JSON 列会产生
    # GB 级数据库写入，改为评完整批后一次性应用
    if apply_student_json and not is_trial:
        _set_formal_score_on_student_json(
            local_package,
            student_no=student_no,
            question_no=question_no,
            score=record.score,
            comment=record.grading_desc,
        )
    return record

# ==================== 数据库第四大题“二选一”收口 ====================
# 数据库试卷第四大题要求“任选一种应用程序开发工具”：常规工具（4.1-4.4）
# 与 KES Plus 低代码（4.5-4.8）只能计一套。平台按小题独立评分，两套记录
# 都会落库；正式评阅完成后按考生实际得分收口：取两套中得分较高的一套，
# 另一套记 0 并写明“未选择本路线”，避免同一道题两套分数相加。
_DB_Q4_ROUTE_QUESTIONS = {
    "standard": ("4.1", "4.2", "4.3", "4.4"),
    "kesplus": ("4.5", "4.6", "4.7", "4.8"),
}
_DB_Q4_ROUTE_LABELS = {
    "standard": "常规开发工具",
    "kesplus": "KES Plus 低代码开发工具",
}


def _database_q4_route_zero_comment(route: str) -> str:
    return (
        "第四大题二选一：考生未选择%s路线，本题不计分。"
        % _DB_Q4_ROUTE_LABELS.get(route, route)
    )


def _apply_database_q4_route_selection(db, local_package, student_no):
    """把数据库第四大题两套小题收口为考生实际选择的一套。

    仅当同一考生同时存在 4.1-4.4（常规）与 4.5-4.8（低代码）正式记录时
    才处理，避免影响其它科目。返回：
        (final_updates, zeroed)
        final_updates: 两套全部记录的最终 {student_no, question_no, score, comment}
        zeroed:        被置 0 的 (question_no, score, comment) 列表
    调用方负责提交事务并把 final_updates 写回考生 JSON。
    """
    if local_package is None:
        return [], []
    student_no = str(student_no or "").strip()
    if not student_no:
        return [], []
    all_question_nos = (
        _DB_Q4_ROUTE_QUESTIONS["standard"]
        + _DB_Q4_ROUTE_QUESTIONS["kesplus"]
    )
    records = db.execute(
        select(BizLocalGradingRecord).where(
            BizLocalGradingRecord.local_package_id == local_package.local_package_id,
            BizLocalGradingRecord.student_no == student_no,
            BizLocalGradingRecord.is_trial.is_(False),
            BizLocalGradingRecord.question_no.in_(all_question_nos),
        )
    ).scalars().all()
    by_route = {"standard": {}, "kesplus": {}}
    for record in records:
        question_no = str(record.question_no or "").strip()
        for route, question_nos in _DB_Q4_ROUTE_QUESTIONS.items():
            if question_no in question_nos:
                by_route[route][question_no] = record
                break
    # 两套记录不齐全时不处理（例如其它科目只有 4.1/4.2）
    if not by_route["standard"] or not by_route["kesplus"]:
        return [], []

    def _route_total(route):
        return sum(float(record.score or 0) for record in by_route[route].values())

    standard_total = _route_total("standard")
    kesplus_total = _route_total("kesplus")
    if standard_total <= 0 and kesplus_total <= 0:
        # 两套都没有得分（都未提交/都判 0）时保持原样
        return [], []
    chosen = "standard" if standard_total >= kesplus_total else "kesplus"

    zeroed = []
    for route in ("standard", "kesplus"):
        if route == chosen:
            continue
        comment = _database_q4_route_zero_comment(route)
        for question_no, record in by_route[route].items():
            if (
                float(record.score or 0) == 0
                and str(record.grading_desc or "") == comment
            ):
                continue
            record.score = 0
            record.grading_desc = comment
            record.needs_manual = 0
            record.needs_review = 0
            record.review_summary = None
            zeroed.append((question_no, 0, comment))
    db.flush()

    final_updates = [
        {
            "student_no": student_no,
            "question_no": str(record.question_no or "").strip(),
            "score": (
                float(record.score) if record.score is not None else None
            ),
            "comment": record.grading_desc,
        }
        for route in ("standard", "kesplus")
        for record in by_route[route].values()
    ]
    return final_updates, zeroed


def _patch_q4_route_results(results, zeroed_map):
    """把二选一收口后置 0 的小题同步到本次批量评阅的返回条目。"""
    if not zeroed_map:
        return
    for item in results or []:
        if not isinstance(item, dict):
            continue
        key = (
            str(item.get("student_no") or "").strip(),
            str(item.get("question_no") or "").strip(),
        )
        if key not in zeroed_map:
            continue
        score, comment = zeroed_map[key]
        record = item.get("grading_record")
        if isinstance(record, dict):
            record["score"] = score
            record["grading_desc"] = comment
            record["needs_manual"] = 0
            record["needs_review"] = 0
            record["review_summary"] = ""
