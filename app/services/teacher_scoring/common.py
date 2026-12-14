"""教师评分工作台跨域小工具（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：响应包装、载荷解析、名称/时间/数值归一化、结果 JSON 解析与
分数/评语抽取等无 DB 依赖的通用函数。
"""
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

from starlette.responses import JSONResponse

from app.services.teacher_scoring.constants import (
    UPLOAD_FILE_CHUNK_SIZE,
    ZIP_MEMBER_BATCH_SIZE,
)
from app.utils.response import error_response


def _sanitize_storage_segment(name: Any, fallback: str) -> str:
    """存储目录段名清洗：Windows 非法字符（\\ / : * ? " < > | 等，含
    “解析于 13:21:28”里的半角冒号）替换为"-"，折叠连续分隔符并截断，
    保证完整路径不超 Windows 长度限制。"""
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', "-", str(name or "").strip())
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip(" .-")
    cleaned = cleaned[:60].rstrip(" .-")
    return cleaned or fallback


def _parsed_package_name(package_name: str, *, parsed_at: datetime | None = None) -> str:
    """为每次解析生成可区分的展示名称，保留教师上传的原始名称。"""
    base_name = str(package_name or "试卷包").strip() or "试卷包"
    timestamp = (parsed_at or datetime.now()).strftime("%Y-%m-%d %H:%M:%S")
    return f"{base_name}（解析于 {timestamp}）"


def _display_parsed_package_name(package_name: str, created_at: datetime | None) -> str:
    """兼容旧记录：列表展示时也补上该次解析时间。"""
    name = str(package_name or "试卷包").strip() or "试卷包"
    if "（解析于 " in name:
        return name
    return _parsed_package_name(name, parsed_at=created_at)


def _iter_batches(iterable, batch_size=ZIP_MEMBER_BATCH_SIZE):
    batch = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= batch_size:
            yield batch
            batch = []
    if batch:
        yield batch


async def _save_upload_file_stream(upload_file, save_path: Path):
    # Windows 260 字符路径限制：媒体类考试包自带深层自动存档（如 Adobe
    # Premiere Pro Auto-Save 的 .prproj 工程文件），超长路径加 \\?\ 前缀后可正常写入
    from app.services.teacher_scoring.storage import _windows_long_path
    with open(_windows_long_path(save_path), "wb") as target:
        while True:
            chunk = await upload_file.read(UPLOAD_FILE_CHUNK_SIZE)
            if not chunk:
                break
            target.write(chunk)


def _copy_stream_in_chunks(source, target, chunk_size=UPLOAD_FILE_CHUNK_SIZE):
    while True:
        chunk = source.read(chunk_size)
        if not chunk:
            break
        target.write(chunk)


def _success_response_with_data(data=None, message="操作成功", code=0, http_status_code=200):
    return JSONResponse(
        content={"code": code, "message": message, "data": data},
        status_code=http_status_code,
    )


def _ensure_list_payload(value):
    if isinstance(value, list):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _parent_question_no(question_no):
    normalized = str(question_no or "").strip()
    if "." not in normalized:
        return normalized
    return normalized.split(".", 1)[0].strip()


def _parse_exam_time(value):
    value = (value or "").strip()
    if not value:
        return None, None

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt), None
        except ValueError:
            continue

    return None, error_response("考试时间格式不正确")


def _safe_upload_name(filename):
    filename = Path(filename or "file").name
    return filename.replace("/", "_").replace("\\", "_")


def _parse_json_dict(value):
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return {}


def _normalize_max_score(value):
    if value in (None, ""):
        return None
    try:
        score = float(value)
    except (TypeError, ValueError):
        return None
    if score < 0:
        return None
    return int(score) if score.is_integer() else score


def _decode_json_bytes(raw_content):
    for encoding in ("utf-8-sig", "utf-8", "gbk"):
        try:
            return raw_content.decode(encoding)
        except UnicodeDecodeError:
            continue
    return raw_content.decode("utf-8", errors="ignore")


def _normalize_image_ref(image_ref):
    normalized = str(image_ref).replace("\\", "/").strip().split("?")[0].split("#")[0]
    return normalized.lstrip("./").lower()


def _build_image_ref_lookup(image_refs):
    normalized_refs = {
        normalized_ref
        for image_ref in image_refs or []
        for normalized_ref in [_normalize_image_ref(image_ref)]
        if normalized_ref
    }
    ref_file_names = {
        normalized_ref.split("/")[-1]
        for normalized_ref in normalized_refs
        if normalized_ref.split("/")[-1]
    }
    return normalized_refs, ref_file_names


def _normalize_local_package_id(value):
    text = str(value or "").strip()
    if text.startswith("local_"):
        text = text.split("local_", 1)[1]
    try:
        return int(text)
    except (TypeError, ValueError):
        return None


def _to_int_or_none(value):
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_decimal_or_none(value):
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_result_json(value):
    """把模型常见的字符串 JSON、Markdown JSON 和消息对象统一成 Python 值。"""
    if isinstance(value, (dict, list)):
        return value
    if value is None:
        return None

    content = getattr(value, "content", None)
    if content is not None and content is not value:
        parsed_content = _parse_result_json(content)
        if parsed_content is not None:
            return parsed_content

    if isinstance(value, str):
        text_value = value.strip()
        if text_value.startswith("```") and text_value.endswith("```"):
            text_value = re.sub(
                r"^```(?:json)?\s*|\s*```$",
                "",
                text_value,
                flags=re.IGNORECASE,
            ).strip()
        try:
            return json.loads(text_value)
        except (TypeError, json.JSONDecodeError):
            fenced_match = re.search(
                r"```(?:json)?\s*([\s\S]*?)\s*```",
                text_value,
                flags=re.IGNORECASE,
            )
            if fenced_match:
                try:
                    return json.loads(fenced_match.group(1).strip())
                except (TypeError, json.JSONDecodeError):
                    pass
            object_match = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", text_value)
            if object_match:
                try:
                    return json.loads(object_match.group(1).strip())
                except (TypeError, json.JSONDecodeError):
                    pass
            return value
    return value


def _iter_result_dicts(result):
    """按评分结果优先级遍历嵌套字典，兼容 MCP 自定义返回结构。"""
    normalized = _parse_result_json(result)
    visited = set()

    def walk(value):
        value = _parse_result_json(value)
        if isinstance(value, dict):
            marker = id(value)
            if marker in visited:
                return
            visited.add(marker)
            yield value
            preferred_keys = (
                "score_data",
                "result",
                "data",
                "output",
                "evaluation",
                "response",
                "content",
            )
            yielded = set()
            for key in preferred_keys:
                if key in value:
                    yielded.add(key)
                    yield from walk(value[key])
            for key, child in value.items():
                if key not in yielded:
                    yield from walk(child)
        elif isinstance(value, list):
            marker = id(value)
            if marker in visited:
                return
            visited.add(marker)
            for child in value:
                yield from walk(child)
        elif isinstance(value, str):
            parsed = _parse_result_json(value)
            if parsed is not value:
                yield from walk(parsed)

    yield from walk(normalized)


def _iter_result_texts(result):
    """Yield plain-text leaves so score-only MCP replies can be normalized too."""
    visited = set()

    def walk(value):
        value = _parse_result_json(value)
        if isinstance(value, dict):
            marker = id(value)
            if marker in visited:
                return
            visited.add(marker)
            for child in value.values():
                yield from walk(child)
        elif isinstance(value, list):
            marker = id(value)
            if marker in visited:
                return
            visited.add(marker)
            for child in value:
                yield from walk(child)
        elif isinstance(value, str):
            yield value

    yield from walk(result)


def _to_result_score(value):
    score = _to_decimal_or_none(value)
    if score is not None:
        return score
    if not isinstance(value, str):
        return None

    text_value = value.strip()
    fraction_match = re.search(
        r"^\s*(-?\d+(?:\.\d+)?)\s*/\s*-?\d+(?:\.\d+)?\s*$",
        text_value,
    )
    if fraction_match:
        return _to_decimal_or_none(fraction_match.group(1))
    score_match = re.search(r"-?\d+(?:\.\d+)?", text_value)
    return _to_decimal_or_none(score_match.group(0)) if score_match else None


def _extract_result_source(result):
    for source in _iter_result_dicts(result):
        if any(
            key in source
            for key in (
                "total_score",
                "score",
                "final_score",
                "obtained_score",
                "earned_score",
                "actual_score",
                "得分",
                "总分",
            )
        ):
            return source
    return next(_iter_result_dicts(result), {})


def _extract_result_score(result):
    if isinstance(result, dict) and (
        result.get("status") in {"error", "manual"}
        or result.get("score_error") or result.get("part3_manual")
        or (isinstance(result.get("grading"), dict)
            and result["grading"].get("status") in {"error", "manual"})
    ):
        return None
    # 小题提取失败的兜底结构会携带 raw_major_result（含大题总分），
    # 此时不得把大题总分当成该小题得分。
    if isinstance(result, dict) and result.get("extract_error"):
        return None
    score_keys = (
        "total_score",
        "score",
        "final_score",
        "obtained_score",
        "earned_score",
        "actual_score",
        "得分",
        "总分",
    )
    for source in _iter_result_dicts(result):
        for key in score_keys:
            score = _to_result_score(source.get(key))
            if score is not None:
                return score

    # Some legacy MCP services return only a text block (for example
    # "本题得分：8/10分") instead of a JSON score field. Preserve the raw result,
    # but still extract a score when the text labels it explicitly.
    labeled_score = re.compile(
        r"(?:total\s*score|final\s*score|earned\s*score|obtained\s*score|"
        r"最终得分|得分|总分|评分结果|评分)\s*(?:为|是|[:：=])?\s*"
        r"(-?\d+(?:\.\d+)?)(?:\s*/\s*-?\d+(?:\.\d+)?)?",
        flags=re.IGNORECASE,
    )
    for text_value in _iter_result_texts(result):
        match = labeled_score.search(text_value)
        if match:
            score = _to_decimal_or_none(match.group(1))
            if score is not None and score >= 0:
                return score
    return None


def _extract_result_comment(result):
    comment_keys = (
        "grading_desc",
        "grading_reason",
        "score_reason",
        "reasoning",
        "explanation",
        "comment",
        "comments",
        "remark",
        "feedback",
        "evaluation",
        "reason",
        "评价",
        "评语",
        "评分说明",
        "评分理由",
    )
    for source in _iter_result_dicts(result):
        for key in comment_keys:
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                text_value = value.strip()
                # 比例文本是分数摘要，不是评语；继续查找嵌套明细中的文字理由。
                if re.fullmatch(r"-?\d+(?:\.\d+)?\s*/\s*-?\d+(?:\.\d+)?", text_value):
                    continue
                return text_value
    return None


def _extract_needs_review(result):
    """读取评分服务信封顶层的 needs_review 信号（非空即建议人工复核）。

    交接包服务约定：needs_review 是 JSON 信封的顶层字段，非空 = 建议人工复核；
    评分项明细（items/deductions 等）里的同名标记属于逐项说明，不代表整题
    需要人工，不参与判定——否则几乎所有题目都会被标成需人工。
    """
    normalized = _parse_result_json(result)
    if isinstance(normalized, dict):
        value = normalized.get("needs_review")
        if value:
            return value
    return None


def _question_no_from_label(value):
    text = str(value or "").strip()
    if not text:
        return "paper"
    if text.upper().startswith("Q"):
        return text[1:].strip() or text
    return text


def _get_form_text(form, key, default=""):
    value = form.get(key)
    return (value or default).strip() if isinstance(value, str) else default
