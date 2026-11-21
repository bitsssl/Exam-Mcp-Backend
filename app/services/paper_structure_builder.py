"""题目结构构建服务（解析通用化 · 第四步交付物）。

解决三个问题：
  1. 空白卷解析：空白卷（无答案的标准试卷）此前只存文件不解析，
     现在用与答案卷相同的规则解析器提取题目骨架（题号+题干），
     作为每个无作答考生的试卷结构（structureSource=blank_paper）；
  2. 考生骨架兜底：KS 目录为空/无作答文档的考生，题目结构优先取
     空白卷骨架（比"复制另一个考生的解析结果"更权威），
     无空白卷时维持原行为（考生模板兜底）；
  3. 满分提取：答案卷的分值只存在于评分情况文本里（如"表结构完整10分"），
     这里用规则提取成数字 max_score，供确认页展示与评分 clamp 使用。

本模块只读输入文档、产出结构数据，不改写任何已有解析产物；
由 docs/parsing_schemas/verify_paper_structure.py 用真实答案卷验证。
"""
import json
import logging
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from app.core.config import settings
from app.services.teacher_scoring_document_parser import (
    extract_document_source_lines,
    parse_blank_paper_structure_with_llm,
    process_reference_document,
)

logger = logging.getLogger("mcp")

# ==================== 满分提取 ====================

# 优先级从高到低尝试的模式；显式"满分N分"与"共N分"优先于采分点求和
_MAX_SCORE_PATTERNS = (
    # 本题满分：10分 / 本题满分10分 / （本题满分35分）
    re.compile(r"满分\s*[:：]?\s*(\d+(?:\.\d+)?)\s*分"),
    # 共35分 / 合计20分
    re.compile(r"(?:共|合计|总计)\s*(\d+(?:\.\d+)?)\s*分"),
)
# "分值：2.5 2.5" / "分值\n2\n1.5\n1.5"（数值清单后跟SQL等正文，数值段自然截断）
_SCORE_VALUE_LIST_RE = re.compile(
    r"分值\s*[:：]?\s*((?:\d+(?:\.\d+)?\s+)*\d+(?:\.\d+)?)"
)
# 采分点行内分值："（2分）/（占1.5分）/（各1分）"
_POINT_SCORE_RE = re.compile(r"[（(]\s*(?:占|各|共)?\s*(\d+(?:\.\d+)?)\s*分\s*[)）]")


def extract_max_score(*texts) -> Optional[float]:
    """从题干/参考答案/评分细则文本中提取本题满分。

    规则（优先级从高到低）：
      1. 显式"满分N分" / "共N分"，取第一个命中；
      2. "分值"标签后的数值清单求和（如"分值：2.5 2.5"，SQL题常见格式）；
      3. 采分点行内"（N分）/（占N分）"求和（采分点分值之和即本题满分）；
      4. 都提不到返回 None（由确认页人工补填，见边界清单）。
    """
    for text in texts:
        text = str(text or "")
        for pattern in _MAX_SCORE_PATTERNS:
            match = pattern.search(text)
            if match:
                return float(match.group(1))

    for text in texts:
        match = _SCORE_VALUE_LIST_RE.search(str(text or ""))
        if match:
            values = [float(v) for v in match.group(1).split()]
            if values:
                return round(sum(values), 2)

    point_scores: List[float] = []
    for text in texts:
        for match in _POINT_SCORE_RE.finditer(str(text or "")):
            point_scores.append(float(match.group(1)))
    if point_scores:
        return round(sum(point_scores), 2)
    return None


def enrich_reference_answers_with_max_score(reference_answers: List[dict]) -> int:
    """为扁平化参考答案条目补充 max_score 数值字段（已有值的不覆盖）。

    Returns: 补充了 max_score 的条目数。
    """
    enriched = 0
    for item in reference_answers:
        if not isinstance(item, dict) or item.get("max_score") not in (None, ""):
            continue
        max_score = extract_max_score(
            item.get("question_text"),
            item.get("reference_answer"),
            item.get("grading_criteria"),
        )
        if max_score is not None:
            item["max_score"] = max_score
            enriched += 1
    return enriched


# ==================== 空白卷解析与考生骨架 ====================

# 小题编号前缀：（1）/ (1) / 1. / 1、 / 一、 / 1) 等原文题号写法
_QUESTION_NO_PREFIX = re.compile(
    r"^\s*[(（]\s*(?:\d{1,3}|[一二三四五六七八九十]{1,3})\s*[)）]"
    r"|^\s*(?:\d{1,3}|[一二三四五六七八九十]{1,3})\s*[.、．]"
    r"|^\s*\d{1,3}\s*[)）]"
)


def _merge_unnumbered_fallback_structure(document: Dict[str, Any]) -> None:
    """收敛兜底结构：没有原文依据的拆分合并为一道题。

    兜底只发生在规则解析完全认不出结构的卷面（无大题标题、无题号）。
    模型此时按材料数量拆出的多个"未分部分"大题、多个无编号小题都没有
    原文题号支撑，统一合并，保证这类综合任务卷面按一道题展示；内容
    由定位-切分保证不丢失。小题题干带明确题号时保留模型拆分。
    """
    majors = [m for m in (document or {}).get("大题") or [] if isinstance(m, dict)]
    untyped = [m for m in majors if str(m.get("标题") or "").strip() == "未分部分"]
    if len(untyped) > 1 and len(untyped) == len(majors):
        merged = untyped[0]
        for major in untyped[1:]:
            merged.setdefault("小题", []).extend(major.get("小题") or [])
        document["大题"] = [merged]
        majors = [merged]
    for major in majors:
        questions = [q for q in (major.get("小题") or []) if isinstance(q, dict)]
        if len(questions) <= 1:
            continue
        if any(_QUESTION_NO_PREFIX.match(str(q.get("题干") or "").strip()) for q in questions):
            continue
        first = questions[0]
        for question in questions[1:]:
            stem = str(question.get("题干") or "").strip()
            if stem:
                first["题干"] = (str(first.get("题干") or "").strip() + "\n" + stem).strip()
            first.setdefault("子小题", []).extend(question.get("子小题") or [])
        major["小题"] = [first]


def _rule_structure_is_empty(document: Any) -> bool:
    """规则解析是否没有识别出任何小题（大题缺失或全空都算空）。"""
    if not isinstance(document, dict):
        return True
    majors = document.get("大题")
    if not isinstance(majors, list) or not majors:
        return True
    return not any(
        isinstance(major, dict) and (major.get("小题") or [])
        for major in majors
    )


def _blank_paper_llm_options() -> Dict[str, Any]:
    return {
        "enabled": bool(
            settings.REFERENCE_PARSER_LLM_ENABLED
            and str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip()
        ),
        "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
        "model": settings.REFERENCE_PARSER_LLM_MODEL,
        "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
        "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
    }


def _apply_blank_paper_llm_fallback(result: Dict[str, Any], source_lines: List[str], path) -> None:
    """规则解析为空时用大模型兜底切分结构；失败只记 warning，不抛异常。

    LLM 输入优先用 extract_document_source_lines 的全文提取（含表格、
    文本框），规则解析的 source_lines 只作提取失败时的退路——复杂卷面
    （材料+要求+表格）的关键内容往往挂不到规则题目结构上。
    """
    if not _rule_structure_is_empty(result.get("blank_paper_json")):
        return
    warnings = result.setdefault("warnings", [])
    options = _blank_paper_llm_options()
    if not options["enabled"]:
        warnings.append("规则解析未识别出题目，大模型兜底未启用")
        return
    try:
        raw_lines = extract_document_source_lines(path)
    except Exception as exc:
        logger.warning(f"空白卷全文提取失败，退回规则解析文本: {exc}")
        raw_lines = []
    lines = raw_lines if raw_lines else source_lines
    try:
        document = parse_blank_paper_structure_with_llm(
            lines,
            llm_options=options,
        )
    except Exception as exc:
        logger.warning(f"空白卷大模型兜底解析失败: {exc}")
        warnings.append(f"规则解析未识别出题目，大模型兜底失败: {exc}")
        return
    if not document:
        warnings.append("规则解析与大模型兜底均未识别出题目")
        return
    _merge_unnumbered_fallback_structure(document)
    result["blank_paper_json"] = document
    result["parser_mode"] = "llm_fallback"
    warnings.append("规则解析未识别出题目，已使用大模型兜底提取结构")


def parse_blank_paper(path, output_dir) -> Dict[str, Any]:
    """解析空白卷文档，产出题目骨架。

    优先规则模式（不启用 LLM）；规则未识别出任何小题时，用大模型从
    试卷全文兜底提取题目结构，输出同一份 blank_paper_json schema，
    供 blank_paper_to_student_template 与前端结构页共用。

    Excel（.xlsx/.xlsm）空白卷：规则解析器只认 docx，这里直接提取
    单元格文本行走同一套大模型兜底；兜底不可用时按"未分部分 + 整卷
    单小题"确定性兜底（与 11A-word 版解析出的形态一致）。

    图片保存到 output_dir/media/blank_paper/（与考生 media 目录平级），
    并产出与考生图片清单同格式的 images 列表——只有进入包的
    parsed_image_manifest，前端图片解析器才能显示这些参考图片。
    """
    path = Path(path)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    if path.suffix.lower() in {".xlsx", ".xlsm"}:
        return _parse_blank_paper_excel(path, output_dir)
    source_lines: List[str] = []
    result = process_reference_document(
        path,
        output_dir,
        json_filename="blank-paper.json",
        image_dir_name="media/blank_paper",
        image_prefix="blank",
        llm_options=None,
        source_lines=source_lines,
    )
    result["blank_paper_json"] = result.pop("document")
    result.pop("reference_answers", None)
    result["parser_mode"] = "rule"
    result.setdefault("warnings", [])
    _apply_blank_paper_llm_fallback(result, source_lines, path)
    if result.get("parser_mode") == "llm_fallback":
        # blank-paper.json 里落盘的是规则结果，兜底替换后必须回写，
        # 否则本地包导入（parsed/blank-paper.json 回读）会拿回空结构。
        try:
            Path(result["json_path"]).write_text(
                json.dumps(result["blank_paper_json"], ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except OSError as exc:
            logger.warning(f"回写空白卷兜底结构失败: {exc}")
    # 汇总参考图片为标准图片清单条目（与 _parse_student_document 的 images 同构）
    image_dir = Path(output_dir) / "media" / "blank_paper"
    images: List[dict] = []
    if image_dir.is_dir():
        for image_path in sorted(image_dir.iterdir(), key=lambda p: p.name.lower()):
            if not image_path.is_file():
                continue
            images.append({
                "name": image_path.name,
                "relative_path": f"media/blank_paper/{image_path.name}",
                "storage_path": str(image_path),
                "file_type": image_path.suffix.lstrip(".").lower(),
                "file_size": image_path.stat().st_size,
            })
    result["images"] = images
    return result


def _parse_blank_paper_excel(path: Path, output_dir: Path) -> Dict[str, Any]:
    """解析 Excel 空白卷：提取单元格文本行 → 大模型兜底 → 统一 schema。

    产出与 docx 路径相同的 blank_paper_json / warnings / images 结构。
    大模型兜底不可用或失败时，整卷按一道"未分部分"大题的一个小题承载
    全部文本行（与 11A-word 空白卷解析出的形态一致），不返回空结构。
    """
    result: Dict[str, Any] = {
        "json_path": str(output_dir / "blank-paper.json"),
        "blank_paper_json": {"文档": path.stem, "大题": []},
        "parser_mode": "rule",
        "warnings": [],
    }
    try:
        source_lines = extract_document_source_lines(path)
    except Exception as exc:
        source_lines = []
        result["warnings"].append(f"Excel 空白卷全文提取失败: {exc}")
        logger.warning(f"Excel 空白卷全文提取失败: {exc}")
    _apply_blank_paper_llm_fallback(result, source_lines, path)
    if result.get("parser_mode") != "llm_fallback" and _rule_structure_is_empty(result.get("blank_paper_json")):
        if source_lines:
            result["blank_paper_json"] = {
                "文档": path.stem,
                "大题": [{
                    "标题": "未分部分",
                    "小题": [{"编号": "1", "题干": "\n".join(source_lines).strip()}],
                }],
            }
        result["warnings"].append("Excel 空白卷未启用大模型兜底，已按整卷单题处理")
    try:
        Path(result["json_path"]).write_text(
            json.dumps(result["blank_paper_json"], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except OSError as exc:
        logger.warning(f"回写 Excel 空白卷结构失败: {exc}")
    result["images"] = []
    return result


def blank_paper_to_student_template(blank_document: Dict[str, Any]) -> List[dict]:
    """把空白卷骨架转换成考生 result 形态的题目结构。

    输出与 students.json 的 result 数组同构（大题 -> sub_question 小题），
    供 _blank_student_from_template 使用：每个无作答考生拿到的
    就是这份"空白试卷"作为自己的试卷，作答列全空、分数为 0。

    前端阅卷界面只渲染到第二层（大题 -> 小题），工程题的操作步骤
    （文档里的"子小题"（1）（2）…）与参考图片必须提升到小题层才能显示：
      - 子小题题干逐行并入小题题干；
      - 子小题的参考图片引用汇总到小题 images（media/blank_paper/...）。
    """
    template: List[dict] = []
    for major in (blank_document or {}).get("大题") or []:
        if not isinstance(major, dict):
            continue
        title = str(major.get("标题") or "").strip() or "未命名大题"
        sub_questions: List[dict] = []
        for question in major.get("小题") or []:
            if not isinstance(question, dict):
                continue
            stem = str(question.get("题干") or "").strip()
            if not stem:
                continue
            images: List[str] = []
            for image_name in (question.get("参考答案图片") or []):
                name = str(image_name).strip()
                if name:
                    images.append(f"media/blank_paper/{name}")
            steps: List[str] = []
            for sub in (question.get("子小题") or []):
                if not isinstance(sub, dict):
                    continue
                sub_stem = str(sub.get("题干") or "").strip()
                if not sub_stem:
                    continue
                steps.append(sub_stem)
                for image_name in (sub.get("参考答案图片") or []):
                    name = str(image_name).strip()
                    if name and f"media/blank_paper/{name}" not in images:
                        images.append(f"media/blank_paper/{name}")
            if steps:
                stem = "\n".join([stem, *steps])
            sub_questions.append({
                "question": stem,
                "answer": "",
                "images": images,
                "score": 0,
                "comment": "",
                "sub_question": [],
            })
        template.append({
            "question": title,
            "answer": "",
            "images": [],
            "score": 0,
            "comment": "",
            "sub_question": sub_questions,
        })
    return template
