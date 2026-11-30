"""试卷包题目归属策略。

数据库卷（32A 系）走按题干点名文件名的逐题归属；普通考试沿用文档解
析器产出的题目级 answer_files；33A 等特殊考试切换到 MCP 考生归属解
析。三条路径都输出 candidate_assignment 统一结构。
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

LEGACY_STRATEGY = "legacy_question_assignment"
MCP_STRATEGY = "mcp_candidate_assignment"
# 数据库卷：题干点名作答文件名，按文件名唯一命中逐题归属，
# 环境附件（tctest/ 等）不挂题——见 database_paper_assignment 模块说明。
DATABASE_FILE_ASSIGNMENT = "database_file_assignment"
SUPPORTED_STRATEGIES = {LEGACY_STRATEGY, MCP_STRATEGY, DATABASE_FILE_ASSIGNMENT}

# 数据库卷的考试/科目名关键词：场次不同卷号会变（32A/42A/…），
# 但考试名始终带"数据库"（如 数据库技术及应用202611-42A），
# 用名称识别而不是卷号前缀，避免新场次落到通用策略
DATABASE_EXAM_KEYWORDS = ("数据库",)


def normalize_strategy(value: Any, *, paper_code: str | None = None) -> str:
    strategy = str(value or "").strip().lower()
    if strategy in SUPPORTED_STRATEGIES:
        return strategy
    # 历史 33A 考试没有策略字段时保持原有特殊流程。
    if str(paper_code or "").strip().upper() == "33A":
        return MCP_STRATEGY
    return LEGACY_STRATEGY


def resolve_exam_strategy(value: Any, *, paper_code: str | None = None,
                          exam_name: Any = None) -> str:
    """由后端按考试/试卷代码决定策略，教师端不需要暴露实现选项。

    判定优先级：
    1. 33A：历史特殊流程，走 MCP 考生归属解析；
    2. 考试上显式选择的非默认策略（mcp/database）；
    3. 考试名含"数据库"→ 数据库卷专用逐题归属（场次/卷号无关）；
    4. 试卷代码 32 开头（考试名未含关键词时的兜底）；
    5. 其余走通用 legacy 策略。
    """
    resolved_paper = str(paper_code or "").strip().upper()
    if resolved_paper == "33A":
        return MCP_STRATEGY
    # 教师在考试上显式选择的策略优先（列默认值 legacy 视为未选择）
    explicit = str(value or "").strip().lower()
    if explicit in (MCP_STRATEGY, DATABASE_FILE_ASSIGNMENT):
        return explicit
    if any(keyword in str(exam_name or "") for keyword in DATABASE_EXAM_KEYWORDS):
        return DATABASE_FILE_ASSIGNMENT
    if resolved_paper.startswith("32"):
        return DATABASE_FILE_ASSIGNMENT
    return normalize_strategy(value, paper_code=paper_code)


def _file_item(value: Mapping[str, Any], category: str = "") -> dict[str, Any]:
    relative = str(value.get("relative_path") or value.get("relativePath") or value.get("storage_path") or "").replace("\\", "/")
    file_name = str(value.get("file_name") or value.get("fileName") or Path(relative).name)
    return {
        "relativePath": relative,
        "fileName": file_name,
        "questionCode": str(value.get("questionCode") or "").strip() or "UNASSIGNED",
        "fileType": str(value.get("file_type") or value.get("fileType") or category or "UNKNOWN"),
        "subtype": str(value.get("file_type") or category or ""),
        "reason": "旧题目级文件提取结果",
        "isEmpty": int(value.get("file_size") or 0) == 0,
        "status": "OK",
        "abnormalTypes": [],
    }


def _flatten_files(value: Any, category: str = "") -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [
            _file_item(item, category)
            for item in value
            if isinstance(item, Mapping)
        ]
    if isinstance(value, Mapping):
        result: list[dict[str, Any]] = []
        for key, items in value.items():
            result.extend(_flatten_files(items, str(key)))
        return result
    return []


def _question_no(major_index: int, sub_index: int, sub_count: int) -> str:
    return f"{major_index}.{sub_index}" if sub_count > 1 else str(major_index)


def build_legacy_assignment_result(students: list[Mapping[str, Any]] | None) -> dict[str, Any]:
    """把旧解析器的 answer_files 转成统一归属结果。"""
    output_students: list[dict[str, Any]] = []
    for raw_student in students or []:
        if not isinstance(raw_student, Mapping):
            continue
        student_no = str(raw_student.get("id") or raw_student.get("studentId") or "").strip()
        if not student_no:
            continue
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        result = raw_student.get("result") or []
        for major_index, major in enumerate(result, 1):
            if not isinstance(major, Mapping):
                continue
            subs = major.get("sub_question")
            sub_items = subs if isinstance(subs, list) and subs else [major]
            for sub_index, question in enumerate(sub_items, 1):
                if not isinstance(question, Mapping):
                    continue
                question_no = _question_no(major_index, sub_index, len(sub_items))
                files = _flatten_files(question.get("answer_files"), "question")
                for file_item in files:
                    file_item["questionCode"] = question_no
                grouped[question_no].extend(files)
        # 旧解析器无法唯一匹配的附件仍需保留在报告中。
        unassigned = _flatten_files(raw_student.get("answer_files"), "student")
        assigned_paths = {item["relativePath"] for items in grouped.values() for item in items}
        unassigned = [item for item in unassigned if item["relativePath"] not in assigned_paths]
        questions = []
        all_files = []
        for question_no in sorted(grouped):
            files = grouped[question_no]
            questions.append({
                "questionCode": question_no,
                "questionLabel": question_no,
                "fileCount": len(files),
                "status": "OK",
                "abnormalTypes": [],
                "files": files,
            })
            all_files.extend(files)
        all_files.extend(unassigned)
        output_students.append({
            "studentId": student_no,
            "sourceFolder": student_no,
            "status": "OK",
            "isBlank": not all_files,
            "blankReason": "未提取到题目级作答文件" if not all_files else None,
            "flags": ["空白试卷"] if not all_files else [],
            "fileCount": len(all_files),
            "emptyFileCount": sum(1 for item in all_files if item.get("isEmpty")),
            "abnormalFileCount": 0,
            "questions": questions,
            "unassignedFiles": unassigned,
            "files": all_files,
        })
    return {
        "schemaVersion": "1.0",
        "source": LEGACY_STRATEGY,
        "paperCode": "",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "status": "success",
        "error": None,
        "summary": {
            "candidateCount": len(output_students),
            "assignedCandidateCount": sum(1 for item in output_students if not item["isBlank"]),
            "blankCandidateCount": sum(1 for item in output_students if item["isBlank"]),
            "fileCount": sum(item["fileCount"] for item in output_students),
            "abnormalFileCount": 0,
            "abnormalStudentCount": 0,
            "mcpResultOk": None,
        },
        "warnings": [],
        "students": output_students,
    }


# ============================================================
# 题干配图 / 考生截图 判定（答卷文档插图的角色分类）
# ============================================================

_IMAGE_DIGEST_SUFFIXES = {".png", ".jpg", ".jpeg", ".bmp", ".gif", ".webp"}


def resolve_student_image_path(parsed_dir: Path, ref: str) -> Path | None:
    """把题节点 images 里的引用（media/<学号>_KS/imageN.png，相对 parsed 目录）
    解析成磁盘文件路径；解析不到返回 None。"""
    ref = str(ref or "").replace("\\", "/").strip()
    if not ref or ref.lower().startswith("blank_paper/"):
        return None
    candidates = [Path(parsed_dir) / ref]
    if ref.lower().startswith("media/"):
        candidates.append(Path(parsed_dir) / ref[len("media/"):])
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


def build_stem_image_digests(
    students: list[Mapping[str, Any]] | None,
    parsed_dir: Path | None,
    *,
    min_shared: int | None = None,
) -> set[str]:
    """题干配图摘要集合：空白卷同图 ∪ 跨考生共享的答卷文档插图。

    题干配图来自试卷模板——同一张图会原样出现在多名考生的答卷文档里
    （摘要相同）；考生自己贴/画的截图摘要唯一。同一摘要出现达到共享
    阈值（默认 2 名考生）即判为题目配图；空白卷里能比对上的图一并计入。
    供归属档案（answer_files 的图片条目）与评阅视觉证据共用同一套判定，
    保证“答案结果文件”与取证/视觉判分都不混入题干配图。
    """
    stem: set[str] = set()
    if parsed_dir is None or not Path(parsed_dir).is_dir():
        return stem
    parsed_dir = Path(parsed_dir)
    blank_dir = parsed_dir / "media" / "blank_paper"
    if blank_dir.is_dir():
        for image_path in blank_dir.iterdir():
            if not image_path.is_file() or image_path.suffix.lower() not in _IMAGE_DIGEST_SUFFIXES:
                continue
            try:
                stem.add(hashlib.md5(image_path.read_bytes()).hexdigest())
            except OSError:
                continue

    digest_counter: Counter = Counter()
    for node, ref in _iter_document_image_refs(students):
        image_path = resolve_student_image_path(parsed_dir, ref)
        if image_path is None or image_path.suffix.lower() not in _IMAGE_DIGEST_SUFFIXES:
            continue
        try:
            digest_counter[hashlib.md5(image_path.read_bytes()).hexdigest()] += 1
        except OSError:
            continue

    # 共享阈值默认 2：同一张题干图会出现在全部考生的答卷文档里；而考生
    # 自己贴/画的截图字节各不相同。唯一会误伤的场景是多名考生粘贴了完全
    # 相同的素材图片（罕见，且与题干同图相比证据价值本就弱）。
    threshold = min_shared if min_shared is not None else 2
    for digest, count in digest_counter.items():
        if count >= threshold:
            stem.add(digest)
    return stem


def _iter_document_image_refs(students: list[Mapping[str, Any]]):
    """遍历全部考生题目节点（大题与小题）的插图引用。"""
    for student in students or []:
        result = student.get("result") if isinstance(student, Mapping) else None
        for major in result or []:
            if not isinstance(major, Mapping):
                continue
            subs = major.get("sub_question")
            nodes = subs if isinstance(subs, list) and subs else [major]
            for node in nodes:
                if not isinstance(node, Mapping):
                    continue
                for ref in node.get("images") or []:
                    yield node, str(ref or "").strip()
