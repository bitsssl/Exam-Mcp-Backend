"""把 33A MCP 题目归属结果转换为评分上下文文件。

MCP 归属结果负责决定文件属于哪道题；旧的 parsed_students 仍负责提供
Word 转换后的文本答案和兼容旧试卷包。这里不重新猜测文件题目归属。
"""

from __future__ import annotations

import mimetypes
import os
import re
from pathlib import Path
from typing import Any, Mapping


_CODE_ALIASES = {
    "AUDITION": ("audition", "音频", "试听"),
    "PR": ("pr", "premiere", "视频剪辑", "剪辑"),
    "DW": ("dw", "dreamweaver", "网页"),
    "VIDEO": ("video", "视频", "影片"),
    "ANIMATE": ("animate", "动画"),
    "3DSMAX": ("3dsmax", "3dmax", "3d", "建模"),
    "UNITY": ("unity", "游戏"),
}


def _text(value: Any) -> str:
    return str(value or "").strip().replace("\\", "/")


def _question_prefix(question_no: Any) -> str:
    match = re.match(r"\s*(\d+)", _text(question_no))
    return match.group(1) if match else ""


def _question_sub_index(question_no: Any) -> str:
    match = re.match(r"\s*\d+\s*[.]\s*(\d+)", _text(question_no))
    return match.group(1) if match else ""


def _code_prefix(code: Any) -> str:
    match = re.match(r"\s*Q(\d+)(?:[_ .-]|$)", _text(code), flags=re.IGNORECASE)
    return match.group(1) if match else ""


def _find_file(package_root: Path, relative_path: str) -> Path | None:
    relative = _text(relative_path).lstrip("/")
    if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
        return None
    # 归属档案里的答卷文档插图相对 parsed/ 目录（media/<学号>_KS/…），
    # 与 KS 散文件（相对包根 / 相对 input/）的基准不同，三种基准都探测
    candidates = [
        package_root / relative,
        package_root / "input" / relative,
        package_root / "parsed" / relative,
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate.resolve()

    # MCP 可能从 input/<试卷前缀> 目录开始输出相对路径（如 input/33A1/45938/KS/…），
    # 优先 O(1) 探测 input 的一级子目录，避免整树 rglob 触发 Windows 260 字符 [WinError 3]。
    input_root = package_root / "input"
    if input_root.is_dir():
        try:
            for child in input_root.iterdir():
                if not child.is_dir():
                    continue
                direct = child / relative
                try:
                    if direct.is_file():
                        return direct.resolve()
                except OSError:
                    continue
        except OSError:
            pass

    filename = Path(relative).name
    skip_dirs = {
        "adobe premiere pro auto-save", "recoveryprojects",
        "adobe premiere pro audio previews", "adobe premiere pro video previews",
        "media cache", "media cache files", "node_modules", ".git", ".venv", "venv",
    }
    if input_root.is_dir():
        for current, directories, filenames in os.walk(input_root, onerror=lambda _err: None):
            directories[:] = [
                name for name in directories
                if not name.startswith(".") and name.lower() not in skip_dirs
            ]
            if filename not in filenames:
                continue
            candidate = Path(current) / filename
            try:
                candidate_text = candidate.relative_to(input_root).as_posix()
                if candidate_text.endswith(relative) or candidate_text.endswith("/" + relative):
                    return candidate.resolve()
            except OSError:
                continue
    return None


def _file_item(row: Mapping[str, Any], package_root: Path) -> dict[str, Any] | None:
    relative_path = _text(row.get("relativePath") or row.get("relative_path"))
    path = _find_file(package_root, relative_path)
    if path is None:
        return None
    suffix = path.suffix.lower()
    file_type = _text(row.get("fileType") or row.get("file_type") or suffix.lstrip("."))
    relative = path.relative_to(package_root.resolve()).as_posix()
    return {
        "file_name": _text(row.get("fileName") or path.name) or path.name,
        "file_type": file_type,
        "extension": suffix,
        "mime_type": mimetypes.guess_type(path.name)[0] or "application/octet-stream",
        "relative_path": relative,
        "storage_path": relative,
        "path": str(path),
        "role": "answer",
        "question_code": _text(row.get("questionCode") or row.get("question_code")),
        "recognition_reason": _text(row.get("reason")),
        "recognition_status": _text(row.get("status")) or "OK",
    }


def _question_matches(code: str, question_no: str, question_text: str) -> bool:
    normalized_code = re.sub(r"\s+", "", _text(code))
    normalized_question = re.sub(r"\s+", "", _text(question_no))
    if normalized_code and normalized_question and normalized_code == normalized_question:
        return True
    prefix = _question_prefix(question_no)
    if prefix and _code_prefix(code) != prefix:
        return False
    sub_index = _question_sub_index(question_no)
    compact_code = re.sub(r"[^A-Za-z0-9]+", "_", code.upper()).strip("_")
    if sub_index and re.search(rf"_{re.escape(sub_index)}(?:_|$)", compact_code):
        return True
    source = question_text.lower()
    suffix = compact_code.split("_", 1)[-1].lower() if "_" in compact_code else ""
    aliases = _CODE_ALIASES.get(suffix.upper(), ())
    return bool(aliases and any(alias.lower() in source for alias in aliases))


def build_assignment_files(
    assignment_json: Mapping[str, Any] | None,
    *,
    student_no: str,
    question_no: str,
    question_text: str = "",
    package_root: Path | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """返回当前考生当前题目的 MCP 文件清单和命中的题目代码。"""
    if not isinstance(assignment_json, Mapping) or package_root is None:
        return [], []
    student = assignment_json.get("student")
    if not isinstance(student, Mapping):
        return [], []
    assignment_student_no = _text(student.get("studentId") or student.get("sourceFolder"))
    if assignment_student_no and assignment_student_no != _text(student_no):
        return [], []
    questions = student.get("questions")
    if not isinstance(questions, list):
        return [], []

    selected = []
    for question in questions:
        if not isinstance(question, Mapping):
            continue
        code = _text(question.get("questionCode"))
        if code and _question_matches(code, question_no, question_text):
            selected.append(question)

    # 父题（如 Q2）可在同一大题只有一个候选时回退；小题（如 Q3.2）
    # 不能继承同大题其它小题的文件，例如不能把 Q3_3 的文件传给 Q3.2。
    if not selected and not _question_sub_index(question_no):
        prefix = _question_prefix(question_no)
        same_prefix = [
            question for question in questions
            if isinstance(question, Mapping) and (
                _code_prefix(question.get("questionCode")) == prefix
                or _question_prefix(question.get("questionCode")) == prefix
            )
        ]
        if len(same_prefix) == 1:
            selected = same_prefix

    files: list[dict[str, Any]] = []
    matched_codes: list[str] = []
    for question in selected:
        code = _text(question.get("questionCode"))
        if code:
            matched_codes.append(code)
        for row in question.get("files") or []:
            if isinstance(row, Mapping):
                item = _file_item(row, package_root)
                if item:
                    files.append(item)
    deduped = {item["path"]: item for item in files}
    return list(deduped.values()), sorted(set(matched_codes))
