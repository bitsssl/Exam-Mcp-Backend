"""试卷包题目归属策略。

普通考试沿用文档解析器产出的题目级 answer_files；特殊考试可以切换到
MCP 考生归属解析。两条路径都输出 candidate_assignment 统一结构。
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping


LEGACY_STRATEGY = "legacy_question_assignment"
MCP_STRATEGY = "mcp_candidate_assignment"
SUPPORTED_STRATEGIES = {LEGACY_STRATEGY, MCP_STRATEGY}


def normalize_strategy(value: Any, *, paper_code: str | None = None) -> str:
    strategy = str(value or "").strip().lower()
    if strategy in SUPPORTED_STRATEGIES:
        return strategy
    # 历史 33A 考试没有策略字段时保持原有特殊流程。
    if str(paper_code or "").strip().upper() == "33A":
        return MCP_STRATEGY
    return LEGACY_STRATEGY


def resolve_exam_strategy(value: Any, *, paper_code: str | None = None) -> str:
    """由后端按试卷代码决定策略，教师端不需要暴露实现选项。"""
    if str(paper_code or "").strip().upper() == "33A":
        return MCP_STRATEGY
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
