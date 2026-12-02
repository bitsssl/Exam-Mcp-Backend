"""考生题目归属结果转换服务。

本模块是 MCP 文件归属结果与后续评分/展示之间的稳定边界：

* 输入是 ``parser_core.parse_root`` 返回的 MCP 原始结果；
* 输出按考生、归属题目和文件明细组织；
* 不访问数据库，不执行评分，也不改变现有解析流程。

文件级 ``questionCode`` 保留 MCP 原始题目编码（例如 ``Q2_PR``）；题目
分组按规范题号（如 ``Q2.1``）展示与匹配——同一规范题号下的多个内部
编码（``Q2_PR``/``Q2_VIDEO``）合并为一组。普通路径使用旧解析器生成的
题号。两种结果在本模块之外使用同一份 JSON 契约。
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping


SCHEMA_VERSION = "1.0"


DEFAULT_QUESTION_LABELS: dict[str, str] = {
    "Q1_1_AUDITION": "Q1.1",
    "Q1_2": "Q1.2",
    "Q2_PR": "Q2.1",
    "Q2_DW": "Q2.2",
    "Q2_VIDEO": "Q2.1",
    "Q3_1_ANIMATE": "Q3.1",
    "Q3_2_3DSMAX": "Q3.2",
    "Q3_3_UNITY": "Q3.3",
    "Q4_1": "Q4.1",
    "Q4_2": "Q4.2",
    "UNKNOWN_IMAGE": "未知图片归属",
    "UNKNOWN_XML": "未知 XML 归属",
    "UNKNOWN": "未识别归属",
}


def _text(value: Any) -> str:
    return str(value or "").strip()


def _split_types(value: Any) -> list[str]:
    if isinstance(value, list):
        return [_text(item) for item in value if _text(item)]
    return [item for item in _text(value).split("|") if item]


def _file_detail(row: Mapping[str, Any]) -> dict[str, Any]:
    """保留 MCP 文件行的展示和人工复核所需字段。"""
    return {
        "relativePath": _text(row.get("file_rel")),
        "fileName": Path(_text(row.get("file_rel"))).name,
        "questionCode": _text(row.get("question")) or "UNKNOWN",
        "fileType": _text(row.get("sniff_type")) or "UNKNOWN",
        "subtype": _text(row.get("subtype")),
        "reason": _text(row.get("reason")),
        "isEmpty": _text(row.get("is_empty")).upper() == "Y",
        "status": _text(row.get("status")) or "OK",
        "abnormalTypes": _split_types(row.get("abnormal_type")),
    }


def _student_template(folder: str, summary: Mapping[str, Any] | None) -> dict[str, Any]:
    summary = summary or {}
    return {
        "studentId": folder,
        "sourceFolder": folder,
        "status": "ABNORMAL" if int(summary.get("n_abnormal_files") or 0) else "OK",
        "isBlank": False,
        "blankReason": None,
        "flags": _split_types(summary.get("flags")),
        "fileCount": int(summary.get("n_files") or 0),
        "emptyFileCount": int(summary.get("n_empty_files") or 0),
        "abnormalFileCount": int(summary.get("n_abnormal_files") or 0),
        "questions": [],
        "unassignedFiles": [],
        "files": [],
    }


def build_candidate_assignment_result(
    mcp_result: Mapping[str, Any],
    *,
    question_labels: Mapping[str, str] | None = None,
    paper_code: str | None = None,
) -> dict[str, Any]:
    """将 MCP 原始结果转换成按考生、按题目组织的 JSON 对象。

    ``include_files=True`` 是 MCP 调用此转换器时的必要条件；如果调用方只
    返回异常文件，本函数仍会生成结果，但会在 ``warnings`` 中明确说明明细
    不完整，避免前端误显示为完整解析。
    """
    labels = {**DEFAULT_QUESTION_LABELS, **dict(question_labels or {})}
    raw_files = mcp_result.get("files")
    complete_files = isinstance(raw_files, list)
    warnings: list[str] = []
    if not isinstance(raw_files, list):
        raw_files = mcp_result.get("abnormal_files")
        warnings.append("MCP 结果未包含 files 全量明细，当前只保存异常文件")
    if not isinstance(raw_files, list):
        raw_files = []
        warnings.append("MCP 结果未包含文件明细")

    summaries: dict[str, Mapping[str, Any]] = {}
    for item in mcp_result.get("folder_summary") or []:
        if isinstance(item, Mapping):
            folder = _text(item.get("folder"))
            if folder:
                summaries[folder] = item

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for raw_row in raw_files:
        if not isinstance(raw_row, Mapping):
            continue
        folder = _text(raw_row.get("folder"))
        if not folder:
            relative = _text(raw_row.get("file_rel"))
            folder = relative.split("/", 1)[0] if relative else "未识别考生"
        grouped[folder].append(_file_detail(raw_row))

    folders = sorted(set(summaries) | set(grouped))
    students: list[dict[str, Any]] = []
    for folder in folders:
        student = _student_template(folder, summaries.get(folder))
        student_files = sorted(
            grouped.get(folder, []),
            key=lambda item: item["relativePath"].lower(),
        )
        student["files"] = student_files
        if complete_files or folder not in summaries:
            student["fileCount"] = len(student_files)
            student["emptyFileCount"] = sum(1 for item in student_files if item["isEmpty"])
            student["abnormalFileCount"] = sum(
                1 for item in student_files if item["status"] == "ABNORMAL"
            )
        student["status"] = "ABNORMAL" if student["abnormalFileCount"] else student["status"]
        # 空白与“仅空文件”分开归类：空白=考生目录里没有任何作答文件；
        # 仅空文件=有文件提交但全部为空/无有效内容（如 0 字节的 PSD）。
        # isBlank 对两种情况都保持 true（下游空白统计口径不变），细分
        # 类别由 status/emptyOnly 区分，教师能看出“没交”和“交了空文件”。
        student["isBlank"] = not student_files or all(
            bool(item.get("isEmpty")) for item in student_files
        )
        student["emptyOnly"] = bool(student_files) and all(
            bool(item.get("isEmpty")) for item in student_files
        )
        if student["isBlank"]:
            student["status"] = "BLANK" if not student["emptyOnly"] else "EMPTY_ONLY"
            student["blankReason"] = (
                "考生目录为空，未发现作答文件"
                if not student_files
                else "考生提交的文件均为空文件或无有效内容"
            )
            category_flag = "仅空文件" if student["emptyOnly"] else "空白试卷"
            if category_flag not in student["flags"]:
                student["flags"].append(category_flag)

        # 题目分组按规范题号（显示标签）聚合：Q2_PR/Q2_VIDEO 同属 Q2.1，
        # 合并为一组展示与匹配；单个文件的 questionCode 保留内部编码，
        # 人工复核与别名路由不受影响。
        # 无法归属到具体题目的文件（UNKNOWN/UNKNOWN_IMAGE/UNKNOWN_XML）
        # 只进 unassignedFiles：不再生成“未知归属”伪题目分组，避免报告
        # 把同一文件在“未知归属”和“未归属”下重复列出两遍。
        unknown_codes = {"UNKNOWN", "UNKNOWN_IMAGE", "UNKNOWN_XML"}
        by_label: dict[str, list[dict[str, Any]]] = defaultdict(list)
        unassigned_files: list[dict[str, Any]] = []
        for item in student_files:
            if item["questionCode"] in unknown_codes:
                unassigned_files.append(item)
                continue
            label = labels.get(item["questionCode"], item["questionCode"])
            by_label[label].append(item)
        for label in sorted(by_label):
            question_files = by_label[label]
            question = {
                "questionCode": label,
                "questionLabel": label,
                "fileCount": len(question_files),
                "status": "ABNORMAL" if any(
                    item["status"] == "ABNORMAL" for item in question_files
                ) else "OK",
                "abnormalTypes": sorted({
                    issue
                    for item in question_files
                    for issue in item["abnormalTypes"]
                }),
                "files": question_files,
            }
            student["questions"].append(question)
        student["unassignedFiles"] = unassigned_files
        students.append(student)

    abnormal_count = sum(item["abnormalFileCount"] for item in students)
    return {
        "schemaVersion": SCHEMA_VERSION,
        "source": "exam_folder_parser",
    "paperCode": str(paper_code or mcp_result.get("paperCode") or "").strip(),
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "status": "failed" if not mcp_result.get("ok") else "partial" if warnings else "success",
        "error": _text(mcp_result.get("error")) or None,
        "summary": {
            "candidateCount": len(students),
            "assignedCandidateCount": sum(1 for item in students if not item.get("isBlank")),
            "blankCandidateCount": sum(1 for item in students if item.get("isBlank")),
            "fileCount": sum(item["fileCount"] for item in students),
            "abnormalFileCount": abnormal_count,
            "abnormalStudentCount": sum(
                1 for item in students if item["status"] == "ABNORMAL"
            ),
            "mcpResultOk": bool(mcp_result.get("ok")),
        },
        "warnings": warnings,
        "students": students,
    }


def save_candidate_assignment_json(
    mcp_result: Mapping[str, Any],
    output_path: str | Path,
    *,
    question_labels: Mapping[str, str] | None = None,
    paper_code: str | None = None,
) -> dict[str, Any]:
    """转换并保存考生题目归属解析产物，返回写入后的对象。"""
    result = build_candidate_assignment_result(
        mcp_result,
        question_labels=question_labels,
        paper_code=paper_code,
    )
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result
