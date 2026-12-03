"""考试级考生题目归属解析流水线。

本模块连接三个职责明确的边界：

* ``parser_mcp_marketplace``：调用试卷文件夹解析 MCP；
* ``candidate_assignment``：把 MCP 明细整理成稳定 JSON；
* ``candidate_assignment_store``：在试卷包登记后写入数据库。

流水线本身不参与评分，也不改变现有答卷文档转换结果。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

from app.services.candidate_assignment import build_candidate_assignment_result
from app.services import content_mcp_11a
from app.services.candidate_assignment_store import (
    SUPPORTED_PAPER_CODE,
    delete_candidate_assignments,
    save_candidate_assignment,
)
from app.services.parser_mcp_marketplace import parse_exam_folder
from app.services.assignment_strategies import (
    DATABASE_FILE_ASSIGNMENT,
    LEGACY_STRATEGY,
    MCP_STRATEGY,
    build_legacy_assignment_result,
    normalize_strategy,
)
from app.services.database_paper_assignment import build_database_assignment_result


ASSIGNMENT_ARTIFACT_RELATIVE_PATH = "parsed/candidate-assignment/candidate-assignments.json"


def is_supported_paper(paper_code: str | None) -> bool:
    return str(paper_code or "").strip().upper() == SUPPORTED_PAPER_CODE


def _resolve_mcp_root(root_dir: str | Path, paper_code: str) -> Path:
    """兼容 ``<根目录>/<试卷>/<考生>`` 和 ``<根目录>/<考生>`` 两种布局。"""
    root = Path(root_dir)
    if not root.is_dir():
        return root
    normalized_paper = str(paper_code or "").strip().upper()
    candidates = [
        child for child in root.iterdir()
        if child.is_dir() and child.name.upper().startswith(normalized_paper)
    ]
    if len(candidates) == 1:
        return candidates[0]
    return root


def _attach_content_extraction(
    assignment_result: dict[str, Any],
    root_dir: str | Path,
    paper_code: str,
    prefer_suffix: str | None = None,
    question_answer_texts: dict[str, dict[str, str]] | None = None,
) -> None:
    """按试卷代码调用内容抽取 MCP 服务，把每生抽取内容并入归属结果。

    抽取内容挂在每生 ``extractedContent`` 键上（随 assignment_json 落库、
    透传前端）；抽取失败只记 warning，不影响文件归属结果本身。
    prefer_suffix 为考试空白卷后缀（.xlsx/.docx），抽取服务按卷型
    只读对应后缀的考生答卷文档。

    question_answer_texts：考生学号 → 题号 → 考生解析中的作答文本
    （11 系合并卷每份答卷文档一道题，Excel 表格作答不在关键词字段里，
    只存在于考生解析结构中）。与解析阶段记录的“题号→答卷文档”映射
    （``questionDocuments``）配合，把每道题的抽取内容组装成
    ``questionContents``（Word 题挂关键词字段、Excel 题挂表格文本），
    供前端“抽取内容”按题展示。
    """
    if not isinstance(assignment_result, dict) or assignment_result.get("status") == "failed":
        return
    if not content_mcp_11a.is_supported_paper(paper_code):
        return
    try:
        extraction = content_mcp_11a.extract_student_answers(root_dir, prefer_suffix=prefer_suffix)
    except Exception as exc:
        assignment_result.setdefault("warnings", []).append(
            f"{content_mcp_11a.PAPER_CODE} 内容抽取失败: {exc}"
        )
        return
    extracted = extraction.get("students") or {}
    answer_texts = question_answer_texts or {}
    matched = 0
    for student in assignment_result.get("students") or []:
        if not isinstance(student, dict):
            continue
        student_id = str(student.get("studentId") or "").strip()
        content = extracted.get(student_id)
        if content:
            student["extractedContent"] = content
            matched += 1
            # 按题挂靠：解析阶段记录的“题号→答卷文档”映射 + 每份文档的
            # 关键词字段 + 考生解析中的作答文本 → 每道题的抽取内容。
            doc_map = student.get("questionDocuments") or {}
            documents = content.get("documents") or []
            texts = answer_texts.get(student_id) or {}
            if doc_map or texts:
                question_contents = []
                for question_no in sorted(set(doc_map) | set(texts), key=lambda v: (int(v) if str(v).isdigit() else 999, str(v))):
                    base = str(doc_map.get(question_no) or "").replace("\\", "/").split("/")[-1].lower()
                    doc = next(
                        (d for d in documents if str(d.get("sourceFile") or "").replace("\\", "/").split("/")[-1].lower() == base),
                        None,
                    ) if base else None
                    entry = {
                        "questionNo": question_no,
                        "fields": (doc or {}).get("fields") or {},
                        "sourceFile": (doc or {}).get("sourceFile") or "",
                        "sourceType": (doc or {}).get("sourceType") or "",
                    }
                    text = str(texts.get(question_no) or "").strip()
                    if text:
                        entry["answerText"] = text
                    if entry["fields"] or text:
                        question_contents.append(entry)
                if question_contents:
                    student["questionContents"] = question_contents
    result_warnings = assignment_result.setdefault("warnings", [])
    result_warnings.extend(
        warning for warning in (extraction.get("warnings") or []) if warning
    )
    if extracted and matched < len(extracted):
        result_warnings.append(
            f"{content_mcp_11a.PAPER_CODE} 内容抽取: {matched}/{len(extracted)} 名考生命中归属结果"
        )


def _clear_text_paper_question_files(assignment_result: dict[str, Any]) -> None:
    """11 系纯文本卷：考生作答在抽取内容里，归属结果不再保留任何文件。

    试卷包 KS 里的杂项文件（如 ExcelA.xlsx）是旧题目级文件提取结果并入
    的，不是本题答案——题目挂文件、未归属文件（unassignedFiles）、考生
    文件清单全部清空，考生与包级文件计数同步归零，避免内容抽取考试的
    报告混入旧流程的文件（上线口径：内容抽取卷的归属结果里只有文本内容）。
    """
    for student in assignment_result.get("students") or []:
        if not isinstance(student, dict):
            continue
        for question in student.get("questions") or []:
            if isinstance(question, dict):
                question["files"] = []
                question["fileCount"] = 0
        student["files"] = []
        student["unassignedFiles"] = []
        student["fileCount"] = 0
        student["emptyFileCount"] = 0
        student["abnormalFileCount"] = 0
    summary = assignment_result.get("summary")
    if isinstance(summary, dict):
        summary["fileCount"] = 0
        summary["abnormalFileCount"] = 0


def parse_candidate_assignments(
    root_dir: str | Path,
    output_dir: str | Path,
    *,
    paper_code: str | None,
    strategy: str | None = None,
    parsed_students: list[dict[str, Any]] | None = None,
    content_extract_suffix: str | None = None,
) -> dict[str, Any] | None:
    """按考试策略生成统一归属结果，并把结果写入暂存包。

    content_extract_suffix：考试空白卷后缀（.xlsx/.docx），内容抽取按
    卷型只读对应后缀的考生答卷文档。
    """
    resolved_strategy = normalize_strategy(strategy, paper_code=paper_code)
    if resolved_strategy == DATABASE_FILE_ASSIGNMENT:
        # 数据库卷（32A 系）：题干点名作答文件名，按文件名逐题归属；
        # 作答文本以 students.json 逐题 answer 为准，这里只做文件归属，
        # 不做 11 系的内容抽取。答卷文档插图不进归属档案（作答文本占位符
        # 已随题展示，评阅视觉证据由 build_grading_context 从题节点提供）。
        assignment_result = build_database_assignment_result(parsed_students, root_dir=root_dir)
        assignment_result["paperCode"] = str(paper_code or "")
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        (output_path / "candidate-assignments.json").write_text(
            json.dumps(assignment_result, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return assignment_result
    if resolved_strategy == LEGACY_STRATEGY:
        assignment_result = build_legacy_assignment_result(parsed_students)
        assignment_result["paperCode"] = str(paper_code or "")
        # 解析阶段为 11 系对位卷记录的“题号→答卷文档”映射透传给归属结果，
        # 内容抽取据此把每份文档的关键词字段/作答文本挂到对应题目上。
        documents_by_student = {
            str(student.get("id") or student.get("studentId") or "").strip(): student.get("question_documents") or {}
            for student in (parsed_students or [])
            if isinstance(student, Mapping)
        }
        for student in assignment_result.get("students") or []:
            if not isinstance(student, dict):
                continue
            documents = documents_by_student.get(str(student.get("studentId") or "").strip())
            if documents:
                student["questionDocuments"] = documents
        # 考生解析中的作答文本按题收集（Excel 表格作答不在关键词字段里）。
        question_answer_texts: dict[str, dict[str, str]] = {}
        for student in (parsed_students or []):
            if not isinstance(student, Mapping):
                continue
            student_no = str(student.get("id") or student.get("studentId") or "").strip()
            if not student_no:
                continue
            per_question: dict[str, str] = {}
            for major_index, major in enumerate(student.get("result") or [], 1):
                if not isinstance(major, Mapping):
                    continue
                subs = major.get("sub_question")
                sub_items = subs if isinstance(subs, list) and subs else [major]
                text = "\n".join(
                    str(sub.get("answer") or "").strip()
                    for sub in sub_items
                    if isinstance(sub, Mapping) and str(sub.get("answer") or "").strip()
                )
                if text:
                    per_question[str(major_index)] = text
            if per_question:
                question_answer_texts[student_no] = per_question
        _attach_content_extraction(
            assignment_result, root_dir, str(paper_code or ""),
            prefer_suffix=content_extract_suffix,
            question_answer_texts=question_answer_texts,
        )
        # 表格作答文本卷（11A/12G 等）：考生作答在抽取内容里，归属题目不再
        # 挂 KS 杂项文件。仅在内容抽取真正有产出（有考生命中）时才清空——
        # 抽取失败时保留文件归属，避免整包"文本内容=无、文件数=0"全空。
        if any(
            isinstance(student, dict) and student.get("extractedContent")
            for student in assignment_result.get("students") or []
        ):
            _clear_text_paper_question_files(assignment_result)
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        (output_path / "candidate-assignments.json").write_text(
            json.dumps(assignment_result, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return assignment_result

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    mcp_root = _resolve_mcp_root(root_dir, str(paper_code))
    mcp_result = parse_exam_folder(
        root_dir=str(mcp_root),
        out_dir=str(output_path),
        include_files=True,
    )
    assignment_result = build_candidate_assignment_result(
        mcp_result,
        paper_code=str(paper_code or "").strip(),
    )
    _attach_content_extraction(assignment_result, root_dir, str(paper_code or ""), prefer_suffix=content_extract_suffix)
    # 注意：这里不能调用 _clear_text_paper_question_files——那是 11 系纯文本卷
    # 专用逻辑（文本题答案在抽取字段里，KS 杂项文件要清空）。文件作答卷
    # （数字媒体 33A 等）的 KS 工程文件就是考生答案，清空会导致抽取文件数
    # 全 0、考生被误标空白。各卷型按自己的策略走，互不混用。
    artifact_path = output_path / "candidate-assignments.json"
    artifact_path.write_text(
        json.dumps(assignment_result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return assignment_result


def load_candidate_assignments_artifact(*roots: str | Path) -> dict[str, Any] | None:
    """从最终目录或暂存目录读取归属结果。"""
    relative_path = Path("parsed") / "candidate-assignment" / "candidate-assignments.json"
    for root in roots:
        if not root:
            continue
        path = Path(root) / relative_path
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, TypeError, ValueError):
            continue
        if isinstance(value, dict):
            return value
    return None


def _candidate_json(assignment_result: Mapping[str, Any], student: Mapping[str, Any]) -> dict[str, Any]:
    """生成单个考生的完整归属报告 JSON。"""
    candidate = dict(assignment_result)
    candidate["student"] = dict(student)
    candidate.pop("students", None)
    candidate["summary"] = {
        "candidateCount": 1,
        "blankCandidateCount": 1 if student.get("isBlank") else 0,
        "fileCount": int(student.get("fileCount") or 0),
        "abnormalFileCount": int(student.get("abnormalFileCount") or 0),
        "abnormalStudentCount": 1 if student.get("status") == "ABNORMAL" else 0,
        "mcpResultOk": bool((assignment_result.get("summary") or {}).get("mcpResultOk")),
    }
    return candidate


def persist_candidate_assignments(
    db,
    *,
    local_package_id: int,
    subject_id: int,
    exam_id: int,
    creator_id: int,
    assignment_result: Mapping[str, Any] | None,
) -> int:
    """把归属结果按考生写入数据库，返回写入数量。"""
    if not assignment_result:
        return 0

    students = assignment_result.get("students")
    if not isinstance(students, list):
        return 0

    # 同一个 source_token 重新登记时，移除旧考生集合，避免已删除考生残留。
    delete_candidate_assignments(db, local_package_id=local_package_id)
    saved = 0
    overall_status = str(assignment_result.get("status") or "success").strip().lower()
    assignment_source = str(assignment_result.get("source") or LEGACY_STRATEGY).strip()
    for student in students:
        if not isinstance(student, Mapping):
            continue
        student_no = str(student.get("studentId") or student.get("sourceFolder") or "").strip()
        if not student_no:
            continue
        # 空文件夹考生只在解析报告中统计，不进入题目归属表；没有可归属
        # 文件就不应出现在“考生题目归属”折叠列表里。
        if assignment_source == MCP_STRATEGY and (student.get("isBlank") or str(student.get("status") or "").upper() == "BLANK"):
            continue
        candidate_status = "success"
        # 仅空文件（有文件提交但全部为空/无有效内容）单独成类，列表里
        # 与“完成/空白试卷/部分异常/失败”并列展示
        if str(student.get("status") or "").strip().upper() == "EMPTY_ONLY":
            candidate_status = "empty_only"
        elif overall_status == "failed" or student.get("status") == "ABNORMAL":
            candidate_status = "partial" if overall_status != "failed" else "failed"
        save_candidate_assignment(
            db,
            local_package_id=local_package_id,
            subject_id=subject_id,
            exam_id=exam_id,
            creator_id=creator_id,
            student_no=student_no,
            assignment_json=_candidate_json(assignment_result, student),
            status=candidate_status,
            error_message=str(assignment_result.get("error") or "").strip() or None,
            paper_code=str(assignment_result.get("paperCode") or "").strip() or None,
            assignment_source=assignment_source,
        )
        saved += 1
    return saved
