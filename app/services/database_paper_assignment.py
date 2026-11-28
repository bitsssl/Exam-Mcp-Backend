"""数据库卷（32A 系）考生作答文件逐题归属解析。

数据库技术及应用这类卷型的散文件题目要求直接写在题干里（题干点名文
件名，如“导出到 Excel 文件 customers.xlsx”“生成完全备份文件
AnswerBAK”）。文档解析阶段已按题干匹配把大部分文件挂到题目节点
（students.json 的 sub_question.answer_files）；剩余挂在考生节点、按
类型分组的散文件里：

- 文件名被题干点名的（customers.xlsx / AnswerBAK.* / database.py 等）
  → 按“题干唯一命中”对位到对应小题；
- 考试环境附件（如 tctest/ 下的 ClientInfo.bak、sdata.mdb，全体考生
  内容一致，属提供的素材而非作答）→ 不挂题，保留在 unassignedFiles。
  旧兜底逻辑会把考生级散文件挂到评阅的每一道题，这批附件会污染全部
  题目的评分上下文；本方法生成正式归属后兜底不再触发。

输出与 legacy_question_assignment 同构的统一归属结果，供
persist_candidate_assignments 落库、评阅 build_assignment_files 按题
取文件。每题考生作答内容（questionContents）取自 students.json 的
逐题 answer——数据库卷的作答文本在解析阶段已按题拆好，无需再走
11 系的关键词字段抽取；这里只做归属与内容挂靠，不重复解析文档。
"""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from app.services.assignment_strategies import (
    DATABASE_FILE_ASSIGNMENT,
    _file_item,
    _flatten_files,
    _question_no,
)


def _question_stem_text(question: Mapping[str, Any], parent_text: str = "") -> str:
    """题干匹配文本：小题题干 + 所属大题标题（文件名要求常写在大题说明里）。"""
    return f"{parent_text}\n{question.get('question') or ''}"


def _file_match_tokens(item: Mapping[str, Any]) -> list[str]:
    """题干点名匹配用的文件名 token：完整文件名 + 去扩展名（AnswerBAK.bak → answerbak）。"""
    name = Path(str(item.get("fileName") or item.get("relativePath") or "")).name.lower()
    if not name:
        return []
    tokens = [name]
    stem = Path(name).stem.lower()
    if stem and stem != name and len(stem) >= 6:
        tokens.append(stem)
    return tokens


def _is_tctest_file(relative_path: str) -> bool:
    """tctest/ 是考试环境自带的测试目录（全体考生内容一致，如
    ClientInfo.bak/sdata.mdb），不属于考生作答——整目录不进归属档案，
    只提取每个考生 KS 文件夹下的文件。"""
    parts = [part.lower() for part in Path(str(relative_path).replace("\\", "/")).parts]
    return "tctest" in parts


def _file_type_label(item: Mapping[str, Any]) -> str:
    """答案文件说明里展示的文件类型名（Excel表格/数据库备份/数据文件等）。"""
    return str(item.get("fileType") or item.get("subtype") or "").strip() or "文件"


def build_database_assignment_result(students: list[Mapping[str, Any]] | None) -> dict[str, Any]:
    """把数据库卷考生解析结构转成按题归属的统一归属结果。

    归属来源按优先级：
    1. students.json 题目节点已挂的 answer_files（文档解析阶段的题干匹配）；
    2. 考生级散文件按“文件名在题干中唯一命中”对位；
    3. 仍未命中的（环境附件/素材）留在 unassignedFiles，不挂到任何题目。

    同时生成 questionContents（每题考生作答内容）：数据库卷的作答文本
    已在解析阶段从答卷文档按题拆好（students.json 逐题 answer），这里
    原样挂进归属档案，供答案抽取报告/详情页按题展示——不再依赖 11 系
    的内容抽取（关键词字段表），数据库卷没有这类字段。
    """
    output_students: list[dict[str, Any]] = []
    for raw_student in students or []:
        if not isinstance(raw_student, Mapping):
            continue
        student_no = str(raw_student.get("id") or raw_student.get("studentId") or "").strip()
        if not student_no:
            continue

        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        assigned_paths: set[str] = set()
        stems: list[tuple[str, str]] = []  # (question_no, 题干文本)
        question_texts: dict[str, str] = {}  # question_no -> 答卷文档拆出的作答文本

        result = raw_student.get("result") or []
        for major_index, major in enumerate(result, 1):
            if not isinstance(major, Mapping):
                continue
            parent_text = str(major.get("question") or "").split("\n", 1)[0]
            subs = major.get("sub_question")
            sub_items = subs if isinstance(subs, list) and subs else [major]
            for sub_index, question in enumerate(sub_items, 1):
                if not isinstance(question, Mapping):
                    continue
                question_no = _question_no(major_index, sub_index, len(sub_items))
                stems.append((question_no, _question_stem_text(question, parent_text)))
                question_texts[question_no] = str(question.get("answer") or "").strip()
                for file_item in _flatten_files(question.get("answer_files"), "question"):
                    if _is_tctest_file(file_item["relativePath"]):
                        continue
                    file_item["questionCode"] = question_no
                    grouped[question_no].append(file_item)
                    assigned_paths.add(file_item["relativePath"])
                # 答卷文档里按题切出的插图（关系图、界面截图等）也是该题作答：
                # 以图片路径作为文件条目并入，图片题（如 2.2 关系图）的
                # “答案结果文件”因此能看到考生的图片路径。relativePath 带
                # parsed/ 前缀（图片相对解析产物目录存放），评分服务按
                # media_path 向上推断数据集根后即可定位真实文件
                for image in question.get("images") or []:
                    image_ref = str(image or "").strip().replace("\\", "/")
                    if not image_ref or "blank_paper/" in image_ref.lower():
                        continue
                    grouped[question_no].append({
                        "relativePath": f"parsed/{image_ref}",
                        "fileName": image_ref,
                        "fileType": "图片",
                        "questionCode": question_no,
                        "reason": f"文件为答卷文档插图，归属到 {question_no}",
                        "isEmpty": False,
                        "status": "OK",
                        "abnormalTypes": [],
                    })
                    assigned_paths.add(f"parsed/{image_ref}")

        # 考生级散文件：tctest/ 等环境附件整目录跳过；其余 KS 内文件
        # 按“题干点名唯一命中”挂题，未命中的留在 unassignedFiles
        unassigned: list[dict[str, Any]] = []
        # 数据库引擎数据文件（.mdf/.ldf/.accdb/.mdb/.dbf 等）是“创建数据库”
        # 采分点的作答本体：题干点名的库名（如 Answer）会同时出现在导出脚本、
        # 应用程序连接等其他小题的题干里，唯一命中必然失败——这类文件优先
        # 挂到“创建/新建/建立数据库”的那道题（唯一命中才采信）。
        db_engine_exts = {".mdf", ".ldf", ".accdb", ".mdb", ".dbf", ".sqlite", ".mdb3"}
        creation_hits = [
            qno for qno, stem_text in stems
            # “创建(一个)?数据库”命中创建题；排除引用场景——2.2“创建数据库
            # 关系图”、2.5“备份所创建数据库”、4.1“访问你所创建的数据库”
            # 都含“创建…数据库”字样但不是建库题，避免多处命中放弃挂题
            if re.search(r"(创建|新建|建立)\s*(一个|新)?\s*数据库(?!的|关系|连接|管理|系统)", stem_text)
        ]
        creation_question = creation_hits[0] if len(creation_hits) == 1 else None
        for file_item in _flatten_files(raw_student.get("answer_files"), "student"):
            if file_item["relativePath"] in assigned_paths:
                continue
            if _is_tctest_file(file_item["relativePath"]):
                continue
            if creation_question and Path(file_item["fileName"] or "").suffix.lower() in db_engine_exts:
                file_item["questionCode"] = creation_question
                grouped[creation_question].append(file_item)
                assigned_paths.add(file_item["relativePath"])
                continue
            matched = [
                question_no
                for question_no, stem_text in stems
                if any(token in stem_text.lower() for token in _file_match_tokens(file_item))
            ]
            if len(matched) == 1:
                file_item["questionCode"] = matched[0]
                grouped[matched[0]].append(file_item)
                assigned_paths.add(file_item["relativePath"])
            else:
                file_item["questionCode"] = "UNASSIGNED"
                file_item["reason"] = (
                    f"文件为{_file_type_label(file_item)}，未命中题干点名的文件名，按考试附件处理"
                )
                unassigned.append(file_item)

        questions = []
        question_contents: list[dict[str, Any]] = []
        all_files = []
        for question_no in sorted(grouped):
            # 同一文件可能在多个题目节点重复出现（文档解析合并产物），按路径去重
            deduped: dict[str, dict[str, Any]] = {}
            for file_item in grouped[question_no]:
                deduped.setdefault(file_item["relativePath"], file_item)
            files = list(deduped.values())
            for file_item in files:
                # 答案文件说明面向教师：写清文件类型与归属题号
                file_item["reason"] = f"文件为{_file_type_label(file_item)}，归属到 {question_no}"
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

        # 每题考生内容：文本来自答卷文档逐题 answer；来源优先挂该题的
        # 作答文件（文件题的内容就是文件本身），无文件时挂答卷文档
        for question_no, stem_text in stems:
            files = next((q["files"] for q in questions if q["questionCode"] == question_no), [])
            source_file = "、".join(dict.fromkeys(
                str(f.get("fileName") or "") for f in files if f.get("fileName")
            ))
            if files:
                source_type = str(files[0].get("fileType") or files[0].get("subtype") or "")
            else:
                source_file = "答卷文档"
                source_type = "DOC"
            question_contents.append({
                "questionNo": question_no,
                "fields": {},
                "sourceFile": source_file,
                "sourceType": source_type,
                "answerText": question_texts.get(question_no, ""),
            })

        # 空白判定：文件与作答文本都没有才算空白——数据库卷的考生可以
        # 全部作答在答卷文档里（文本）而不产出任何文件，只看文件数会把
        # 这类考生误标成“空白试卷”
        has_text = any(str(text or "").strip() for text in question_texts.values())
        is_blank = not all_files and not has_text
        output_students.append({
            "studentId": student_no,
            "sourceFolder": student_no,
            "status": "OK",
            "isBlank": is_blank,
            "blankReason": "未提取到题目级作答文件与作答文本" if is_blank else None,
            "flags": ["空白试卷"] if is_blank else [],
            "fileCount": len(all_files),
            "emptyFileCount": sum(1 for item in all_files if item.get("isEmpty")),
            "abnormalFileCount": 0,
            "questions": questions,
            "questionContents": question_contents,
            "unassignedFiles": unassigned,
            "files": all_files,
        })

    return {
        "schemaVersion": "1.0",
        "source": DATABASE_FILE_ASSIGNMENT,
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
