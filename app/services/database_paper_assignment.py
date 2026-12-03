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

import os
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

# 第四大题扫描时需要跳过的编译产物/依赖/框架内部/环境目录
_Q4_SKIP_DIRS = {
    "bin", "obj", "packages", "node_modules", ".git", ".vs", ".vscode",
    ".idea", "__pycache__", ".kstudio", ".kesplus", "tctest", "__macosx",
}
# 非第四大题的文档/数据库/表格/建模/IDE 临时锁文件扩展名
_Q4_NON_PROJECT_EXTS = {
    ".doc", ".docx", ".pdf", ".mht", ".bak", ".dmp", ".mdf", ".ldf",
    ".accdb", ".mdb", ".dbf", ".sqlite", ".mdb3", ".mwb", ".ibd",
    ".bacpac", ".nb3", ".nbakmysql", ".ncx", ".sdf", ".laccdb", ".sql",
    ".ssmssln", ".ssmssqlproj", ".sqlproj", ".sqlsuo", ".ssms_suo",
    ".xlsx", ".xls", ".csv", ".data", ".vsdx", ".classdiagram",
    ".layout", ".modelproj", ".uml", ".suo", ".user", ".dbmdl",
    ".trc", ".vssettings",
    # 静态图标/主题图片资源不属于源码工程交付文件
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".ico", ".svg", ".webp",
}
# 明确属于常规开发工具（VS / C# / VB / ASP.NET / Python / Java / C++ 等）的扩展名
_Q4_STANDARD_EXTS = {
    ".cs", ".vb", ".py", ".ipynb", ".aspx", ".ascx", ".asmx", ".asax",
    ".master", ".asp", ".java", ".cpp", ".c", ".h", ".php",
    ".sln", ".csproj", ".vbproj", ".resx", ".config", ".settings",
    ".myapp", ".iml", ".frm", ".vbp", ".xsc", ".xss",
}
# 明确属于 KES Plus 等低代码前端工程的扩展名
_Q4_KESPLUS_EXTS = {".vue", ".jsx", ".tsx", ".ts", ".scss", ".less"}
# 两种开发方式都可能用到的通用工程文件（按所在工程树归属，无法单归属则两侧共用）
_Q4_SHARED_EXTS = {".js", ".html", ".htm", ".css", ".json"}
_Q4_KESPLUS_PATH_TOKENS = {"views", "kesplus", "uavmodule", "components", "locales", "models"}
_Q4_STD_HINT_MARKERS = ("常规开发工具", "visual studio", "winforms", "windows 窗体")
_Q4_KES_HINT_MARKERS = ("kes plus", "kes-plus", "kesplus", "低代码")


def _split_q4_branches(stems: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    """从题干列表识别第四大题的常规开发工具小题列表与 KES Plus 小题列表。"""
    q4_stems: list[tuple[int, str, str]] = []
    for qno, stem_text in stems:
        match = re.fullmatch(r"4(?:\.(\d+))?", str(qno).strip())
        if not match:
            continue
        sub_idx = int(match.group(1)) if match.group(1) else 0
        q4_stems.append((sub_idx, qno, stem_text))
    q4_stems.sort(key=lambda item: item[0])
    if not q4_stems:
        return [], []

    standard_qnos: list[str] = []
    kesplus_qnos: list[str] = []
    current_branch = "standard"
    for _sub_idx, qno, stem_text in q4_stems:
        low = str(stem_text or "").lower()
        if any(marker in low for marker in _Q4_KES_HINT_MARKERS):
            current_branch = "kesplus"
        elif any(marker in low for marker in _Q4_STD_HINT_MARKERS):
            current_branch = "standard"
        if current_branch == "kesplus":
            kesplus_qnos.append(qno)
        else:
            standard_qnos.append(qno)

    # 8 小题结构兜底（与模块 23 保持一致：4.1–4.4 常规开发工具，4.5–4.8 KES Plus）
    if not kesplus_qnos and len(q4_stems) == 8:
        all_qnos = [item[1] for item in q4_stems]
        return all_qnos[:4], all_qnos[4:]
    return standard_qnos, kesplus_qnos


def _build_student_ks_dir_map(root_dir: str | Path | None) -> dict[str, Path]:
    """一次遍历 input 顶层目录，建立 学号 → KS 目录（或考生目录）的快速索引。"""
    mapping: dict[str, Path] = {}
    if not root_dir:
        return mapping
    root = Path(root_dir)
    if not root.is_dir():
        return mapping

    def _register(candidate_dir: Path) -> None:
        raw_name = candidate_dir.name.strip()
        if not raw_name or raw_name.startswith(".") or raw_name.lower() in _Q4_SKIP_DIRS:
            return
        student_no = re.sub(r"_ks$", "", raw_name, flags=re.IGNORECASE).strip()
        if not student_no:
            return
        ks_dir = candidate_dir / "KS"
        resolved = ks_dir if ks_dir.is_dir() else candidate_dir
        # 若同名已存在，优先保留带 KS 子目录的匹配
        if student_no not in mapping or (ks_dir.is_dir() and mapping[student_no].name.lower() != "ks"):
            mapping[student_no] = resolved

    try:
        for child in sorted(root.iterdir()):
            if not child.is_dir() or child.name.startswith(".") or child.name.lower() in _Q4_SKIP_DIRS:
                continue
            _register(child)
            # 常见结构：input/<试卷前缀>/<学号>/KS/
            try:
                for grand in sorted(child.iterdir()):
                    if grand.is_dir() and not grand.name.startswith(".") and grand.name.lower() not in _Q4_SKIP_DIRS:
                        _register(grand)
            except OSError:
                continue
    except OSError:
        return mapping
    return mapping


def _q4_file_type_label(ext: str, branch: str) -> str:
    if branch == "kesplus":
        if ext in {".vue", ".jsx", ".tsx", ".ts", ".js"}:
            return "KES Plus源码"
        if ext in {".scss", ".less", ".css"}:
            return "KES Plus样式"
        return "KES Plus工程文件"
    if branch == "standard":
        if ext in {".sln", ".csproj", ".vbproj", ".iml", ".vbp"}:
            return "应用程序工程"
        if ext in {".config", ".settings", ".myapp", ".resx", ".xsc", ".xsd", ".xss"}:
            return "应用程序配置"
        return "应用程序源码"
    return "第四大题工程文件"


def _collect_student_q4_files(
    student_ks_dir: Path,
    root_dir: Path,
    assigned_paths: set[str],
) -> list[tuple[str, dict[str, Any]]]:
    """扫描考生 KS 目录，提取第四大题相关工程/源码文件并判定归属分支。

    返回值每项为 (branch, file_item)，其中 branch 取值：
      - 'standard'：常规开发工具（对应 4.1–4.4）
      - 'kesplus'：KES Plus 低代码（对应 4.5–4.8）
      - 'both'：两种开发方式共用/无法单归属（同时挂到常规与 KES Plus 的每道题）
    """
    if not student_ks_dir.is_dir():
        return []

    raw_candidates: list[tuple[Path, str, str, tuple[str, ...]]] = []
    # 记录每个一级子目录（以及 KS 根层级）下观测到的特征，用于辅助归类 .js/.html/.css/.json 等通用文件
    tree_has_std: dict[str, bool] = defaultdict(bool)
    tree_has_kes: dict[str, bool] = defaultdict(bool)

    for current, dirnames, filenames in os.walk(student_ks_dir, onerror=lambda _err: None):
        current_path = Path(current)
        rel_dir_parts = current_path.relative_to(student_ks_dir).parts
        top_key = rel_dir_parts[0].lower() if rel_dir_parts else "__root__"
        # 若存在 .kesplus 目录或 .kesplus.js，标记该目录树为 KES Plus 工程（随后跳过框架内部目录）
        if any(d.lower() == ".kesplus" for d in dirnames) or any(f.lower() == ".kesplus.js" for f in filenames):
            tree_has_kes[top_key] = True
        if any(p.lower() in _Q4_KESPLUS_PATH_TOKENS for p in rel_dir_parts):
            tree_has_kes[top_key] = True

        dirnames[:] = sorted(
            d for d in dirnames
            if not d.startswith(".") and d.lower() not in _Q4_SKIP_DIRS
        )

        for fname in sorted(filenames):
            if fname.startswith(".") or fname.startswith("~$"):
                continue
            fp = current_path / fname
            ext = fp.suffix.lower()
            if not ext or ext in _Q4_NON_PROJECT_EXTS:
                continue
            try:
                rel_from_root = fp.relative_to(root_dir).as_posix()
            except ValueError:
                rel_from_root = fp.relative_to(student_ks_dir).as_posix()
            if rel_from_root in assigned_paths or _is_tctest_file(rel_from_root):
                continue

            rel_in_ks = fp.relative_to(student_ks_dir).as_posix()
            parts_low = tuple(p.lower() for p in Path(rel_in_ks).parts[:-1])
            stem_low = fp.stem.lower()

            # .xsd / .xml / .txt 只在位于工程子目录或明确为第四大题工程文件时纳入，
            # 排除前三大题的 AnswerBAK.xsd / uav.xml / AnswerBAK.txt 及 SSMS 脚本生成报告等。
            if ext == ".html" and "generatescriptreport" in stem_low:
                continue
            if ext in {".xsd", ".xml", ".txt"}:
                if not parts_low and not any(k in stem_low for k in ("uavproject", "无人机", "flight", "kesplus")):
                    continue
                if stem_low.startswith(("answerbak", "uav", "untitled")):
                    continue

            if ext in _Q4_STANDARD_EXTS or (ext == ".xsd" and parts_low):
                tree_has_std[top_key] = True
            if ext in _Q4_KESPLUS_EXTS or any(p in _Q4_KESPLUS_PATH_TOKENS for p in parts_low):
                tree_has_kes[top_key] = True

            if ext in _Q4_STANDARD_EXTS or ext in _Q4_KESPLUS_EXTS or ext in _Q4_SHARED_EXTS or ext in {".xsd", ".xml", ".txt"}:
                raw_candidates.append((fp, rel_from_root, rel_in_ks, parts_low))

    if not raw_candidates:
        return []

    student_has_std = any(tree_has_std.values())
    student_has_kes = any(tree_has_kes.values())

    results: list[tuple[str, dict[str, Any]]] = []
    for fp, rel_from_root, rel_in_ks, parts_low in raw_candidates:
        ext = fp.suffix.lower()
        top_key = parts_low[0] if parts_low else "__root__"

        if ext in _Q4_STANDARD_EXTS or ext == ".xsd":
            branch = "standard"
        elif ext in _Q4_KESPLUS_EXTS:
            branch = "kesplus"
        else:
            # 通用文件（.js/.html/.css/.json/.xml/.txt）：优先按所在目录树判定，
            # 目录树同时含两类特征或无法单归属时标为 both（两侧题目都展示）。
            in_kes_path = any(p in _Q4_KESPLUS_PATH_TOKENS for p in parts_low)
            t_std = tree_has_std[top_key]
            t_kes = tree_has_kes[top_key] or in_kes_path
            if t_std and t_kes:
                branch = "both"
            elif t_kes:
                branch = "kesplus"
            elif t_std:
                branch = "standard"
            elif student_has_kes and not student_has_std:
                branch = "kesplus"
            elif student_has_std and not student_has_kes:
                branch = "standard"
            else:
                branch = "both"

        try:
            file_size = fp.stat().st_size
        except OSError:
            file_size = 0

        file_type = _q4_file_type_label(ext, branch)
        subtype = (
            "常规开发工具" if branch == "standard"
            else "KES Plus" if branch == "kesplus"
            else "常规开发工具/KES Plus共用"
        )
        file_item = {
            "relativePath": rel_from_root,
            # 子目录文件保留 KS 内相对路径，避免多个同名 form.vue / index.vue 在文件名列混淆
            "fileName": rel_in_ks,
            "questionCode": "UNASSIGNED",
            "fileType": file_type,
            "subtype": subtype,
            "reason": "",
            "isEmpty": file_size == 0,
            "status": "OK",
            "abnormalTypes": [],
        }
        results.append((branch, file_item))

    return results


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


_IGNORED_PATH_SEGMENTS = {
    "tctest", ".venv", "venv", "site-packages", ".kesplus", ".kstudio",
    "node_modules", "__pycache__", ".git", ".vs", "__macosx",
}
_IGNORED_NOISE_EXTS = {".laccdb"}


def _is_tctest_file(relative_path: str) -> bool:
    """tctest/ 等考试环境附件与 .venv/.kesplus/.kstudio 依赖/配置缓存、
    .laccdb 临时锁文件不属于考生作答——整类跳过，不进归属与未归属表。"""
    norm = Path(str(relative_path).replace("\\", "/"))
    parts = [part.lower() for part in norm.parts]
    if any(part in _IGNORED_PATH_SEGMENTS for part in parts):
        return True
    name = norm.name
    if not name or name.startswith(".") or name.startswith("~$"):
        return True
    if norm.suffix.lower() in _IGNORED_NOISE_EXTS:
        return True
    return False


def _is_db_backup_file(file_name: str) -> bool:
    """判定是否为数据库备份题（如 2.5）交付的数据库备份文件。

    Kingbase ES 默认按时间戳导出 DB_YYYY-MM-DD_*.dmp，部分考生也会把
    AnswerBAK 拼成 AnserBAK.dmp / AnswerBAK.bmp.dmp / Answer.bak / AswerBAK，
    不能只靠题干精确文件名匹配，否则会落入未归属。
    排除 .json.bak / .mwb.bak / .config.bak 等非数据库备份的辅助备份文件。
    """
    name = Path(str(file_name or "")).name.strip()
    if not name or name.startswith("."):
        return False
    low = name.lower()
    ext = Path(low).suffix
    if ext in {".dmp", ".bacpac", ".nbakmysql"}:
        return True
    if ext == ".bak":
        if low.endswith((".json.bak", ".mwb.bak", ".config.bak", ".xml.bak", ".txt.bak")):
            return False
        return True
    if ext in {".accdb", ".mdb", ".sql"} and "bak" in Path(low).stem:
        return True
    if not ext and "bak" in low:
        return True
    return False


def _extract_stems_from_student(raw_student: Mapping[str, Any]) -> list[tuple[str, str]]:
    stems: list[tuple[str, str]] = []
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
    return stems


def _resolve_canonical_stems(students: list[Mapping[str, Any]] | None) -> list[tuple[str, str]]:
    """从整包考生中挑选最完整的一份题干结构作为标准题号基准，
    避免个别考生删除了某道小题题干（如 45408 删掉了 2.1/2.2）导致整大题题号错位。"""
    best: list[tuple[str, str]] = []
    for raw_student in students or []:
        if not isinstance(raw_student, Mapping):
            continue
        candidate = _extract_stems_from_student(raw_student)
        if len(candidate) > len(best):
            best = candidate
    return best


def _identify_canonical_db_questions(stems: list[tuple[str, str]]) -> tuple[str | None, str | None, str | None]:
    """从题干列表识别建库题（2.1）、Excel 导出题（2.4）、数据库备份题（2.5）。"""
    creation_hits = [
        qno for qno, stem_text in stems
        if re.search(r"(创建|新建|建立)\s*(一个|新)?\s*数据库(?!的|关系|连接|管理|系统)", stem_text)
    ]
    excel_hits = [
        qno for qno, stem_text in stems
        if re.search(r"(导出到|保存为|生成).{0,12}excel|\.xlsx\b", stem_text, flags=re.IGNORECASE)
    ]
    backup_hits = [
        qno for qno, stem_text in stems
        if re.search(r"(完全备份|逻辑备份|备份文件|备份所创建|生成.*备份)", stem_text)
    ]
    return (
        creation_hits[0] if len(creation_hits) == 1 else None,
        excel_hits[0] if len(excel_hits) == 1 else None,
        backup_hits[0] if len(backup_hits) == 1 else None,
    )


_DB_ENGINE_EXTS = {".mdf", ".ldf", ".accdb", ".mdb", ".dbf", ".sqlite", ".mdb3"}
_EXCEL_EXTS = {".xlsx", ".xls"}


def _canonical_question_for_file(
    file_name: str,
    creation_question: str | None,
    excel_question: str | None,
    backup_question: str | None,
) -> str | None:
    """按强类型规则定位数据库卷明确交付物的归属题号（优先于旧解析器的错位题号）。"""
    ext = Path(str(file_name or "")).suffix.lower()
    if backup_question and _is_db_backup_file(file_name):
        return backup_question
    if creation_question and ext in _DB_ENGINE_EXTS:
        return creation_question
    if excel_question and ext in _EXCEL_EXTS:
        return excel_question
    return None


def _file_type_label(item: Mapping[str, Any]) -> str:
    """答案文件说明里展示的文件类型名（Excel表格/数据库备份/数据文件等）。"""
    return str(item.get("fileType") or item.get("subtype") or "").strip() or "文件"


def build_database_assignment_result(
    students: list[Mapping[str, Any]] | None,
    root_dir: str | Path | None = None,
) -> dict[str, Any]:
    """把数据库卷考生解析结构转成按题归属的统一归属结果。

    归属来源按优先级：
    1. students.json 题目节点已挂的 answer_files（文档解析阶段的题干匹配）；
    2. 考生级散文件按“文件名在题干中唯一命中”对位；
    3. 当提供 root_dir 时，扫描考生 KS 目录提取第四大题相关工程/源码文件，
       按常规开发工具（如 4.1–4.4）与 KES Plus（如 4.5–4.8）归属到对应每道小题，
       两种开发方式共用的文件在两侧每道小题下均展示；
    4. 仍未命中的（环境附件/素材）留在 unassignedFiles，不挂到任何题目。

    答卷文档插图（关系图、界面截图）**不进归属档案**：插图已在作答文本的
    占位符（----media/...----（题目配图/考生截图））里随题展示，评阅视觉
    证据由 build_grading_context 直接从题节点 images 提供——“答案结果文
    件”只列 KS 散文件等真实交付物，图片不再重复成行。

    同时生成 questionContents（每题考生作答内容）：数据库卷的作答文本
    已在解析阶段从答卷文档按题拆好（students.json 逐题 answer），这里
    原样挂进归属档案，供答案抽取报告/详情页按题展示——不再依赖 11 系
    的内容抽取（关键词字段表），数据库卷没有这类字段。
    """
    output_students: list[dict[str, Any]] = []
    root_path = Path(root_dir) if root_dir else None
    student_ks_dirs = _build_student_ks_dir_map(root_path)
    package_stems = _resolve_canonical_stems(students)
    pkg_creation_q, pkg_excel_q, pkg_backup_q = _identify_canonical_db_questions(package_stems)
    pkg_q4_std, pkg_q4_kes = _split_q4_branches(package_stems)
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

        own_creation_q, own_excel_q, own_backup_q = _identify_canonical_db_questions(stems)
        # 包级标准题号优先：个别考生删掉了前面小题（如 45408 删了 2.1/2.2）时，
        # 自身题干序号会整体前移，必须统一对齐到整包标准题号（2.1/2.4/2.5）以匹配前端试卷结构。
        creation_question = pkg_creation_q or own_creation_q
        excel_question = pkg_excel_q or own_excel_q
        backup_question = pkg_backup_q or own_backup_q

        for major_index, major in enumerate(result, 1):
            if not isinstance(major, Mapping):
                continue
            subs = major.get("sub_question")
            sub_items = subs if isinstance(subs, list) and subs else [major]
            for sub_index, question in enumerate(sub_items, 1):
                if not isinstance(question, Mapping):
                    continue
                question_no = _question_no(major_index, sub_index, len(sub_items))
                for file_item in _flatten_files(question.get("answer_files"), "question"):
                    if _is_tctest_file(file_item["relativePath"]):
                        continue
                    # 强类型纠偏：防止旧文档解析器把 .ldf/.mdf 挂到 2.3，
                    # 或个别考生缺题干导致 uav.xls 挂 2.2、AnswerBAK 挂 2.3。
                    canonical_qno = _canonical_question_for_file(
                        str(file_item.get("fileName") or ""),
                        creation_question,
                        excel_question,
                        backup_question,
                    )
                    target_qno = canonical_qno or question_no
                    file_item["questionCode"] = target_qno
                    grouped[target_qno].append(file_item)
                    assigned_paths.add(file_item["relativePath"])
                # 答卷文档插图不进归属档案：插图位置已记录在作答文本的
                # 占位符（----media/...----（题目配图/考生截图））里随题展示，
                # 评阅视觉证据由 build_grading_context 从题节点 images 直接
                # 提供；“答案结果文件”只列真实交付的散文件。

        # 考生级散文件：跳过环境/依赖/锁文件；强类型文件优先按类型归属，
        # 其余按“题干点名唯一命中”挂题，未命中的留在 unassignedFiles
        unassigned: list[dict[str, Any]] = []
        match_stems = stems if len(stems) >= len(package_stems) else package_stems
        for file_item in _flatten_files(raw_student.get("answer_files"), "student"):
            if file_item["relativePath"] in assigned_paths:
                continue
            if _is_tctest_file(file_item["relativePath"]):
                continue
            canonical_qno = _canonical_question_for_file(
                str(file_item.get("fileName") or ""),
                creation_question,
                excel_question,
                backup_question,
            )
            if canonical_qno:
                file_item["questionCode"] = canonical_qno
                grouped[canonical_qno].append(file_item)
                assigned_paths.add(file_item["relativePath"])
                continue
            matched = [
                question_no
                for question_no, stem_text in match_stems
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

        # 第四大题工程/源码文件抽取：按常规开发工具（4.1–4.4）与 KES Plus（4.5–4.8）
        # 归属到对应每道小题；两种开发方式共用的文件在两侧每道小题下均展示。
        q4_standard_qnos, q4_kesplus_qnos = _split_q4_branches(stems)
        if not q4_standard_qnos and not q4_kesplus_qnos:
            q4_standard_qnos, q4_kesplus_qnos = pkg_q4_std, pkg_q4_kes
        student_ks_dir = student_ks_dirs.get(student_no)
        if root_path and student_ks_dir and (q4_standard_qnos or q4_kesplus_qnos):
            q4_files = _collect_student_q4_files(student_ks_dir, root_path, assigned_paths)
            for branch, q4_item in q4_files:
                if branch == "standard":
                    target_qnos = q4_standard_qnos or q4_kesplus_qnos
                elif branch == "kesplus":
                    target_qnos = q4_kesplus_qnos or q4_standard_qnos
                else:
                    target_qnos = list(dict.fromkeys([*q4_standard_qnos, *q4_kesplus_qnos]))
                for target_qno in target_qnos:
                    copied = dict(q4_item)
                    copied["questionCode"] = target_qno
                    grouped[target_qno].append(copied)
                assigned_paths.add(q4_item["relativePath"])

        # 若考生级散文件（如 Answer.vb / database.py）已由第四大题抽取归属到具体小题，
        # 从未归属清单中剔除，避免在答案文件表里重复出现“未归属”。
        unassigned = [item for item in unassigned if item["relativePath"] not in assigned_paths]

        questions = []
        question_contents: list[dict[str, Any]] = []
        all_files = []
        seen_all_file_paths: set[str] = set()
        for question_no in sorted(grouped):
            # 同一文件可能在多个题目节点重复出现（文档解析合并产物），按路径去重
            deduped: dict[str, dict[str, Any]] = {}
            for file_item in grouped[question_no]:
                deduped.setdefault(file_item["relativePath"], file_item)
            files = list(deduped.values())
            for file_item in files:
                # 答案文件说明面向教师：写清文件类型、开发方式（若有）与归属题号
                subtype = str(file_item.get("subtype") or "").strip()
                if subtype in {"常规开发工具", "KES Plus", "常规开发工具/KES Plus共用"}:
                    file_item["reason"] = f"文件为{_file_type_label(file_item)}（{subtype}），归属到 {question_no}"
                else:
                    file_item["reason"] = f"文件为{_file_type_label(file_item)}，归属到 {question_no}"
            questions.append({
                "questionCode": question_no,
                "questionLabel": question_no,
                "fileCount": len(files),
                "status": "OK",
                "abnormalTypes": [],
                "files": files,
            })
            for file_item in files:
                rel = file_item["relativePath"]
                if rel not in seen_all_file_paths:
                    seen_all_file_paths.add(rel)
                    all_files.append(file_item)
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
