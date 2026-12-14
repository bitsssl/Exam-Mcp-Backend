"""题目级评分上下文。

评分服务只应接收当前题目的结构化输入，不应自行扫描整份考生目录。
本模块负责从新后端保存的本地试卷包中提取题目答案、文件和图片，并
将所有路径限制在当前 MCP_BASE_DIR 之内。
"""
from __future__ import annotations

import hashlib
import json
import logging
import mimetypes
import re
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Mapping

from app.models.engine import get_db
from app.services.assignment_strategies import build_stem_image_digests
from app.services.candidate_assignment_context import build_assignment_files
from app.services.candidate_assignment_store import get_candidate_assignment

# 例外题：考生可能把答案直接写在配图上（如 1.2 E-R 图题，考生在配图上
# 标注答案），这些题的“题目配图”按考生作答对待，一并传给评分服务；
# 其余题目的题目配图不进视觉证据
ANSWER_ON_IMAGE_QUESTION_NOS = {"1.2"}


def _norm(value: Any) -> str:
    return str(value or "").strip().replace("\\", "/")


def _question_no(value: Any) -> str:
    text = _norm(value)
    if text.endswith(".0"):
        text = text[:-2]
    return text


def _safe_path(base_dir: Path, value: Any) -> Path | None:
    text = _norm(value)
    if not text:
        return None
    candidate = Path(text)
    if candidate.is_absolute() or ".." in candidate.parts:
        return None
    try:
        resolved = (base_dir / candidate).resolve()
        resolved.relative_to(base_dir.resolve())
    except (OSError, ValueError):
        return None
    return resolved if resolved.is_file() else None


def _safe_image_path(package_root: Path, value: Any) -> Path | None:
    """解析产物题目节点里的图片引用相对 parsed/ 目录（media/<学号>_KS/…），
    兼容直接相对包根的旧引用——两处都找不到时返回 None。"""
    return _safe_path(package_root, value) or _safe_path(package_root / "parsed", value)


_DDL_EVIDENCE_RE = re.compile(r"CREATE\s+TABLE\b", re.I)
_BACKUP_NAME_RE = re.compile(r"bak|备份", re.I)
_BACKUP_SUFFIXES = {".bak", ".dmp"}


def _is_backup_file_name(name: Any) -> bool:
    """备份文件识别（AnswerBAK.dmp/AnswerBAK.accdb/*.bak/备份*）。

    备份文件归属 2.5：2.1 的取证文件清单不并入备份文件，
    m29 评分时自行扫描考生目录拿备份取证。
    """
    text = str(name or "")
    if _BACKUP_NAME_RE.search(text):
        return True
    return Path(text).suffix.lower() in _BACKUP_SUFFIXES
_ANSWER_DOC_TEXT_CACHE: dict[str, str] = {}
# Word COM 是单实例服务，批量评阅时多线程同时转换 .doc 会互相打断。
# 这里串行化，并允许失败重试，避免一次失败就把空文本永久缓存。
_ANSWER_DOC_LOCK = threading.Lock()
_logger = logging.getLogger("mcp.grading_context")


def _has_ddl_evidence(text: Any) -> bool:
    """2.1 只把 CREATE TABLE 当表结构证据。

    INSERT 只能反推字段，不能替代建表脚本，也不能覆盖截图；文件名列表同样不算。
    """
    value = str(text or "").strip()
    return bool(value) and _DDL_EVIDENCE_RE.search(value) is not None


_DDL_SKIP_PREFIXES = (
    "create", "alter", "set", "comment", "drop", "insert", "copy", "owner",
    "tablespace", "grant", "revoke", "select", "update", "delete", "use", "go",
    "primary", "constraint", "foreign", "unique", "check", "key", "index",
)
_DDL_COLUMN_RE = re.compile(
    r'^(?:"[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][\w$]*)\s+'
    r'\[?(?:character|varchar2?|nvarchar2?|nchar|char|text|ntext|clob|'
    r'numeric|decimal|number|int|integer|bigint|smallint|tinyint|mediumint|'
    r'float|double|real|money|serial|bigserial|date|time|timestamp|'
    r'datetime2?|smalldatetime|boolean|bool|bit|blob|bytea|binary|'
    r'varbinary|image|jsonb?)\]?',
    re.IGNORECASE,
)


def _ddl_completeness(text: Any) -> tuple[int, int]:
    """粗略计算建表脚本完整度：(字段定义数, CREATE TABLE 数)。

    只统计 CREATE TABLE 括号体内的字段行，避免把 dump 头、SET、COPY、
    COMMENT、ALTER 等行误算成字段。用于比较 2.1 答题区抽取文本和
    Answer.doc 全文谁更完整。
    """
    value = str(text or "")
    tables = 0
    columns = 0
    in_table = False
    depth = 0
    for line in value.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not in_table:
            if re.search(r"\bCREATE\s+TABLE\b", stripped, re.IGNORECASE):
                tables += 1
                in_table = True
                depth = stripped.count("(") - stripped.count(")")
                if depth <= 0:
                    in_table = False
            continue
        # 表体结束行（如 ) ENGINE=... / )TABLESPACE ...）
        if stripped.startswith(")"):
            depth += stripped.count("(") - stripped.count(")")
            if depth <= 0:
                in_table = False
            continue
        body = stripped.rstrip(",").strip()
        if not body or body.startswith(("--", "/*", "#")):
            continue
        first = body.split(None, 1)[0].strip('"`[]').lower()
        if first not in _DDL_SKIP_PREFIXES and _DDL_COLUMN_RE.match(body):
            columns += 1
        depth += stripped.count("(") - stripped.count(")")
        if depth <= 0:
            in_table = False
    return columns, tables


def _is_more_complete_ddl(candidate: Any, current: Any) -> bool:
    """候选脚本比当前脚本更完整时返回 True。字段数优先，表数次之。"""
    cand_cols, cand_tables = _ddl_completeness(candidate)
    cur_cols, cur_tables = _ddl_completeness(current)
    if cand_cols != cur_cols:
        return cand_cols > cur_cols
    return cand_tables > cur_tables


def _read_answer_doc_text(student_folder: Path | None) -> str:
    """读取考生 Answer.doc/docx 的完整文本，用于 2.1 缺少脚本时兜底。

    Word 转换较重，按文件路径缓存；只在这个考生的 2.1 文本没有 DDL/INSERT
    且 2.3 文本也没有可用脚本时才会调用。
    """
    if student_folder is None:
        return ""
    for name in ("Answer.doc", "answer.doc", "Answer.docx", "answer.docx"):
        path = student_folder / name
        if not path.is_file():
            continue
        key = str(path)
        with _ANSWER_DOC_LOCK:
            if key in _ANSWER_DOC_TEXT_CACHE:
                return _ANSWER_DOC_TEXT_CACHE[key]
            text = ""
            # 批量评阅时该函数运行在线程池里，Word COM 要求每个线程先初始化；
            # 否则会偶发 Open/Close/SaveAs2 失败，拿不到 Answer.doc 全文。
            try:
                import pythoncom

                pythoncom.CoInitialize()
            except Exception:
                pythoncom = None
            try:
                for attempt in range(3):
                    try:
                        from app.services.teacher_scoring_document_parser import (
                            extract_document_source_lines,
                        )

                        text = "\n".join(extract_document_source_lines(path))
                    except Exception as exc:
                        _logger.warning(
                            "读取 Answer.doc 失败（第 %d 次）: %s, error=%s",
                            attempt + 1, path, exc,
                        )
                        text = ""
                    if text:
                        break
                    if attempt < 2:
                        time.sleep(0.5)
            finally:
                if pythoncom is not None:
                    try:
                        pythoncom.CoUninitialize()
                    except Exception:
                        pass
            if text:
                _ANSWER_DOC_TEXT_CACHE[key] = text
                return text
            # 失败结果不缓存，下次评阅可以重新尝试
            _ANSWER_DOC_TEXT_CACHE.pop(key, None)
    return ""


def _iter_questions(student: dict[str, Any]):
    for major_index, major in enumerate(student.get("result") or [], 1):
        if not isinstance(major, dict):
            continue
        sub_questions = major.get("sub_question")
        if isinstance(sub_questions, list) and sub_questions:
            for sub_index, item in enumerate(sub_questions, 1):
                if isinstance(item, dict):
                    yield f"{major_index}.{sub_index}", item, major
        else:
            yield str(major_index), major, major


def _find_student(package: Any, student_no: str) -> dict[str, Any] | None:
    students = getattr(package, "parsed_students", None)
    if not isinstance(students, list):
        return None
    wanted = _norm(student_no)
    for student in students:
        if isinstance(student, dict) and _norm(
            student.get("id") or student.get("student_no") or student.get("studentId")
        ) == wanted:
            return student
    return None


def _load_candidate_assignment(package: Any, student_no: str) -> dict[str, Any] | None:
    """读取当前考试策略生成的统一考生归属结果。"""
    local_package_id = getattr(package, "local_package_id", None) if package else None
    if not local_package_id:
        return None
    try:
        with get_db() as db:
            record = get_candidate_assignment(
                db,
                local_package_id=int(local_package_id),
                student_no=student_no,
            )
            value = record.assignment_json if record else None
    except Exception:
        return None
    return value if isinstance(value, dict) else None


_SKIP_SCAN_DIR_NAMES = {
    "ks", "adobe premiere pro auto-save", "recoveryprojects",
    "adobe premiere pro audio previews", "adobe premiere pro video previews",
    "media cache", "media cache files", "library", "temp", "obj", "bin",
    "node_modules", ".git", ".vs", ".venv", "venv", "__pycache__",
}


def _find_student_folder(package: Any, student_no: str, base_dir: Path | str | None = None) -> Path | None:
    if not package or not getattr(package, "parsed_storage_path", None):
        return None
    stored = Path(str(package.parsed_storage_path))
    if stored.is_absolute() or ".." in stored.parts:
        return None
    root = ((Path(base_dir) if base_dir else Path.cwd()) / stored).resolve()
    input_root = root / "input"
    wanted = _norm(student_no)
    if not input_root.is_dir() or not wanted:
        return None

    def _pick_folder(candidate: Path) -> Path | None:
        try:
            if not candidate.is_dir():
                return None
            ks = candidate / "KS"
            if ks.is_dir():
                return ks
            if any(candidate.iterdir()):
                return candidate
        except OSError:
            return None
        return None

    # 优先 O(1) 浅层探测：input/<学号> 与 input/<批次目录>/<学号>（如 input/33A1/45938），
    # 绝不整树 rglob 钻进其他考生的 Premiere Auto-Save / Unity 深层目录触发 Windows 260 字符 [WinError 3]。
    direct = _pick_folder(input_root / wanted)
    if direct is not None:
        return direct
    try:
        top_children = sorted(input_root.iterdir(), key=lambda p: p.name.lower())
    except OSError:
        top_children = []
    for child in top_children:
        try:
            if not child.is_dir():
                continue
        except OSError:
            continue
        found = _pick_folder(child / wanted)
        if found is not None:
            return found

    # 兜底：安全遍历（限深度 4、忽略 OSError、跳过考生内部 KS 与自动存档目录）
    for current, directories, _ in os.walk(input_root, onerror=lambda _err: None):
        current_path = Path(current)
        try:
            depth = len(current_path.relative_to(input_root).parts)
        except ValueError:
            depth = 0
        if wanted in directories:
            found = _pick_folder(current_path / wanted)
            if found is not None:
                return found
        if depth >= 4:
            directories[:] = []
            continue
        directories[:] = [
            name for name in directories
            if not name.startswith(".") and name.lower() not in _SKIP_SCAN_DIR_NAMES
        ]
    return None


def _file_item(item: Any, package_root: Path) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    relative = item.get("storage_path") or item.get("relative_path") or item.get("path")
    path = _safe_path(package_root, relative)
    if path is None:
        # parsed 目录中的图片通常以相对于包根的路径保存；只接受包内文件。
        relative = item.get("relative_path") or item.get("path")
        path = _safe_path(package_root, relative)
    if path is None:
        return None
    rel = path.relative_to(package_root.resolve()).as_posix()
    file_type = item.get("file_type") or item.get("type") or path.suffix.lstrip(".").lower()
    return {
        "file_name": item.get("file_name") or path.name,
        "file_type": str(file_type),
        "extension": path.suffix.lower(),
        "mime_type": mimetypes.guess_type(path.name)[0] or "application/octet-stream",
        "relative_path": rel,
        "storage_path": rel,
        "path": str(path),
        "role": item.get("role") or item.get("category") or "answer",
    }


def assemble_visual_scoring_config(
    question_text: Any,
    reference_answer: Any,
    scoring_rubric: Any,
    *,
    max_score: Any = None,
    answer_files: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """从题干、评分标准和已解析文件生成图片服务的通用配置。

    模块 32 要求 canvas、Q1~Q5 和 visual_prompt 才会进入评分流程。
    这些字段属于题目内容，可以由平台自动生成；教师仍可通过已有
    mcp_params 覆盖特殊题目配置。
    """
    stem = f"{_norm(question_text)}\n{_norm(reference_answer)}"
    rubric = _norm(scoring_rubric)
    source = f"{stem}\n{rubric}"
    dimensions = re.search(
        r"(?:宽|宽度|width)\s*[:：=]?\s*(\d+(?:\.\d+)?)\s*(?:像素|px)?"
        # 宽高之间允许夹“（1 分）”这类逐项分值注解（如“画布宽度 700 px（1 分）；高度 400 px（1 分）”）
        r"(?:[（(][^）)]*[）)])?[，,；;\s]*"
        r"(?:高|高度|height)\s*[:：=]?\s*(\d+(?:\.\d+)?)",
        source,
        flags=re.IGNORECASE,
    )
    if not dimensions:
        dimensions = re.search(
            r"(\d{2,5})\s*[×x*]\s*(\d{2,5})\s*(?:像素|px)?",
            source,
            flags=re.IGNORECASE,
        )
    width = float(dimensions.group(1)) if dimensions else 0
    height = float(dimensions.group(2)) if dimensions else 0

    scores: dict[str, float] = {}
    for line in rubric.splitlines():
        match = re.match(
            r"\s*([1-5])\s*[、.)．]\s*.*?(\d+(?:\.\d+)?)\s*分",
            line,
            flags=re.IGNORECASE,
        )
        if match:
            scores[f"Q{match.group(1)}"] = float(match.group(2))
    try:
        total = float(max_score) if max_score not in (None, "") else 0
    except (TypeError, ValueError):
        total = 0
    if len(scores) < 5 and total > 0:
        each = total / 5
        for key in ("Q1", "Q2", "Q3", "Q4", "Q5"):
            scores.setdefault(key, each)
    if not scores:
        scores = {f"Q{i}": 1.0 for i in range(1, 6)}
    if not width or not height:
        # 仅在题干没有目标尺寸时读取考生图片实际尺寸，保证服务能进入
        # 通用评分流程；题干明确尺寸时始终以题目要求为准。
        try:
            from PIL import Image
            # 考生成品图可能异常巨大（如 19843×11339≈2.25 亿像素的 PicA.jpg），
            # PIL 默认 1.79 亿像素的 decompression bomb 上限会让 Image.open 直接
            # 抛 DecompressionBombError，整题评阅失败。评分对象是本机试卷包内
            # 的可信文件，放宽到 5 亿像素；此处只读尺寸，不触发像素解码。
            Image.MAX_IMAGE_PIXELS = 500_000_000
            for item in answer_files or []:
                path = item.get("path") if isinstance(item, dict) else None
                if path and Path(path).is_file():
                    with Image.open(path) as image:
                        width, height = image.size
                    break
        except Exception:
            # 尺寸读取是尽力而为的兜底：任何失败（含超大图）都回退 1×1，
            # 真实尺寸由评分模块自己的文件头解析取证，不再打崩整题
            pass
    width = width or 1
    height = height or 1
    material_names = sorted(set(re.findall(r"\bPC\d{1,3}\b", source, flags=re.IGNORECASE)))
    answer_stem_match = re.search(r"\b(Pic[A-Z]\w*)\b", source, flags=re.IGNORECASE)
    answer_stem = answer_stem_match.group(1) if answer_stem_match else ""
    if not answer_stem:
        for item in answer_files or []:
            name = Path(str(item.get("file_name") or "")).stem
            if name:
                answer_stem = name
                break
    config = {
        "answer_stem": answer_stem,
        "answer_keyword": "pic",
        "asset_keywords": material_names,
        "canvas": {"width": width, "height": height},
        "materials": material_names,
        **{key: {"max_score": value} for key, value in scores.items()},
        "visual_prompt": {
            "question_text": _norm(question_text),
            "visual_rubric": rubric,
        },
    }
    if total > 0:
        config["full_score"] = total
    return config


def create_legacy_answer_workspace(
    context: dict[str, Any],
    base_dir: Path | str,
    *,
    student_no: str = "",
) -> Path | None:
    """为目录扫描型旧服务创建新后端内的临时工作目录。

    服务仍接收目录参数，但目录由平台在评分前创建，来源限定为当前
    新后端试卷包的考生 KS 目录；调用结束后由调用方删除。
    """
    root = Path(base_dir).resolve() / "data" / "teacher_scoring" / "grading-workspaces"
    root.mkdir(parents=True, exist_ok=True)
    workspace = Path(tempfile.mkdtemp(prefix="question-", dir=str(root)))
    try:
        # 33A 的题目归属由 exam_folder_parser 决定。目录型旧评分服务也只能
        # 看到当前题目命中的文件，不能重新扫描整名考生目录推断题目。
        if context.get("candidate_assignment_source") == "exam_folder_parser":
            copied = 0
            for item in context.get("answer_files") or []:
                if not isinstance(item, dict):
                    continue
                source_text = str(item.get("path") or "").strip()
                source = Path(source_text)
                if not source.is_file():
                    continue
                target_dir = workspace
                if context.get("handoff_module_id") == 36:
                    target_dir = workspace / str(student_no).strip() / "KS"
                    target_dir.mkdir(parents=True, exist_ok=True)
                target = target_dir / Path(str(item.get("file_name") or source.name)).name
                try:
                    source.resolve().relative_to(Path(base_dir).resolve())
                    shutil.copy2(source, target)
                    copied += 1
                except (OSError, ValueError):
                    continue
            if copied:
                return workspace
            shutil.rmtree(workspace, ignore_errors=True)
            return None

        source_text = str(context.get("legacy_answer_folder") or "").strip()
        source = Path(source_text)
        if not source.is_dir():
            shutil.rmtree(workspace, ignore_errors=True)
            return None
        source_root = source.resolve()
        for current, directories, files in os.walk(source_root, onerror=lambda _err: None):
            current_path = Path(current)
            relative = current_path.relative_to(source_root)
            target_dir = workspace / relative
            try:
                target_dir.mkdir(parents=True, exist_ok=True)
            except OSError:
                directories[:] = []
                continue
            directories[:] = [
                name for name in directories
                if not name.startswith(".")
                and name.lower() not in {
                    "adobe premiere pro auto-save", "recoveryprojects",
                    "adobe premiere pro audio previews", "adobe premiere pro video previews",
                    "media cache", "media cache files", "node_modules", ".venv", "venv",
                }
            ]
            for name in files:
                source_file = current_path / name
                target_file = target_dir / name
                try:
                    source_file.resolve().relative_to(source_root)
                    shutil.copy2(source_file, target_file)
                except (OSError, ValueError):
                    continue
        return workspace
    except Exception:
        shutil.rmtree(workspace, ignore_errors=True)
        return None


_STEM_IMAGE_DIGEST_CACHE: dict[str, set[str]] = {}


def _stem_image_digests_for(package_root: Path | None,
                            students: list[dict[str, Any]] | None) -> set[str]:
    """题干配图摘要集合（按 parsed 目录缓存）：空白卷同图 ∪ 跨考生共享插图。

    题干配图来自试卷模板——同一张图会原样出现在多名考生的答卷文档里；
    考生自己贴/改的图摘要唯一。供评阅视觉证据与取证层共用同一套判定：
    题目配图不进入任何题目的取证/视觉判分证据。
    """
    if package_root is None:
        return set()
    parsed_dir = package_root / "parsed"
    cache_key = str(parsed_dir)
    cached = _STEM_IMAGE_DIGEST_CACHE.get(cache_key)
    if cached is None:
        cached = build_stem_image_digests(students or [], parsed_dir)
        _STEM_IMAGE_DIGEST_CACHE[cache_key] = cached
    return cached


def _is_stem_image(path_value: str, package_root: Path | None,
                   stem_digests: set[str],
                   image_roles: Mapping[str, Any] | None = None,
                   allow_answer_on_image: bool = False) -> bool:
    """题目配图判定：题节点 image_roles 优先（新解析数据），其余按
    空白卷/跨考生共享摘要比对——题目配图不进取证/视觉判分证据。

    image_roles 的键是题节点里的相对引用（media/<学号>_KS/imageN.png），
    判定时拿到的可能是绝对路径——按“路径以角色键结尾”匹配。

    allow_answer_on_image：例外题开关（如 1.2 E-R 图题，考生可能把答案
    直接画/标在配图上）——开启后角色为“题目配图”的插图按考生作答对待，
    不再判定为题目配图。
    """
    if not path_value:
        return False
    ref = str(path_value).replace("\\", "/").strip()
    if isinstance(image_roles, Mapping) and image_roles:
        for role_key, role in image_roles.items():
            norm_key = str(role_key or "").replace("\\", "/").strip()
            if not norm_key or role not in ("题目配图", "考生截图"):
                continue
            if ref == norm_key or ref.endswith("/" + norm_key):
                if role == "题目配图" and allow_answer_on_image:
                    return False
                return role == "题目配图"
    if not stem_digests:
        return False
def build_grading_context(
    package: Any,
    student_no: str,
    question_no: str,
    *,
    mcp_params=None,
    base_dir: Path | str | None = None,
    question_text: Any = "",
    reference_answer: Any = "",
    scoring_rubric: Any = "",
    max_score: Any = None,
) -> dict[str, Any]:
    """返回当前题目的结构化评分输入。

    未找到包或题目时返回空上下文；调用方可依据函数签名和必填参数校验
    给出明确错误，而不会退回传递整个考生目录。
    """
    params = dict(mcp_params) if isinstance(mcp_params, dict) else {}
    student = _find_student(package, student_no) if package else None
    package_root = None
    if package and getattr(package, "parsed_storage_path", None):
        stored = Path(str(package.parsed_storage_path))
        if not stored.is_absolute() and ".." not in stored.parts:
            package_root = ((Path(base_dir) if base_dir else Path.cwd()) / stored).resolve()
    target = None
    parent = None
    if student:
        wanted = _question_no(question_no)
        for no, item, major in _iter_questions(student):
            if _question_no(no) == wanted:
                target, parent = item, major
                break

    files: list[dict[str, Any]] = []
    images: list[str] = []
    # 题干配图/考生截图判定材料：题节点 image_roles（新解析数据）优先，
    # 旧数据按空白卷图片摘要比对——题目配图不进取证/视觉判分证据
    stem_image_digests = _stem_image_digests_for(package_root, package.parsed_students if package else None)
    # 例外题：考生可能把答案直接写在配图上（如 1.2 E-R 图题，考生在配图
    # 上标注答案），这些题的“题目配图”按考生作答对待，一并传给评分服务；
    # 其余题目的题目配图不进视觉证据
    normalized_question_no = str(question_no or "").strip()
    allow_answer_on_image = any(
        normalized_question_no == exception
        or normalized_question_no.startswith(exception + ".")
        or exception.startswith(normalized_question_no + ".")
        for exception in ANSWER_ON_IMAGE_QUESTION_NOS
    )
    node_image_roles = target.get("image_roles") if isinstance(target, dict) else None
    candidate_assignment = _load_candidate_assignment(package, student_no)
    candidate_assignment_codes: list[str] = []
    if candidate_assignment and package_root and package_root.is_dir():
        # 33A 的文件归属以 MCP 持久化结果为准，不再使用 parsed_students
        # 中旧的 answer_files 题目归属；Word 转换得到的 answer_text 仍保留。
        files, candidate_assignment_codes = build_assignment_files(
            candidate_assignment,
            student_no=student_no,
            question_no=str(question_no or ""),
            question_text=str(question_text or ""),
            package_root=package_root,
        )
    if target and package_root and package_root.is_dir():
        # 答卷文档插图（考生截图）不进归属档案/“答案结果文件”，但评阅仍需要
        # 它：在上下文里合成为文件条目并入 files/answer_files_json（服务的
        # 文件交付凭证与取证容忍链路依赖它），同时进 images 视觉清单
        # （题目配图已排除，不进任何证据）。
        def _candidate_image_entries() -> list[dict[str, Any]]:
            entries: list[dict[str, Any]] = []
            existing_paths = {str(item.get("path") or "") for item in files}
            for image in target.get("images") or []:
                if "blank_paper/" in _norm(image).lower():
                    continue
                path = _safe_image_path(package_root, image)
                if not path or _is_stem_image(str(path), package_root, stem_image_digests, node_image_roles):
                    continue
                if str(path) in existing_paths:
                    continue
                try:
                    rel = path.relative_to(package_root).as_posix()
                except ValueError:
                    rel = str(path)
                entries.append({
                    "file_name": path.name,
                    "file_type": "图片",
                    "extension": path.suffix.lower(),
                    "mime_type": mimetypes.guess_type(path.name)[0] or "image/png",
                    "relative_path": rel,
                    "storage_path": rel,
                    "path": str(path),
                    "role": "answer",
                })
                existing_paths.add(str(path))
            return entries

        if not candidate_assignment:
            answer_files = target.get("answer_files") or {}
            # 部分旧试卷包只在考生节点保存附件；旧包继续沿用原有归属逻辑。
            if not answer_files:
                answer_files = student.get("answer_files") or {}
            if isinstance(answer_files, dict):
                source_items = [item for values in answer_files.values() if isinstance(values, list) for item in values]
            else:
                source_items = answer_files if isinstance(answer_files, list) else []
            for item in source_items:
                parsed = _file_item(item, package_root)
                if parsed:
                    files.append(parsed)
            files.extend(_candidate_image_entries())
            images = [
                item["path"] for item in files
                if str(item.get("mime_type") or "").startswith("image/")
                and not _is_stem_image(str(item["path"]), package_root, stem_image_digests, node_image_roles, allow_answer_on_image=allow_answer_on_image)
            ]
        else:
            files.extend(_candidate_image_entries())
            images = [
                item["path"] for item in files
                if str(item.get("mime_type") or "").startswith("image/")
                and not _is_stem_image(str(item["path"]), package_root, stem_image_digests, node_image_roles, allow_answer_on_image=allow_answer_on_image)
            ]

    answer_text = ""
    prefer_context_answer_text = False
    if target:
        answer_text = str(target.get("answer") or target.get("text") or target.get("student_answer") or "").strip()

    # 数据库第二大题 2.1（建库建表）取证链路：数据库文件(2.1) → 建表脚本/截图(2.3) → 备份文件(2.5)。
    # 当考生为数据库卷（第二大题含 2.3 / 2.5 小题）且当前评 2.1 时，
    # 自动补充 2.3 的作答文本（建表 SQL 脚本）与 2.3/2.5 的归属文件（如 AnswerBAK.dmp / AnswerBAK.accdb），
    # 保证 2.1 单题派发时模块 29 能完整执行「数据库文件 → 2.3 答案 → 2.5 备份」三层取证。
    if normalized_question_no == "2.1" and student:
        sibling_nodes = {
            _question_no(qno): item
            for qno, item, _major in _iter_questions(student)
        }
        has_db_topic2_siblings = "2.3" in sibling_nodes or "2.5" in sibling_nodes
        if has_db_topic2_siblings:
            # 2.1 的建表截图经常放在 2.2/2.3。平台按题号派发时 2.1 自己
            # 往往没有图，这里把兄弟题的图并入 2.1，避免 m29 只看 2.1 空图。
            for sibling_no in ("2.2", "2.3", "2.5"):
                sib_item = sibling_nodes.get(sibling_no)
                if not isinstance(sib_item, dict):
                    continue
                sib_roles = sib_item.get("image_roles")
                for image in sib_item.get("images") or []:
                    if "blank_paper/" in _norm(image).lower():
                        continue
                    image_path = _safe_image_path(package_root, image) if package_root else None
                    if not image_path:
                        continue
                    if _is_stem_image(
                        str(image_path),
                        package_root,
                        stem_image_digests,
                        sib_roles,
                        allow_answer_on_image=allow_answer_on_image,
                    ):
                        continue
                    if str(image_path) not in images:
                        images.append(str(image_path))
            # 2.1 的答题文字经常只是附件名（Answer.mdf；Answer_log.ldf），
            # 这种不算建表证据；优先用 2.3 的建表脚本，2.3 也没有时再读
            # Answer.doc 的完整文本（45565 的 2.3 文本会在 CREATE DATABASE
            # 后截断，必须回退到原文档）。
            # 2.1 的答题区文本可能被平台截断：Kingbase/PostgreSQL/MySQL/SQL Server
            # 的长脚本都可能只剩前半段。不能只看“有没有 CREATE TABLE”，
            # 要拿 2.3 文本和 Answer.doc 全文一起比较字段完整度，谁完整用谁。
            candidates = []
            sib_23 = sibling_nodes.get("2.3")
            if isinstance(sib_23, dict):
                sib_text = str(
                    sib_23.get("answer") or sib_23.get("text") or sib_23.get("student_answer") or ""
                ).strip()
                if _has_ddl_evidence(sib_text):
                    candidates.append(sib_text)
            doc_text = _read_answer_doc_text(
                _find_student_folder(package, student_no, base_dir=base_dir)
            )
            if _has_ddl_evidence(doc_text):
                candidates.append(doc_text)
            best_text = answer_text
            for candidate in candidates:
                if _is_more_complete_ddl(candidate, best_text):
                    best_text = candidate
            if best_text != answer_text:
                answer_text = best_text
                prefer_context_answer_text = True
            if candidate_assignment and package_root and package_root.is_dir():
                existing_file_paths = {str(item.get("path") or "") for item in files}
                for sibling_no in ("2.3", "2.5"):
                    sib_files, _ = build_assignment_files(
                        candidate_assignment,
                        student_no=student_no,
                        question_no=sibling_no,
                        question_text="",
                        package_root=package_root,
                    )
                    for sib_item in sib_files:
                        sib_path = str(sib_item.get("path") or "")
                        # 备份文件归属 2.5：不并入 2.1 的文件清单；
                        # m29 评分时自行扫描考生目录拿备份取证，不受影响
                        if sib_path and (
                            _is_backup_file_name(Path(sib_path).name)
                            or _is_backup_file_name(str(sib_item.get("file_name") or ""))
                        ):
                            continue
                        if sib_path and sib_path not in existing_file_paths:
                            files.append(sib_item)
                            existing_file_paths.add(sib_path)

    primary = files[0]["path"] if files else (images[0] if images else "")
    student_folder = _find_student_folder(package, student_no, base_dir=base_dir)
    automatic_visual = assemble_visual_scoring_config(
        question_text,
        reference_answer,
        scoring_rubric,
        max_score=max_score,
        answer_files=files,
    )
    # 文本型作答文件在评分前读取为题目级参数；限制大小并保持在新后端包目录内。
    file_text = ""
    actual_ir_json = ""
    for item in files:
        suffix = str(item.get("extension") or "").lower()
        if suffix not in {".sql", ".txt", ".json", ".csv", ".xml"}:
            continue
        try:
            content = Path(item["path"]).read_text(encoding="utf-8", errors="replace")
        except (OSError, UnicodeError):
            continue
        if len(content) > 5 * 1024 * 1024:
            content = content[: 5 * 1024 * 1024]
        if not file_text:
            file_text = content
        if suffix == ".json" and not actual_ir_json:
            try:
                json.loads(content)
                actual_ir_json = content
            except (TypeError, json.JSONDecodeError):
                pass
    # 全量归属映射（题目编码 -> 文件绝对路径列表）：除当前题号的截图键
    # （answer_images_json 的原有语义，仅图片）外，把该生归属结果里全部
    # 题目的文件路径一并带上——三选一判向、未选做判定等服务需要看到
    # 完整证据（如 3.1 有文件而 3.2 无 → 未选做），只带当前题号一个键时，
    # 服务无法区分"未选做"与"选做但文件缺失"。
    # 注意：归属 JSON 里的文件明细只有 relativePath（相对包根），绝对路径
    # 需按 _find_file 的规则现场解析（兼容 <包根>/<相对> 与 <包根>/input/<相对>）。
    question_images_map: dict[str, list[str]] = {}
    assignment_student = (
        candidate_assignment.get("student")
        if isinstance(candidate_assignment, dict)
        else None
    ) or {}
    for assigned in assignment_student.get("questions") or []:
        if not isinstance(assigned, dict):
            continue
        code = str(assigned.get("questionCode") or "").strip()
        if not code:
            continue
        paths = []
        for item in assigned.get("files") or []:
            if not isinstance(item, dict):
                continue
            # 相对路径按数据集根目录原样透传（服务端 _parse_platform_mapping
            # 会从 media_path 向上推断数据集根后自行解析，含 Unity 目录）。
            relative = str(
                item.get("relativePath") or item.get("relative_path") or ""
            ).replace("\\", "/").strip()
            if not relative:
                continue
            # 题干配图（与空白卷同图）不是考生作答：不进任何题目的视觉证据
            if _is_stem_image(relative, package_root, stem_image_digests):
                continue
            paths.append(relative)
        if paths:
            question_images_map[code] = paths
    # 答卷文档按题切出的插图（解析产物题目节点 images）同样按题入映射：
    # 数据库卷第二大题是编排服务一次评 2.1–2.5，服务按 answer_images_json
    # 的题号键取对应的关系图/界面截图——没有归属文件的贴图题（如 2.2
    # 关系图）只有这里才有图。
    for map_qno, map_item, _map_major in (_iter_questions(student) if student else []):
        doc_images: list[str] = []
        map_item_roles = map_item.get("image_roles") if isinstance(map_item, dict) else None
        for image in map_item.get("images") or []:
            if "blank_paper/" in _norm(image).lower():
                continue
            path = _safe_image_path(package_root, image) if package_root else None
            if path and not _is_stem_image(str(path), package_root, stem_image_digests, map_item_roles, allow_answer_on_image=allow_answer_on_image):
                doc_images.append(str(path))
        if doc_images:
            existing = question_images_map.setdefault(map_qno, [])
            for image_path in doc_images:
                if image_path not in existing:
                    existing.append(image_path)
    question_images_map[str(question_no or "")] = list(images or [])
    # 按类型分键（模块 29 约定）：2.4/2.5 的“有文件即给分”链路读取
    # excel_answers/database_answers 清单。平铺列表会被模块全部归入
    # database 类，Excel 类恒为空 → 2.4/2.5 误判 0 分。
    excel_answer_entries: list[dict[str, Any]] = []
    database_answer_entries: list[dict[str, Any]] = []
    for item in files:
        if str(item.get("extension") or "").lower() in {".xlsx", ".xls"}:
            excel_answer_entries.append(item)
        else:
            database_answer_entries.append(item)
    context = {
        "answer_text": answer_text or file_text,
        "student_answer": answer_text or file_text,
        "student_sql": answer_text or file_text,
        "prefer_context_answer_text": prefer_context_answer_text,
        "answer_files": files,
        "answer_files_json": json.dumps(
            {
                "excel_answers": excel_answer_entries,
                "database_answers": database_answer_entries,
                "files": files,
            },
            ensure_ascii=False,
        ),
        "answer_file_paths": [item["path"] for item in files],
        "answer_file_paths_json": json.dumps([item["path"] for item in files], ensure_ascii=False),
        "answer_file_types": [item["extension"] for item in files],
        "answer_file_types_json": json.dumps([item["extension"] for item in files], ensure_ascii=False),
        "actual_ir_json": actual_ir_json,
        "primary_answer_file": primary,
        "answer_images": images,
        "answer_images_json": json.dumps(question_images_map, ensure_ascii=False),
        "package_id": getattr(package, "local_package_id", None) if package else None,
        "question_no": str(question_no or ""),
        "candidate_assignment_source": (
            str(candidate_assignment.get("source") or "")
            if candidate_assignment
            else "parsed_students"
        ),
        "candidate_assignment_codes": candidate_assignment_codes,
        # 仅供仍要求目录参数的旧版服务创建题目评分临时工作目录；
        # 普通新版服务不会使用该字段。
        "legacy_answer_folder": str(student_folder) if student_folder else "",
        "sub_question_config": automatic_visual,
        "visual_rubric": rubric if (rubric := _norm(scoring_rubric)) else "",
    }
    # 教师配置可覆盖平台提取值（例如 SQL、结构标准和适配规则）。
    for key, value in params.items():
        if value is not None and value != "":
            context[key] = value
    return context

