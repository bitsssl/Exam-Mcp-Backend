"""题目级评分上下文。

评分服务只应接收当前题目的结构化输入，不应自行扫描整份考生目录。
本模块负责从新后端保存的本地试卷包中提取题目答案、文件和图片，并
将所有路径限制在当前 MCP_BASE_DIR 之内。
"""
from __future__ import annotations

import hashlib
import json
import mimetypes
import re
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Mapping

from app.models.engine import get_db
from app.services.assignment_strategies import build_stem_image_digests
from app.services.candidate_assignment_context import build_assignment_files
from app.services.candidate_assignment_store import get_candidate_assignment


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
    candidates = []
    for path in input_root.rglob(wanted):
        if path.is_dir():
            candidates.append(path)
    for candidate in candidates:
        ks = candidate / "KS"
        if ks.is_dir():
            return ks
        if any(candidate.iterdir()):
            return candidate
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
        r"[，,；;\s]*(?:高|高度|height)\s*[:：=]?\s*(\d+(?:\.\d+)?)",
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
            for item in answer_files or []:
                path = item.get("path") if isinstance(item, dict) else None
                if path and Path(path).is_file():
                    with Image.open(path) as image:
                        width, height = image.size
                    break
        except (ImportError, OSError, ValueError):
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
        for current, directories, files in os.walk(source_root):
            current_path = Path(current)
            relative = current_path.relative_to(source_root)
            target_dir = workspace / relative
            target_dir.mkdir(parents=True, exist_ok=True)
            directories[:] = [name for name in directories if not name.startswith(".")]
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
                   image_roles: Mapping[str, Any] | None = None) -> bool:
    """题目配图判定：题节点 image_roles 优先（新解析数据），其余按
    空白卷/跨考生共享摘要比对（stem_digests 已含两类信号）。

    image_roles 的键是题节点里的相对引用（media/<学号>_KS/imageN.png），
    判定时拿到的可能是绝对路径——按“路径以角色键结尾”匹配。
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
                return role == "题目配图"
    if not stem_digests:
        return False
    candidates = [Path(ref)]
    if package_root is not None:
        candidates.append(package_root / ref)
        parsed_ref = package_root / "parsed" / ref
        candidates.append(parsed_ref)
        if ref.lower().startswith("media/"):
            candidates.append(parsed_ref.parent / ref[len("media/"):])
    for candidate in candidates:
        if candidate.is_file():
            try:
                return hashlib.md5(candidate.read_bytes()).hexdigest() in stem_digests
            except OSError:
                return False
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
                and not _is_stem_image(str(item["path"]), package_root, stem_image_digests, node_image_roles)
            ]
        else:
            files.extend(_candidate_image_entries())
            images = [
                item["path"] for item in files
                if str(item.get("mime_type") or "").startswith("image/")
                and not _is_stem_image(str(item["path"]), package_root, stem_image_digests, node_image_roles)
            ]

    answer_text = ""
    if target:
        answer_text = str(target.get("answer") or target.get("text") or target.get("student_answer") or "").strip()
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
            if path and not _is_stem_image(str(path), package_root, stem_image_digests, map_item_roles):
                doc_images.append(str(path))
        if doc_images:
            existing = question_images_map.setdefault(map_qno, [])
            for image_path in doc_images:
                if image_path not in existing:
                    existing.append(image_path)
    question_images_map[str(question_no or "")] = list(images or [])
    context = {
        "answer_text": answer_text or file_text,
        "student_answer": answer_text or file_text,
        "student_sql": answer_text or file_text,
        "answer_files": files,
        "answer_files_json": json.dumps(files, ensure_ascii=False),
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

