"""教师评分工作台评分记录 Excel 导出端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizCandidateAssignment,
    BizLocalExamPackage,
    BizLocalGradingRecord,
)
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_subject_id,
    _record_access_condition,
)
from app.services.teacher_scoring.common import (
    _normalize_local_package_id,
    _safe_upload_name,
)
from app.services.teacher_scoring.constants import IMAGE_SUFFIXES
from app.utils.response import error_response
from datetime import datetime
from pathlib import Path
from sqlalchemy import (
    func,
    select,
)
from starlette.requests import Request
from starlette.responses import StreamingResponse
from typing import Any
from urllib.parse import quote
import hashlib
import io
import json
import os
import re


async def export_local_package_results_excel(request: Request):
    """导出评分记录表（biz_local_grading_record）内容为 Excel。

    每行 = 一条正式评分记录（is_trial=false）。列标题使用英文 snake_case 字段名
    （客户《正式评阅结果-导出JSON字段说明》已定义的沿用其命名：id/comment/answer
    等，未定义的列自行命名）。作答截图列仅输出考生作答图片（内嵌评阅派发时上传的
    截图，文件缺失时降级为文件名文本）；题干素材图（跨考生重复的解析图、考生收到的
    "素材"目录图）不是作答内容，不输出。同一考生同一大题只保留当前评分结构下的一级
    记录，历史结构遗留的大题级/小题级重复行不再导出。
    """
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    # 考试院题号对照：qid_mapping 为 JSON（{本系统题号: 考试院题号}），
    # 由前端"导出题号对照"弹窗收集。未提供的题目该列为空。
    qid_mapping: dict[str, str] = {}
    qid_mapping_raw = str(request.query_params.get("qid_mapping") or "").strip()
    if qid_mapping_raw:
        try:
            parsed_mapping = json.loads(qid_mapping_raw)
            if isinstance(parsed_mapping, dict):
                qid_mapping = {
                    str(key).strip(): str(value).strip()
                    for key, value in parsed_mapping.items()
                    if str(value).strip()
                }
        except ValueError:
            qid_mapping = {}

    def _format_time(value: Any) -> str:
        try:
            return value.strftime("%Y-%m-%d %H:%M:%S") if value else ""
        except Exception:
            return ""

    with get_db() as db:
        package = db.execute(select(BizLocalExamPackage).where(
            BizLocalExamPackage.local_package_id == local_package_id,
            BizLocalExamPackage.subject_id == subject_id,
            BizLocalExamPackage.exam_id == exam_id,
            _record_access_condition(BizLocalExamPackage, user["user_id"]),
        )).scalar_one_or_none()
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        record_rows = db.execute(select(BizLocalGradingRecord).where(
            BizLocalGradingRecord.local_package_id == local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            BizLocalGradingRecord.is_trial.is_(False),
        ).order_by(
            # 考号按“位数 → 字典序”排序：纯数字考号位数不同（如 299 与 12005）
            # 时字符串升序会把 299 排到 12005 之后，看起来乱序；
            # 先比长度再比字典序，等价于数值升序，且兼容带前缀的考号（32A310…）
            func.length(BizLocalGradingRecord.student_no).asc(),
            BizLocalGradingRecord.student_no.asc(),
            BizLocalGradingRecord.graded_at.desc(),
            BizLocalGradingRecord.record_id.desc(),
        )).scalars().all()

        # 考生答案来源①：答案抽取归属结果（biz_candidate_assignment）
        # 每考生一份：题号 → 答案文件名 / 按题挂靠的抽取字段
        assignment_by_student: dict[str, dict[str, Any]] = {}
        assignment_rows = db.execute(select(BizCandidateAssignment).where(
            BizCandidateAssignment.local_package_id == local_package_id,
            _record_access_condition(BizCandidateAssignment, user["user_id"]),
        )).scalars().all()
        for assignment in assignment_rows:
            payload = assignment.assignment_json
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except (TypeError, ValueError):
                    payload = {}
            if not isinstance(payload, dict):
                continue
            section = payload.get("student") or {}
            student_no = str(section.get("studentId") or assignment.student_no or "").strip()
            files_by_question: dict[str, list[str]] = {}
            for question in section.get("questions") or []:
                if not isinstance(question, dict):
                    continue
                names = [
                    str(file.get("fileName") or file.get("file_name") or "").strip()
                    for file in question.get("files") or []
                    if isinstance(file, dict) and str(file.get("fileName") or "").strip()
                ]
                names = [name for name in names if name]
                code = str(question.get("questionCode") or "").strip()
                if code:
                    files_by_question[code] = names
                    # 归一化键：Q1.1/Q1-1 → 1.1，与评阅记录题号对齐
                    normalized_code = re.sub(r"^Q", "", code.upper()).replace("-", ".")
                    if normalized_code and normalized_code != code:
                        files_by_question.setdefault(normalized_code, names)
            contents_by_question = {
                str(entry.get("questionNo") or "").strip(): entry
                for entry in section.get("questionContents") or []
                if isinstance(entry, dict)
            }
            assignment_by_student[student_no] = {
                "files": files_by_question,
                "contents": contents_by_question,
            }

        # 考生答案来源②：解析结构里的作答文本与插图（biz_local_exam_package.parsed_students）
        # 同时记录小题级（"1.1"、"1.2"…）与大题级（"1"），避免多小题大题在
        # 导出时把所有小题拼成一整段复用到每道小题的 answer 列；同时收集
        # 各题的文档插图及角色标注（image_roles），供 images 列按纯路径输出。
        parsed_answer_texts: dict[str, dict[str, str]] = {}
        parsed_sub_majors: dict[str, set[str]] = {}
        parsed_question_images: dict[str, dict[str, tuple[list[str], dict[str, str]]]] = {}

        def _collect_node_images(node: dict[str, Any]) -> tuple[list[str], dict[str, str]]:
            raw_paths: list[str] = []
            for img in node.get("images") or []:
                if isinstance(img, str) and img.strip():
                    raw_paths.append(img.strip())
                elif isinstance(img, dict):
                    val = str(img.get("relative_path") or img.get("path") or img.get("storage_path") or img.get("url") or img.get("name") or "").strip()
                    if val:
                        raw_paths.append(val)
            raw_answer = str(node.get("answer") or "")
            for match in re.finditer(r"----(media/[^-\n]+)----", raw_answer):
                token = match.group(1).strip()
                if token:
                    raw_paths.append(token)
            deduped: list[str] = []
            seen_lower: set[str] = set()
            for item in raw_paths:
                norm = re.sub(r"^image/?media/", "media/", item.replace("\\", "/"), flags=re.IGNORECASE).strip()
                if not norm or "blank_paper/" in norm.lower():
                    continue
                low = norm.lower()
                if low not in seen_lower:
                    seen_lower.add(low)
                    deduped.append(norm)
            roles_raw = node.get("image_roles")
            roles: dict[str, str] = {}
            if isinstance(roles_raw, dict):
                for rk, rv in roles_raw.items():
                    norm_k = re.sub(r"^image/?media/", "media/", str(rk or "").replace("\\", "/"), flags=re.IGNORECASE).strip()
                    role_v = str(rv or "").strip()
                    if norm_k and role_v:
                        roles[norm_k] = role_v
            return deduped, roles

        for student in package.parsed_students or []:
            if not isinstance(student, dict):
                continue
            student_no = str(student.get("id") or "").strip()
            if not student_no:
                continue
            per_question: dict[str, str] = {}
            per_images: dict[str, tuple[list[str], dict[str, str]]] = {}
            sub_majors: set[str] = set()
            for major_index, major in enumerate(student.get("result") or [], 1):
                if not isinstance(major, dict):
                    continue
                major_key = str(major_index)
                subs = major.get("sub_question")
                if isinstance(subs, list) and subs:
                    sub_majors.add(major_key)
                    sub_texts: list[str] = []
                    major_imgs: list[str] = []
                    major_roles: dict[str, str] = {}
                    for sub_index, sub in enumerate(subs, 1):
                        if not isinstance(sub, dict):
                            continue
                        sub_key = f"{major_key}.{sub_index}"
                        sub_text = str(sub.get("answer") or "").strip()
                        if sub_text:
                            per_question[sub_key] = sub_text
                            sub_texts.append(sub_text)
                        sub_imgs, sub_roles = _collect_node_images(sub)
                        if sub_imgs:
                            per_images[sub_key] = (sub_imgs, sub_roles)
                            for p in sub_imgs:
                                if p not in major_imgs:
                                    major_imgs.append(p)
                            major_roles.update(sub_roles)
                    major_text = str(major.get("answer") or "").strip() or "\n".join(sub_texts)
                    if major_text:
                        per_question[major_key] = major_text
                    own_imgs, own_roles = _collect_node_images(major)
                    merged_imgs = list(dict.fromkeys(own_imgs + major_imgs))
                    merged_roles = {**major_roles, **own_roles}
                    if merged_imgs:
                        per_images[major_key] = (merged_imgs, merged_roles)
                else:
                    text = str(major.get("answer") or "").strip()
                    if text:
                        per_question[major_key] = text
                    own_imgs, own_roles = _collect_node_images(major)
                    if own_imgs:
                        per_images[major_key] = (own_imgs, own_roles)
            if per_question:
                parsed_answer_texts[student_no] = per_question
            if sub_majors:
                parsed_sub_majors[student_no] = sub_majors
            if per_images:
                parsed_question_images[student_no] = per_images

    # 题干素材图识别：题干插图随答卷模板进入每名考生的解析图片（parsed/media/），
    # 跨考生完全相同的解析图视为题干图；考生收到的"素材"目录里的图片同理。
    # 题干图不是考生的作答内容，导出时不作为作答截图输出。
    stem_image_hashes: set[str] = set()
    parsed_storage = str(package.parsed_storage_path or "").strip()
    if parsed_storage:
        parsed_root = Path(settings.MCP_BASE_DIR) / parsed_storage
        parsed_media = parsed_root / "parsed" / "media"
        if parsed_media.is_dir():
            owners_by_hash: dict[str, set[str]] = {}
            for image_file in parsed_media.glob("*_KS/*"):
                if not image_file.is_file():
                    continue
                try:
                    digest = hashlib.md5(image_file.read_bytes()).hexdigest()
                except OSError:
                    continue
                owners_by_hash.setdefault(digest, set()).add(image_file.parent.name)
            stem_image_hashes.update(
                digest for digest, owners in owners_by_hash.items() if len(owners) >= 2
            )
        input_dir_for_materials = parsed_root / "input"
        if input_dir_for_materials.is_dir():
            skip_material_scan_dirs = {
                "adobe premiere pro auto-save", "recoveryprojects",
                "adobe premiere pro audio previews", "adobe premiere pro video previews",
                "media cache", "media cache files", "library", "temp", "obj", "bin",
                "node_modules", ".git", ".vs", ".venv", "venv", "__pycache__",
            }
            for current, directories, filenames in os.walk(input_dir_for_materials, onerror=lambda _err: None):
                current_path = Path(current)
                if current_path.name == "素材":
                    for fname in filenames:
                        material_file = current_path / fname
                        if material_file.suffix.lower() not in IMAGE_SUFFIXES:
                            continue
                        try:
                            if material_file.is_file():
                                stem_image_hashes.add(hashlib.md5(material_file.read_bytes()).hexdigest())
                        except OSError:
                            continue
                    directories[:] = []
                    continue
                directories[:] = [
                    name for name in directories
                    if not name.startswith(".") and name.lower() not in skip_material_scan_dirs
                ]

    # 同一（考生，题号）只保留最新一条：记录已按评阅时间倒序，首次出现即最新
    seen_questions: set[tuple[str, str]] = set()
    latest_records: list[BizLocalGradingRecord] = []
    for record in record_rows:
        key = (str(record.student_no or ""), str(record.question_no or ""))
        if key in seen_questions:
            continue
        seen_questions.add(key)
        latest_records.append(record)

    # 大题/小题层级择新：同一考生同一大题下，大题级记录（题号不带小数点，如"2"）
    # 与小题级记录（如"2.1"）并存时，其中一级必然是历史结构遗留（旧标准按大题整题
    # 评分、新标准拆小题评分，或反之）。保留评阅时间较新的一级，丢弃另一级，
    # 避免每名考生导出多余的历史行。
    family_records: dict[tuple[str, str], list[BizLocalGradingRecord]] = {}
    for record in latest_records:
        family_key = (str(record.student_no or ""), str(record.question_no or "").split(".", 1)[0])
        family_records.setdefault(family_key, []).append(record)

    stale_keys: set[tuple[str, str]] = set()
    for (student_key, _major_no), group in family_records.items():
        bare_records = [r for r in group if "." not in str(r.question_no or "")]
        sub_records = [r for r in group if "." in str(r.question_no or "")]
        if not bare_records or not sub_records:
            continue
        newest_bare = max((r.graded_at or datetime.min for r in bare_records), default=datetime.min)
        newest_sub = max((r.graded_at or datetime.min for r in sub_records), default=datetime.min)
        outdated = sub_records if newest_bare >= newest_sub else bare_records
        for record in outdated:
            stale_keys.add((student_key, str(record.question_no or "")))

    latest_records = [
        record for record in latest_records
        if (str(record.student_no or ""), str(record.question_no or "")) not in stale_keys
    ]

    # 题号数值感知排序（"2" 排在 "10" 前、"1.1" 紧跟 "1"）；
    # 考号按“位数 → 字典序”排序：纯数字考号位数不同（如 299 与 12005）时
    # 字符串升序会把 299 排到 12005 之后，等价于数值升序的口径与此保持一致
    def _question_sort_key(record: BizLocalGradingRecord):
        major, _, sub = str(record.question_no or "").partition(".")
        student_no = str(record.student_no or "")
        return (
            len(student_no),
            student_no,
            int(major) if major.isdigit() else 9999,
            int(sub) if sub.isdigit() else -1,
            -(record.graded_at.timestamp() if record.graded_at else 0),
        )

    record_rows = sorted(latest_records, key=_question_sort_key)

    def _ordered_answer_fields(fields: Any) -> list[str]:
        # 字段展示顺序与前端 orderAssignmentFields 同口径
        entries = fields if isinstance(fields, dict) else {}
        fixed = ("大模型名称", "大模型特点", "选择原因", "合适提示词")
        ordered = [f"{key}：{str(entries.get(key) or '').strip()}" for key in fixed if str(entries.get(key) or "").strip()]
        rest = [f"{key}：{str(value).strip()}" for key, value in entries.items() if key not in fixed and str(value or "").strip()]
        return ordered + rest

    def _clean_export_answer_text(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        # answer 列只保留考生文本作答：剥离文档插图占位符及（题目配图/考生截图）标注，
        # 考生提交的截图路径统一输出到 images 列。
        text = re.sub(r"----media/[^-\n]+----\s*(?:（(?:题目配图|考生截图)）)?", "", text)
        text = re.sub(r"（(?:题目配图|考生截图)）", "", text)
        text = re.sub(r"[ \t]+\n", "\n", text)
        text = re.sub(r"\n{3,}", "\n\n", text)
        return text.strip()

    def _candidate_answer(student_no: str, question_no: str, record_answer_text: Any = "") -> str:
        """考生答案：优先答案文件名，其次按题挂靠的抽取字段/小题文本，最后解析结构里的对应小题文本。"""
        assignment = assignment_by_student.get(student_no) or {}
        files_by_question = assignment.get("files") or {}
        contents_by_question = assignment.get("contents") or {}
        texts = parsed_answer_texts.get(student_no) or {}
        sub_majors = parsed_sub_majors.get(student_no) or set()
        major = question_no.split(".")[0]
        is_sub_question = "." in question_no

        names = (
            files_by_question.get(question_no)
            or files_by_question.get(f"Q{question_no}")
            or ([] if is_sub_question else (files_by_question.get(major) or files_by_question.get(f"Q{major}") or []))
        )
        if names:
            return "；".join(names)

        # 按题号精确匹配归属抽取内容；仅当该大题未按小题拆分挂靠时才回退大题号（如 11A1 的 1.1 → 1）
        has_dotted_content_for_major = any(
            re.sub(r"^Q", "", str(key).strip().upper()).startswith(f"{major}.")
            for key in contents_by_question.keys()
        )
        content = contents_by_question.get(question_no) or contents_by_question.get(f"Q{question_no}")
        if not content and (not is_sub_question or not has_dotted_content_for_major):
            content = contents_by_question.get(major) or contents_by_question.get(f"Q{major}")
        if content:
            fields_text = " || ".join(_ordered_answer_fields(content.get("fields") or {}))
            if fields_text:
                return fields_text
            content_answer_text = _clean_export_answer_text(content.get("answerText"))
            if content_answer_text:
                return content_answer_text

        # 按小题精确匹配解析作答文本；已拆小题的大题不回退大题拼接文本，避免 1.1/1.2/1.3 整段复用
        exact_text = _clean_export_answer_text(texts.get(question_no) or texts.get(f"Q{question_no}"))
        if exact_text:
            return exact_text
        if not is_sub_question or major not in sub_majors:
            major_text = _clean_export_answer_text(texts.get(f"Q{major}") or texts.get(major))
            if major_text:
                return major_text

        # 兜底：若该大题归属了整题文件（如 33A Q3 仅挂在大题号下且小题无文本），再回退大题文件
        if is_sub_question:
            fallback_record_text = _clean_export_answer_text(record_answer_text)
            if fallback_record_text:
                return fallback_record_text
            major_files = files_by_question.get(major) or files_by_question.get(f"Q{major}") or []
            if major_files:
                return "；".join(major_files)
            return ""
        return _clean_export_answer_text(record_answer_text)

    def _resolve_screenshot_path(record: BizLocalGradingRecord) -> Path | None:
        """定位评阅派发时上传的作答截图（temp_grading/{用户ID}/{考号}_KS/文件名）。"""
        image_name = str(record.image_name or "").strip()
        if not image_name:
            return None
        safe_student = _safe_upload_name(str(record.student_no or ""))
        root = Path(settings.MCP_BASE_DIR) / "media" / "teacher_scoring" / "temp_grading"
        if not root.is_dir():
            return None
        candidates = [root / str(record.creator_id or "") / f"{safe_student}_KS" / image_name]
        try:
            candidates.extend(
                user_dir / f"{safe_student}_KS" / image_name
                for user_dir in root.iterdir() if user_dir.is_dir()
            )
        except OSError:
            pass
        for candidate in candidates:
            if candidate.is_file():
                return candidate
        return None

    parsed_root_dir = (Path(settings.MCP_BASE_DIR) / parsed_storage) if parsed_storage else None

    def _is_stem_parsed_image(image_path: str, image_roles: dict[str, str]) -> bool:
        """判断解析文档中的插图是否为题干配图：优先用 image_roles，其次比对 stem_image_hashes。"""
        norm = image_path.replace("\\", "/").strip()
        if not norm or "blank_paper/" in norm.lower():
            return True
        for role_key, role_val in image_roles.items():
            if norm == role_key or norm.endswith("/" + role_key):
                return role_val != "考生截图"
        if stem_image_hashes and parsed_root_dir is not None:
            for candidate in (parsed_root_dir / "parsed" / norm, parsed_root_dir / norm):
                if candidate.is_file():
                    try:
                        return hashlib.md5(candidate.read_bytes()).hexdigest() in stem_image_hashes
                    except OSError:
                        return False
        return False

    def _candidate_images(student_no: str, question_no: str, record: BizLocalGradingRecord) -> str:
        """导出 images 列（纯路径文本，不内嵌图片）：优先该题解析出的考生截图路径，兜底 record.image_name。"""
        student_imgs = parsed_question_images.get(student_no) or {}
        sub_majors = parsed_sub_majors.get(student_no) or set()
        major = question_no.split(".")[0]
        is_sub_question = "." in question_no

        entry = student_imgs.get(question_no) or student_imgs.get(f"Q{question_no}")
        if not entry and (not is_sub_question or major not in sub_majors):
            entry = student_imgs.get(f"Q{major}") or student_imgs.get(major)

        paths: list[str] = []
        if entry:
            img_list, img_roles = entry
            for img_path in img_list:
                if not _is_stem_parsed_image(img_path, img_roles) and img_path not in paths:
                    paths.append(img_path)
            if paths:
                return "；".join(paths)

        # 兜底：没有解析插图清单时（如旧包单独上传的作答截图），若非题干图则输出路径/文件名
        image_name = str(record.image_name or "").strip()
        if not image_name:
            return ""
        # 如果本题已存在明确的 image_roles 标注且全部都是题目配图，不再用 record.image_name 回退
        if entry:
            _, img_roles = entry
            if img_roles and all(
                role_val != "考生截图"
                for role_key, role_val in img_roles.items()
                if role_key.endswith("/" + image_name) or role_key == image_name
            ):
                return ""
        screenshot_path = _resolve_screenshot_path(record)
        if screenshot_path:
            try:
                if hashlib.md5(screenshot_path.read_bytes()).hexdigest() in stem_image_hashes:
                    return ""
            except OSError:
                pass
        if "/" in image_name or "\\" in image_name:
            return image_name.replace("\\", "/")
        return f"media/{student_no}_KS/{image_name}" if student_no else image_name

    from openpyxl import Workbook
    from openpyxl.styles import Font

    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "评分记录"
    worksheet.append([
        "id", "question_no", "qid", "standard_version", "max_score", "total_score",
        "answer", "images", "comment", "needs_review", "review_summary", "graded_at", "updated_at",
    ])
    for cell in worksheet[1]:
        cell.font = Font(bold=True)

    # 作答截图列直接输出考生截图路径文本（不做图片可视化内嵌）
    for record in record_rows:
        student_no = str(record.student_no or "")
        question_no = str(record.question_no or "")
        worksheet.append([
            student_no,
            question_no,
            qid_mapping.get(question_no, ""),
            int(record.standard_version_no) if record.standard_version_no is not None else "",
            float(record.max_score) if record.max_score is not None else "",
            float(record.score) if record.score is not None else "",
            _candidate_answer(student_no, question_no, record.answer_text),
            _candidate_images(student_no, question_no, record),
            str(record.grading_desc or ""),
            int(getattr(record, "needs_review", 0) or 0),
            str(getattr(record, "review_summary", "") or ""),
            _format_time(record.graded_at),
            _format_time(record.updated_at),
        ])

    for column, width in (("A", 24), ("B", 10), ("C", 12), ("D", 14), ("E", 10), ("F", 10), ("G", 40), ("H", 38), ("I", 60), ("J", 12), ("K", 24), ("L", 20), ("M", 20)):
        worksheet.column_dimensions[column].width = width

    buffer = io.BytesIO()
    workbook.save(buffer)
    payload = buffer.getvalue()

    filename = quote("评分记录.xlsx")
    return StreamingResponse(
        io.BytesIO(payload),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": f"attachment; filename=\"grading_records.xlsx\"; filename*=UTF-8''{filename}",
        },
    )
