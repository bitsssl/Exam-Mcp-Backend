"""教师评分工作台在线包解析与考生文件定位（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：zip/JSON 考生答卷解析、媒体文件提取与图片引用匹配、
考生答案文件夹/作答截图定位、后台落库解析线程。
"""
import json
import os
from pathlib import Path
import zipfile

from sqlalchemy import select

from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import BizAnswerFile, BizAnswerSheet, BizExamPackage
from app.services.file_role_recognition import detect_upload_type as _detect_upload_type
from app.services.teacher_scoring.common import (
    _build_image_ref_lookup,
    _copy_stream_in_chunks,
    _decode_json_bytes,
    _iter_batches,
    _normalize_image_ref,
    _safe_upload_name,
)
from app.services.teacher_scoring.constants import DB_INSERT_BATCH_SIZE, IMAGE_SUFFIXES
from app.services.teacher_scoring.serializers import _resolve_local_package_storage_root
from app.services.teacher_scoring.storage import _student_no_from_file, _zip_member_parts
from app.utils.logging import mcp_logger



def _is_likely_student_object(obj):
    return isinstance(obj, dict) and (
        bool(obj.get("id")) or
        bool(obj.get("studentId")) or
        isinstance(obj.get("result"), list)
    )


def _student_no_from_json_entry(entry, fallback_index):
    for key in ("id", "studentId", "student_no", "studentNo", "student_id"):
        value = entry.get(key) if isinstance(entry, dict) else None
        if value is not None and str(value).strip():
            return str(value).strip()[:50]
    return f"student-{fallback_index + 1}"


def _extract_student_entries(json_obj):
    """Use the same student-detection approach as test.html."""
    entries = []
    if isinstance(json_obj, list):
        for item in json_obj:
            if _is_likely_student_object(item):
                entries.append(item)
    elif _is_likely_student_object(json_obj):
        entries.append(json_obj)
    elif isinstance(json_obj, dict):
        for value in json_obj.values():
            if _is_likely_student_object(value):
                entries.append(value)
    return entries


def _find_answer_json_in_zip(zip_path: Path):
    json_candidates = []
    parsed_json_count = 0
    with zipfile.ZipFile(zip_path, "r") as zip_file:
        for member_batch in _iter_batches(zip_file.infolist()):
            for member in member_batch:
                if member.is_dir():
                    continue
                parts = _zip_member_parts(member.filename)
                if not parts or Path(parts[-1]).suffix.lower() != ".json":
                    continue
                json_candidates.append(member)

        for member in sorted(json_candidates, key=lambda item: (len(_zip_member_parts(item.filename)), item.filename)):
            with zip_file.open(member) as json_file:
                text = _decode_json_bytes(json_file.read())
            try:
                json_obj = json.loads(text)
            except json.JSONDecodeError:
                continue
            parsed_json_count += 1
            entries = _extract_student_entries(json_obj)
            if entries:
                return (
                    json_obj,
                    entries,
                    "/".join(_zip_member_parts(member.filename)),
                    json_candidates,
                    parsed_json_count,
                )

    return None, [], None, json_candidates, parsed_json_count


def _build_package_image_files(extract_dir: Path, package_relative_path: str):
    files = []
    for file_path in extract_dir.rglob("*"):
        if not file_path.is_file() or file_path.suffix.lower() not in IMAGE_SUFFIXES:
            continue
        relative_path = file_path.relative_to(extract_dir).as_posix()
        storage_path = file_path.relative_to(settings.MCP_BASE_DIR).as_posix()
        files.append({
            "file_name": file_path.name,
            "relative_path": relative_path,
            "storage_path": storage_path,
            "file_type": _detect_upload_type(file_path),
            "file_size": file_path.stat().st_size,
            "package_relative_path": package_relative_path,
        })
    return files


def _zip_member_matches_image_refs(parts, normalized_refs, ref_file_names):
    relative_path = "/".join(parts).lower()
    file_name = parts[-1].lower()
    if file_name in ref_file_names:
        return True
    return any(
        relative_path.endswith(normalized_ref) or normalized_ref.endswith(relative_path)
        for normalized_ref in normalized_refs
    )


def _extract_zip_media_files(zip_path: Path, package_id: int, image_refs=None):
    extract_dir = zip_path.parent / f"{zip_path.stem}_media_{package_id}"
    extract_dir.mkdir(parents=True, exist_ok=True)
    extract_root = extract_dir.resolve()
    files = []
    package_relative_path = zip_path.relative_to(settings.MCP_BASE_DIR).as_posix()
    restrict_to_refs = image_refs is not None
    normalized_refs, ref_file_names = _build_image_ref_lookup(image_refs)

    if restrict_to_refs and not normalized_refs:
        return files, extract_dir.relative_to(settings.MCP_BASE_DIR).as_posix()

    with zipfile.ZipFile(zip_path, "r") as zip_file:
        for member_batch in _iter_batches(zip_file.infolist()):
            for member in member_batch:
                if member.is_dir():
                    continue

                parts = _zip_member_parts(member.filename)
                if not parts:
                    continue

                source_relative_path = "/".join(parts)
                file_name = parts[-1]
                suffix = Path(file_name).suffix.lower()
                if suffix not in IMAGE_SUFFIXES:
                    continue
                if restrict_to_refs and not _zip_member_matches_image_refs(parts, normalized_refs, ref_file_names):
                    continue

                media_index = next(
                    (index for index, part in enumerate(parts) if part.lower() == "media"),
                    None,
                )
                useful_parts = parts[media_index:] if media_index is not None else parts
                target_path = extract_dir.joinpath(*useful_parts).resolve()
                try:
                    target_path.relative_to(extract_root)
                except ValueError:
                    continue

                target_path.parent.mkdir(parents=True, exist_ok=True)
                with zip_file.open(member) as source, target_path.open("wb") as target:
                    _copy_stream_in_chunks(source, target)

                files.append({
                    "file_name": file_name,
                    "relative_path": source_relative_path,
                    "storage_path": target_path.relative_to(settings.MCP_BASE_DIR).as_posix(),
                    "file_type": _detect_upload_type(target_path),
                    "file_size": member.file_size,
                    "package_relative_path": package_relative_path,
                })

    return files, extract_dir.relative_to(settings.MCP_BASE_DIR).as_posix()

def _image_matches_student(file_row, student_no):
    if not student_no:
        return False
    normalized_student = str(student_no).lower()
    relative_path = file_row["relative_path"].lower()
    file_name = file_row["file_name"].lower()
    return normalized_student in relative_path or normalized_student in file_name


def _collect_json_image_refs(value):
    refs = []
    if isinstance(value, dict):
        for key, item in value.items():
            normalized_key = str(key).lower()
            if normalized_key in {"images", "image", "img", "imgs", "picture", "pictures", "image_url", "imageurl", "image_path", "imagepath", "path", "url", "src"}:
                refs.extend(_collect_json_image_refs(item))
            else:
                refs.extend(_collect_json_image_refs(item))
    elif isinstance(value, list):
        for item in value:
            refs.extend(_collect_json_image_refs(item))
    elif isinstance(value, str):
        normalized_value = value.replace("\\", "/").strip()
        suffix = Path(normalized_value.split("?")[0]).suffix.lower()
        if suffix in IMAGE_SUFFIXES:
            refs.append(normalized_value)
    return refs


def _image_matches_refs(file_row, image_refs):
    relative_path = file_row["relative_path"].replace("\\", "/").lower()
    file_name = file_row["file_name"].lower()
    for image_ref in image_refs:
        normalized_ref = _normalize_image_ref(image_ref)
        ref_file_name = normalized_ref.split("/")[-1]
        if normalized_ref and (relative_path.endswith(normalized_ref) or normalized_ref.endswith(relative_path)):
            return True
        if ref_file_name and ref_file_name == file_name:
            return True
    return False


def _parse_json_package(zip_path: Path, package_id: int):
    json_obj, entries, json_relative_path, _, _ = _find_answer_json_in_zip(zip_path)
    if not entries:
        return [], None

    package_image_refs = []
    for entry in entries:
        package_image_refs.extend(_collect_json_image_refs(entry))
    image_files, extract_relative_path = _extract_zip_media_files(
        zip_path,
        package_id,
        package_image_refs,
    )

    answer_rows = []
    for index, entry in enumerate(entries):
        student_no = _student_no_from_json_entry(entry, index)
        image_refs = _collect_json_image_refs(entry)
        matched_files = [
            file_row for file_row in image_files
            if _image_matches_refs(file_row, image_refs)
        ]
        answer_rows.append({
            "student_no": student_no,
            "upload_type": "JSON",
            "text_content": json.dumps(entry, ensure_ascii=False),
            "page_mapping": entry,
            "json_relative_path": json_relative_path,
            "files": matched_files,
        })

    return answer_rows, extract_relative_path


def _student_no_from_zip_parts(parts, common_root=None):
    useful_parts = parts
    if common_root and useful_parts and useful_parts[0] == common_root:
        useful_parts = useful_parts[1:]

    if len(useful_parts) >= 2:
        return useful_parts[0][:50]
    if useful_parts:
        return Path(useful_parts[0]).stem[:50] or "unknown"
    return "unknown"


def _index_zip_answer_sheets(zip_path: Path):
    with zipfile.ZipFile(zip_path, "r") as zip_file:
        file_items = []
        for member in zip_file.infolist():
            if member.is_dir():
                continue

            parts = _zip_member_parts(member.filename)
            if not parts:
                continue

            file_items.append({
                "parts": parts,
                "zip_path": "/".join(parts),
                "file_name": parts[-1],
                "file_size": member.file_size,
            })

    if not file_items:
        return []

    first_parts = {item["parts"][0] for item in file_items if item["parts"]}
    common_root = None
    if len(first_parts) == 1 and any(len(item["parts"]) >= 3 for item in file_items):
        common_root = next(iter(first_parts))

    answers = {}
    for item in file_items:
        parts = item["parts"]
        student_no = _student_no_from_zip_parts(parts, common_root)
        if student_no not in answers:
            answers[student_no] = {
                "student_no": student_no,
                "upload_type": _detect_upload_type(Path(parts[-1])),
                "files": [],
            }
        answers[student_no]["files"].append({
            "file_name": item["file_name"],
            "relative_path": item["zip_path"],
            "file_type": _detect_upload_type(Path(item["file_name"])),
            "file_size": item["file_size"],
        })

    return list(answers.values())


def _parse_package_answers_background(package_id, exam_id, saved_path_str):
    try:
        saved_path = Path(saved_path_str)
        answer_rows = []
        indexed_path = None

        if saved_path.suffix.lower() == ".zip":
            answer_rows, indexed_path = _parse_json_package(saved_path, package_id)
            if not answer_rows:
                mcp_logger.warning(f"试卷包未解析出考生答题 JSON 数据: package_id={package_id}")
                return
        elif saved_path.suffix.lower() == ".json":
            text = _decode_json_bytes(saved_path.read_bytes())
            json_obj = json.loads(text)
            entries = _extract_student_entries(json_obj)
            answer_rows = [{
                "student_no": _student_no_from_json_entry(entry, index),
                "upload_type": "JSON",
                "text_content": json.dumps(entry, ensure_ascii=False),
                "page_mapping": entry,
                "files": [{
                    "file_name": saved_path.name,
                    "relative_path": saved_path.relative_to(settings.MCP_BASE_DIR).as_posix(),
                    "storage_path": saved_path.relative_to(settings.MCP_BASE_DIR).as_posix(),
                    "file_type": _detect_upload_type(saved_path),
                    "file_size": saved_path.stat().st_size if saved_path.exists() else None,
                }],
            } for index, entry in enumerate(entries)]
            indexed_path = saved_path.relative_to(settings.MCP_BASE_DIR).as_posix()
        else:
            answer_rows = [{
                "student_no": _student_no_from_file(saved_path),
                "upload_type": _detect_upload_type(saved_path),
                "files": [{
                    "file_name": saved_path.name,
                    "relative_path": saved_path.relative_to(settings.MCP_BASE_DIR).as_posix(),
                    "storage_path": saved_path.relative_to(settings.MCP_BASE_DIR).as_posix(),
                    "file_type": _detect_upload_type(saved_path),
                    "file_size": saved_path.stat().st_size if saved_path.exists() else None,
                }],
            }]

        with get_db() as db:
            package = db.execute(
                select(BizExamPackage).where(BizExamPackage.package_id == package_id)
            ).scalar_one_or_none()
            if not package:
                return

            if indexed_path:
                package.extract_path = indexed_path

            inserted_count = 0
            batch_size = DB_INSERT_BATCH_SIZE
            pending_count = 0
            for answer_row in answer_rows:
                answer = BizAnswerSheet(
                    student_no=answer_row["student_no"],
                    exam_id=exam_id,
                    package_id=package_id,
                    upload_type=answer_row["upload_type"],
                    file_path=package.file_path,
                    text_content=answer_row.get("text_content"),
                    page_mapping=answer_row.get("page_mapping"),
                )
                db.add(answer)
                db.flush()

                for file_row in answer_row.get("files", []):
                    answer_file = BizAnswerFile(
                        answer_id=answer.answer_id,
                        exam_id=exam_id,
                        package_id=package_id,
                        student_no=answer_row["student_no"],
                        file_name=file_row["file_name"][:255],
                        file_path=file_row.get("storage_path") or package.file_path,
                        file_type=file_row["file_type"],
                        relative_path=file_row["relative_path"][:500],
                        file_size=file_row.get("file_size"),
                    )
                    db.add(answer_file)

                pending_count += 1
                inserted_count += 1

                if pending_count >= batch_size:
                    db.commit()
                    pending_count = 0

            db.commit()
            mcp_logger.info(
                f"试卷包 JSON 解析完成: package_id={package_id}, answers={inserted_count}"
            )
    except Exception as e:
        mcp_logger.error(f"后台解析试卷包失败: package_id={package_id}, error={str(e)}")


def _resolve_student_answer_folder(local_package, student_no, *, include_empty=False):
    """定位考生在试卷包 input 目录下的答案文件夹（如 input/32A/<学号>）。

    供需要遍历考生提交文件的大题级评分模块（如第四大题项目评分）使用。
    优先返回考生的 KS 文件夹本身（C:\\KS 提交约定）：第四大题评分服务在
    KS 路径层级上做 src/views 等低代码工程特征检测，传考生根目录会导致
    检测落空；传 KS 目录对第二大题编排服务同样兼容（其内部会识别 KS 层级）。
    """
    if not local_package or not getattr(local_package, "parsed_storage_path", None):
        return None
    safe_student_no = _safe_upload_name(student_no)
    if not safe_student_no:
        return None
    root = _resolve_local_package_storage_root(local_package)
    if root is None:
        return None
    input_root = root / "input"
    if not input_root.is_dir():
        return None
    candidates = [input_root / safe_student_no]
    try:
        for paper_dir in input_root.iterdir():
            if paper_dir.is_dir():
                candidates.append(paper_dir / safe_student_no)
    except OSError:
        pass

    seen_candidates = set()

    def _usable_candidate(candidate):
        try:
            normalized_candidate = candidate.resolve()
            if normalized_candidate in seen_candidates:
                return None
            seen_candidates.add(normalized_candidate)
            normalized_candidate.relative_to(input_root.resolve())
            if not candidate.is_dir():
                return None
            ks_folder = candidate / "KS"
            candidate_entries = list(candidate.iterdir())
            if ks_folder.is_dir():
                if any(ks_folder.iterdir()):
                    return ks_folder
                if include_empty:
                    return ks_folder
                if any(item.name.casefold() != "ks" for item in candidate_entries):
                    return candidate
                return None
            if include_empty and not candidate_entries:
                return candidate
            if candidate_entries:
                return candidate
        except OSError:
            return None
        except ValueError:
            return None
        return None

    for candidate in candidates:
        answer_folder = _usable_candidate(candidate)
        if answer_folder is not None:
            return answer_folder

    # Uploaded folders may contain extra grouping levels (for example
    # input/batch/section/student/KS). Keep the common shallow lookup fast,
    # then walk only when the expected locations did not contain the student.
    try:
        for current_root, directory_names, _ in os.walk(input_root):
            if safe_student_no not in directory_names:
                continue
            answer_folder = _usable_candidate(Path(current_root) / safe_student_no)
            if answer_folder is not None:
                return answer_folder
    except OSError:
        pass
    return None


def _resolve_student_answer_images(local_package, student_no, topic_index):
    """取出某考生某大题各小题的作答截图，返回 {小题题号: [图片绝对路径, ...]}。

    供大题编排评分模块（如第二大题的关系图/表设计截图取证）使用。
    """
    if not local_package or not getattr(local_package, "parsed_storage_path", None):
        return {}
    if topic_index is None or topic_index < 0:
        return {}
    students = local_package.parsed_students
    if not isinstance(students, list):
        return {}
    entry = next(
        (item for item in students if isinstance(item, dict) and str(item.get("id") or "") == str(student_no)),
        None,
    )
    if not entry:
        return {}
    parts = entry.get("result") or []
    if topic_index >= len(parts):
        return {}
    package_root = _resolve_local_package_storage_root(local_package)
    if package_root is None:
        return {}
    result = {}
    sub_questions = parts[topic_index].get("sub_question") or []
    for sub_index, sub_question in enumerate(sub_questions, 1):
        if not isinstance(sub_question, dict):
            continue
        paths = []
        for relative in sub_question.get("images") or []:
            # media/blank_paper/ 下是空白卷自带的题干参考图，不是考生作答：
            # 空卷考生的“作答截图”里只剩参考图时应视为未作答（记0分兜底），
            # 否则图像类评分服务会把参考图当作品打出满分
            if "media/blank_paper/" in str(relative).replace("\\", "/").lower():
                continue
            candidate = (package_root / "parsed" / str(relative)).resolve()
            if candidate.is_file():
                paths.append(str(candidate))
        if paths:
            result[f"{topic_index + 1}.{sub_index}"] = paths
    return result
