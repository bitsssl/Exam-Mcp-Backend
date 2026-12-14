"""教师评分工作台考试素材与空白卷（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：考试素材文件夹保存/删除、期望素材名单 JSON、空白卷结构缓存
与读取、试卷包内辅助 Word 文档定位、参考答案题号约束。
"""
import json
import shutil
import tempfile
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select, update

from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import BizExam, BizLocalExamPackage
from app.services.paper_structure_builder import parse_blank_paper
from app.services.teacher_scoring.common import _save_upload_file_stream
from app.services.teacher_scoring.schema_patches import _ensure_exam_blank_paper_column
from app.services.teacher_scoring_document_parser import WORD_SUFFIXES as DOCUMENT_WORD_SUFFIXES
from app.utils.logging import mcp_logger


def _safe_material_relative_name(name: str) -> str:
    """素材文件的相对路径清洗：保留子目录层级，去掉盘符/..等越界部分。"""
    text = str(name or "").replace("\\", "/").strip()
    parts = [
        part for part in text.split("/")
        if part.strip() and part.strip() not in {".", ".."}
    ]
    return "/".join(parts)


async def _save_exam_material_files(form, user_id: int, subject_id: int) -> str | None:
    """保存考试素材文件夹（表单 material_files 多文件，文件名携带相对路径）。

    返回素材文件夹相对 MCP_BASE_DIR 的目录路径；表单未携带素材文件时返回
    None（表示本次未更换素材，保持原有目录不变）。
    """
    uploads = [value for key, value in form.multi_items() if key == "material_files"]
    uploads = [item for item in uploads if getattr(item, "filename", None)]
    if not uploads:
        return None

    folder = (
        Path(settings.MCP_BASE_DIR)
        / "media"
        / "teacher_scoring"
        / "exams"
        / str(user_id)
        / str(subject_id)
        / f"material_{uuid4().hex}"
    )
    saved = 0
    for upload_file in uploads:
        relative = _safe_material_relative_name(upload_file.filename)
        if not relative:
            continue
        target = folder / relative
        if not target.resolve().parent.is_relative_to(folder.resolve()):
            continue  # 越界路径跳过
        target.parent.mkdir(parents=True, exist_ok=True)
        await _save_upload_file_stream(upload_file, target)
        saved += 1
    if not saved:
        return None
    mcp_logger.info(f"考试素材文件夹已保存: {folder.relative_to(Path(settings.MCP_BASE_DIR)).as_posix()}（{saved} 个文件）")
    return folder.relative_to(settings.MCP_BASE_DIR).as_posix()


def _remove_exam_material_folder(relative_path: str | None) -> None:
    """删除旧素材文件夹（仅允许删除 MCP 数据目录内的目录）。"""
    value = str(relative_path or "").strip()
    if not value:
        return
    base_root = Path(settings.MCP_BASE_DIR).resolve()
    folder = (base_root / value).resolve()
    try:
        folder.relative_to(base_root)
    except ValueError:
        return
    if folder.is_dir():
        shutil.rmtree(folder, ignore_errors=True)


def _build_expected_sources_json(db, subject_id, exam_id) -> str:
    """从考试绑定的素材文件夹收集素材文件名，生成期望素材名单 JSON。

    音频等评分服务用名单与考生工程/会话文件内记录的素材引用做证据比对，
    缺了名单中的素材时在复核评语里提示人工核对。素材文件夹未上传/为空
    时返回空串，服务不做比对。
    """
    try:
        subject_value = int(subject_id)
        exam_id_value = int(exam_id)
    except (TypeError, ValueError):
        return ""
    exam = db.execute(
        select(BizExam).where(
            BizExam.id == exam_id_value,
            BizExam.subject_id == subject_value,
        )
    ).scalar_one_or_none()
    relative = str(getattr(exam, "material_path", "") or "").strip()
    if not relative:
        return ""
    base_root = Path(settings.MCP_BASE_DIR).resolve()
    folder = (base_root / relative).resolve()
    try:
        folder.relative_to(base_root)
    except ValueError:
        return ""
    if not folder.is_dir():
        return ""
    junk_names = {"desktop.ini", "thumbs.db"}
    names: list[str] = []
    seen: set[str] = set()
    for path in sorted(folder.rglob("*"), key=lambda item: item.name.lower()):
        if not path.is_file():
            continue
        name = path.name
        if name.startswith(".") or name.lower() in junk_names or name.lower() in seen:
            continue
        seen.add(name.lower())
        names.append(name)
    return json.dumps(names, ensure_ascii=False) if names else ""


def _save_exam_blank_paper_cache(exam_id, value: dict) -> None:
    """把大模型兜底解析出的空白卷结构缓存到考试行，避免每次读取都重新解析。"""
    try:
        _ensure_exam_blank_paper_column()
        with get_db() as db:
            db.execute(
                update(BizExam)
                .where(BizExam.id == int(exam_id))
                .values(blank_paper_json=value)
            )
            db.commit()
    except Exception as exc:
        mcp_logger.warning(f"缓存考试空白卷结构失败: {exc}")


def _bound_exam_blank_paper_json(exam: BizExam):
    """读取当前考试绑定的空白试卷结构。

    试卷包必须使用它所属 subject/exam 的空白试卷，不能复用其他试卷包缓存。
    这里只返回解析后的结构元数据，解析图片仍由试卷包图片接口按需提供。

    优先读考试行缓存（大模型兜底结果开销大，只在写入时缓存一次）；
    未命中再解析文件，规则解析出空结构且大模型兜底成功时回写缓存。
    """
    cached = getattr(exam, "blank_paper_json", None)
    if isinstance(cached, dict) and cached.get("大题"):
        return cached
    blank_path_text = str(getattr(exam, "blank_paper_path", "") or "").strip()
    if not blank_path_text:
        return None
    base_dir = Path(settings.MCP_BASE_DIR).resolve()
    candidate = (base_dir / blank_path_text).resolve()
    try:
        candidate.relative_to(base_dir)
    except ValueError:
        return None
    if not candidate.is_file():
        return None
    try:
        with tempfile.TemporaryDirectory(prefix="blank-paper-read-") as temp_dir:
            parsed = parse_blank_paper(candidate, Path(temp_dir))
        value = parsed.get("blank_paper_json") if isinstance(parsed, dict) else None
        value = value if isinstance(value, dict) else None
        if value and isinstance(parsed, dict) and parsed.get("parser_mode") == "llm_fallback":
            _save_exam_blank_paper_cache(exam.id, value)
        return value
    except Exception as exc:
        mcp_logger.warning(f"读取考试绑定空白试卷结构失败: {exc}")
        return None


def _expected_reference_questions_from_package(
    package: BizLocalExamPackage,
) -> list[dict[str, str]]:
    """用已解析学生试卷里的题目结构约束参考答案导入题号。"""
    students = package.parsed_students or []
    if not isinstance(students, list):
        return []

    source_student = None
    for student in students:
        if isinstance(student, dict) and isinstance(student.get("result"), list):
            source_student = student
            break
    if not source_student:
        return []

    result: list[dict[str, str]] = []
    for major_index, major in enumerate(source_student.get("result") or [], 1):
        if not isinstance(major, dict):
            continue
        major_text = str(major.get("question") or "").strip()
        sub_questions = major.get("sub_question")
        if isinstance(sub_questions, list) and sub_questions:
            for sub_index, sub in enumerate(sub_questions, 1):
                if not isinstance(sub, dict):
                    continue
                question_no = f"{major_index}.{sub_index}"
                question_text = str(sub.get("question") or "").strip() or major_text
                result.append(
                    {
                        "question_no": question_no,
                        "question_text": question_text[:800],
                    }
                )
        else:
            result.append(
                {
                    "question_no": f"{major_index}.1",
                    "question_text": major_text[:800],
                }
            )
    return result


def _find_supporting_word_document(root: Path, preferred_name: str | None = None) -> Path | None:
    supporting_dir = root / "supporting"
    if not supporting_dir.is_dir():
        return None

    if preferred_name:
        preferred = (supporting_dir / Path(preferred_name).name).resolve()
        try:
            preferred.relative_to(supporting_dir.resolve())
        except ValueError:
            preferred = None
        if preferred and preferred.is_file() and preferred.suffix.lower() in DOCUMENT_WORD_SUFFIXES:
            return preferred

    candidates = sorted(
        (
            path for path in supporting_dir.iterdir()
            if path.is_file() and path.suffix.lower() in DOCUMENT_WORD_SUFFIXES
        ),
        key=lambda item: item.name.lower(),
    )
    return candidates[0] if candidates else None
