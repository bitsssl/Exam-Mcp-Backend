"""教师评分工作台文件存储（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：考试/试卷包上传文件保存与删除、Windows 长路径前缀、
zip 安全解压（跳过 IDE/构建产物与越界路径）、本地包最终目录定位。
"""
import os
import zipfile
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select

from app.core.config import settings
from app.models.exam.biz_models import BizExam, BizLocalExamPackage
from app.services.teacher_scoring.common import (
    _copy_stream_in_chunks,
    _iter_batches,
    _safe_upload_name,
    _sanitize_storage_segment,
    _save_upload_file_stream,
)
from app.services.teacher_scoring.constants import LOCAL_PACKAGE_DATA_DIR


def _build_local_package_final_dir(db, local_package_id: int) -> Path:
    """本地试卷包最终存储目录：local-packages/<考试名>/<试卷包名>_<包ID>。

    目录名只用于人工辨识（一眼看出是哪场考试的哪个包）；所有路径解析
    都读 parsed_storage_path 字段，因此改名/迁移不影响评分。包 ID 作
    后缀保证同名考试、同名包（重新上传）不冲突。
    """
    package = db.execute(
        select(BizLocalExamPackage).where(BizLocalExamPackage.local_package_id == local_package_id)
    ).scalar_one_or_none()
    if package is None:
        return LOCAL_PACKAGE_DATA_DIR / f"unknown-{local_package_id}"
    exam_name = db.execute(
        select(BizExam.exam_name).where(
            BizExam.subject_id == package.subject_id,
            BizExam.id == package.exam_id,
        )
    ).scalar_one_or_none()
    exam_segment = _sanitize_storage_segment(exam_name, f"exam-{local_package_id}")
    package_segment = _sanitize_storage_segment(
        getattr(package, "package_name", None), f"package-{local_package_id}"
    )
    return LOCAL_PACKAGE_DATA_DIR / exam_segment / f"{package_segment}_{local_package_id}"


async def _save_exam_file(upload_file, user_id, subject_id, file_type):
    if not upload_file or not getattr(upload_file, "filename", None):
        return None

    safe_name = _safe_upload_name(upload_file.filename)
    save_dir = (
        Path(settings.MCP_BASE_DIR)
        / "media"
        / "teacher_scoring"
        / "exams"
        / str(user_id)
        / str(subject_id)
    )
    save_dir.mkdir(parents=True, exist_ok=True)

    saved_name = f"{file_type}_{uuid4().hex}_{safe_name}"
    save_path = save_dir / saved_name
    await _save_upload_file_stream(upload_file, save_path)

    return save_path.relative_to(settings.MCP_BASE_DIR).as_posix()


def _remove_exam_file(relative_path: str | None) -> None:
    """删除考试附件，仅允许删除 MCP 数据目录内的文件。"""
    value = str(relative_path or "").strip()
    if not value:
        return
    base_root = Path(settings.MCP_BASE_DIR).resolve()
    candidate = (base_root / value).resolve()
    try:
        candidate.relative_to(base_root)
    except ValueError:
        return
    if candidate.is_file():
        candidate.unlink()


async def _save_package_file(upload_file, user_id, subject_id, exam_id):
    if not upload_file or not getattr(upload_file, "filename", None):
        return None, None

    safe_name = _safe_upload_name(upload_file.filename)
    save_dir = (
        Path(settings.MCP_BASE_DIR)
        / "media"
        / "teacher_scoring"
        / "packages"
        / str(user_id)
        / str(subject_id)
        / str(exam_id)
    )
    save_dir.mkdir(parents=True, exist_ok=True)

    saved_name = f"package_{uuid4().hex}_{safe_name}"
    save_path = save_dir / saved_name
    await _save_upload_file_stream(upload_file, save_path)

    return save_path, save_path.relative_to(settings.MCP_BASE_DIR).as_posix()


def _student_no_from_file(path: Path):
    return path.stem[:50] or "unknown"


# _detect_upload_type / _is_student_answer_document / _is_answer_supporting_document /
# _is_blank_supporting_document 及其辅助函数已收敛至 file_role_recognition
# （第二步改造），经顶部 import 以原名称继续暴露，调用点无需改动。


def _zip_member_parts(member_name):
    normalized = member_name.replace("\\", "/")
    parts = [part for part in normalized.split("/") if part]
    if any(part == ".." for part in parts):
        return []
    return parts


# IDE/构建工具的产物目录：全是编译临时文件（如 VS 的 obj\Debug\Temporary
# GeneratedFile_*.cs），既不是考生作答，层级又深——解压它们会触发 Windows
# 260 字符路径限制导致整包解析失败，解压时直接跳过。
# .venv/site-packages/__pycache__/.gradle 等运行时依赖目录同样跳过：低代码
# 工程里的虚拟环境有数千个深层文件（超 260 字符路径），评分模块扫描全班
# 目录时会碰到它们导致整卷评分失败。
_ZIP_SKIP_DIR_SEGMENTS = {"obj", "bin", ".vs", "packages", "node_modules",
                          "__macosx", ".git", ".idea", ".venv", "venv",
                          "site-packages", "__pycache__", ".gradle",
                          ".metadata", ".settings"}


def _windows_long_path(path: Path) -> str:
    """给超长绝对路径加 \\\\?\\ 前缀（Windows 260 字符限制的官方解法）。"""
    text = str(path)
    if os.name != "nt":
        return text
    text = text.rstrip()
    if text.startswith("\\\\?\\"):
        return text
    if text.startswith("\\\\"):  # UNC 路径
        return "\\\\?\\UNC\\" + text[2:]
    return "\\\\?\\" + text


def _safe_extract_zip(zip_path: Path, extract_dir: Path):
    extract_dir.mkdir(parents=True, exist_ok=True)
    extract_root = extract_dir.resolve()
    with zipfile.ZipFile(zip_path, "r") as zip_file:
        for member_batch in _iter_batches(zip_file.infolist()):
            for member in member_batch:
                parts = _zip_member_parts(member.filename)
                if not parts:
                    continue
                lowered = {part.lower() for part in parts}
                if lowered & _ZIP_SKIP_DIR_SEGMENTS:
                    continue  # IDE/构建产物：跳过（详见 _ZIP_SKIP_DIR_SEGMENTS）
                target_path = extract_dir.joinpath(*parts).resolve()
                try:
                    target_path.relative_to(extract_root)
                except ValueError:
                    continue
                try:
                    if member.is_dir():
                        target_path.mkdir(parents=True, exist_ok=True)
                        continue
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    # Windows 260 字符路径限制：长路径加 \\?\ 前缀后可正常写入
                    with zip_file.open(member) as source, open(_windows_long_path(target_path), "wb") as target:
                        _copy_stream_in_chunks(source, target)
                except OSError:
                    # 单个文件解压失败（超长路径/被占用等）不再打崩整包解析：
                    # 跳过该文件，后续解析按"文件缺失"口径处理
                    continue
