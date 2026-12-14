"""教师评分工作台常量与数据目录（拆分自 app/api/teacher_scoring.py）。"""
from pathlib import Path

from app.core.config import settings

IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".bmp", ".gif", ".webp", ".svg"}
STUDENT_ID_KEYS = ("id", "studentId", "student_id", "student_no", "studentNo", "studentIdNo")
UPLOAD_FILE_CHUNK_SIZE = 1024 * 1024
ZIP_MEMBER_BATCH_SIZE = 100
DB_INSERT_BATCH_SIZE = 100
LOCAL_PACKAGE_STAGE_DIR = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "local-package-staging"
LOCAL_PACKAGE_DATA_DIR = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "local-packages"
