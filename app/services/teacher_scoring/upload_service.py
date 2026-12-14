"""教师评分工作台答卷上传服务（Phase C 自 answer_uploads 端点下沉）。

包含：上传记录列表查询、上传记录级联删除（本地包 + 归属 + 评分记录 + 落盘文件）。
逻辑与拆分前的端点内联实现逐字一致（仅 user_id 参量化、错误出口改抛 ScoringActionError）。
"""
import shutil
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizExam,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizPackageUpload,
    BizSubject,
)
from app.services.candidate_assignment_store import delete_candidate_assignments
from app.services.teacher_scoring.access import (
    _record_access_condition,
    _subject_access_condition,
)
from app.services.teacher_scoring.common import _to_int_or_none
from app.services.teacher_scoring.errors import ScoringActionError
from app.utils.logging import mcp_logger


def list_answer_uploads(user_id):
    """列出当前教师可见的答卷上传记录。"""
    with get_db() as db:
        rows = db.execute(
            select(BizPackageUpload, BizSubject, BizExam)
            .join(BizSubject, BizSubject.subject_id == BizPackageUpload.subject_id)
            .join(BizExam, BizExam.id == BizPackageUpload.exam_id)
            .where(
                _subject_access_condition(user_id),
                _record_access_condition(BizPackageUpload, user_id),
            )
            .order_by(BizPackageUpload.upload_id.desc())
        ).all()
        return [{
            "upload_id": row.upload_id, "package_name": row.package_name,
            "subject_id": row.subject_id, "subject_name": subject.subject_name,
            "exam_id": row.exam_id, "exam_name": exam.exam_name,
            "status": row.status, "parse_error": row.parse_error,
            "assignment_status": row.assignment_status,
            "assignment_error": row.assignment_error,
            "local_package_id": row.local_package_id,
            "storage_path": row.storage_path,
            "uploaded_at": row.created_at.strftime("%Y-%m-%d %H:%M:%S"),
        } for row, subject, exam in rows]

def delete_answer_upload_record(user_id, upload_id):
    """级联删除答卷上传记录及其本地包、归属、评分记录与落盘文件。"""
    try:
        with get_db() as db:
            item = db.execute(select(BizPackageUpload).where(
                BizPackageUpload.upload_id == upload_id,
                _record_access_condition(BizPackageUpload, user_id),
            )).scalar_one_or_none()
            if not item:
                raise ScoringActionError("上传记录不存在或无权删除", code=404, http_status_code=404)
            storage_path = str(item.storage_path or "")
            local_package_id = _to_int_or_none(item.local_package_id)
            local_storage_path = None
            if local_package_id:
                local_package = db.execute(select(BizLocalExamPackage).where(
                    BizLocalExamPackage.local_package_id == local_package_id,
                    BizLocalExamPackage.subject_id == item.subject_id,
                    BizLocalExamPackage.exam_id == item.exam_id,
                )).scalar_one_or_none()
                if local_package:
                    local_storage_path = str(local_package.parsed_storage_path or "")
                    delete_candidate_assignments(
                        db,
                        local_package_id=local_package_id,
                    )
                    db.execute(BizLocalGradingRecord.__table__.delete().where(
                        BizLocalGradingRecord.local_package_id == local_package_id,
                    ))
                    db.delete(local_package)
            db.delete(item)
            db.commit()
        if storage_path:
            stored_root = (Path(settings.MCP_BASE_DIR) / storage_path).resolve()
            base_root = Path(settings.MCP_BASE_DIR).resolve()
            try:
                stored_root.relative_to(base_root)
            except ValueError:
                stored_root = None
            if stored_root and stored_root.exists():
                shutil.rmtree(stored_root, ignore_errors=True)
            if local_storage_path:
                local_root = (Path(settings.MCP_BASE_DIR) / local_storage_path).resolve()
                try:
                    local_root.relative_to(base_root)
                except ValueError:
                    local_root = None
                if local_root and local_root.exists():
                    shutil.rmtree(local_root, ignore_errors=True)
    except SQLAlchemyError as exc:
        mcp_logger.error(f"删除答卷上传记录失败: {str(exc)}")
        raise ScoringActionError(f"删除答卷上传记录失败: {str(exc)}", code=500, http_status_code=500)
