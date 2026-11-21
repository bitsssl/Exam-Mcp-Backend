"""为已有科目建立教师分配关系，并确保新业务表可用。

本迁移是幂等的：重复启动服务不会重复插入分配记录。
"""

from sqlalchemy import Column, MetaData, String, Table, inspect, select

from app.models.engine import engine
from app.models.exam.biz_models import BizPackageUpload, BizSubject, BizSubjectTeacher
from app.utils.logging import mcp_logger

_markers = Table(
    "biz_migration_marker", MetaData(),
    Column("name", String(100), primary_key=True),
)
_migration_name = "V3_subject_teacher_assignments"


def run(db):
    """创建授权/待解析表，并把历史科目的创建者初始化为授权教师。"""
    try:
        # init_db 在迁移前已导入业务模型。基础业务表不存在时让后续
        # sync_db_model 负责建表，避免首次启动时外键依赖导致迁移失败。
        tables = set(inspect(engine).get_table_names())
        if "biz_subject" not in tables or "biz_exam" not in tables:
            mcp_logger.info("基础阅卷表尚未创建，跳过历史科目授权回填")
            return
        BizSubjectTeacher.__table__.create(bind=engine, checkfirst=True)
        BizPackageUpload.__table__.create(bind=engine, checkfirst=True)
        _markers.create(bind=engine, checkfirst=True)
        if db.execute(select(_markers.c.name).where(_markers.c.name == _migration_name)).first():
            return

        subjects = db.execute(select(BizSubject.subject_id, BizSubject.creator_id)).all()
        for subject_id, teacher_id in subjects:
            exists = db.execute(
                select(BizSubjectTeacher.assignment_id).where(
                    BizSubjectTeacher.subject_id == subject_id,
                    BizSubjectTeacher.teacher_id == teacher_id,
                )
            ).scalar_one_or_none()
            if exists is None:
                db.add(BizSubjectTeacher(subject_id=subject_id, teacher_id=teacher_id))
        db.execute(_markers.insert().values(name=_migration_name))
        db.commit()
        mcp_logger.info("科目教师分配迁移完成：已补齐历史科目创建者授权")
    except Exception as exc:
        db.rollback()
        mcp_logger.error(f"科目教师分配迁移失败：{exc}")
        raise
