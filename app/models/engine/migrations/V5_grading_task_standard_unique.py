"""Allow one local package to have one task per grading standard."""

from sqlalchemy import Column, MetaData, String, Table, inspect, select, text

from app.models.engine import engine
from app.utils.logging import mcp_logger


_markers = Table(
    "biz_migration_marker", MetaData(),
    Column("name", String(100), primary_key=True),
)
_migration_name = "V5_grading_task_standard_unique"
_old_index = "uq_biz_exam_grading_task_creator_package"
_new_index = "uq_biz_exam_grading_task_creator_package_standard"


def run(db):
    """Replace the old package-only unique index, idempotently."""
    tables = set(inspect(engine).get_table_names())
    if "biz_exam_grading_task" not in tables:
        return

    _markers.create(bind=engine, checkfirst=True)
    if db.execute(select(_markers.c.name).where(_markers.c.name == _migration_name)).first():
        return

    indexes = inspect(engine).get_indexes("biz_exam_grading_task")
    index_names = {str(item.get("name") or "") for item in indexes}
    if _old_index in index_names:
        # MySQL requires the table name while SQLite does not.
        if engine.dialect.name == "mysql":
            db.execute(text(f"DROP INDEX {_old_index} ON biz_exam_grading_task"))
        else:
            db.execute(text(f"DROP INDEX {_old_index}"))
    index_names.discard(_old_index)
    if _new_index not in index_names:
        db.execute(text(
            "CREATE UNIQUE INDEX " + _new_index +
            " ON biz_exam_grading_task (creator_id, local_package_id, standard_id)"
        ))
    db.execute(_markers.insert().values(name=_migration_name))
    db.commit()
    mcp_logger.info("阅卷任务唯一约束已升级为教师、试卷包和阅卷标准组合")
