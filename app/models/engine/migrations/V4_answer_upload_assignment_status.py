"""Track the separate question assignment extraction state for uploads."""

from sqlalchemy import inspect, text

from app.models.engine import engine


def run(db):
    inspector = inspect(engine)
    if "biz_package_upload" not in inspector.get_table_names():
        return

    columns = {column["name"] for column in inspector.get_columns("biz_package_upload")}
    added_status = "assignment_status" not in columns
    if added_status:
        db.execute(text(
            "ALTER TABLE biz_package_upload "
            "ADD COLUMN assignment_status VARCHAR(20) NOT NULL DEFAULT 'pending'"
        ))
    if "assignment_error" not in columns:
        db.execute(text("ALTER TABLE biz_package_upload ADD COLUMN assignment_error TEXT NULL"))
    if added_status:
        db.execute(text(
            "UPDATE biz_package_upload SET assignment_status = 'extracted' "
            "WHERE local_package_id IS NOT NULL AND assignment_status = 'pending'"
        ))
    db.commit()
