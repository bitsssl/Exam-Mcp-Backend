"""Add subject binding to marketplace modules: mcp_modules.subject_id."""

from sqlalchemy import inspect, text

from app.models.engine import engine


def run(db):
    inspector = inspect(engine)
    if "mcp_modules" not in inspector.get_table_names():
        return

    columns = {column["name"] for column in inspector.get_columns("mcp_modules")}
    if "subject_id" not in columns:
        db.execute(text("ALTER TABLE mcp_modules ADD COLUMN subject_id INT NULL"))

    index_names = {
        index["name"] for index in inspector.get_indexes("mcp_modules")
    }
    if "ix_mcp_modules_subject_id" not in index_names:
        db.execute(text(
            "CREATE INDEX ix_mcp_modules_subject_id ON mcp_modules (subject_id)"
        ))
    db.commit()
