"""教师评分工作台运行时建表/补列（拆分自 app/api/teacher_scoring.py，纯搬运）。

历史库无 Alembic 迁移，缺列/缺表在启动或首次请求时按需补齐；
进程内幂等标记避免每请求做 information_schema 往返。
"""
from sqlalchemy import inspect as sqlalchemy_inspect, text

from app.models.engine import engine
from app.models.exam.biz_models import (
    BizExamGradingStandardItem,
    BizExamGradingTask,
    BizLocalExamPackage,
    BizLocalGradingRecord,
)
from app.utils.logging import mcp_logger

_grading_standard_item_table_ready = False


def _ensure_grading_standard_item_table():
    """为已有数据库补齐标准题目表（进程内只检查一次，避免每请求元数据往返）。"""
    global _grading_standard_item_table_ready
    if _grading_standard_item_table_ready:
        return
    try:
        BizExamGradingStandardItem.__table__.create(bind=engine, checkfirst=True)
        # 已有表补齐题目级备注列
        from sqlalchemy import inspect, text
        with engine.begin() as conn:
            columns = {column["name"] for column in inspect(conn).get_columns("biz_exam_grading_standard_item")}
            if "remark" not in columns:
                conn.execute(text("ALTER TABLE biz_exam_grading_standard_item ADD COLUMN remark VARCHAR(255) NULL"))
        _grading_standard_item_table_ready = True
    except Exception as exc:
        mcp_logger.error(f"ensure grading standard item table failed: {str(exc)}")
        raise


_local_package_schema_ready = False


def _ensure_local_package_schema():
    """为已有数据库补齐本地试卷包持久化字段。

    加进程内幂等标记（同 _ensure_grading_record_schema 的做法）：稳态下
    每个进程只做一次 information_schema 检查，避免每个请求都为结构检查
    付出额外的元数据往返。
    """
    global _local_package_schema_ready
    if _local_package_schema_ready:
        return
    required_columns = {
        "word_document_count": "INTEGER NOT NULL DEFAULT 0",
        "total_word_size": "INTEGER NULL",
        "parsed_students": "JSON NULL",
        "parsed_image_manifest": "JSON NULL",
        "reference_answers": "JSON NULL",
        "blank_paper_json": "JSON NULL",
        "answer_key_json": "JSON NULL",
        "parsed_storage_path": "VARCHAR(500) NULL",
        "file_fingerprint": "VARCHAR(128) NULL",
    }
    try:
        inspector = sqlalchemy_inspect(engine)
        if not inspector.has_table("biz_local_exam_package"):
            BizLocalExamPackage.__table__.create(bind=engine, checkfirst=True)
            _local_package_schema_ready = True
            return
        existing = {item["name"] for item in inspector.get_columns("biz_local_exam_package")}
        missing = [(name, definition) for name, definition in required_columns.items() if name not in existing]
        if not missing:
            _local_package_schema_ready = True
            return
        with engine.begin() as connection:
            for name, definition in missing:
                connection.execute(text(
                    f"ALTER TABLE biz_local_exam_package ADD COLUMN {name} {definition}"
                ))
        _local_package_schema_ready = True
    except Exception as exc:
        mcp_logger.error(f"补齐本地试卷包字段失败: {exc}")
        raise


_grading_task_schema_ready = False


def _ensure_grading_task_schema():
    """为已有数据库按需创建阅卷任务关联表（进程内只检查一次）。"""
    global _grading_task_schema_ready
    if _grading_task_schema_ready:
        return
    try:
        BizExamGradingTask.__table__.create(bind=engine, checkfirst=True)
        _grading_task_schema_ready = True
    except Exception as exc:
        mcp_logger.error(f"创建阅卷任务表失败: {exc}")
        raise


_grading_record_schema_ready = False


def _ensure_grading_record_schema():
    """为已有评分记录表补齐复核字段（needs_manual/needs_review/review_summary），进程内只执行一次。"""
    global _grading_record_schema_ready
    if _grading_record_schema_ready:
        return
    try:
        inspector = sqlalchemy_inspect(engine)
        if not inspector.has_table("biz_local_grading_record"):
            BizLocalGradingRecord.__table__.create(bind=engine, checkfirst=True)
            _grading_record_schema_ready = True
            return
        existing = {item["name"] for item in inspector.get_columns("biz_local_grading_record")}
        migrations = []
        if "needs_manual" not in existing:
            migrations.append(
                "ALTER TABLE biz_local_grading_record ADD COLUMN needs_manual TINYINT NOT NULL DEFAULT 0"
            )
        # v1.0.8 服务约定：needs_review=int 0/1 复核信号，review_summary=复核内容汇总
        if "needs_review" not in existing:
            migrations.append(
                "ALTER TABLE biz_local_grading_record ADD COLUMN needs_review TINYINT NOT NULL DEFAULT 0"
            )
        if "review_summary" not in existing:
            migrations.append(
                "ALTER TABLE biz_local_grading_record ADD COLUMN review_summary TEXT"
            )
        if migrations:
            with engine.begin() as connection:
                for statement in migrations:
                    connection.execute(text(statement))
                    mcp_logger.info("评分记录表已补齐复核字段")
        _grading_record_schema_ready = True
    except Exception as exc:
        mcp_logger.error(f"补齐评分记录表复核字段失败: {exc}")
        raise


_grading_task_list_indexes_ready = False

# 阅卷任务列表批量聚合查询依赖的覆盖索引：(表, 索引名, 列)
_GRADING_TASK_LIST_INDEXES = (
    (
        "biz_local_grading_record",
        "idx_biz_local_record_package_trial_question",
        ("local_package_id", "is_trial", "student_no", "question_no"),
    ),
    (
        "biz_candidate_assignment",
        "idx_biz_candidate_assignment_package_status",
        ("local_package_id", "status"),
    ),
)


def _ensure_grading_task_list_indexes():
    """为阅卷任务列表的批量聚合查询补齐覆盖索引，进程内只检查一次。

    任务列表按包聚合时：评分记录的 DISTINCT(学号, 题号) 需要
    (local_package_id, is_trial, student_no, question_no) 才能不回表；
    考生归属计数需要 (local_package_id, status) 避免回读含大 JSON 的
    assignment_json 行。均为新增索引（不动既有索引），失败仅记日志不阻断。
    """
    global _grading_task_list_indexes_ready
    if _grading_task_list_indexes_ready:
        return
    try:
        inspector = sqlalchemy_inspect(engine)
        for table_name, index_name, index_columns in _GRADING_TASK_LIST_INDEXES:
            if not inspector.has_table(table_name):
                continue
            existing_columns = {
                tuple(column for column in index.get("column_names") or [])
                for index in inspector.get_indexes(table_name)
            }
            if index_columns in existing_columns:
                continue
            with engine.begin() as connection:
                connection.execute(text(
                    f"CREATE INDEX {index_name} ON {table_name} "
                    f"({', '.join(index_columns)})"
                ))
            mcp_logger.info("已补齐覆盖索引 " + index_name)
        _grading_task_list_indexes_ready = True
    except Exception as exc:
        # 索引缺失只影响查询速度，不影响正确性：记日志后放行，不阻断请求
        mcp_logger.error(f"补齐阅卷任务列表覆盖索引失败: {exc}")
        _grading_task_list_indexes_ready = True


_exam_blank_paper_column_ready = False


def _ensure_exam_blank_paper_column():
    """为已有考试表补齐空白卷结构缓存列（biz_exam.blank_paper_json），进程内只执行一次。"""
    global _exam_blank_paper_column_ready
    if _exam_blank_paper_column_ready:
        return
    try:
        inspector = sqlalchemy_inspect(engine)
        existing = (
            {item["name"] for item in inspector.get_columns("biz_exam")}
            if inspector.has_table("biz_exam")
            else set()
        )
        if "blank_paper_json" not in existing:
            with engine.begin() as connection:
                connection.execute(text("ALTER TABLE biz_exam ADD COLUMN blank_paper_json JSON NULL"))
                mcp_logger.info("考试表已补齐 blank_paper_json 字段")
        _exam_blank_paper_column_ready = True
    except Exception as exc:
        mcp_logger.error(f"补齐考试表 blank_paper_json 字段失败: {exc}")


_exam_material_column_ready = False


def _ensure_exam_material_column():
    """为已有考试表补齐素材文件夹列（biz_exam.material_path），进程内只执行一次。"""
    global _exam_material_column_ready
    if _exam_material_column_ready:
        return
    try:
        inspector = sqlalchemy_inspect(engine)
        existing = (
            {item["name"] for item in inspector.get_columns("biz_exam")}
            if inspector.has_table("biz_exam")
            else set()
        )
        if "material_path" not in existing:
            with engine.begin() as connection:
                connection.execute(text("ALTER TABLE biz_exam ADD COLUMN material_path VARCHAR(255) NULL"))
                mcp_logger.info("考试表已补齐 material_path 字段")
        _exam_material_column_ready = True
    except Exception as exc:
        mcp_logger.error(f"补齐考试表 material_path 字段失败: {exc}")


_standard_structure_column_ready = False


def _ensure_grading_standard_structure_column():
    """为阅卷标准表补齐结构快照列（biz_exam_grading_standard.paper_structure_json），进程内只执行一次。"""
    global _standard_structure_column_ready
    if _standard_structure_column_ready:
        return
    try:
        inspector = sqlalchemy_inspect(engine)
        existing = (
            {item["name"] for item in inspector.get_columns("biz_exam_grading_standard")}
            if inspector.has_table("biz_exam_grading_standard")
            else set()
        )
        if "paper_structure_json" not in existing:
            with engine.begin() as connection:
                connection.execute(text("ALTER TABLE biz_exam_grading_standard ADD COLUMN paper_structure_json JSON NULL"))
                mcp_logger.info("阅卷标准表已补齐 paper_structure_json 字段")
        _standard_structure_column_ready = True
    except Exception as exc:
        mcp_logger.error(f"补齐阅卷标准表 paper_structure_json 字段失败: {exc}")
