# -*- coding: utf-8 -*-
"""试卷包考生作答中间表的读写与自动同步。

职责：
- ``write_package_students``：整包覆写考生行（先删后插，调用方事务内提交）；
- ``list_student_nos`` / ``get_student_answer_json`` / ``count_students``：
  名册与单考生按需读取；
- flush 事件监听：任何会话提交 ``BizLocalExamPackage.parsed_students``
  变更（注册登记、评分写回总分等）时，自动把考生行同步到中间表，
  与原列变更处于同一事务，保证两份数据不漂移。

学号提取口径与既有读取路径保持一致：
``id -> studentId -> student_no -> studentNo``，空值跳过。
"""
from sqlalchemy import event, func, inspect as sqlalchemy_inspect, select
from sqlalchemy.orm import Session

from app.models.engine import engine
from app.models.exam.biz_models import BizLocalExamPackage
from app.models.exam.biz_package_student import BizPackageStudent
from app.utils.logging import mcp_logger

_table_ready = False


def ensure_package_student_table():
    """建表（幂等）。进程内只做一次检查，避免每次请求的元数据往返。"""
    global _table_ready
    if _table_ready:
        return
    try:
        BizPackageStudent.__table__.create(bind=engine, checkfirst=True)
        _table_ready = True
    except Exception as exc:
        mcp_logger.error(f"创建试卷包考生表失败: {exc}")
        raise


def extract_student_no(item, index=0):
    """从 parsed_students 的考生条目提取学号，口径与既有读取路径一致。"""
    if not isinstance(item, dict):
        return ""
    return str(
        item.get("id")
        or item.get("studentId")
        or item.get("student_no")
        or item.get("studentNo")
        or ""
    ).strip()


def write_package_students(db, local_package_id, parsed_students):
    """整包覆写考生行（先删后插）。调用方负责在同一事务内提交。"""
    ensure_package_student_table()
    package_id = int(local_package_id)
    rows = []
    seen = set()
    duplicates = 0
    for index, item in enumerate(parsed_students if isinstance(parsed_students, list) else []):
        student_no = extract_student_no(item, index)
        if not student_no:
            continue
        if student_no in seen:
            duplicates += 1
            continue
        seen.add(student_no)
        result = item.get("result") if isinstance(item, dict) else None
        rows.append({
            "local_package_id": package_id,
            "student_no": student_no[:50],
            "answer_json": item,
            "question_count": len(result) if isinstance(result, list) else None,
        })
    db.execute(
        BizPackageStudent.__table__.delete().where(
            BizPackageStudent.local_package_id == package_id
        )
    )
    if rows:
        db.execute(BizPackageStudent.__table__.insert(), rows)
    if duplicates:
        mcp_logger.warning(
            f"试卷包 {package_id} 的 parsed_students 存在 {duplicates} 个重复学号，中间表按首次出现保留"
        )
    return len(rows)


def list_student_nos(db, local_package_id):
    """考生学号名册（按解析顺序）。"""
    return [
        row[0]
        for row in db.execute(
            select(BizPackageStudent.student_no)
            .where(BizPackageStudent.local_package_id == int(local_package_id))
            .order_by(BizPackageStudent.record_id)
        ).all()
    ]


def count_students(db, local_package_id):
    return int(
        db.scalar(
            select(func.count(BizPackageStudent.record_id)).where(
                BizPackageStudent.local_package_id == int(local_package_id)
            )
        ) or 0
    )


def get_student_answer_json(db, local_package_id, student_no):
    """单个考生的完整作答树；不存在返回 None。"""
    row = db.execute(
        select(BizPackageStudent.answer_json).where(
            BizPackageStudent.local_package_id == int(local_package_id),
            BizPackageStudent.student_no == str(student_no).strip()[:50],
        )
    ).first()
    return row[0] if row else None


def _collect_dirty_packages(session, flush_context):
    """收集本次 flush 中 parsed_students 发生变化的试卷包。"""
    targets = []
    for instance in list(session.new) + list(session.dirty):
        if isinstance(instance, BizLocalExamPackage):
            history = sqlalchemy_inspect(instance).attrs.parsed_students.history
            if history.has_changes():
                targets.append(instance)
    return targets


@event.listens_for(Session, "before_flush")
def _collect_package_student_targets(session, flush_context, instances):
    flush_context.package_student_targets = _collect_dirty_packages(session, flush_context)


@event.listens_for(Session, "after_flush_postexec")
def _sync_package_students(session, flush_context):
    """flush 完成后同步考生行：主键已生成、仍处于同一事务内。

    覆盖注册登记（新建/更新）与评分写回总分等所有 parsed_students 变更
    路径；包删除为硬删除时由外键 CASCADE 清理考生行。
    """
    targets = getattr(flush_context, "package_student_targets", None)
    if not targets:
        return
    for instance in targets:
        try:
            if instance.local_package_id is None:
                continue
            written = write_package_students(session, instance.local_package_id, instance.parsed_students)
            mcp_logger.info(
                f"试卷包 {instance.local_package_id} 考生中间表已同步：{written} 行"
            )
        except Exception as exc:
            # 同步失败不能吞掉原业务事务：抛出让调用方感知（原列与中间表
            # 原子性由同一事务保证，回滚时两者一起回滚）。
            mcp_logger.error(f"试卷包 {instance.local_package_id} 考生中间表同步失败: {exc}")
            raise


def register_package_student_listener():
    """显式注册监听（幂等；import 本模块即已注册，供需要明确触发的场景调用）。"""
    return True


# 进程启动（模块导入）时即建表，避免首个请求在事务内触发 DDL
ensure_package_student_table()
