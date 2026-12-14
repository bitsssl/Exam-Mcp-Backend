# -*- coding: utf-8 -*-
"""
第 3 步验证脚本（只读）：grading_tasks GET 批量聚合改造的等价性验证。

改造把每个任务循环内的 3 条查询合并为 3 条按包聚合查询。本脚本在真实
数据上分别按「旧逐任务口径」与「新批量口径」计算，逐包比对：
  1. result_counts：is_trial 评分记录计数（口径同原查询：包+科目+考试，
     不带权限过滤）
  2. formal_record_rows：正式评分记录 (学号, 题号) 集合（带权限过滤）
  3. effective_student_count：考生归属计数回退存储值

同时对比两种方案的总耗时。等价则输出 PASS。
"""
import sys
import time
import types
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE.parent))

# loguru 桩（仅导入链需要）
_loguru = types.ModuleType("loguru")


class _StubLogger:
    def _emit(self, *args, **kwargs):
        pass

    error = warning = info = debug = success = trace = critical = _emit

    def bind(self, *args, **kwargs):
        return self

    def add(self, *args, **kwargs):
        return 0

    def remove(self, *args, **kwargs):
        pass

    def __getattr__(self, name):
        return self._emit


_loguru.logger = _StubLogger()
sys.modules.setdefault("loguru", _loguru)

from sqlalchemy import func, or_, select, text  # noqa: E402

from app.utils.sql_functions import mysql_group_concat  # noqa: E402
from app.models.engine import get_db  # noqa: E402
from app.models.exam.biz_models import (  # noqa: E402
    BizCandidateAssignment,
    BizExamGradingTask,
    BizLocalExamPackage,
    BizLocalGradingRecord,
    BizSubjectTeacher,
)
from app.models.modules.users import User  # noqa: E402


def record_access_condition(model, user_id):
    """与 teacher_scoring._record_access_condition 相同的条件构造。"""
    return or_(
        select(User.id).where(User.id == int(user_id), User.is_admin.is_(True)).exists(),
        model.subject_id.in_(
            select(BizSubjectTeacher.subject_id).where(BizSubjectTeacher.teacher_id == int(user_id))
        ),
    )


# ---------- 先按真实文件补齐覆盖索引（独立连接，避免污染后续事务快照） ----------
import ast as ast_module

source_text = (BASE.parent / "app" / "api" / "teacher_scoring.py").read_text(encoding="utf-8")
source_tree = ast_module.parse(source_text)
ensure_nodes = [
    node for node in source_tree.body
    if (isinstance(node, ast_module.FunctionDef) and node.name == "_ensure_grading_task_list_indexes")
    or (
        isinstance(node, ast_module.Assign)
        and any(
            isinstance(target, ast_module.Name)
            and target.id in {"_grading_task_list_indexes_ready", "_GRADING_TASK_LIST_INDEXES"}
            for target in node.targets
        )
    )
]
assert len(ensure_nodes) == 3, "teacher_scoring.py 中未找到索引 ensure 函数及其标记/清单变量"
ensure_ns = {
    "engine": __import__("app.models.engine", fromlist=["engine"]).engine,
    "sqlalchemy_inspect": __import__("sqlalchemy", fromlist=["inspect"]).inspect,
    "text": __import__("sqlalchemy", fromlist=["text"]).text,
    "mcp_logger": _StubLogger(),
}
exec(
    compile(
        ast_module.Module(body=ensure_nodes, type_ignores=[]),
        "teacher_scoring_extract",
        "exec",
    ),
    ensure_ns,
)
_t0 = time.perf_counter()
ensure_ns["_ensure_grading_task_list_indexes"]()
print(f"覆盖索引 ensure（首次含建索引）: {(time.perf_counter() - _t0) * 1000:.1f} ms\n")

with get_db() as db:
    user_id = db.scalar(select(User.id).order_by(User.id).limit(1))
    task_rows = db.execute(
        select(
            BizExamGradingTask.local_package_id,
            BizExamGradingTask.subject_id,
            BizExamGradingTask.exam_id,
        )
    ).all()
    package_ids = sorted({row[0] for row in task_rows if row[0] is not None})
    stored_counts = dict(
        db.execute(
            select(BizLocalExamPackage.local_package_id, BizLocalExamPackage.student_count).where(
                BizLocalExamPackage.local_package_id.in_(package_ids)
            )
        ).all()
    ) if package_ids else {}
    print(f"任务涉及试卷包: {len(package_ids)} 个；验证用户 id={user_id}\n")

    # ---------- 旧口径：每包 3 条查询 ----------
    old_result_counts, old_formal, old_effective = {}, {}, {}
    old_seconds = 0.0
    for pid in package_ids:
        sid, eid = next(
            (row[1], row[2]) for row in task_rows if row[0] == pid
        )
        t0 = time.perf_counter()
        rc = dict(
            db.execute(
                select(
                    BizLocalGradingRecord.is_trial,
                    func.count(BizLocalGradingRecord.record_id),
                ).where(
                    BizLocalGradingRecord.local_package_id == pid,
                    BizLocalGradingRecord.subject_id == sid,
                    BizLocalGradingRecord.exam_id == eid,
                ).group_by(BizLocalGradingRecord.is_trial)
            ).all()
        )
        formal = set(
            db.execute(
                select(
                    BizLocalGradingRecord.student_no,
                    BizLocalGradingRecord.question_no,
                ).where(
                    BizLocalGradingRecord.local_package_id == pid,
                    record_access_condition(BizLocalGradingRecord, user_id),
                    BizLocalGradingRecord.is_trial.is_(False),
                ).distinct()
            ).all()
        )
        assignment_count = db.scalar(
            select(func.count(BizCandidateAssignment.assignment_id)).where(
                BizCandidateAssignment.local_package_id == pid,
                BizCandidateAssignment.status.in_(("success", "partial")),
            )
        )
        old_seconds += time.perf_counter() - t0
        old_result_counts[pid] = rc
        old_formal[pid] = formal
        assignment_value = int(assignment_count) if assignment_count is not None else 0
        try:
            stored_value = max(0, int(stored_counts.get(pid) or 0))
        except (TypeError, ValueError):
            stored_value = 0
        old_effective[pid] = assignment_value if assignment_value > 0 else stored_value

    # ---------- 新口径：3 条按包聚合 ----------
    t0 = time.perf_counter()
    counts_rows = db.execute(
        select(
            BizLocalGradingRecord.local_package_id,
            BizLocalGradingRecord.is_trial,
            func.count(BizLocalGradingRecord.record_id),
        ).where(
            BizLocalGradingRecord.local_package_id.in_(package_ids),
        ).group_by(
            BizLocalGradingRecord.local_package_id,
            BizLocalGradingRecord.is_trial,
        )
    ).all()
    t_counts = time.perf_counter() - t0
    new_result_counts = {}
    for pid, is_trial, count_value in counts_rows:
        new_result_counts.setdefault(pid, {})[is_trial] = int(count_value)

    db.execute(text("SET SESSION group_concat_max_len = 33554432"))
    t_gc0 = time.perf_counter()
    pair_rows = db.execute(
        select(
            BizLocalGradingRecord.local_package_id,
            mysql_group_concat(
                func.concat_ws("\x1f", BizLocalGradingRecord.student_no, BizLocalGradingRecord.question_no),
                separator="\x1e",
            ),
        ).where(
            BizLocalGradingRecord.local_package_id.in_(package_ids),
            record_access_condition(BizLocalGradingRecord, user_id),
            BizLocalGradingRecord.is_trial.is_(False),
        ).group_by(BizLocalGradingRecord.local_package_id)
    ).all()
    new_formal = {}
    for pid, pairs_blob in pair_rows:
        pairs = set()
        if pairs_blob:
            for chunk in str(pairs_blob).split("\x1e"):
                if chunk:
                    pairs.add(tuple(chunk.split("\x1f", 1)))
        new_formal[pid] = pairs
    t_gc = time.perf_counter() - t_gc0

    assignment_rows = db.execute(
        select(
            BizCandidateAssignment.local_package_id,
            func.count(BizCandidateAssignment.assignment_id),
        ).where(
            BizCandidateAssignment.local_package_id.in_(package_ids),
            BizCandidateAssignment.status.in_(("success", "partial")),
        ).group_by(BizCandidateAssignment.local_package_id)
    ).all()
    assignment_counts = {pid: int(count_value) for pid, count_value in assignment_rows}
    new_seconds = time.perf_counter() - t0
    t_assignment = new_seconds - t_counts - t_gc

    new_effective = {}
    for pid in package_ids:
        assignment_value = assignment_counts.get(pid, 0)
        try:
            stored_value = max(0, int(stored_counts.get(pid) or 0))
        except (TypeError, ValueError):
            stored_value = 0
        new_effective[pid] = assignment_value if assignment_value > 0 else stored_value

    # ---------- 比对 ----------
    mismatches = []
    for pid in package_ids:
        old_rc = {bool(k): int(v) for k, v in old_result_counts[pid].items()}
        new_rc = {bool(k): int(v) for k, v in new_result_counts.get(pid, {}).items()}
        if old_rc != new_rc:
            mismatches.append(f"包 {pid} result_counts: 旧={old_rc} 新={new_rc}")
        if old_formal[pid] != new_formal.get(pid, set()):
            mismatches.append(
                f"包 {pid} formal 差异: 旧 {len(old_formal[pid])} 行 / 新 {len(new_formal.get(pid, set()))} 行"
            )
        if old_effective[pid] != new_effective[pid]:
            mismatches.append(f"包 {pid} 有效考生数: 旧={old_effective[pid]} 新={new_effective[pid]}")

    print(f"逐包等价比对: {'PASS——全部一致' if not mismatches else 'FAIL'}")
    for line in mismatches[:10]:
        print("  " + line)
    print()
    print(f"旧口径（{len(package_ids)} 包 × 3 查询）总耗时: {old_seconds * 1000:.1f} ms")
    print(f"新口径（3 条聚合查询）总耗时:      {new_seconds * 1000:.1f} ms")
    print(f"  其中 计数 {t_counts * 1000:.1f} / GC聚合+解析 {t_gc * 1000:.1f} / 归属计数 {t_assignment * 1000:.1f}")
    formal_total = sum(len(old_formal[pid]) for pid in package_ids)
    print(f"正式评分记录 (学号,题号) 总行数:    {formal_total}")
    sys.exit(0 if not mismatches else 1)
