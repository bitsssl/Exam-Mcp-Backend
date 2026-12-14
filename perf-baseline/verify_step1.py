# -*- coding: utf-8 -*-
"""
第 1 步验证脚本：确认三个 ensure 函数的进程内幂等标记真实生效。

说明：本机没有后端完整运行环境（缺 mcp/loguru 等运行时依赖），因此
用 ast 从 app/api/teacher_scoring.py 中抽取三个函数与其标记变量的
真实源码，配真实数据库执行验证——执行的代码与上线代码完全一致。

1. 稳态预检（只读）：确认所有需要的表和列已存在——保证调用不执行任何 DDL。
2. 对每个函数连续调用两次并计时：第一次为真实检查，第二次应 ≈0ms。
"""
import ast
import json
import sys
import time
import types
from pathlib import Path

import sqlalchemy

BASE = Path(__file__).resolve().parent
BACKEND = BASE.parent
sys.path.insert(0, str(BACKEND))

# ---------- loguru 桩（仅导入链需要，不参与被验证逻辑） ----------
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

from app.models.engine import engine  # noqa: E402
from app.models.exam.biz_models import (  # noqa: E402
    BizExamGradingStandardItem,
    BizExamGradingTask,
    BizLocalExamPackage,
)
from sqlalchemy import inspect as sqlalchemy_inspect, text  # noqa: E402

# ---------- 1. 稳态预检（只读） ----------
insp = sqlalchemy.inspect(engine)
checks = {
    "biz_local_exam_package 表存在": insp.has_table("biz_local_exam_package"),
    "biz_exam_grading_task 表存在": insp.has_table("biz_exam_grading_task"),
    "biz_exam_grading_standard_item 表存在": insp.has_table("biz_exam_grading_standard_item"),
}
pkg_cols = {c["name"] for c in insp.get_columns("biz_local_exam_package")}
for col in (
    "word_document_count", "total_word_size", "parsed_students", "parsed_image_manifest",
    "reference_answers", "blank_paper_json", "answer_key_json", "parsed_storage_path",
    "file_fingerprint",
):
    checks[f"biz_local_exam_package.{col}"] = col in pkg_cols
item_cols = {c["name"] for c in insp.get_columns("biz_exam_grading_standard_item")}
checks["biz_exam_grading_standard_item.remark"] = "remark" in item_cols

missing = [name for name, ok in checks.items() if not ok]
if missing:
    print("!! 稳态预检未通过（以下缺失），为避免触发 DDL，本次不执行调用计时：")
    for name in missing:
        print("   -", name)
    sys.exit(1)
print("稳态预检通过：所有表/列已存在，调用计时不会执行任何 DDL。\n")

# ---------- 2. 从真实文件抽取三个函数与标记变量 ----------
source = (BACKEND / "app" / "api" / "teacher_scoring.py").read_text(encoding="utf-8")
tree = ast.parse(source)
wanted_functions = {
    "_ensure_local_package_schema",
    "_ensure_grading_task_schema",
    "_ensure_grading_standard_item_table",
}
wanted_flags = {
    "_local_package_schema_ready",
    "_grading_task_schema_ready",
    "_grading_standard_item_table_ready",
}
extracted = []
for node in tree.body:
    if isinstance(node, ast.FunctionDef) and node.name in wanted_functions:
        extracted.append(node)
    elif isinstance(node, ast.Assign) and any(
        isinstance(target, ast.Name) and target.id in wanted_flags
        for target in node.targets
    ):
        extracted.append(node)

assert len(extracted) == 6, f"应抽取 3 个函数 + 3 个标记定义，实际 {len(extracted)} 个节点"
extracted.sort(key=lambda node: getattr(node, "lineno", 0))
module_code = compile(ast.Module(body=extracted, type_ignores=[]), "teacher_scoring_extract", "exec")

namespace = {
    "engine": engine,
    "sqlalchemy_inspect": sqlalchemy_inspect,
    "text": text,
    "BizLocalExamPackage": BizLocalExamPackage,
    "BizExamGradingTask": BizExamGradingTask,
    "BizExamGradingStandardItem": BizExamGradingStandardItem,
    "mcp_logger": _StubLogger(),
}
exec(module_code, namespace)
print("已从 teacher_scoring.py 抽取并加载 3 个函数（真实源码）。\n")

# ---------- 3. 双调用计时 ----------
all_ok = True
results = []
for name in (
    "_ensure_local_package_schema",
    "_ensure_grading_task_schema",
    "_ensure_grading_standard_item_table",
):
    fn = namespace[name]
    flag_name = (
        name.replace("_ensure_", "_")
        .replace("_schema", "_schema_ready")
        .replace("_table", "_table_ready")
    )
    start = time.perf_counter()
    fn()
    first_ms = (time.perf_counter() - start) * 1000
    start = time.perf_counter()
    fn()
    second_ms = (time.perf_counter() - start) * 1000
    flag_value = namespace.get(flag_name)
    line = f"{name}: 首次 {first_ms:.1f}ms -> 二次 {second_ms:.3f}ms  (标记 {flag_name}={flag_value})"
    results.append(line)
    print(line)
    if second_ms > 1.0 or flag_value is not True:
        all_ok = False

print()
print("验证结果:", "通过——二次调用均为内存短路，每请求元数据往返已消除" if all_ok else "未通过，请检查标记逻辑")
sys.exit(0 if all_ok else 1)
