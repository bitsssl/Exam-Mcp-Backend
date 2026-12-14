# -*- coding: utf-8 -*-
"""teacher_scoring.py API 层拆包辅助脚本（Phase B）。

用法（在 exam-mcp-backend 目录用 mcp 环境运行；pyflakes 走 py -3.12）：
    python scripts/refactor_ts_split_api.py generate   # 从原文件生成 10 个路由模块
    python scripts/refactor_ts_split_api.py status     # 显示各模块 pyflakes 状态

行为：
  1. 从 app/api/teacher_scoring.py 按模块映射逐字抽取端点函数体；
  2. 用 pyflakes 收集每个模块的 undefined name，按符号目录生成
     分组的 import 块（目录来自原文件 import 语句 + services 包导出）；
  3. 迭代直到无 undefined；绝不改动函数体内容。

生成 __init__.py（含原 get_router 与启动期 schema 补丁调用）由
emit-init 子命令完成；原单文件的删除由人工在验证通过后执行。
"""
import ast
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC_PATH = ROOT / "app" / "api" / "teacher_scoring.py"
PKG_DIR = ROOT / "app" / "api" / "teacher_scoring"

# 端点 -> 模块映射（get_router 留在 __init__.py）
MODULES = {
    "subjects": ["manage_subject_assignments", "list_subjects", "get_subject",
                 "subject_detail", "create_subject", "update_subject",
                 "delete_subject", "_parse_subject_payload"],
    "exams": ["list_exams", "list_all_exams", "create_exam", "get_exam",
              "update_exam", "delete_exam", "exam_detail", "subject_exams"],
    "grading_standards": ["get_latest_grading_standard", "create_grading_standard",
                          "list_grading_standard_versions", "update_grading_standard",
                          "delete_grading_standard", "exam_grading_standards"],
    "grading_templates": ["list_grading_templates", "create_grading_template",
                          "update_grading_template", "delete_grading_template",
                          "copy_grading_template", "exam_grading_templates"],
    "grading_tasks": ["grading_tasks"],
    "local_packages": ["register_local_package", "process_local_package",
                       "get_local_package", "get_candidate_assignments",
                       "get_local_package_results_data",
                       "import_local_package_reference_answers",
                       "get_local_package_file", "delete_local_package",
                       "get_local_package_structure", "local_package_detail",
                       "list_local_grading_records", "update_local_grading_round",
                       "delete_local_grading_records", "save_local_grading_records",
                       "open_student_answer_folder", "local_grading_records"],
    "packages": ["list_packages", "list_all_packages", "create_package",
                "exam_packages", "get_package", "delete_package",
                "package_detail", "list_answer_sheets", "list_answer_files",
                "get_answer_image"],
    "answer_uploads": ["answer_uploads", "parse_answer_upload",
                       "extract_answer_upload_assignments"],
    "grading": ["grade_with_mcp", "grade_batch_with_mcp", "grade_batch_with_mcp_async",
                "grade_batch_job_status"],
    "results_export": ["export_local_package_results_excel"],
}

MODULE_DOC = {
    "subjects": "教师评分工作台学科管理端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "exams": "教师评分工作台考试管理端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "grading_standards": "教师评分工作台评分标准端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "grading_templates": "教师评分工作台评分模板端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "grading_tasks": "教师评分工作台阅卷任务端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "local_packages": "教师评分工作台本地试卷包端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "packages": "教师评分工作台在线试卷包与答卷文件端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "answer_uploads": "教师评分工作台答卷上传与解析端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "grading": "教师评分工作台 MCP 评分端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
    "results_export": "教师评分工作台评分记录 Excel 导出端点（拆分自 app/api/teacher_scoring.py，纯搬运）。",
}


def load_source_symbols():
    src = SRC_PATH.read_text(encoding="utf-8")
    tree = ast.parse(src)
    segments = {}
    order = {}
    for i, node in enumerate(tree.body):
        names = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names = [node.name]
        elif isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names = [node.target.id]
        for n in names:
            segments[n] = ast.get_source_segment(src, node)
            order[n] = i
    return src, tree, segments, order


def build_catalog(tree):
    """符号名 -> (import 模块, 名称, asname)。含原文件 import 的全部名字。"""
    catalog = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                local = alias.asname or alias.name
                catalog[local] = (node.module, alias.name, alias.asname)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                local = (alias.asname or alias.name).split(".")[0]
                # 顶层 import 走特殊标记
                catalog[local] = ("$IMPORT$", alias.name, alias.asname)
    # 原文件内定义、现由 services 包提供的常量（避免新模块重复定义）
    for name in ["IMAGE_SUFFIXES", "STUDENT_ID_KEYS", "UPLOAD_FILE_CHUNK_SIZE",
                 "ZIP_MEMBER_BATCH_SIZE", "DB_INSERT_BATCH_SIZE",
                 "LOCAL_PACKAGE_STAGE_DIR", "LOCAL_PACKAGE_DATA_DIR",
                 "_ZIP_SKIP_DIR_SEGMENTS"]:
        catalog.setdefault(name, ("app.services.teacher_scoring.constants", name, None))
    return catalog


def undefined_names(path: Path):
    proc = subprocess.run(
        f'py -3.12 -m pyflakes "{path}"',
        capture_output=True, text=True, shell=True,
    )
    names = set()
    for line in (proc.stdout + proc.stderr).splitlines():
        if "undefined name" in line:
            seg = line.split("undefined name", 1)[1].strip().strip("'")
            names.add(seg)
    return names, proc.stdout + proc.stderr


def make_import_block(needed, catalog):
    """把需要的符号分组为 from-import 块 + 纯 import 行。"""
    from_groups = {}
    plain_imports = []
    missing = []
    for name in sorted(needed):
        entry = catalog.get(name)
        if entry is None:
            missing.append(name)
            continue
        module, orig, asname = entry
        if module == "$IMPORT$":
            plain = asname or orig
            line = f"import {orig}" + (f" as {asname}" if asname else "")
            if line not in plain_imports:
                plain_imports.append(line)
        else:
            from_groups.setdefault(module, []).append((orig, asname))
    lines = []
    for module in sorted(from_groups):
        items = sorted(from_groups[module], key=lambda x: x[0])
        parts = [f"{orig} as {asn}" if asn else orig for orig, asn in items]
        if len(parts) == 1:
            lines.append(f"from {module} import {parts[0]}")
        else:
            lines.append(f"from {module} import (")
            lines.extend(f"    {p}," for p in parts)
            lines.append(")")
    for line in plain_imports:
        lines.append(line)
    return lines, missing


def generate():
    src, tree, segments, order = load_source_symbols()
    catalog = build_catalog(tree)
    report = {}
    for module, symbols in MODULES.items():
        bodies = []
        for s in sorted(symbols, key=lambda n: order.get(n, 10**9)):
            if s not in segments:
                print(f"FATAL: 原文件缺少符号 {s}")
                sys.exit(1)
            bodies.append(segments[s].rstrip())
        body = "\n\n\n".join(bodies) + "\n"
        header = f'"""{MODULE_DOC[module]}\n"""\n'
        target = PKG_DIR / f"{module}.py"
        PKG_DIR.mkdir(parents=True, exist_ok=True)
        # 迭代补 import（pyflakes 驱动；每轮用干净的 header+imports+body 重写，避免重复）
        import_lines = []
        for round_no in range(3):
            if round_no > 0:
                needed, _ = undefined_names(target)
                if not needed:
                    break
                import_lines, missing = make_import_block(needed, catalog)
                if missing:
                    print(f"FATAL [{module}]: 符号目录缺少: {missing}")
                    sys.exit(1)
            content = header + ("\n".join(import_lines) + "\n\n\n" if import_lines else "") + body
            target.write_text(content, encoding="utf-8", newline="\n")
        needed, full = undefined_names(target)
        report[module] = {"undefined": sorted(needed), "lines": len(target.read_text(encoding='utf-8').splitlines())}
    print(json.dumps(report, ensure_ascii=False, indent=1))


def status():
    ok = True
    for module in MODULES:
        path = PKG_DIR / f"{module}.py"
        if not path.exists():
            print(f"{module}: MISSING"); ok = False; continue
        needed, _ = undefined_names(path)
        print(f"{module}: {'OK' if not needed else 'UNDEFINED ' + str(sorted(needed))} ({len(path.read_text(encoding='utf-8').splitlines())} lines)")
        ok = ok and not needed
    sys.exit(0 if ok else 1)


def main():
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action == "generate":
        generate()
    elif action == "status":
        status()
    else:
        print(__doc__)
        sys.exit(2)


if __name__ == "__main__":
    main()
