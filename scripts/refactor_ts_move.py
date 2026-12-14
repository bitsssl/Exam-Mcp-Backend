# -*- coding: utf-8 -*-
"""teacher_scoring.py 拆分辅助脚本。

用法（在 exam-mcp-backend 目录下用 mcp 环境运行）：
    python.exe scripts/refactor_ts_move.py --help
    python.exe scripts/refactor_ts_move.py plan <move_list.json>
    python.exe scripts/refactor_ts_move.py apply <move_list.json>

move_list.json 结构：
{
  "target": "app/services/teacher_scoring/xxx.py",   # 目标模块（已存在，含搬运函数）
  "imports": ["from a import b", ...],               # 原文件需要补充的 import 行
  "symbols": ["_foo", "_bar"]                         # 从原文件删除的顶层符号名
}

apply 的行为：
  1. 按 AST 从原文件删除列出的顶层符号（def/class/赋值），保持其余行原样；
  2. 在原文件 import 区末尾追加 imports 列表（若名字尚未导入）；
  3. 校验删除后原文件不再包含 "def <name>" 顶层定义；
  4. 编译原文件与目标模块，任一失败即回滚退出码非 0。
纯文本行级操作，绝不改动未列出的行。
"""
import argparse
import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "app" / "api" / "teacher_scoring.py"


def load_source() -> str:
    return SOURCE.read_text(encoding="utf-8")


def top_symbol_spans(src: str):
    """返回 {顶层符号名: (start_line, end_line)}，行号为 1 基。"""
    tree = ast.parse(src)
    spans = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            spans[node.name] = (node.lineno, node.end_lineno)
        elif isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name):
                    spans.setdefault(t.id, (node.lineno, node.end_lineno))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            spans.setdefault(node.target.id, (node.lineno, node.end_lineno))
    return spans


def find_import_insert_line(src: str) -> int:
    """返回 import 区末尾的插入行号（1 基）。定位最后一个顶层 import/from 语句之后；
    其后通常是常量赋值块，紧贴其上方插入，保证 import 集中。"""
    tree = ast.parse(src)
    last_import_end = 0
    seen_constant_gap = False
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            last_import_end = node.end_lineno
        elif last_import_end and not seen_constant_gap:
            # import 区后第一个非 import 语句标记了边界
            seen_constant_gap = True
    if not last_import_end:
        raise SystemExit("ERROR: 未找到 import 区")
    return last_import_end


def plan(move_list: dict) -> int:
    src = load_source()
    spans = top_symbol_spans(src)
    missing = [name for name in move_list["symbols"] if name not in spans]
    if missing:
        print(f"PLAN FAIL: 原文件缺少符号: {missing}")
        return 1
    total = sum(spans[n][1] - spans[n][0] + 1 for n in move_list["symbols"])
    print(f"PLAN OK: {len(move_list['symbols'])} 个符号, 共 {total} 行将从 {SOURCE.name} 移除")
    for name in move_list["symbols"]:
        s, e = spans[name]
        print(f"  {e - s + 1:>5}L L{s}-{e} {name}")
    insert_line = find_import_insert_line(src)
    print(f"import 插入点: 第 {insert_line} 行后")
    return 0


def apply_move(move_list: dict) -> int:
    src = load_source()
    lines = src.splitlines(keepends=True)
    spans = top_symbol_spans(src)
    missing = [name for name in move_list["symbols"] if name not in spans]
    if missing:
        print(f"APPLY FAIL: 原文件缺少符号: {missing}")
        return 1

    # 计算删除行集合（含符号定义上方紧邻的空行，避免留下连续多空行）
    drop = set()
    for name in move_list["symbols"]:
        start, end = spans[name]
        for ln in range(start, end + 1):
            drop.add(ln)
        # 吸收定义块上方的空行（保持块间一个空行）
        probe = start - 1
        while probe >= 1 and lines[probe - 1].strip() == "":
            drop.add(probe)
            probe -= 1

    insert_line = find_import_insert_line(src)
    if insert_line in drop:
        print("APPLY FAIL: import 插入点与删除区重叠，中止")
        return 1

    # import 以空行为边界组成块；已完整出现过的块跳过
    existing_imports = "\n".join(
        "".join(lines).splitlines()[max(0, insert_line - 300):insert_line]
    )
    blocks = []
    current_block = []
    for imp in move_list.get("imports", []):
        if imp.strip() == "":
            if current_block:
                blocks.append(current_block)
                current_block = []
        else:
            current_block.append(imp)
    if current_block:
        blocks.append(current_block)

    new_imports = []  # 每个元素是一个完整 import 块的多行文本
    for block in blocks:
        block_text = "\n".join(block)
        if block_text in existing_imports:
            continue
        new_imports.append(block_text)
    if not new_imports:
        print("（无新 import 需要插入）")

    out = []
    for idx, line in enumerate(lines, start=1):
        if idx == insert_line:
            out.append(line)
            for block_text in new_imports:
                out.append("\n" + block_text + "\n")
            continue
        if idx not in drop:
            out.append(line)

    new_src = "".join(out)

    # 校验 1：符号确实被移除（顶层 def/class 不再出现）
    new_spans = top_symbol_spans(new_src)
    still = [n for n in move_list["symbols"] if n in new_spans]
    if still:
        print(f"APPLY FAIL: 符号仍存在: {still}")
        return 1
    # 校验 2：可编译
    try:
        ast.parse(new_src)
    except SyntaxError as exc:
        print(f"APPLY FAIL: 编译错误: {exc}")
        return 1
    # 校验 3：目标模块可编译
    target = ROOT / move_list["target"]
    try:
        ast.parse(target.read_text(encoding="utf-8"))
    except SyntaxError as exc:
        print(f"APPLY FAIL: 目标模块编译错误: {exc}")
        return 1

    SOURCE.write_text(new_src, encoding="utf-8")
    print(f"APPLY OK: 移除 {len(drop)} 行, 插入 {len(new_imports)} 条 import -> {target}")
    return 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["plan", "apply"])
    parser.add_argument("move_list_path")
    args = parser.parse_args()
    move_list = json.loads(Path(args.move_list_path).read_text(encoding="utf-8"))
    if args.action == "plan":
        sys.exit(plan(move_list))
    sys.exit(apply_move(move_list))


if __name__ == "__main__":
    main()
