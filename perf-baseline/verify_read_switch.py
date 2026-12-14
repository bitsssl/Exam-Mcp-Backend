# -*- coding: utf-8 -*-
"""
第 4 步（接口切读中间表）验证脚本（只读）。

对全部试卷包逐一模拟 results-data 的考生名册/样例读取：
  旧路径：整列 SELECT parsed_students + Python 循环（含 requested 截断语义）
  新路径：中间表学号名册 + 单考生 answer_json 按需取行
比对名册列表（含顺序）、首考生样例、requested 命中样例（深度 JSON 等价），
并对比两种路径的耗时。
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import select

from app.models.engine import get_db
from app.models.exam.biz_models import BizLocalExamPackage
from app.services.package_student_store import (
    get_student_answer_json,
    list_student_nos,
)


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def extract_student_no(item):
    if not isinstance(item, dict):
        return ""
    return str(
        item.get("id")
        or item.get("studentId")
        or item.get("student_no")
        or item.get("studentNo")
        or ""
    ).strip()


def old_path(db, package_id):
    """旧读路径：整列加载 + 循环。返回 (名册, 首考生样例, 按学号索引)。"""
    parsed = db.scalar(
        select(BizLocalExamPackage.parsed_students).where(
            BizLocalExamPackage.local_package_id == int(package_id)
        )
    ) or []
    roster = []
    first_sample = None
    by_no = {}
    for item in parsed if isinstance(parsed, list) else []:
        student_no = extract_student_no(item)
        if not student_no:
            continue
        roster.append({"student_no": student_no})
        by_no[student_no] = item
        if first_sample is None:
            first_sample = {"student_no": student_no, "answer_json": item}
    return roster, first_sample, by_no


def new_path(db, package_id, requested_student_no):
    """新读路径：与切读后的 handler 逻辑一致。"""
    roster_nos = list_student_nos(db, package_id)
    students = []
    sample_student = None
    if roster_nos:
        if requested_student_no and requested_student_no in roster_nos:
            match_index = roster_nos.index(requested_student_no)
            students = [{"student_no": no} for no in roster_nos[:match_index + 1]]
            sample_student = {
                "student_no": requested_student_no,
                "answer_json": get_student_answer_json(db, package_id, requested_student_no) or {},
            }
        else:
            students = [{"student_no": no} for no in roster_nos]
            if not requested_student_no:
                sample_student = {
                    "student_no": roster_nos[0],
                    "answer_json": get_student_answer_json(db, package_id, roster_nos[0]) or {},
                }
    return students, sample_student


mismatches = []
old_total = 0.0
new_total = 0.0
package_count = 0

with get_db() as db:
    package_ids = [
        row[0]
        for row in db.execute(
            select(BizLocalExamPackage.local_package_id).order_by(
                BizLocalExamPackage.local_package_id
            )
        ).all()
    ]
    for package_id in package_ids:
        t0 = time.perf_counter()
        old_roster, old_first, by_no = old_path(db, package_id)
        old_ms = (time.perf_counter() - t0) * 1000
        old_total += old_ms

        # 新路径场景 1：无 requested（首考生样例）
        t0 = time.perf_counter()
        new_roster, new_first = new_path(db, package_id, "")
        new_ms = (time.perf_counter() - t0) * 1000
        # 新路径场景 2：requested 取名册中位考生（命中 + 截断语义）
        nos = [row["student_no"] for row in old_roster]
        requested = nos[len(nos) // 2] if nos else ""
        t0 = time.perf_counter()
        new_roster_req, new_requested_sample = new_path(db, package_id, requested)
        new_ms += (time.perf_counter() - t0) * 1000
        new_total += new_ms
        package_count += 1

        # 场景 1 比对：名册全量一致 + 首考生样例一致
        if old_roster != new_roster:
            mismatches.append(f"包 {package_id}: 名册不一致（旧 {len(old_roster)} / 新 {len(new_roster)}）")
        elif old_first and new_first:
            if old_first["student_no"] != new_first["student_no"] or canonical(
                old_first["answer_json"]
            ) != canonical(new_first["answer_json"]):
                mismatches.append(f"包 {package_id}: 首考生样例不一致")
        # 场景 2 比对：requested 截断名册 + 样例深度等价
        if requested:
            match_index = nos.index(requested)
            expected_truncated = old_roster[:match_index + 1]
            if expected_truncated != new_roster_req:
                mismatches.append(f"包 {package_id}: requested 截断名册不一致")
            if new_requested_sample is None:
                mismatches.append(f"包 {package_id}: requested 样例缺失")
            elif canonical(by_no[requested]) != canonical(new_requested_sample["answer_json"]):
                mismatches.append(f"包 {package_id}: requested 样例 answer_json 不一致")

    print(f"验证包数: {package_count}")
    print(f"旧路径（整列 parsed_students + 循环）总耗时: {old_total:.0f} ms")
    print(f"新路径（中间表名册 + 按需单考生）总耗时:   {new_total:.0f} ms")
    print()
    if mismatches:
        print("等价比对: FAIL")
        for line in mismatches[:10]:
            print("  " + line)
        sys.exit(1)
    print("等价比对: PASS——名册/首考生样例/requested 截断与样例全部一致")
