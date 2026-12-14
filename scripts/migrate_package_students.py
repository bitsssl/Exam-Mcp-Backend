# -*- coding: utf-8 -*-
"""
中间表迁移脚本：把 ``biz_local_exam_package.parsed_students`` 拆写到
``biz_package_student``（每考生一行）。

- 只复制不删：parsed_students 旧列原样保留，本脚本不 UPDATE/DELETE 任何既有表；
- 幂等可重跑：每包“先删后插”写同一份数据，逐包提交，支持 --only 指定包续跑；
- 逐包校验：学号集合一致 + 每位考生 answer_json 深度一致 + 题目数一致，
  任何不一致立即报告并以非零码退出。

运行：python scripts/migrate_package_students.py [--only 8,26]
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import select

from app.models.engine import get_db
from app.models.exam.biz_models import BizLocalExamPackage
from app.models.exam.biz_package_student import BizPackageStudent
from app.services.package_student_store import (
    extract_student_no,
    write_package_students,
)


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def migrate_and_verify_package(db, package_id, parsed_students):
    """写入中间表并逐考生校验，返回 (期望行数, 写入行数, 问题列表)。"""
    written = write_package_students(db, package_id, parsed_students)

    expected = []
    seen = set()
    duplicates = []
    for index, item in enumerate(parsed_students if isinstance(parsed_students, list) else []):
        student_no = extract_student_no(item, index)
        if not student_no:
            continue
        if student_no in seen:
            duplicates.append(student_no)
            continue
        seen.add(student_no)
        expected.append((student_no, item))

    problems = []
    for student_no, _ in expected:
        if len(student_no) > 50:
            problems.append(f"学号超过列宽50: {student_no[:60]}")

    rows = db.execute(
        select(
            BizPackageStudent.student_no,
            BizPackageStudent.answer_json,
            BizPackageStudent.question_count,
        ).where(BizPackageStudent.local_package_id == int(package_id))
    ).all()
    table_map = {row[0]: (row[1], row[2]) for row in rows}

    missing = seen - set(table_map)
    extra = set(table_map) - seen
    for student_no in sorted(missing)[:5]:
        problems.append(f"中间表缺行: {student_no}")
    for student_no in sorted(extra)[:5]:
        problems.append(f"中间表多行: {student_no}")

    for student_no, item in expected:
        pair = table_map.get(student_no)
        if pair is None:
            continue
        answer_json, question_count = pair
        if canonical(answer_json) != canonical(item):
            problems.append(f"answer_json 不一致: {student_no}")
        expected_count = (
            len(item.get("result")) if isinstance(item, dict) and isinstance(item.get("result"), list) else None
        )
        if question_count != expected_count:
            problems.append(f"题目数不一致: {student_no} 表={question_count} 期望={expected_count}")

    if duplicates:
        problems.append(f"parsed_students 重复学号 {len(duplicates)} 个（按首次出现保留）: {duplicates[:3]}")
    return len(expected), written, problems


def main():
    parser = argparse.ArgumentParser(description="parsed_students -> biz_package_student 迁移")
    parser.add_argument("--only", default="", help="仅迁移指定包ID，逗号分隔（默认全部）")
    args = parser.parse_args()
    only_ids = {int(value) for value in args.only.replace("，", ",").split(",") if value.strip()} if args.only.strip() else None

    total_rows = 0
    failed = []
    skipped = []
    started = time.perf_counter()

    with get_db() as db:
        packages = db.execute(
            select(
                BizLocalExamPackage.local_package_id,
                BizLocalExamPackage.package_name,
                BizLocalExamPackage.student_count,
            ).order_by(BizLocalExamPackage.local_package_id)
        ).all()
        for package_id, package_name, stored_count in packages:
            if only_ids is not None and package_id not in only_ids:
                continue
            row = db.execute(
                select(BizLocalExamPackage.parsed_students).where(
                    BizLocalExamPackage.local_package_id == package_id
                )
            ).first()
            parsed_students = row[0] if row else None
            label = f"包 {package_id} {str(package_name or '')[:26]}"
            if not isinstance(parsed_students, list) or not parsed_students:
                skipped.append(package_id)
                print(f"{label}: parsed_students 为空/缺失，跳过")
                continue

            t0 = time.perf_counter()
            expected_rows, written, problems = migrate_and_verify_package(db, package_id, parsed_students)
            db.commit()
            elapsed = (time.perf_counter() - t0) * 1000
            total_rows += written
            if problems:
                failed.append(package_id)
                print(f"{label}: FAIL（考生 {expected_rows}，写入 {written}，{elapsed:.0f}ms）")
                for problem in problems[:8]:
                    print(f"    - {problem}")
            else:
                print(f"{label}: OK（考生 {expected_rows}，写入 {written}，{elapsed:.0f}ms）")

    elapsed_total = time.perf_counter() - started
    print()
    print(f"迁移完成: 写入 {total_rows} 行 / 失败 {len(failed)} 包 / 跳过 {len(skipped)} 包 / 总耗时 {elapsed_total:.1f}s")
    if failed:
        print(f"失败包: {failed}")
        sys.exit(1)


if __name__ == "__main__":
    main()
