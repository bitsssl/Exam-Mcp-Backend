# -*- coding: utf-8 -*-
"""
中间表验证脚本（回滚式，无残留写入）：

1. 全量只读复验：21 个包的 parsed_students 与 biz_package_student 逐考生
   深度比对（学号集合、answer_json 规范化 JSON、题目数）。
2. 双写监听器端到端验证：模拟评分写回路径（改考生 total_score +
   flag_modified → flush），确认中间表自动同步；随后 rollback 验证
   原列与中间表同事务、无残留。
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import select

from app.models.engine import get_db
from app.models.exam.biz_models import BizLocalExamPackage
from app.models.exam.biz_package_student import BizPackageStudent
from app.models.modules.users import User  # noqa: F401  注册 users 映射，保证 flush 时外键可解析
from app.services.package_student_store import extract_student_no


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def verify_all(db):
    packages = db.execute(
        select(BizLocalExamPackage.local_package_id, BizLocalExamPackage.package_name)
        .order_by(BizLocalExamPackage.local_package_id)
    ).all()
    failed = []
    total_rows = 0
    for package_id, package_name in packages:
        row = db.execute(
            select(BizLocalExamPackage.parsed_students).where(
                BizLocalExamPackage.local_package_id == package_id
            )
        ).first()
        parsed_students = row[0] if row else None
        if not isinstance(parsed_students, list):
            continue
        expected = {}
        for index, item in enumerate(parsed_students):
            student_no = extract_student_no(item, index)
            if student_no:
                expected[student_no] = item
        rows = db.execute(
            select(
                BizPackageStudent.student_no,
                BizPackageStudent.answer_json,
                BizPackageStudent.question_count,
            ).where(BizPackageStudent.local_package_id == package_id)
        ).all()
        total_rows += len(rows)
        table_map = {r[0]: (r[1], r[2]) for r in rows}
        problems = []
        if set(expected) != set(table_map):
            problems.append(f"学号集合不一致: 缺{sorted(set(expected)-set(table_map))[:3]} 多{sorted(set(table_map)-set(expected))[:3]}")
        for student_no, item in expected.items():
            pair = table_map.get(student_no)
            if pair is None:
                continue
            answer_json, question_count = pair
            if canonical(answer_json) != canonical(item):
                problems.append(f"answer_json 不一致: {student_no}")
            expected_count = len(item.get("result")) if isinstance(item, dict) and isinstance(item.get("result"), list) else None
            if question_count != expected_count:
                problems.append(f"题目数不一致: {student_no}")
        if problems:
            failed.append((package_id, problems))
            print(f"包 {package_id} {str(package_name or '')[:24]}: FAIL")
            for problem in problems[:4]:
                print(f"    - {problem}")
    print(f"全量只读复验: {'PASS——全部一致' if not failed else 'FAIL'}（{len(packages)} 包 / {total_rows} 行考生数据）")
    return not failed


def test_listener(db):
    """回滚式监听器验证：改总分 → flush → 查中间表 → rollback。"""
    package = db.execute(
        select(BizLocalExamPackage).where(BizLocalExamPackage.local_package_id == 23)
    ).scalar_one()
    students = package.parsed_students
    target = students[0]
    student_no = extract_student_no(target, 0)
    probe_score = 987.65

    before_row = db.execute(
        select(BizPackageStudent.answer_json).where(
            BizPackageStudent.local_package_id == 23,
            BizPackageStudent.student_no == student_no,
        )
    ).first()
    if before_row is None:
        print("监听器验证: 未找到测试考生行，跳过")
        return False

    # 模拟 _set_formal_score_on_student_json 的写回口径：改内层 + flag_modified
    target["total_score"] = probe_score
    from sqlalchemy.orm.attributes import flag_modified

    flag_modified(package, "parsed_students")
    db.flush()

    after_row = db.execute(
        select(BizPackageStudent.answer_json).where(
            BizPackageStudent.local_package_id == 23,
            BizPackageStudent.student_no == student_no,
        )
    ).first()
    synced = bool(after_row and canonical(after_row[0]) == canonical(target))

    db.rollback()

    rolled_back_column = db.execute(
        select(BizLocalExamPackage.parsed_students).where(
            BizLocalExamPackage.local_package_id == 23
        )
    ).first()[0][0]
    rolled_back_table = db.execute(
        select(BizPackageStudent.answer_json).where(
            BizPackageStudent.local_package_id == 23,
            BizPackageStudent.student_no == student_no,
        )
    ).first()[0]

    print(f"监听器验证: flush 后中间表已同步={'是' if synced else '否'}；"
          f"rollback 后原列恢复={'是' if str(probe_score) not in json.dumps(rolled_back_column) else '否'}、"
          f"中间表恢复={'是' if str(probe_score) not in json.dumps(rolled_back_table) else '否'}")
    return synced


all_ok = False
listener_ok = False
with get_db() as db:
    all_ok = verify_all(db)
    listener_ok = test_listener(db)

ok = all_ok and listener_ok
print()
print("验证结果:", "通过" if ok else "未通过")
sys.exit(0 if ok else 1)
