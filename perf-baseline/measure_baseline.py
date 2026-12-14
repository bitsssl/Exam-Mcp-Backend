# -*- coding: utf-8 -*-
"""
第 0 步基线采集（只读，不做任何写入/DDL）。

测量目标：
  A. 每请求 schema 元数据检查的耗时（第 1 步快赢要消除的部分）
  B. 数据体量（大 JSON 列体积、行数）——第 3 步中间表的依据
  C. 重查询耗时（grading_tasks / results-data / standards 的关键查询形态）
  D. 前端请求瀑布的规模输入（科目数、考试数）

运行：python perf-baseline/measure_baseline.py
结果：写入 perf-baseline/baseline-<日期>.md
"""
import json
import statistics
import time
from datetime import datetime
from pathlib import Path

import sqlalchemy
import pymysql

BASE = Path(__file__).resolve().parent
CONFIG_PATH = BASE.parent / "config.json"

cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
db = cfg["database"]

try:
    DB_URL = sqlalchemy.engine.URL.create(
        "mysql+pymysql",
        username=db["mysql_user"],
        password=db["mysql_password"],
        host=db["mysql_host"],
        port=int(db["mysql_port"]),
        database=db["mysql_database"],
    )
except AttributeError:  # 兼容旧版 SQLAlchemy
    from urllib.parse import quote_plus

    DB_URL = (
        f"mysql+pymysql://{quote_plus(db['mysql_user'])}:{quote_plus(db['mysql_password'])}"
        f"@{db['mysql_host']}:{db['mysql_port']}/{db['mysql_database']}?charset=utf8mb4"
    )

engine = sqlalchemy.create_engine(
    DB_URL,
    pool_pre_ping=True,
    connect_args={"connect_timeout": 5},
)

REPORT_ROWS = []


def timed(label, fn, repeats=5, extra=""):
    """每次都用全新 Inspector/连接计时，模拟应用真实的每次调用。"""
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000.0)
    avg = statistics.mean(samples)
    line = f"| {label} | {avg:.2f} | {min(samples):.2f} | {max(samples):.2f} | {extra} |"
    REPORT_ROWS.append(line)
    print(line)
    return avg


def section(title):
    REPORT_ROWS.append("")
    REPORT_ROWS.append(f"### {title}")
    REPORT_ROWS.append("")
    print("\n== " + title)


def start_table():
    REPORT_ROWS.append("| 测量项 | 平均(ms) | 最小 | 最大 | 说明 |")
    REPORT_ROWS.append("|---|---|---|---|---|")


# ---------- A. 元数据检查耗时（应用每请求都在重复做的事） ----------
section("A. schema 元数据检查耗时（第 1 步要消除的部分）")
start_table()

timed(
    "inspect(engine).has_table('biz_local_exam_package')",
    lambda: sqlalchemy.inspect(engine).has_table("biz_local_exam_package"),
    extra="每请求 1 次（_ensure_local_package_schema）",
)
timed(
    "inspect(engine).get_columns('biz_local_exam_package')",
    lambda: sqlalchemy.inspect(engine).get_columns("biz_local_exam_package"),
    extra="每请求 1 次（_ensure_local_package_schema）",
)
timed(
    "inspect(engine).has_table('biz_exam_grading_task')",
    lambda: sqlalchemy.inspect(engine).has_table("biz_exam_grading_task"),
    extra="每请求 1 次（_ensure_grading_task_schema 的 checkfirst）",
)


def _item_table_check():
    with engine.begin() as conn:
        sqlalchemy.inspect(conn).get_columns("biz_exam_grading_standard_item")


timed(
    "inspect(conn).get_columns('biz_exam_grading_standard_item')",
    _item_table_check,
    extra="标准接口每请求 2 次（_load_standard_items 与 _resolve_all 各 1 次）",
)

with engine.connect() as conn:
    # ---------- B. 数据体量 ----------
    section("B. 数据体量（行数）")
    REPORT_ROWS.append("| 表 | 行数 |")
    REPORT_ROWS.append("|---|---|")
    print("| 表 | 行数 |")
    REPORT_ROWS.append("|---|---|")
    table_names = [
        "biz_subject",
        "biz_exam",
        "biz_exam_grading_standard",
        "biz_exam_grading_standard_item",
        "biz_exam_grading_template",
        "biz_exam_grading_task",
        "biz_local_exam_package",
        "biz_local_grading_record",
        "biz_candidate_assignment",
        "biz_package_student",
    ]
    for table in table_names:
        try:
            count = conn.execute(sqlalchemy.text(f"SELECT COUNT(*) FROM {table}")).scalar()
            line = f"| {table} | {count} |"
        except Exception as exc:  # 表不存在等情况
            line = f"| {table} | 读取失败({type(exc).__name__}) |"
        REPORT_ROWS.append(line)
        print(line)

    pkg_columns = [c["name"] for c in sqlalchemy.inspect(engine).get_columns("biz_local_exam_package")]
    json_cols = [
        c
        for c in (
            "parsed_students",
            "parsed_image_manifest",
            "file_manifest",
            "reference_answers",
            "blank_paper_json",
            "answer_key_json",
        )
        if c in pkg_columns
    ]

    REPORT_ROWS.append("")
    REPORT_ROWS.append("### 大 JSON 列体积 TOP10 试卷包（MB）")
    REPORT_ROWS.append("")
    REPORT_ROWS.append("| local_package_id | 包名 | 考生数 | " + " | ".join(json_cols) + " |")
    REPORT_ROWS.append("|" + "---|" * (3 + len(json_cols)))
    print("TOP10 大包（按 parsed_students 体积）")
    # 对 JSON 列做 ORDER BY 表达式会把整个 JSON 值放进 sort buffer，触发
    # MySQL 1038 Out of sort memory（本次基线已实际复现）。表只有几十行，
    # 全量取回数值列后在 Python 端排序，彻底绕开。
    size_select = ", ".join(f"IFNULL(LENGTH({c}),0)/1048576.0 AS `{c}`" for c in json_cols)
    sizes_sql = f"SELECT local_package_id, {size_select} FROM biz_local_exam_package"
    size_rows = [dict(r) for r in conn.execute(sqlalchemy.text(sizes_sql)).mappings()]
    size_rows.sort(key=lambda r: float(r.get("parsed_students") or 0), reverse=True)
    size_rows = size_rows[:10]
    top_packages = []
    if size_rows:
        ids = [int(r["local_package_id"]) for r in size_rows]
        id_list = ",".join(str(i) for i in ids)
        meta_sql = (
            f"SELECT local_package_id, package_name, student_count "
            f"FROM biz_local_exam_package WHERE local_package_id IN ({id_list})"
        )
        meta_map = {int(r["local_package_id"]): dict(r) for r in conn.execute(sqlalchemy.text(meta_sql)).mappings()}
        for size_row in size_rows:
            merged = dict(size_row)
            merged.update(meta_map.get(int(size_row["local_package_id"]), {}))
            top_packages.append(merged)
        for row_dict in top_packages:
            cells = []
            for key in ("local_package_id", "package_name", "student_count"):
                value = row_dict.get(key)
                cells.append(str(value)[:32] if key == "package_name" else str(value))
            for key in json_cols:
                value = row_dict.get(key) or 0
                cells.append(f"{float(value):.2f}")
            line = "| " + " | ".join(cells) + " |"
            REPORT_ROWS.append(line)
            print(line)

    # 取最大的包用于 parsed_students 读取计时；评分记录类查询用记录最多的包
    biggest = top_packages[0] if top_packages else None
    biggest_pkg_id = int(biggest["local_package_id"]) if biggest else None

    busiest_pkg_id = None
    busiest_count = 0
    if biggest_pkg_id is not None:
        busiest = conn.execute(
            sqlalchemy.text(
                "SELECT local_package_id, COUNT(*) AS cnt FROM biz_local_grading_record "
                "GROUP BY local_package_id ORDER BY cnt DESC LIMIT 1"
            )
        ).first()
        if busiest is not None:
            busiest_pkg_id, busiest_count = int(busiest[0]), int(busiest[1])
            print(f"评分记录最多的包: id={busiest_pkg_id}, {busiest_count} 条")

    # ---------- C. 重查询耗时（接口真实查询形态） ----------
    section("C. 重查询耗时（接口真实查询形态）")
    start_table()

    if busiest_pkg_id is not None:
        record_count = busiest_count

        def _group_by_counts():
            conn.execute(
                sqlalchemy.text(
                    "SELECT is_trial, COUNT(record_id) FROM biz_local_grading_record "
                    "WHERE local_package_id = :pid GROUP BY is_trial"
                ),
                {"pid": busiest_pkg_id},
            ).all()

        timed(
            "评分记录 GROUP BY is_trial（每任务 1 次）",
            _group_by_counts,
            extra=f"包 {busiest_pkg_id}，共 {record_count} 条记录",
        )

        def _distinct_scan():
            return conn.execute(
                sqlalchemy.text(
                    "SELECT DISTINCT student_no, question_no FROM biz_local_grading_record "
                    "WHERE local_package_id = :pid AND is_trial = 0"
                ),
                {"pid": busiest_pkg_id},
            ).all()

        t0 = time.perf_counter()
        distinct_rows = _distinct_scan()
        distinct_ms = (time.perf_counter() - t0) * 1000.0
        REPORT_ROWS.append(
            f"| 评分记录 DISTINCT(学号,题号) 正式记录 | {distinct_ms:.2f} | - | - | "
            f"返回 {len(distinct_rows)} 行（每任务 1 次，全量拉到 Python） |"
        )
        print(f"DISTINCT 扫描: {distinct_ms:.2f} ms, {len(distinct_rows)} 行")

        # results-data 形态：整列 parsed_students 读出
        def _load_parsed_students():
            conn.execute(
                sqlalchemy.text(
                    "SELECT parsed_students FROM biz_local_exam_package WHERE local_package_id = :pid"
                ),
                {"pid": biggest_pkg_id},
            ).scalar()

        timed(
            "整列读取 parsed_students（results-data 旧路径，已切读）",
            _load_parsed_students,
            extra=f"包 {biggest_pkg_id}，约 {float(biggest['parsed_students'] or 0):.1f} MB",
        )

        # 中间表新路径形态：学号名册 + 单考生作答树按需（与切读后 results-data 一致）
        def _roster_and_sample_read():
            roster = conn.execute(
                sqlalchemy.text(
                    "SELECT student_no FROM biz_package_student "
                    "WHERE local_package_id = :pid ORDER BY record_id"
                ),
                {"pid": biggest_pkg_id},
            ).all()
            if roster:
                conn.execute(
                    sqlalchemy.text(
                        "SELECT answer_json FROM biz_package_student "
                        "WHERE local_package_id = :pid AND student_no = :sno"
                    ),
                    {"pid": biggest_pkg_id, "sno": roster[0][0]},
                ).scalar()

        timed(
            "中间表名册+单考生（results-data 新路径）",
            _roster_and_sample_read,
            extra=f"包 {biggest_pkg_id}",
        )
    else:
        REPORT_ROWS.append("| （无试卷包数据，跳过 C 组） | - | - | - | - |")

    # 标准查询形态：找标准题目最多的 subject/exam 组合
    try:
        pair = conn.execute(
            sqlalchemy.text(
                "SELECT subject_id, exam_id, COUNT(*) AS cnt FROM biz_exam_grading_standard_item "
                "GROUP BY subject_id, exam_id ORDER BY cnt DESC LIMIT 1"
            )
        ).first()
        if pair is not None:
            subject_id, exam_id, item_count = pair

            def _standards_select():
                conn.execute(
                    sqlalchemy.text(
                        "SELECT * FROM biz_exam_grading_standard "
                        "WHERE subject_id = :sid AND exam_id = :eid "
                        "ORDER BY version_no DESC, standard_id DESC"
                    ),
                    {"sid": subject_id, "eid": exam_id},
                ).all()

            def _items_select():
                conn.execute(
                    sqlalchemy.text(
                        "SELECT * FROM biz_exam_grading_standard_item "
                        "WHERE subject_id = :sid AND exam_id = :eid"
                    ),
                    {"sid": subject_id, "eid": exam_id},
                ).all()

            timed(
                "标准版本列表查询（grading-standards/versions 第 1 步）",
                _standards_select,
                extra=f"subject {subject_id} / exam {exam_id}",
            )
            timed(
                "标准题目明细查询（同接口第 2 步）",
                _items_select,
                extra=f"{item_count} 行题目明细",
            )
    except Exception as exc:
        REPORT_ROWS.append(f"| 标准查询计时失败 | - | - | - | {type(exc).__name__} |")

    # ---------- D. 前端请求瀑布规模 ----------
    section("D. 前端请求瀑布规模输入")
    REPORT_ROWS.append("")
    subject_count = conn.execute(sqlalchemy.text("SELECT COUNT(*) FROM biz_subject")).scalar()
    exam_count = conn.execute(sqlalchemy.text("SELECT COUNT(*) FROM biz_exam")).scalar()
    REPORT_ROWS.append(f"- 科目数: **{subject_count}**")
    REPORT_ROWS.append(f"- 考试数: **{exam_count}**")
    REPORT_ROWS.append(
        f"- 阅卷标准管理页打开时的请求数估算: 1 (subjects) + {subject_count} (exams) + {exam_count} (standards/versions) = **{1 + subject_count + exam_count}**"
    )
    print(f"subjects={subject_count}, exams={exam_count}")

# ---------- 生成报告 ----------
stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
out_path = BASE / f"baseline-{datetime.now().strftime('%Y%m%d')}.md"
header = [
    "# 第 0 步性能基线（后端）",
    "",
    f"- 采集时间: {stamp}",
    f"- 数据库: {db['mysql_host']}:{db['mysql_port']}/{db['mysql_database']}",
    f"- SQLAlchemy: {sqlalchemy.__version__} / PyMySQL: {pymysql.__version__}",
    "- 采集方式: 只读查询；元数据计时每次使用全新 Inspector，与应用真实调用一致。",
    "",
]
out_path.write_text("\n".join(header + REPORT_ROWS) + "\n", encoding="utf-8")
print(f"\n报告已写入: {out_path}")
