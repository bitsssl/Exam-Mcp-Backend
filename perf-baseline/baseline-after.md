# 第 0 步性能基线（后端）

- 采集时间: 2026-12-09 17:05:02
- 数据库: localhost:3306/mcp
- SQLAlchemy: 2.0.28 / PyMySQL: 1.4.6
- 采集方式: 只读查询；元数据计时每次使用全新 Inspector，与应用真实调用一致。


### A. schema 元数据检查耗时（第 1 步要消除的部分）

| 测量项 | 平均(ms) | 最小 | 最大 | 说明 |
|---|---|---|---|---|
| inspect(engine).has_table('biz_local_exam_package') | 10.54 | 2.43 | 41.81 | 每请求 1 次（_ensure_local_package_schema） |
| inspect(engine).get_columns('biz_local_exam_package') | 5.62 | 2.00 | 19.24 | 每请求 1 次（_ensure_local_package_schema） |
| inspect(engine).has_table('biz_exam_grading_task') | 2.99 | 2.26 | 4.47 | 每请求 1 次（_ensure_grading_task_schema 的 checkfirst） |
| inspect(conn).get_columns('biz_exam_grading_standard_item') | 2.29 | 1.98 | 3.12 | 标准接口每请求 2 次（_load_standard_items 与 _resolve_all 各 1 次） |

### B. 数据体量（行数）

| 表 | 行数 |
|---|---|
|---|---|
| biz_subject | 4 |
| biz_exam | 8 |
| biz_exam_grading_standard | 19 |
| biz_exam_grading_standard_item | 63 |
| biz_exam_grading_template | 17 |
| biz_exam_grading_task | 21 |
| biz_local_exam_package | 21 |
| biz_local_grading_record | 29687 |
| biz_candidate_assignment | 11224 |
| biz_package_student | 10602 |

### 大 JSON 列体积 TOP10 试卷包（MB）

| local_package_id | 包名 | 考生数 | parsed_students | parsed_image_manifest | file_manifest | reference_answers | blank_paper_json | answer_key_json |
|---|---|---|---|---|---|---|---|---|
| 8 | 32A | 523 | 7.95 | 1.20 | 1.26 | 0.00 | 0.00 | 0.00 |
| 72 | 数据库技术及应用202611-32A1（解析于 2026-12- | 443 | 6.29 | 0.70 | 0.00 | 0.00 | 0.01 | 0.00 |
| 70 | 数字媒体技术及应用202610-32A1（解析于 2026-11 | 363 | 4.35 | 0.00 | 0.00 | 0.00 | 0.01 | 0.00 |
| 68 | 大学信息技术202611-11B3（解析于 2026-11-28 | 1349 | 4.31 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 77 | 数字媒体技术及应用202610-33A2（解析于 2026-12 | 312 | 3.93 | 0.00 | 0.00 | 0.00 | 0.01 | 0.00 |
| 26 | 33A（解析于 2026-11-05 20:19:14） | 343 | 3.91 | 0.00 | 0.00 | 0.00 | 0.01 | 0.00 |
| 65 | 大学信息技术202611-11A3（解析于 2026-11-28 | 1301 | 3.58 | 0.20 | 0.00 | 0.00 | 0.00 | 0.00 |
| 67 | 大学信息技术202611-11B2（解析于 2026-11-28 | 1037 | 3.32 | 0.91 | 0.00 | 0.00 | 0.00 | 0.00 |
| 66 | 大学信息技术202611-11B1（解析于 2026-11-28 | 1016 | 2.98 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 64 | 大学信息技术202611-11A2（解析于 2026-11-28 | 982 | 2.64 | 0.15 | 0.00 | 0.00 | 0.00 | 0.00 |

### C. 重查询耗时（接口真实查询形态）

| 测量项 | 平均(ms) | 最小 | 最大 | 说明 |
|---|---|---|---|---|
| 评分记录 GROUP BY is_trial（每任务 1 次） | 2.81 | 2.10 | 4.40 | 包 72，共 4324 条记录 |
| 评分记录 DISTINCT(学号,题号) 正式记录 | 44.74 | - | - | 返回 4324 行（每任务 1 次，全量拉到 Python） |
| 整列读取 parsed_students（results-data 旧路径，已切读） | 87.96 | 75.84 | 129.10 | 包 8，约 8.0 MB |
| 中间表名册+单考生（results-data 新路径） | 7.61 | 5.91 | 11.72 | 包 8 |
| 标准版本列表查询（grading-standards/versions 第 1 步） | 1.41 | 0.99 | 2.40 | subject 13 / exam 22 |
| 标准题目明细查询（同接口第 2 步） | 2.52 | 2.19 | 3.39 | 23 行题目明细 |

### D. 前端请求瀑布规模输入


- 科目数: **4**
- 考试数: **8**
- 阅卷标准管理页打开时的请求数估算: 1 (subjects) + 4 (exams) + 8 (standards/versions) = **13**
