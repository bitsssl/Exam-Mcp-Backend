# 第 0 步性能基线（后端）

- 采集时间: 2026-12-09 13:40:56
- 数据库: localhost:3306/mcp
- SQLAlchemy: 2.0.28 / PyMySQL: 1.4.6
- 采集方式: 只读查询；元数据计时每次使用全新 Inspector，与应用真实调用一致。


### A. schema 元数据检查耗时（第 1 步要消除的部分）

| 测量项 | 平均(ms) | 最小 | 最大 | 说明 |
|---|---|---|---|---|
| inspect(engine).has_table('biz_local_exam_package') | 9.94 | 2.82 | 36.04 | 每请求 1 次（_ensure_local_package_schema） |
| inspect(engine).get_columns('biz_local_exam_package') | 5.87 | 2.21 | 18.26 | 每请求 1 次（_ensure_local_package_schema） |
| inspect(engine).has_table('biz_exam_grading_task') | 2.52 | 2.06 | 3.27 | 每请求 1 次（_ensure_grading_task_schema 的 checkfirst） |
| inspect(conn).get_columns('biz_exam_grading_standard_item') | 2.21 | 1.76 | 2.86 | 标准接口每请求 2 次（_load_standard_items 与 _resolve_all 各 1 次） |

### B. 数据体量（行数）

| 表 | 行数 |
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
| 评分记录 GROUP BY is_trial（每任务 1 次） | 24.70 | 11.97 | 72.00 | 包 72，共 4324 条记录 |
| 评分记录 DISTINCT(学号,题号) 正式记录 | 54.43 | - | - | 返回 4324 行（每任务 1 次，全量拉到 Python） |
| 整列读取 parsed_students（results-data 形态） | 113.64 | 90.23 | 172.16 | 包 8，约 8.0 MB |
| 标准版本列表查询（grading-standards/versions 第 1 步） | 1.83 | 1.21 | 4.06 | subject 13 / exam 22 |
| 标准题目明细查询（同接口第 2 步） | 3.12 | 2.36 | 3.96 | 23 行题目明细 |

### D. 前端请求瀑布规模输入


- 科目数: **4**
- 考试数: **8**
- 阅卷标准管理页打开时的请求数估算: 1 (subjects) + 4 (exams) + 8 (standards/versions) = **13**

---

## 解读（2026-12-09）

### 1. 每请求元数据检查的固定开销（第 1 步快赢目标，与业务数据无关）

| 接口 | 每请求元数据检查内容 | 平均开销 | 峰值 |
|---|---|---|---|
| GET /grading-tasks（试阅/评阅列表） | has_table(package) + get_columns(package) + has_table(task) | ≈18.3ms | ≈60ms |
| GET .../grading-standards/versions（标准列表） | create(checkfirst) + get_columns(item)，且每请求执行 2 次 | ≈10ms | ≈40ms |
| GET .../results-data（评阅结果） | has_table + get_columns（评分记录表检查已有进程内标记） | ≈15.8ms | ≈55ms |

加进程内幂等标记后，每个进程只在首次调用时做一次检查，其余请求直接返回。

### 2. 重查询热点（后续第 3/4 步目标，本次不动）

- GET /grading-tasks 对每个任务循环执行 GROUP BY（24.7ms）+ DISTINCT 全量拉取（54.4ms）：
  当前 21 个任务 ≈ **1.6s 纯 SQL 耗时**，还未计入 Python 端逐考生逐题的覆盖匹配。
- results-data / 包详情整列读取 parsed_students：**8MB 包平均 113.6ms（峰值 172ms）**，
  这是第 3 步"中间表"的直接依据。
- 标准版本查询本身很快（1.8ms + 3.1ms）——标准接口慢主要来自元数据检查 + 前端 13 个请求的串行瀑布。

### 3. 采集过程中实际复现 MySQL 1038

`SELECT ... ORDER BY LENGTH(parsed_students) DESC` 触发 `1038 Out of sort memory`：
对 JSON 列的 ORDER BY 表达式会把整个 JSON 值放进排序缓冲区（最大包 8MB）。这与
`teacher_scoring.py` 中"不能直接 select BizLocalExamPackage 配合排序"的既有注释一致，
再次印证第 3 步拆表的必要性。

### 4. 前端基线（待人工采集，约 2 分钟）

打开系统 → F12 → Network → 勾选 Disable cache，依次点击四个菜单各一次，记录：

- [ ] 阅卷标准管理：请求数（估算 13）、瀑布总耗时、最大 payload
- [ ] 试阅：同上
- [ ] 评阅：同上（另记 /grading-tasks 的 Waiting 时间，预期 ≈1.8s 以上）
- [ ] 查看评阅结果（任一任务子菜单）：/results-data 的 Content Download（预期 ≈110ms 以上）

第 7 步复测时对照以上数字与后端本报告。
