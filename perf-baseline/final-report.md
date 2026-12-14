# 优化总结报告（第 0-7 步全部完成）

- 完成日期: 2026-12-09
- 范围: 试阅/评阅/阅卷标准管理/查看评阅结果四页慢响应 + 浏览器 IndexedDB 退役
- 原则: 改动最小、见效最快、风险最低；数据只复制不删；每步独立上线验证

---

## 一、核心指标对比

| 指标 | 改造前 | 改造后 | 提升 | 依据 |
|---|---|---|---|---|
| 每请求 schema 元数据检查 | ≈18.3ms（任务列表）/ ≈10ms（标准）/ ≈15.8ms（结果页） | **0**（进程内幂等标记，二次调用 0.001ms） | 每请求省 10-18ms | verify_step1 回归通过 |
| `/grading-tasks` SQL（21 任务） | 逐任务 N+1：63 条查询 ≈ **1180-1735ms** | 批量聚合 3 条 ≈ **188ms**（首轮实测；不同负载下 190-850ms 波动） | ≈6 倍 | verify_step3 逐包等价 PASS |
| 评分记录 GROUP BY（每任务） | 24.7ms | **2.81ms** | 8.8 倍 | 覆盖索引 baseline-after |
| results-data 考生读取（3 秒轮询热路径） | 整列 parsed_students ≈ **88-114ms/次** | 中间表名册+单考生 ≈ **7.6-20ms/次** | ≈11 倍 | verify_read_switch 21 包等价 PASS |
| results-data 全部 21 包读路径合计 | 1590ms | 404ms | ≈4 倍 | verify_read_switch |
| 任务展开考生名册下发 | 整包 parsed_students ≈ 12MB | 名册仅学号（KB 级） | 数百倍 | studentsMeta 模式 |
| 试阅/评阅列表前端请求 | 7 请求 / 4 段串行 | 3 请求 / 1 段并发 | - | 第 2 步改造 |
| 切回已访问页面 | 白屏全量重拉 | 即时渲染 + 静默刷新 | 秒级→即时 | stale-while-revalidate |
| 浏览器存储 | IndexedDB 缓存整包（大包数百 MB，有 OOM 闪退史） | **零持久化**（v3 启动清库） | 根治 | 第 5/6 步 |

## 二、数据与存储层变化

| 变化 | 说明 |
|---|---|
| 新表 `biz_package_student` | 每考生一行（10,602 行 / 21 包全部迁移校验一致），名册免解析 JSON、单考生按需取行 |
| 双写监听 | flush 事件自动同步：注册登记、评分写回总分等所有 `parsed_students` 变更路径，同事务原子（回滚验证通过） |
| 2 个覆盖索引 | `idx_biz_local_record_package_trial_question`、`idx_biz_candidate_assignment_package_status`（均新增，不动既有索引） |
| `parsed_students` 旧列 | **原样保留**（只复制不删）；`results-data` 已切读中间表并带旧列回退；旧列下线为独立可选动作（建议观察数周后评估） |
| IndexedDB | 代码全部退役（`local-scoring-package.ts` → `scoring-package.ts`，存储函数删除），v3 启动标记一次性删历史库 |
| 备份 | 迁移前全量备份 `backup/mcp-pre-middletable-20261209.sql`（288MB） |

## 三、回归验证结果（全部通过）

| 脚本 | 内容 | 结果 |
|---|---|---|
| verify_step1.py | 三个 schema 幂等标记双调用计时 | 通过（二次 0.001ms） |
| verify_step3.py | 任务列表新旧口径 21 包逐包等价 + 计时 | PASS |
| verify_read_switch.py | 结果页读路径切换等价（名册顺序/首考生样例/requested 截断）+ 计时 | PASS |
| verify_package_students.py | 中间表全量复验 + 双写监听器 + 回滚原子性 | 通过 |
| py_compile（后端全部改动文件） | 语法检查 | 通过 |
| vue-tsc --noEmit（前端全项目） | 类型检查 | 0 错误 |
| eslint | 语义类问题 | 无新增 |

## 四、交付物清单

**后端**（`teacher_scoring.py` 均为最小原位修改；新逻辑全部独立文件）
- `app/models/exam/biz_package_student.py`（新，中间表模型）
- `app/services/package_student_store.py`（新，中间表读写 + flush 同步监听）
- `app/utils/sql_functions.py`（新，MySQL GROUP_CONCAT 自定义编译）
- `app/api/teacher_scoring.py`（schema 幂等标记 / 批量聚合 / summary 模式 / 切读 / 一行导入钩子）

**前端**
- `src/utils/scoring-package.ts`（原 local-scoring-package.ts 更名，IndexedDB 层删除）
- `WorkflowManagementPage.vue` / `PackageDetail.vue` / `GradingPlaceholder.vue` / `StudentScoreCompare.vue` / `GradingTemplatesPage.vue` / `ExamDetail.vue` / `main.ts` 等

**工具与报告**（`perf-baseline/`）
- `measure_baseline.py` + `baseline-before.md` / `baseline-after.md`
- `verify_step1.py` / `verify_step3.py` / `verify_read_switch.py` / `verify_package_students.py`
- 迁移脚本 `scripts/migrate_package_students.py`（幂等可重跑，支持 `--only 包ID`）

## 五、遗留事项

1. **人工验收（需要运行中的系统）**：按 `baseline-before.md` 第 4 节清单采集前端 Network 数据做端到端对照；并用无痕窗口全功能冒烟（上传→详情→试阅→评阅→结果→对比→复核），重点确认题干配图/作答截图显示正常。
2. **Alembic 迁移接管（原第 1b 项）**：运行时 DDL（含本次两个索引 ensure）仍存在，后续统一迁 Alembic。
3. **`parsed_students` 旧列下线**：观察数周无回退后，可评估删除（删除前再全量备份）。
4. **`teacher_scoring.py` 拆分**：1.1 万行单体按既有约定后续单独优化。
5. `grading-tasks` 的 GC 聚合耗时存在运行环境波动（190-850ms），如需进一步压缩可评估 SQL 端完成度聚合（把覆盖匹配下沉），当前收益比不高、未纳入。
