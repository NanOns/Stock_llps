# Stock A × Tushare Pro V2 分阶段开发实施计划书（V3.2）

> **文档版本**：V3.2（`REVISED_20261225_V3_2_SWARM_AUDIT_CLOSED`｜对齐 `PRD / TDD FINAL V3.2` 与 `.agents/rules/pro-v2-isolation.md`，全面闭合四路 Swarm 零信任交叉审计全部 9 P0 / 16 P1 / 8 P2 与 20 项模糊条款，并落实用户拍板的三大推荐口径：`score_price_base` 17:20 纯 W1 锁死、终态 `score_flow / FULL_4D` 主榜统一 W3 09:05 结算且 `EVENING_2110` 物理禁读 W3 字段、`amount_ma20` 严格不含今日；文档 `V3.2` 对应物理 Schema 契约版本 `'v3.0'`（旧基线统一 `'v2.7'`）；工作区 10 个旧草稿已归档清理至 `G:/codex_tmp/v3_draft_backup_20261225/`｜严守 A07/G3 授权边界：本计划 `NEXT` 仅标明施工队列，**不构成**对清理旧湖、真实采集或 Stage 3 全量初始化的自动放行授权）  
> **编制日期**：2026-12-25  
> **目标分支**：`feat/tushare-pro-v2`（完全独立分支，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **目标数据库**：独立新库 `127.0.0.1:5432/stock_a_v2`（schema `stock`，属主 `stock_a`，原生无前缀表，前向迁移 `0001–0005...`）  
> **目标数据湖**：`G:/Stock_A_Data/lake/`（纯正式数据，`pro_v2.lake_root`；退役基线 5 表后真实分配块稳态目标 `≤ 6–8 GB`，全量重建峰值 `≤ 11 GB`）；运行临时工作区 `G:/Stock_A_Data/work_tmp/`（`pro_v2.work_root`）  
> **代码规模原则**：遵循 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`）与 `GEMINI.md` §5/§6（路由与查询分离、阈值集中 `thresholds.py`、零旧入口兼容壳）；外置测试置于 `G:\codex_tmp\test_temp\Stock A\` 不入 Git

---

## 0. 已锁定权威基准与 V3.2 定案口径

### 0.1 唯一权威文档与环境基准
1. **PRD 终稿（FINAL V3.2）**：`G:\codex work\Stock A\docs\requirements\Tushare_Pro_V2_产品需求.md`
2. **TDD 终稿（FINAL V3.2）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_技术详细设计.md`
3. **分支隔离与硬门禁规则**：`G:\codex work\Stock A\.agents\rules\pro-v2-isolation.md`（已同步 V3.2 口径）
4. **T1 账号连通实测档案（39 探测 PASS）**：`G:\codex_tmp\test_temp\Stock A\t1_probe_result_20261223.json`（保留本账号实测证据，不推断永久权限，失权仅降级依赖项）。
5. **长期开发质量与独立验收规范**：`G:\codex work\Stock A\docs\design\Stock_A_开发与独立验收通用清单_含双端提示词.md`（同步 `AGENTS.md` A30 与 `GEMINI.md` §7，全程强制生效）。
6. **凭据与隔离**：`config/private/tushare.credentials.json` 不入 Git；PG 强校验 `SELECT current_database() = 'stock_a_v2'`；彻底取消 `akshare`。

### 0.2 已由用户拍板的核心口径（截至 2026-12-25 V3.2 Swarm 交叉审计终审定案）
1. **估值 5 年分位并列算法**：仅 `PE_TTM / PB / dv_ttm` 算 5 年中秩分位 `(小于数 + 0.5 × 等于数) / 总数`（**先保留最近 1,250 根 `ACTUAL` 原始窗口含非正/空值占位，再在窗内滤正值**，有效 `< 250` 置空，负 PE/PB 不给低估分位，股息率零值单标）；`PS_TTM / 市值 / 换手` 仅展示原值。
2. **因子分期范围与去重**：M6 先完成声明式因子框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环上线；Tushare `doc_id=486` 其余 **202 项具名公开因子**作为后续按需扩展池分批补齐（`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`）。
3. **温度计、财报与龙虎/北向口径**：温度计 6 维冻结等权（切换前 EOD 5 / FULL 6，切换后 EOD 4 / FULL 5，缺维置 `UNKNOWN` 不重权），250 日中秩分位（全历史重算，废除 310 会话截窗）；`ALG-26` 趋势轴（`399317.SZ`）、宽度轴（`MKT-02`）与压力轴保持冻结，**参与轴正式拍板升级为管道 A（`ACTUAL` 序列）沪深三板研究总体（非退市整理期）的 `amount_ratio20` 中位数（M 类升级，废除 `D0_SESSION_R2`，不再与旧 `d0_amr20` 做 Parity 对照；`amount_ma20` 严格不含今日前 20 根 `ACTUAL` 均额）**；成交额先按日求三板总成交额再取 20 会话均值并取 250 日分位；北向仅展示净流入不展示占比并接 `#32 hk_trade_cal`；预告正基数下限 `>= 30%` 命中高增长、快报优先、首页按 `(prev_open_date, T]` 涵盖周末；折价大宗 30 日与回购 90 日统一自然日（含当日）；龙虎榜 1D 机构净买按 **5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔 `side`）去重**。
4. **正常使用必保能力与务实边界**：完整支持断档日更、跨年连续更新与单源某交易日缺失补齐（按真实依赖滚动窗口传播，如资金流 `D..D+19`、两融重算轻量温度计全历史；历史补缺仅刷新派生表与当日 `ACTIVE` 观察池，不静默覆写历史 `watch_daily_track`）；直接以 `ts_code` 为主键；**不从老库 `stock_a` 导入数据**；仅入观察池冻结入池价与理由；历史静默错误走区间重刷或重新初始化；跨物理 Schema 契约升级（`'v2.7'` → `'v3.0'`）严禁硬链接复用旧契约历史年份。
5. **【V3.2 交叉审计终审锁定的 7 项核心口径（含三大推荐拍板）】**：
   - **纯 W1 17:20 锁死 + W3 09:05 终态主榜分轨（`AUDIT-P0-05/06`）**：`score_price_base` 行业动量项固定用无指数依赖的 `sw_l2_rs20_pct`，实现真正的 17:20 一次锁死、绝不被 18:00 `399317.SZ` 复探或晚间 W2/W4/W3 改写；终态 `score_flow` 与四维全齐主榜 `composite_score / composite_rank` **统一在次晨 W3 09:05 结算**（W3 未到前全市场含非两融均不结算终态 `score_flow`，杜绝非两融小盘股 21:00 抢跑）；`EVENING_2110` 物理禁止读取含 W3 字段；
   - **双榜分离 + 统一未知风险扣分（`V3-P0-04 / AUDIT-P0-03`）**：`daily_cross_section` 显式落盘 `score_safety`；纯 W1 `score_safety_tech` 与全维 `score_safety` 均统一采用先合成再截断的半额未知扣分公式（含 `overextended: 12.5`）；`ALL_UNKNOWN` 或基本面适用灯已核数 `== 0` 时 `score_safety = NULL` 且 `bit1 = 0`，严禁混入 `FULL_4D` 主榜；`LOW_RISK` 强制 `unknown_risk_count == 0` 且零基本面重雷（不达门槛 `rank = NULL`）；
   - **L1/L2 全历史同日相对收益递推自定义 RRG + L3 基础保留（`V3-P0-02 / AUDIT-P0-02 / P1-08`）**：废除 120 日冷启动，L1/L2 全历史递推采用同日相对收益递推 $RS_s(t) = RS_s(t_{\text{prev}}) \times \frac{1+r_s(t)}{1+r_B(t)}$（缺 1–5 日不断段零漂移，连续缺 `> 5` 日断段重置），精确预热第 60/70/74 合格观察；L3 仅保留基础指标、资金、估值与涨停共性（RRG 与双轨主线分恒置 `NULL`）；
   - **申万 PIT 左闭右开 + 停牌 0% 持平每日再平衡净值 + 五分母互斥（`V3-P0-03`）**：全链统一规范函数 `in_date <= T < out_date`（同日换行业仅归新行业），停牌按 `0%` 持平估值计入每日再平衡等权净值，五分母互斥优先级 `conflict > active > suspended > missing`（冲突股截面 `sw_l*_code = NULL` 且绝不剥离分母）；
   - **量价原语与按需 K 线精度硬化（`V3-P0-01 / P1-03/04/05 / AUDIT-P0-04`）**：`amount_ma20` 严格不含今日、`pos60` 锁 `[0,1]` 60 日箱体、CLV 改 `RAW` 整数分计算防 HFQ 84.2% 浮点翻转、`BOX_SUPPORT` 严格取不含 `T` 日前 20/60 根 `ACTUAL` 消除死分支、缺口加浮点容差防 19% 除权幽灵缺口、`severe_drop` 映射 `NO_LIMIT -> FALSE`、`high_vol_stall` 锁 Kleene 三态 AND；
   - **观察池 `0005` 存量清洗与纯日轨闭环（`V3-P0-06 / AUDIT-P0-07`）**：`0005` 先只读盘点存量、清洗旧脏掩码并将零掩码存量行设 `'UNEVALUATED'`、保全全部 `watch_id`/日轨/笔记与兼容 `episode_id`、同步扩展 `0004` 有限值 CHECK 覆盖 `current_drawdown_hfq`；历史回看严格纯日轨投影；实时只批写 `ACTIVE`，历史纠错走受控内部 Service/CLI 入口（保持 33 个 HTTP 端点）；写死退出 5 项精确边界；
   - **Stage 2 后置 6 项门禁原子化与 `job_runs` CHECK 扩展（`V3-P0-09 / AUDIT-P0-01`）**：`0005` 扩展 `job_runs.status` CHECK 放行 `'VERIFYING_GATE'`（并增覆盖起止日列、`jobs/recover` 收尸支持与一致性 CHECK）；严禁 6 项门禁全通过前写 `SUCCESS`，门禁全通过后再原子写 `SUCCESS` 并绑定 `schema_contract_version='v3.0'`、`gate_verified=TRUE`；G3 拒绝消费旧 `'v2.7'` `SUCCESS`；三分层举证（短窗实采精确双向键集 + ≥5 行业×≥80 日合成算例 + 5,500×1,500 满载压测）。
6. **【V3 战略定案】择优采用 + 现代升级与前端后置**：
   - 正式退役提交基线 **5 张旧派生表**（`d1_structure_anchors / d2_episode_state / stock_near_miss / r03_frozen_baskets / stock_radar_events`，另废弃 2 张未发布草稿 `r03_birth_baskets / r03_basket_daily_state`），停止承诺旧 `R03` 固定出生篮子留存/收益与逐股 LOO “同业确认”；
   - 全新 RRG 图形、新版首页模块与新版选股视觉维持后置至 Phase 5，Batch 6 仅保障 API V3 对齐与既有前端页面兼容可用。

---

## 1. 全局进度总控看板（里程碑视图 + Phase 映射）

### 1.1 可见交付阶梯

| 可见交付里程碑 | 对应工作项 | 累计能做什么 | 仍不能宣称什么 |
| :--- | :---: | :--- | :--- |
| **M1 基础可靠** | `01–05` | 31+1 接口采集、分页、断点恢复、原子发布、双坐标价格与周月 K 线无丢数 | 全市场数据齐备 |
| **M2 首个页面闭环** | `06–09` | 空湖→初始化→一键补日→切日→K 线与基础画像→重启读回 | 全市场研究完成 |
| **M3 现代研究主干（V3.2）** | `10–19`（经 Batch 5 升级） | 权威涨停共性与 `limit_daily_status` + 申万 PIT L1/L2 同日相对收益自定义 RRG + 五维量价风控灯 + 双榜分离透明综合评分 + 按需 K 线注解，5,500×1,500 满载达标 | 全历史数据与回测闭环 |
| **M4 新数据可解释** | `20–24` | 财报 PIT/F-Score/SUE/Sloan/`FUND_CHANGE`、资金/龙虎/两融、五灯三正向、双轨温度计/`ALG-26` | 长期样本外收益验证 |
| **M5 可连续复盘** | `25–29` | 断档/跨年/补缺滚动传播、8 域增量、观察池统一生命周期（0005 解耦 D2）、Stage 3 无长锁断点与 5 年初始化 | 已验证交易净收益 |
| **M6 因子与回测闭环** | `30–35` | `SIGNAL_STATS`（日期平权+匹配对照）+ 4 套共振模板 + 声明式因子框架 + `decision_at` 合同 + 15 项裁判回测 + `AGY_V4/Astra V4` 7 项验法 | 202 因子全量扩展（按需分批） |
| **M7 全页验收与可控退场** | `36–38` | 19 能力族 / 33 端点与 8 主导航浏览器验收、轻量个人资产恢复；获 G1 批复后退场老 `dev` 代码 | 自动授权改库名或切生产 |

### 1.2 Phase 0–6 全局状态总控看板

> **状态枚举**：`TODO`｜`IN_PROGRESS`｜`PARTIAL`｜`REWORK_REQUIRED`｜`SELF_TESTED`｜`LOCAL_AUDIT_PASS`｜`BLOCKED`｜`SUPERSEDED_BY_V3_ARCH`

| 阶段 | 映射工作项 | 核心目标 | 当前状态 | 放行红线（Hard Gate） | 回执文件 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| **Phase 0** | `01` | 环境、守卫、配置、迁移 `0001–0004` 与底座 | `LOCAL_AUDIT_PASS` | Batch 1 已闭合底层硬化与共享库清理 | `RESULT_V2_REWORK_B1.md` |
| **Phase 1** | `01–05` | 31+1 接口采集、快照发布、DuckDB 游标池、断点续传、基础底座与 K 线 | **`PARTIAL`（B1 已 PASS；剩 B5 契约切换/免重复清洗与 B7 回归）** | Batch 5 闭合 V3 契约排他切换与同契约 `UPSERT_DATES` 免父分区重复 `sanitize_df`（`P1-06`）；Batch 7 闭合回归 | `RESULT_V2_REWORK_B1.md` |
| **Phase 1.5** | `06–09` | V2 独立启动、基础路由、价格双管道与原子特征、W0/W1 最小闭环 | **`REWORK_REQUIRED`（B1/B2/B4 已修大部分；待 B5 瘦身/三类窗口真增量与 B6 API 接线）** | Batch 5 去除 `D0_SESSION_R2`、完成三类窗口等价与 5,500×1,500 满载压测；Batch 6 闭合 API/前端接线 | `RESULT_V2_REWORK_B4.md` |
| **Phase 2（V3.2 升级）** | `10–19` | 权威涨停共性 + `limit_daily_status` + **申万 PIT L1/L2 自定义 RRG + 双榜分离综合评分与量价风控灯 + 按需 K 线注解** + **【新 G2】** | **`IN_PROGRESS`（V3.2 文档已闭合、工作区草稿已清，待启动 Batch 5）** | **【新 G2】** 清退旧移植代码与基线 5 表；三大新引擎独立手算/变异/防泄漏 PASS（含 ≥5 行业 × ≥80 日算例）；5,500×1,500 全量目标 ≤ 30s、单日目标 ≤ 2s、进程树峰值内存 ≤ 2.5 GB | 待 `RESULT_V2_REWORK_B5.md` |
| **Phase 3** | `20–29` | 财报 PIT、资金/两融/龙虎榜、五灯三正向、双轨温度计、**观察池统一生命周期（迁移 `0005`）**、五波段调度、Stage 2/3 **【G3】** | **`PARTIAL`（B3/B4 已 `LOCAL_AUDIT_PASS`；G3 Stage 3 冻结待 B5–B7 收口）** | **【G3 冻结】** Batch 5 闭合 M4 向量化增量（废除 `coalesce` 留旧值）、补缺传播与观察池 `0005`；Batch 6/7 闭合 API/回归与新 `v3.0` Stage 2 后置门禁体检 PASS 后请示放行 Stage 3 | `RESULT_V2_REWORK_B3.md` / `B4.md` |
| **Phase 4** | `30–35` | **`SIGNAL_STATS`（日期平权+匹配对照）与 4 套现代共振模板**、`decision_at` 合同、声明式因子注册表、15 项裁判回测、`AGY_V4 / Astra V4` 7 项验法 | **`BLOCKED`（冻结待 Batch 5–7 收口）** | 须先完成 Batch 5–7 并通过新 `v3.0` Stage 2 验收 | `RESULT_V2_P4.md` |
| **Phase 5** | `36–37` | 19 能力族 / 33 端点全方法与 8 主导航（含后置新 UI 模块）、轻量个人资产恢复、T6 1920×1080 浏览器验收 | `TODO` | 33 端点全通；V2 前端运行路径 0 旧路由引用；T6 浏览器与备份恢复演练 PASS | `RESULT_V2_P5.md` |
| **Phase 6** | `38` | 按保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由 | `TODO` | **【G1】** 须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）；AST 0 死链、守卫全绿 | `RESULT_V2_P6.md` |

---

## 2. 工作项 01–38 细粒度追踪（同步 V3.2 裁决）

> **说明**：下表记录 `01–38` 的现行目标与状态；当前唯一活跃施工队列以 **§2.2 重整后 Batch 1–7 作战表**为准（注：B1–B4 的历史 `LOCAL_AUDIT_PASS` 仅代表原范围记录，凡受 V3 架构改动触及的保留语义均在 B5–B7 新链独立复验）。

| 项 | 前置依赖 | 当前状态 | V3.2 现行核心工作 | 独立通过条件与 V3.2 变更说明 |
| :-: | :---: | :---: | :--- | :--- |
| **01–05** | 已有 | `LOCAL_AUDIT_PASS`（B1 闭合；余 `P1-06` 与契约切换归 B5） | 配置解耦、前向迁移 `0001–0004`、31+1 接口采集清洗硬化、断点续传、原子发布与周/月 K 线 | B1 反例与申万下钻/周月 K PASS；B5 补跨契约禁止硬链旧年 + 同契约 `UPSERT_DATES` 免父分区重复 `sanitize_df` |
| **06** | `04, 05` | `PARTIAL`（待 B6 接线收口） | V2 独立启动、基础路由与前端顶栏/K 线/诊断框架 | B6 闭合 `get_status/catalog/jobs`、`TopBar` 绿灯、残缺周月 K 禁绘蜡烛与分页/轮询修复 |
| **07–08** | `05` | `IN_PROGRESS`（B5 瘦身+三类窗口等价+加速） | **V3.2 精简**：废除 `D0_SESSION_R2` 第三管道与旧 Seed/D2 门；统一 `RAW` 整数分 `clv ∈ [0,1]`、`amount_ma20` 不含今日、`pos60` 锁 `[0,1]` 箱体、全链唯一左闭右开 PIT 成员函数 `resolve_sw_pit_membership`、Numba BIT 5 年估值中秩分位（先保留前 1,249 `ACTUAL` 原始窗再滤正值）、`RPS5/20/60/120`、`ma20_slope_atr` 与落选原因 | 择优摘取核验通过的 BIT 与 `sanitize_df` 优化；验停牌 30/80 日、CLV 0.40 临界、跨年、重启、补日与合法缺口逐列等价 + 5,500×1,500 满载达标 |
| **09** | `03, 06, 08` | `LOCAL_AUDIT_PASS`（B4 闭合调度；B5 补真增量与传播） | W0/W1 顺序与 `suspend_d` 守卫、断档升序推进、`wave_source_status` 缺口补齐 | B4 闭合调度正确性；B5 废除 2,300d 伪增量与固定 265d/310d 截窗，改按三类窗口精确前态 + 补缺滚动窗口传播 |
| **10–11** | `05, 07` | `IN_PROGRESS`（B2 修正；B5 轻量化 + `limit_daily_status`） | 权威 `stk_limit` 四态/3 制度（2026-07-06 主板 ST 10%）/连板梯队 + 轻量化 `limit_events` 出生表（删 14 列）+ **`limit_daily_status` 极轻日级四态证据**（去跨年回写，改有界 DuckDB 按需联查，默认 `as_of_date = trade_date`） | 保留 B2 新股 `ordinal`/哨兵限价/`excluded_st`；B5 新建精简 `_numba_limit_core.py` 并落 `limit_daily_status`；B6 验 T+20/T+21/缺价/MFE/MAE/MDD/再板三态与冷暖性能 |
| **12–13** | `08, 10` | **`IN_PROGRESS`（V3.2 自定义 RRG 轮动引擎）** | **替代旧 R03 Rotation/冻结篮子/逐股 LOO**：构建 `sector_rrg_engine.py`（申万 PIT 左闭右开五分母互斥 + 每日再平衡停牌 0% 持平净值 + **L1/L2 全历史同日相对收益自定义 RRG** + L3 基础指标[RRG 与双轨分恒 `NULL`] + 双轨主线分 `sector_price_strength / sector_strength_score` + Top1 成交额集中度防独狼惩罚） | **独立足量合成算例（≥5 行业 × ≥80 日）**验第 59/60、69/70、73/74 合格观察、缺 1–5 日 0 漂移与连续缺 6 日断段、稳健横截面标准化、四象限、隔离变异、未来截断零泄漏；5,500×1,500 行业递推待测目标 `< 0.2s` |
| **14** | `11–13` | `PARTIAL`（B2 修正；B5/B6 联调） | 申万行业分制度涨停共性（`commonality_lift`）与跨日演化（含/不含 ST 双口径，保留全退潮行业），对接 `/sectors/board` 与 `/limit-up/board`（支持 `sector_level`） | 同家数不同成员演化、剔 ST 重算、全退潮行业保留、按需 T+1..30 有界联查全链对账 PASS |
| **15–18** | `08, 12–14` | **`SUPERSEDED_BY_V3_ARCH`（B5 新引擎平替）** | **物理退役基线 5 张旧表与旧移植源码**；**平替落地**：① `scoring_engine.py`（5 维量价风控灯[RAW 整数分 `clv ∈ [0,1]`、`severe_drop` 三态 OR、`high_vol_stall` Kleene AND] + 17:20 锁死 `score_price_base` + W3 09:05 统一结算终态 `score_flow / FULL_4D` 主榜 + 统一半额未知扣分与 `ALL_UNKNOWN` 拦截 + 金融/非金融组校准 + 5 套预设）；② `kline_structure_annotator.py`（独立于 `limit` 的最近 250 日 K 按需纯函数注解，不含 `T` 日前 20/60 箱体与浮点容差缺口，0 落盘） | 新评分与按需 K 线注解均通过 A30 独立手算反例（含平顶 `[9,10,10,9,8]`、不含 `T` 日箱体跌破、10 转 3 无 1-ULP 假缺口、缺数/全未知不入主榜）+ 隔离变异 + 未来截断零泄漏 |
| **19** | `10–18` | **`IN_PROGRESS`（升级为新 G2 门禁）** | **【新硬门禁 G2】** 核心保留项对账 + V3.2 三大新引擎与 0005 观察池独立手算/变异/防泄漏 + 5,500×1,500 全市场满载实测验收 | 随 Batch 5 + Batch 7 收口完成并签发 `LOCAL_AUDIT_PASS` |
| **20–24** | `02, 05, 10` | `LOCAL_AUDIT_PASS`（B3 闭合；B5 补 M4 增量/回填修复） | 财报 PIT / `FUND_CHANGE`（内化） / F-Score / SUE / Sloan、资金/两融/龙虎榜 5 键去重/大宗、五灯三正向、双轨温度计/`ALG-26`（参与轴升级三板 `amount_ratio20` 且全历史重算，内化 `market_presentation`） | B3 6 项 P0 闭合；B5 闭合 M4 向量化增量（`P0-24`）、同覆盖成交额分母与按 `wave_source_status` 废除行业回填 `coalesce` 留旧值、温度计全历史重算 |
| **25** | `09, 19, 24` | `IN_PROGRESS`（B5 重构 5 步线性 DAG） | 5 步纯向量化线性计算 DAG（含 Step 1→5 显式落盘/父快照局部重算契约、严格无环）与三类窗口真增量 | 5,500×1,500 全量目标 ≤ 30s、单日增量目标 ≤ 2s、断档/停牌 30&80 日/跨年与全量 100% 逐列等价 |
| **26** | `23, 25` | `IN_PROGRESS`（B4 闭合基础；B5 迁移 `0005` 与批写） | **观察池统一生命周期升级**：前向迁移 `0005`（存量盘点与脏掩码清洗、保全 `watch_id`/兼容 `episode_id`、位图子集 CHECK、`UNEVALUATED` 双表、`current_drawdown_hfq` 扩 `0004` 有限值 CHECK、`synced_snapshot_seq`、`job_runs` 扩 `'VERIFYING_GATE'`）、纯日轨历史投影禁回退主表、实时仅批写 `ACTIVE`（`P1-34b`）与受控内部 CLI/Service 纠错分离 | 保留 B4 成果；通过存量脏掩码迁移测试、5 类退出边界反例（-12.5% 当前回撤、拆股/缺价免疫、停牌到期 `exit_hfq_close=NULL`、`holding_sessions=0`、手工永不自动退出）与纯日轨零穿越回归 |
| **27** | `25, 26` | `LOCAL_AUDIT_PASS`（B4 闭合；B5 切新 DAG 与传播） | 五波段调度、W2/W4/W3 发布截止窗、8 域增量、计划预览/取消/恢复（含 `'VERIFYING_GATE'`）与单源补缺滚动窗口传播（`P1-37a`，不静默改写历史观察池） | B4 全绿；B5 闭合单源补缺按真实滚动窗传播（资金流 `D..D+19`、两融重算全历史轻量温度计）且不触发无关全池重算 |
| **28–29** | `27` + 用户确认 | **`PARTIAL`（Stage 3 冻结待 B5–B7 与新 `'v3.0'` Stage 2 体检）** | **【硬门禁 G3】** 获用户明确放行 Batch 7 清理重跑后，执行新 `'v3.0'` Stage 2 全池短窗实采（先过 6 项精确双向键集门禁再原子写 `SUCCESS` 并绑定 `schema_contract_version='v3.0'`）→ 获 `LOCAL_AUDIT_PASS` 后请示用户放行 Stage 3（5 年全量无长锁断点初始化） | 新 `'v3.0'` Stage 2 6 项门禁 0 违例、拒绝旧 `'v2.7'` `SUCCESS`、PG 零污染 |
| **30** | `19, 25` | **`TODO`（V3.2 简化升级）** | 构建通用条件事件统计器 `SIGNAL_STATS`（事件平权 + 日期平权 `-4.5%` 基准 + 同板/同 `is_st`/同申万 L2/流通市值容差匹配对照 + 行业净值事件 + ITT/可交易子集双分母）与 **4 套现代多维共振基准模板**（强制字段级 `decision_at` 白名单） | 任意筛选条件 T0 路径、日期平权、同态匹配对照降级与字段级 `decision_at` 防波段泄漏独立手算 PASS |
| **31–35** | `20, 30` | `BLOCKED`（待 B5–B7 收口解冻） | 声明式因子注册表（含 `decision_at`、去 `D0_SESSION_R2`、行业/规模中性化 3 反例）、15 项裁判回测（全细则回归）、自动研究 7 步循环、代表性核心因子与 `AGY_V4 / Astra V4` 七项独立硬核验（202 公开因子其余按需扩展） | 15 项裁判手算会计（1,094.45 / 实际卖出日切税）、未来截断不变性、7 项 V4 独立验法与 10s 超时释资源全过 |
| **36–37** | `29, 35` | `TODO` | 19 能力族 / 33 端点全方法与 8 主导航收齐（含后置新视觉模块）、轻量个人资产备份恢复与 **T6 1920×1080 内置浏览器全页交互验收** | 33 端点对账 PASS、V2 运行路径 0 旧路由引用、0 Console Error / 0 500、断网冷启动与恢复演练 PASS |
| **38** | `37` + **G1 批准** | `TODO` | 按显式保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由，终验推送 `feat/tushare-pro-v2` | **需用户明确确认（或 `CHATGPT_AUDIT_PASS`）**；全仓 AST 0 死链、静态守卫全绿 |

### 2.1 202 项公开因子按需扩展轨道
保持原拍板口径不变：M6 先交付声明式因子框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环；Tushare `doc_id=486` 其余 202 项具名公开因子按需分批扩展（`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`），仅按需物化在研/生产因子。

### 2.2 Phase 0–3 零信任返修与 V3.2 架构重构分批作战表（Batch 1–7｜当前唯一活跃执行看板）

> 对应零信任审计报告 `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md`（**共 85 项根缺陷：30 P0 + 36 净 P1 + 19 P2**；`P1-04/08/09` 为升格别名不另计）。下表逐根逐子项精确拆分「已完成保留 / 退役核销（`SUPERSEDED_BY_V3_ARCH`）/ 保留语义承接批」，杜绝任何子项漏映射、同批重号或误随旧模块核销。

| 批次 | 当前状态 | 85 项缺陷精准映射与子项拆分口径 | 核心改造范围（V3.2 定案） | 独立放行硬门禁 |
| :-: | :---: | :--- | :--- | :--- |
| **Batch 1** | **`LOCAL_AUDIT_PASS`**（原范围保留，契约切换/再穿刺归 B5/B7） | `P0-01, 02, 03, 04, 07a, 18a(随D1退役), 29a(w1_core_freeze裁撤已闭合见B1回执), 30a`；`P1-01..03, 05, 07a(旧约束回归), 28`；`P2-01..03, 15(基础)` | 数据底座、恢复探针（绑定原写库身份）、申万 `industry_code` 下钻、维表实体键、周/月 K、锁文件、迁移 `0004`、`stock_a_v2` 脏行清理、裁撤 `w1_core_freeze` 与 `top10_holders` | 已闭合（见 `RESULT_V2_REWORK_B1.md`；远期 `ex_date` 1 项 P1 修复与 `P1-07b` 新契约再穿刺归 B7） |
| **Batch 2** | **`LOCAL_AUDIT_PASS`**（精华保留；部分拆出保留语义与 Numba 回归归 B5/B6） | **永久保留（B5 Numba 重写必过回归守卫）**：`P0-08a, 10`；`P1-10, 13a(旧核部分), 15, 17a(计算层)`；`P2-07, 16`<br/>**部分退役+保留语义转 B5/B6**：`P0-13`(R2/Priority 核销；`daily_limit_states`→`limit_daily_status` 限价四态转 B5)、`P0-14`(旧 D0/D2 核销；`ma20_slope_atr`/延伸/滞涨转 B5)、`P0-15`(旧锚回放核销；新 K 线注解 ATR/确认日/QFQ 坐标转 B5/B6)、`P0-17`(Episode/Pass 核销；单股缺行情不炸全池转 B5)、`P1-14`(旧 LOO 核销；冲突进五分母防覆盖误抬转 B5)、`P1-16a`(旧孤岛物化核销；`limit_daily_status` 转 B5，按需停牌估价/MFE/MAE/MDD/再板三态转 B6)、`P1-24a`(旧 D1 核销；新注解等号临界转 B5)、`P1-25`(旧 `TREND_CONTINUE` 核销；缺日 `prev_bar` 与 `severe_drop` 三态 OR 转 B5)<br/>**纯旧状态机核销**：`P0-09`(旧 R03 状态机核销；`MKT-02` 共同池差分已由 `MARKET_BREADTH` 独立保留), `P0-12`(纯旧 R03 出生篮子 `u0/h0` 死锁核销；涨停停牌估价唯一归 `P1-16`)；`P1-21a, 22a, 23a, 26`；`P2-08, 10, 11a` | 保留复牌/首日 `pct_chg`、新股 `ordinal` 与哨兵限价过滤、`T\d{5,6}` 退市码、`is_delisting_period` fail-closed、涨停 `excluded_st` 与共性演化；旧状态机移植源码在 B5 直接替换清退 | 已闭合原范围（见 `RESULT_V2_REWORK_B2.md`）；永久保留项与转入 B5/B6 的全部保留语义须在新链独立复验 |
| **Batch 3** | **`LOCAL_AUDIT_PASS`**（黄金保留；向量化重做须在 B5 继承复验） | `P0-19, 20, 21(叠加V3-P0-04/AUDIT-P0-03未知隔离回归), 22, 23(参与轴升级三板amount_ratio20), 29b(行业资金估值回填与8张W4详情表撤回保护，B5重做废coalesce)`；`P1-29, 30, 31a`；`P2-13, 14, 15(fund)` | 龙虎榜 1D 5 键剔 `side` + `MULTI_DAY`、分红/预告全历史 PIT、五灯真实全窗与减持 `begin_date/close_date`、回购演进流、`ALG-26` + `#32 hk_trade_cal`、行业资金估值回填与 8 张 W4 详情表撤回保护 | 已闭合（见 `RESULT_V2_REWORK_B3.md`）；B5 向量化重做时逐项回归保护 |
| **Batch 4** | **`LOCAL_AUDIT_PASS`**（黄金保留；G3 凭据版本绑定归 B5 补强） | `P0-06, 07b, 25, 26(B5补v3.0版本绑定+6项后置门禁原子写SUCCESS), 27, 28(Episode串扰核销，即时日轨/防穿越/退出幂等归B5复验)`；`P1-34a, 37b, 38, 39a`；`P2-04, 05b, 17(B5补10灯位序与子集CHECK), 18` | W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 发布截止窗、8 域增量更新器、断档升序推进、Stage 3 无长锁断点、观察池双轨与停牌展示、Stage 2 门禁框架 | 已闭合（见 `RESULT_V2_REWORK_B4.md`） |
| **Batch 5** | **`NEXT`（V3.2 重构主战批｜工作区 10 旧草稿已归档清理，干净基线开工）** | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P0-11a(R03/LOO), 16`；`P1-16b, 23b`<br/>**保留必修、承接与 Numba 回归守卫**：`P0-05(三类窗口等价), 08a/10(B2回归), 11b(涨停/共性), 13(limit_daily_status), 14(斜率/延伸/滞涨), 15(新注解引擎ATR/确认日/QFQ), 17(单股缺行情隔离), 21(未知安全隔离), 24(M4向量化增量), 26(6项后置门禁+v3.0绑定+VERIFYING_GATE), 28(纯日轨防穿越), 29b(同覆盖分母废coalesce)`；`P1-06(同契约免父重复sanitize+跨契约禁硬链), 10/15/17a(B2回归), 13b(全阈值集中thresholds.py), 14(冲突进五分母), 16c(limit_daily_status证据), 24a(新注解等号临界), 25(缺日prev_bar与severe_drop/high_vol_stall三态), 34b(仅批写ACTIVE+内部纠错分离), 37a(补缺滚动窗口传播)`；`P2-06(BIT满载与未来极端值不变), 17(10灯子集CHECK与存量清洗)` + **V3.2 全部核心项** | **工作区 10 文件前置处置已完成**：10 个旧草稿已归档备份至 `G:/codex_tmp/v3_draft_backup_20261225/` 并从工作区干净回退/移除；Batch 5 仅择优摘取经核验的 `rolling_percentiles.py` BIT 与 `sanitize_df` 类型直通优化，按 TDD §1.2 新建精简 `_numba_price_core.py`（去 D0、改左闭右开、RAW 整数分 CLV）与 `_numba_limit_core.py`（彻底剔除旧 R03/LOO/远期回写）。<br/>① **物理退役基线 5 表与旧移植 + 消除老包跨导入**：移除 `d0/d1/d2/risk_priority/radar_near_miss/profile_gates/sector_r03` 与基线 5 表；新增 `limit_daily_status`、`<snapshot_dir>/manifest.json` 与 `schema_contract_version='v3.0'` 跨契约排他切换；将 `market_presentation` 4 函数与 `fundamental.compare_reports` 内化迁入 `pro_v2/compute/` 实现 0 老包静态导入，同步修复 `thermometer_engine.py:506` 三板枚举拼错并核验 `0.8/1.2` 参与轴阈值；<br/>② **落地三大 V3.2 核心引擎**：`sector_rrg_engine.py`（左闭右开五分母互斥、每日再平衡 0% 停牌净值、L1/L2 全历史同日相对收益自定义 RRG、L3 RRG/主线分恒 `NULL`、双轨主线分与 Top1 成交额惩罚）、`scoring_engine.py`（5 维量价灯 + 17:20 锁死 `score_price_base` + W3 09:05 统一结算终态 `score_flow` 与 `FULL_4D` 主榜 + 统一半额未知扣分与 `ALL_UNKNOWN` 拦截 + 金融组校准 + 5 套预设）、`kline_structure_annotator.py`（平顶唯一极值、不含 `T` 日前 20/60 箱体、浮点容差缺口、独立于 `limit`）；<br/>③ **配套升级与过渡保护**：`thermometer_engine.py` 参与轴切三板 `amount_ratio20` 且全历史重算；前向迁移 `0005`（存量盘点与脏掩码清洗、保全 `watch_id`/兼容 `episode_id`、位图子集 CHECK、`UNEVALUATED` 双表、`current_drawdown_hfq` 扩 `0004` 有限值 CHECK、`job_runs.status` 扩 `'VERIFYING_GATE'` + 覆盖起止日列 + 一致性 CHECK、`active_snapshot` 契约版本）+ `watch_pool_engine.py`（5 类退出边界 + 纯日轨投影 + 批写 `ACTIVE` + 内部 CLI/Service 纠错）；同步切离 `watch_pool_queries.py / duckdb_reader.py` 对旧列/旧表的硬依赖（并明示 B5→B6 过渡期旧 `stock_queries / market_queries` 不可直接调用直至 B6 升级）；`pipeline_steps / wave_orchestrator / m4_materializer / stage3_init_pipeline / pilot_drill / jobs_recover` 切 5 步无环 DAG、三类窗口真增量、补缺滚动传播、废 `coalesce`、下沉 `has_verified_stage2_in_pg` 与 6 项门禁原子化 | **本机 5,500×1,500 真实满载实测目标**：全量重算 ≤ 30s、单日增量 ≤ 2s、进程树峰值 RSS ≤ 2.5 GB（硬顶 ≤ 8 GB）；三大新引擎、0005 存量脏掩码迁移、观察池与三类窗口增量（停牌 30/80 日、≥5 行业×≥80 日含缺 5/6 日与第 59/60/69/70/73/74 观察、CLV 0.40 边界、BOX_SUPPORT 跌破、未来极端值不变）全部通过 A30 独立手算 + 隔离变异 + 零泄漏 + 分域/金融二审 `LOCAL_AUDIT_PASS` |
| **Batch 6** | **`TODO`（API V3.2 升级 + 既有页面兼容修复，新视觉后置）** | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P1-21b(旧字母序), 22b(旧Priority外包络), 24b(旧D1部分)`；`P2-09a(stock_loo), 12a(旧字段部分)`<br/>**保留必修与承接**：`P0-08b, 15(新注解QFQ坐标)`；`P1-11, 12, 16a(按需路径停牌估价/MFE/MAE/MDD/再板三态), 17b(API保留全退潮行业移除count>0误滤), 18(ST未知/去500行截断/SSE日历), 19, 21c/22c(首页统一去重键与hit_reasons[]), 24c(新箱体上下沿与等号), 27, 31b, 32, 35(其余UI/路由项;alert_valid_mask已在B1/B4闭合,D2已退役), 36`；`P2-05a, 09b(limit-up/board支持sector_level默认L2), 11b, 12b(新榜单/预警/路径显式分页上限), 19` | 按 TDD §6 19 族 × 33 端点契约表升级（统一 `total_count`、`schema_contract_version`、`/stock/kline` 走信封、`/stock/profile` 保 `is_st` 三态）：`/stocks/screen`（双榜分离、未知隔离与 5 套预设）、`/market/overview`（去重键 + `hit_reasons[]` + RRG 有效旧象限切换/强榜/预警）、`/sectors/board`（L1/L2 RRG 尾迹/五分母 + L3 基础置空 RRG）、`/limit-up/board`（默认 `as_of_date = trade_date`、有界窗口 `min(as_of,T0+30)` 联查 `price_features + limit_daily_status`、取消 `LIMIT 500`、保留全退潮行业、支持 `sector_level`）、`/stock/kline`（`coord=QFQ\|RAW\|HFQ` 接按需结构注解）、`/stock/profile` & `/stock/tab`、`/watch-pool`（分列最后成交日/日轨日/快照序号/停牌基准日、支持 `request_idempotency_key`）、新增 `/diagnostics/lineage`、补齐 `/diagnostics`；修复既有前端页面 Bug 与兼容接线（含 `'VERIFYING_GATE'` 状态展示；全新 RRG/首页/选股视觉维持后置） | 33 端点字段/单位/默认防泄漏逐项对账 PASS；涨停 100+ 出生样本冷暖分页实测 PASS；`vite build` 零错；既有前端全链兼容可用 |
| **Batch 7** | **`TODO`（真回归重构 + 新 `'v3.0'` Stage 2 实采收口｜实采须遵 A07 授权）** | `P0-18b, 30b`；`P1-07b(新契约再穿刺), 13c(全阈值回归), 16d(补缺后路径更新), 20, 33, 39b`（合并复核 B1 远期 `ex_date` 1 项 P1） | 废除全部“假穿刺”测试与裸删共享库 `active_snapshot` 代码；重建覆盖 V3.2 全栈（三大新引擎 + 保留核心 + M4 + 0005 观察池 + 补缺传播 + 33 端点 + 5,500×1,500 满载）的真穿刺永久回归套件；**在获用户明确授权清理与实采后**，重跑真实 `'v3.0'` Stage 2 短窗实采（叠加 50 股小试证据）与 6 项精确双向键集门禁体检 | 永久回归 100% 绿；新 `'v3.0'` Stage 2 实采 0 违例（应成熟精准键集 + 未成熟精准状态集）、拒绝旧 `'v2.7'` `SUCCESS`、PG 异连接零污染；签发 `LOCAL_AUDIT_PASS` 后向用户汇报请示解冻 Stage 3 与 Phase 4 |

---

## 3. 全量请求下界与分段性能验收标准

> **起算日同步提醒**：`config/contracts/pro-v2-regime-calendar.json` 如调整起算日（如 `2020-01-02` 约 ~1,700 交易日），Stage 3 全量初始化前须按实际天数重校请求下界与磁盘预算。

### 3.1 全量请求可检验下界模型（Batch 4 已校准，含 `#32 hk_trade_cal`）
以 5,500 股 × 1,450 交易日作基准模型（经 Batch 4 修复 `index_daily` 区间单次拉取与 `dividend` 去双倍后校准）：按股域（三表×1 + `fina_indicator`×2 + 分红 + 十大流通 + 质押 ≈ 8×5,500 = 44,000 次）+ 逐日域（8 接口×1,450 ≈ 11,600 次）+ 维表/指数/预告快报/`#32 hk_trade_cal`（区间单次拉取）≈ **56,300 次**；单共享限流器 180 次/分钟下理想纯请求下界约 **313 分钟（5.22 小时）**（未计退市股、翻页、重试、原始合并与读回）。

### 3.2 分段性能硬验收（以下均为待本机 5,500 股 × 1,500 日真实满载实测的目标，非已实证指标；闭合 `V3-P2-01`）
- **5 年全量重算（端到端目标 ≤ 30s，与进程树峰值 RSS 同一测量口径）**：强制拆分计时并逐项实报——① 冷 JIT 首次编译耗时；② 价格双管道与 BIT 估值分位；③ 825 万股日申万 PIT 成员关联；④ 权威涨停、`limit_daily_status` 与行业共性；⑤ L1/L2 全历史 RRG 行业递推；⑥ M4 财报/资金/筹码/温度计物化；⑦ 双榜综合评分；⑧ Parquet 写出与原子发布；
- **常规单日增量（本地计算目标 ≤ 2s）**：分开网络与本地计算，分别测典型日、跨年首日、停牌 30/80 日复牌、单源补缺滚动传播（如资金流 20 日窗）与无变化早退；将同契约**「免父分区重复 `sanitize_df`」**与**「脏年读排写实际耗时」**分开实报；
- **查询（目标：首屏 ≤ 20ms / K 线含按需结构注解 ≤ 30ms / Tab ≤ 40ms / 筛选 ≤ 100ms）**：10 并发冷暖实测 P50/P95/Max/失败数；另单测 `/limit-up/board` 100+ 出生样本跨年有界路径的冷暖与分页耗时；
- **回测（目标 1–3s）**：声明样本/模式/冷暖，10s HTTP 限时中止并释资源；
- **内存与磁盘**：同一压测进程树峰值 RSS 内存目标 ≤ 2.5 GB、硬界 ≤ 8 GB（显式核算多列 float64 数组 + Arrow + 联表/排序开销）；按真实分配磁盘块计量（退役基线 5 表后稳态目标 ≤ 6–8 GB，全量重建峰值 ≤ 11 GB）。

---

## 4. 关键硬门禁（G1–G5）与独立审计交付规范

### 4.1 修订后五条硬门禁（V3.2 版，与 `.agents/rules/pro-v2-isolation.md` 100% 同步）
| 门禁 | 修订后硬规则 | 触发/放行时机 |
| :---: | :--- | :--- |
| **G1** | **禁止提前删非 `pro_v2/` 老 `dev` 代码与旧路由**：Phase 0–5 全程推进以本地独立只读子 Agent（`Gemini Helium (Medium)`）签发 `LOCAL_AUDIT_PASS` 放行；**进入 Phase 6（工作项 38）退场非 `pro_v2/` 老 `dev` 代码与旧路由前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）**（Pro V2 自身 `src/stock_a/pro_v2/` 内的 V3 架构替换不受 G1 阻碍） | Phase 6 前置 |
| **G2** | **【V3.2 升级】核心算法独立验算、防泄漏与满载性能硬门禁**：保留成熟项（A 类：离散 100%、连续 `≤ 1e-6`、估值中秩 `≤ 1e-12`，含 B 类缺陷修正确认）须经独立手算 + 关键旧核对照；V3.2 新替代项（M 类：申万 PIT L1/L2 同日相对收益自定义 RRG、双榜分离评分与未知隔离、量价五灯、按需 K 线注解、0005 观察池透明退出、升级版 `amount_ratio20` 参与轴）与 M4 须经极简独立手算反例 + 单分支隔离变异 + 未来截断/极端值篡改零泄漏 + 三类窗口增量全量逐列等价 + **5,500×1,500 真实满载实测达标** | Batch 5 / Batch 7 收口 |
| **G3** | **全量初始化与真实清理实采分段放行（严守 A07，继续冻结 Stage 3）**：保留 50 股小试证据 → 须闭合 Batch 5–7、通过 5,500×1,500 满载压测 → **经用户授权执行 Batch 7 清理重跑新 `'v3.0'` Stage 2 短窗实测**（先过 6 项精确双向键集门禁再原子写 `SUCCESS` 并绑定 `schema_contract_version='v3.0'`，拒绝旧 `'v2.7'` `SUCCESS`）并获 `LOCAL_AUDIT_PASS` → 经用户再次明确确认后方可执行 Stage 3（5 年无长锁断点全量初始化） | Batch 7 → 用户放行 → `29` |
| **G4** | **双库双分支物理隔离**：全程 100% 不碰老库 `stock_a`（**不从老库导入数据**），启动强校验当前库确为 `stock_a_v2`，外置测试严禁裸删共享库 `active_snapshot` 或残留脏数据 | 全程 |
| **G5** | **无未来函数、字段级决策时点与双坐标边界**：历史回看、按需 K 线结构、涨停按需路径（默认 `as_of_date = trade_date`）与 Phase 4 回测严守 `trade_date <= T`、`ann_date <= T` 与 `decision_at` 字段级波段白名单（`score_price_base` 纯 W1 17:20 锁死，终态 `score_flow / FULL_4D` 主榜统一 W3 09:05 结算，`EVENING_2110` 物理禁读含 W3 字段）；入观察池冻结入池价与理由；TDX GN 历史与回测物理排除；RAW 与 QFQ/HFQ 禁混用 | 全程 |

### 4.2 独立只读子 Agent 审计与诚实分母汇报纪律
1. **分域深挖与金融二审规则**：独立只读审计子 Agent（`TypeName: "research"`）固定指定 `Model: "Gemini Helium (Medium)"`，按风险域分轮深挖（达标即停不凑轮数）；**金融/数据域第 1 轮若检出 P0/P1，修复回归后必须单开第 2 轮金融专属只读全量复审；若第 2 轮仍检出 P0/P1，修复后合并进后续定点收口轮不再开第 3 轮**。
2. **诚实分母汇报**：每份双目录回执（`G:\codex work\Stock A 交付\过程资料\RESULT_*.md` 与 `G:\Google driver sync\Stock_a\RESULT_*.md`，校验字节与 SHA-256）分别按独立集合汇报——**40 项旧阶段 V3.2 裁决（15/4/14/7）、31+1 来源接口（含 `hk_trade_cal`）、19 能力族 / 33 正式端点、31 旧源码单元全路径（11 保留内化 / 20 退役）、V3.2 三大核心引擎、85 项零信任缺陷核销与子项拆账、202 具名公开因子（按需）**，绝不跨集合拼凑虚假完成率。
3. **A30 九项强制核验基线**：全面执行 `Stock_A_开发与独立验收通用清单_含双端提示词.md`（外部规则权威核验、独立手算禁自生预期、边界反例、隔离变异、未来截断/极端值防泄漏、增量全量等价、全链逐层对账、永久自动回归、测试脚本运行前强制自检），交付开头附负责人五行摘要。
