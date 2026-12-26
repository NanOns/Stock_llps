# Stock A × Tushare Pro V2 分阶段开发实施计划书（V3.2）

> **文档版本**：V3.2（`REVISED_20261226_P4_V2.2_REDLINES_CLOSED`｜对齐 `PRD / TDD FINAL V3.2`、Phase 4 专项文档 V2.2 与 `.agents/rules/pro-v2-isolation.md`；2026-12-26 同步闭合工作项 30 红线返修 `21f7ce7`、E01 设计复核 PASS、E02–E06 剩余红线与自检 S01–S05 文档修订；本计划队列**不构成**对代码开工、迁移执行、清理旧湖、真实采集或 Stage 3 全量初始化的自动放行授权，且设计复核状态与运行态 `NOT_RUN` 严格分列）  
> **修订日期**：2026-12-26  
> **目标分支**：`feat/tushare-pro-v2`（完全独立分支，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **目标数据库**：独立新库 `127.0.0.1:5432/stock_a_v2`（schema `stock`，属主 `stock_a`，原生无前缀表，前向迁移 `0001–0008...`）  
> **目标数据湖**：`G:/Stock_A_Data/lake/`（纯正式数据，`pro_v2.lake_root`；磁盘占用仅作参考观测，不设强制 `8 GB` 硬顶）；运行临时工作区 `G:/Stock_A_Data/work_tmp/`（`pro_v2.work_root`）  
> **代码规模原则**：遵循 `AGENTS.md` A04（**文件拆分唯一红线为 `3,000 行`**，严禁对 `< 3,000` 行存量代码/Vue 视图做机械拆包）与 `GEMINI.md` §5/§6（单一枚举/契约真相、零旧入口兼容壳）；外置测试置于 `G:\codex_tmp\test_temp\Stock A\` 不入 Git

---

## 0. 已锁定权威基准与 V3.2 定案口径

### 0.1 唯一权威文档与环境基准
1. **PRD 终稿（FINAL V3.2）**：`G:\codex work\Stock A\docs\requirements\Tushare_Pro_V2_产品需求.md`
2. **TDD 终稿（FINAL V3.2）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_技术详细设计.md`
3. **Phase 4（工作项 31–35）专项详细设计与实施计划（V2.2 红线清零定稿）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_Phase4_因子与回测详细设计与实施计划.md`（E01 设计复核 PASS；已闭合 E02–E06 剩余红线与自检 S01–S05 并与 PRD / TDD / 本计划 100% 同步；运行验收项当前均为 `NOT_RUN`）
4. **分支隔离与硬门禁规则**：`G:\codex work\Stock A\.agents\rules\pro-v2-isolation.md`（已同步 V3.2 口径）
5. **T1 账号连通实测档案（39 探测 PASS）**：`G:\codex_tmp\test_temp\Stock A\t1_probe_result_20261223.json`（保留本账号实测证据，不推断永久权限，失权仅降级依赖项）。
6. **长期开发质量与独立验收规范**：`G:\codex work\Stock A\docs\design\Stock_A_开发与独立验收通用清单_含双端提示词.md`（同步 `AGENTS.md` A30 与 `GEMINI.md` §7，全程强制生效）。
7. **凭据与隔离**：`config/private/tushare.credentials.json` 不入 Git；PG 强校验 `SELECT current_database() = 'stock_a_v2'`；彻底取消 `akshare`。

### 0.2 已由用户拍板的核心口径（截至 2026-12-25 V3.2 Swarm 交叉审计终审定案）
1. **估值 5 年分位并列算法**：仅 `PE_TTM / PB / dv_ttm` 算 5 年中秩分位 `(小于数 + 0.5 × 等于数) / 总数`（**先保留最近 1,250 根 `ACTUAL` 原始窗口含非正/空值占位，再在窗内滤正值**，有效 `< 250` 置空，负 PE/PB 不给低估分位，股息率零值单标）；`PS_TTM / 市值 / 换手` 仅展示原值。
2. **因子底座与原生插件路线（2026-12-26 拍板及 E01–E06 / S01–S05 终审定稿）**：彻底取消旧包适配器路线（不再写 `v4_adapter.py` 适配 `AGY_V4 / Astra V4`），全面采用**唯一原生通用插件接口**；M6 优先交付声明式因子注册与 DAG 引擎、白名单+输入版本谱系对账与事件级 `available_at` 真实溯源双层校验（废弃单凭 `published_snapshot_seq <= snapshot_seq` 签发严格 PIT）、纯因子面板 **10 维波段隔离失效缓存（含 `decision_at` 与取用二次核验）**、联合 WLS 中性化、15 项可对账裁判与四日权责现金账（含待上市红股归属同批次占名额至上市结清与最终结清日标签成熟、除权日停牌参考价）、三表分离研究账本（迁移 `0008` + 跨计划 `IN_PROGRESS` 重叠锁 + 影子入池提交原子锁）、3 个正式 HTTP 端点（含 `/stocks/screen` 全链波段约束接因子、区分业务层零写与 `snapshot_leases` 技术租约）+ 正式批跑 CLI，并以 **`CORE_5_PRO_V2`**（5 原子 + 1 复合原生插件，对齐现役 `ASSESSABLE / NO_LIMIT_REGIME` 枚举）作为全流程试金石；其余 Astra / AGY 精选、Tushare `doc_id=486` **202 项具名公开因子**与自创新维因子归入按需原生插件扩展池分批补齐（`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`）；**E06 衔接**：Phase 4 保持现役 `'v3.0'` 契约不变，在 Phase 4 之后、Stage 3 全量初始化之前单开独立变更补齐分红 `record_date / pay_date / div_listdate`（TDD §5.3 三处统一消费 `CURRENT_SCHEMA_CONTRACT_VERSION`、变更表重建、按新版契约重过 Stage 2 门禁并验齐三类证据，Stage 3 入口拒旧 `'v3.0'` 凭据），再按单独授权执行真实 Stage 3 与批跑五年实测。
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
| **M6 因子与回测闭环** | `30–35` | `SIGNAL_STATS`（日期平权+匹配对照+红线 5 卡）+ 4 套共振模板 + 通用原生因子底座与 `CORE_5_PRO_V2` + 15 项可对账裁判与四日权责现金账 + 三表分离研究账本（`0008`）+ 3 端点 + 批跑 CLI | 海量因子按需原生扩展（Astra/AGY/202 公开因子）与五年真实数据实测（待 Stage 3） |
| **M7 全页验收与可控退场** | `36–38` | 19 能力族 / 33 端点与 8 主导航浏览器验收、轻量个人资产恢复；获 G1 批复后退场老 `dev` 代码 | 自动授权改库名或切生产 |

### 1.2 Phase 0–6 全局状态总控看板

> **状态枚举**：`TODO`｜`IN_PROGRESS`｜`PARTIAL`｜`REWORK_REQUIRED`｜`SELF_TESTED`｜`LOCAL_AUDIT_PASS`｜`BLOCKED`｜`SUPERSEDED_BY_V3_ARCH`

| 阶段 | 映射工作项 | 核心目标 | 当前状态 | 放行红线（Hard Gate） | 回执文件 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| **Phase 0** | `01` | 环境、守卫、配置、迁移 `0001–0004` 与底座 | `LOCAL_AUDIT_PASS` | Batch 1 已闭合底层硬化与共享库清理 | `RESULT_V2_REWORK_B1.md` |
| **Phase 1** | `01–05` | 31+1 接口采集、快照发布、DuckDB 游标池、断点续传、基础底座与 K 线 | **`LOCAL_AUDIT_PASS`（B1/B5/B7 新契约回归与 B1 远期 `ex_date` 复核全闭合）** | Batch 5 闭合 V3 契约排他切换、`manifest.json`、免父重复清洗与 K 线结构注解；Batch 7 完成 26 表/134 列注释与远期 `ex_date` 复核及真穿刺回归 | `RESULT_V2_REWORK_B7.md` |
| **Phase 1.5** | `06–09` | V2 独立启动、基础路由、价格双管道与原子特征、W0/W1 最小闭环 | **`LOCAL_AUDIT_PASS`（B1–B7 全栈计算、增量、API 与真回归闭合）** | Batch 5 闭合双管道真增量与满载实测；Batch 6 闭合 28 端点与前端兼容；Batch 7 闭合全栈真穿刺回归与真实 Stage 2 实采验证 | `RESULT_V2_REWORK_B7.md` |
| **Phase 2（V3.2 升级）** | `10–19` | 权威涨停共性 + `limit_daily_status` + **申万 PIT L1/L2 自定义 RRG + 双榜分离综合评分与量价风控灯 + 按需 K 线注解** + **【新 G2】** | **`LOCAL_AUDIT_PASS`（B5/B6/B7 新 G2 终验与全栈回归闭合，待线上终审）** | **【新 G2】** 已清退旧移植 7 文件与基线 5 表（0 老包跨导入）；三大新引擎与保留核心全过独立手算/变异/零泄漏/真实 Stage 2 体检；5,500×1,500 复测温度计 `1.98s`、纯算 `41.67s`（含 zstd `51.24s`、体积 `2.56 GB`）、单日增量 `1.64s`、Peak RSS `6.80 GB`（≤ 8 GB 硬顶） | `RESULT_V2_REWORK_B7.md` |
| **Phase 3** | `20–29` | 财报 PIT、资金/两融/龙虎榜、五灯三正向、双轨温度计、**观察池统一生命周期（迁移 `0005`）**、五波段调度、Stage 2/3 **【G3】** | **`PARTIAL`（B3–B7 含真实 `'v3.0'` Stage 2 已 `LOCAL_AUDIT_PASS`；仅 G3 Stage 3 待用户二次授权放行）** | **【G3 Stage 3 冻结】** 真实 `'v3.0'` Stage 2 短窗实采（`2026-12-10..2026-12-24`，11 日 × 5,932 股）6 项原子门禁 6/6 全绿（`job_run_id=793`, `gate_verified=TRUE`），5 股 `fina_indicator` 比率缩放实测 `abs_err=0.0`，双域独立审计 `LOCAL_AUDIT_PASS`；**待用户明确放行 Stage 3（5 年全量初始化）与解冻 Phase 4** | `RESULT_V2_REWORK_B7.md` |
| **Phase 4** | `30–35` | **`SIGNAL_STATS` 与 4 套现代共振模板**、通用原生因子底座与 `CORE_5_PRO_V2`、15 项可对账裁判与四日权责现金账、三表分离研究账本（`0008/0009`）与 7 步防泄漏流水线、3 个正式 HTTP 端点（+`/stocks/screen` 全链波段接因子）与批跑 CLI | **`LOCAL_AUDIT_PASS`（工作项 30–35 全部闭合，全量回归 87/87 PASS + 综合只读审计 PASS；真实 `PRODUCTION` 晋级正例、E06 契约升级与 Stage 3 五年实测均为 `NOT_RUN`）** | E01 满窗正例、E02 输入版本谱系取证（原样继承/晚到修订对照）与 10 维跨波段缓存、E03 四组手算与暂不可卖红股分步结清、E04 跨计划 `IN_PROGRESS` 并发锁+影子入池提交原子锁+7 维指纹强绑定守卫（真实晋级正例 `NOT_RUN`）、E05 业务零写与零残留租约及四块分层证据全过 | `RESULT_V2_P4_STEP30.md` / `RESULT_V2_P4_31_35.md` |
| **Phase 5** | `36–37` | 19 能力族 / 33 端点全方法与 8 主导航（含后置新 UI 模块）、轻量个人资产恢复、T6 1920×1080 浏览器验收 | `TODO` | 33 端点全通；V2 前端运行路径 0 旧路由引用；T6 浏览器与备份恢复演练 PASS | `RESULT_V2_P5.md` |
| **Phase 6** | `38` | 按保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由 | `TODO` | **【G1】** 须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）；AST 0 死链、守卫全绿 | `RESULT_V2_P6.md` |

---

## 2. 工作项 01–38 细粒度追踪（同步 V3.2 裁决）

> **说明**：下表记录 `01–38` 的现行目标与状态；当前唯一活跃施工队列以 **§2.2 Phase 4（工作项 31–35）分批作战表**为准，原 Phase 0–3 Batch 1–7 已全部 `LOCAL_AUDIT_PASS` 归档于 **§2.3**。

| 项 | 前置依赖 | 当前状态 | V3.2 现行核心工作 | 独立通过条件与 V3.2 变更说明 |
| :-: | :---: | :---: | :--- | :--- |
| **01–05** | 已有 | `LOCAL_AUDIT_PASS`（B1/B5/B7 全部闭合） | 配置解耦、前向迁移 `0001–0005`、31+1 接口采集清洗硬化、断点续传、原子发布与周/月 K 线 | B1/B5 底座与契约 PASS；B7 完成新 `'v3.0'` 26 表/134 列注释与远期 `ex_date` 独立复核 PASS 及全栈真穿刺回归 |
| **06** | `04, 05` | `LOCAL_AUDIT_PASS`（B6/B7 全栈回归闭合） | V2 独立启动、基础路由与前端顶栏/K 线/诊断框架 | B6 闭合 28 端点与前端兼容；B7 在真实 `'v3.0'` Stage 2 快照上完成 10 并发暖查询 0 失败实测 |
| **07–08** | `05` | `LOCAL_AUDIT_PASS`（B5/B7 全栈回归闭合） | **V3.2 精简**：废除 `D0_SESSION_R2` 第三管道与旧 Seed/D2 门；统一 `RAW` 整数分 `clv ∈ [0,1]`、`amount_ma20` 不含今日、`pos60` 锁 `[0,1]` 箱体、全链唯一左闭右开 PIT 成员函数 `resolve_sw_pit_membership`、Numba BIT 5 年估值中秩分位（先保留前 1,249 `ACTUAL` 原始窗再滤正值）、`RPS5/20/60/120`、`ma20_slope_atr` 与落选原因 | B5 闭合核心与 200 日停牌等价；B7 在真实 Stage 2 5,932×11 实证 `ACTUAL pct_chg IS NULL = 0/61,344` 与 5,500×1,500 复测全绿 |
| **09** | `03, 06, 08` | `LOCAL_AUDIT_PASS`（B4/B5 闭合调度与真增量） | W0/W1 顺序与 `suspend_d` 守卫、断档升序推进、`wave_source_status` 缺口补齐 | B4 闭合调度正确性；B5 已闭合三类窗口精确前态、长停牌按股回溯与单源补缺滚动窗口传播 |
| **10–11** | `05, 07` | `LOCAL_AUDIT_PASS`（B2/B5 计算与落盘、B6 API 路径与冷暖分页已闭合） | 权威 `stk_limit` 四态/3 制度（2026-07-06 主板 ST 10%）/连板梯队 + 轻量化 `limit_events` 出生表（删 14 列）+ **`limit_daily_status` 极轻日级四态证据**（去跨年回写，改有界 DuckDB 按需联查，默认 `as_of_date = trade_date`） | B5 已新建 `_numba_limit_core.py` 并落 `limit_daily_status`；B6 已通过默认零泄漏、T+20 停牌估价/T+21 超龄/缺价三分离、MFE/MAE/MDD/再板三态及 120 股跨年冷暖分页实测（`cold=35.1ms, warm=66.9ms`） |
| **12–13** | `08, 10` | **`LOCAL_AUDIT_PASS`（B5 已闭合，待线上复核）** | **替代旧 R03 Rotation/冻结篮子/逐股 LOO**：构建 `sector_rrg_engine.py`（申万 PIT 左闭右开五分母互斥 + 每日再平衡停牌 0% 持平净值 + **L1/L2 全历史同日相对收益自定义 RRG** + L3 基础指标[RRG 与双轨分恒 `NULL`] + 双轨主线分 `sector_price_strength / sector_strength_score` + Top1 成交额集中度防独狼惩罚） | 已通过独立足量合成算例（≥5 行业 × ≥80 日）验第 59/60、69/70、73/74 合格观察、缺 1–5 日 0 漂移与连续缺 6 日断段、MAD 缩尾与退化 NULL、隔离变异、未来截断零泄漏与 5,500×1,500 全量实测（`6.14s`） |
| **14** | `11–13` | `LOCAL_AUDIT_PASS`（B2/B5 计算与 B6 API/前端联调闭合） | 申万行业分制度涨停共性（`commonality_lift`）与跨日演化（含/不含 ST 双口径，保留全退潮行业），对接 `/sectors/board` 与 `/limit-up/board`（支持 `sector_level`） | B5 计算与 B6 API/前端全链对账 PASS（剔 ST 排 `NULL`、全退潮行业保留、`sector_level=L1/L2/L3`、L3 11 列 RRG 恒 `NULL`、有界联查与真分页） |
| **15–18** | `08, 12–14` | **`LOCAL_AUDIT_PASS`（旧移植已清退，V3.2 平替闭合）** | **物理退役基线 5 张旧表与旧移植源码**；**平替落地**：① `scoring_engine.py`（5 维量价风控灯[RAW 整数分 `clv ∈ [0,1]`、`severe_drop` 三态 OR、`high_vol_stall` Kleene AND] + 17:20 锁死 `score_price_base` + W3 09:05 统一结算终态 `score_flow / FULL_4D` 主榜 + 统一半额未知扣分与 `ALL_UNKNOWN` 拦截 + 金融/非金融组校准 + 5 套预设）；② `kline_structure_annotator.py`（独立于 `limit` 的最近 250 日 K 按需纯函数注解，不含 `T` 日前 20/60 箱体与浮点容差缺口，0 落盘，已接入 `duckdb_reader.get_kline` 日/周/月视图） | 7 个旧移植文件与基线 5 表已物理退役；新评分与按需 K 线注解均通过 A30 独立手算反例、单分支隔离变异、零泄漏与 `get_kline` 日/周端到端穿刺实证 |
| **19** | `10–18` | **`LOCAL_AUDIT_PASS`（B5/B6/B7 新 G2 终验闭合）** | **【新硬门禁 G2】** 核心保留项对账 + V3.2 三大新引擎与 0005 观察池独立手算/变异/防泄漏 + 5,500×1,500 全市场满载实测验收 | B5 核心算法/压测 + B6 28 端点 + B7 33/33 全栈真回归与真实 `'v3.0'` Stage 2 体检全过 `LOCAL_AUDIT_PASS` |
| **20–24** | `02, 05, 10` | `LOCAL_AUDIT_PASS`（B3/B5 全部闭合） | 财报 PIT / `FUND_CHANGE`（内化） / F-Score / SUE / Sloan、资金/两融/龙虎榜 5 键去重/大宗、五灯三正向、双轨温度计/`ALG-26`（参与轴升级三板 `amount_ratio20` 且全历史重算，内化 `market_presentation`） | B3 6 项 P0 闭合；B5 已闭合 M4 向量化增量（`P0-24`）、同覆盖成交额分母、失败日保护 + 废 `coalesce` 留旧值、W4 撤回清空防硬链复活、温度计全历史重算与三板枚举修复 |
| **25** | `09, 19, 24` | `LOCAL_AUDIT_PASS`（B5 已闭合） | 5 步纯向量化线性计算 DAG（含 Step 1→5 显式落盘/父快照局部重算契约、严格无环）与三类窗口真增量 | 5,500×1,500 实测纯算 `31.17s`（含 zstd 写出 `48.09s`）、单日增量 `< 1.0s`、200 日停牌/断档/跨年与全量逐列等价 |
| **26** | `23, 25` | `LOCAL_AUDIT_PASS`（B4/B5/B6 全部闭合） | **观察池统一生命周期升级**：前向迁移 `0005`（存量盘点与脏掩码清洗、保全 `watch_id`/兼容 `episode_id`、位图子集 CHECK、`UNEVALUATED` 双表、`current_drawdown_hfq` 扩 `0004` 有限值 CHECK、`synced_snapshot_seq`、`job_runs` 扩 `'VERIFYING_GATE'`）、纯日轨历史投影禁回退主表、实时仅批写 `ACTIVE`（`P1-34b`）与受控内部 CLI/Service 纠错分离 | 真库 `stock_a_v2` 已应用 `0005` 且零污染；B6 已补齐 `schema_contract_version`、`alerts_decoded` 10 灯解码、退出规则与幂等键 API 声明、前端 `WatchPoolView` 交接字段与 `WatchlistPanel` 自选分组接入 |
| **27** | `25, 26` | `LOCAL_AUDIT_PASS`（B4/B5 闭合） | 五波段调度、W2/W4/W3 发布截止窗、8 域增量、计划预览/取消/恢复（含 `'VERIFYING_GATE'`）与单源补缺滚动窗口传播（`P1-37a`，不静默改写历史观察池） | B4/B5 全部通过；已闭合 `VERIFYING_GATE` 崩溃恢复、单源补缺按真实滚动窗传播且观察池历史严格隔离 |
| **28–29** | `27` + 用户确认 | **`PARTIAL`（Stage 2 `'v3.0'` 已 `LOCAL_AUDIT_PASS`；Stage 3 冻结待用户二次确认）** | **【硬门禁 G3】** 已按用户授权执行新 `'v3.0'` Stage 2 全池短窗实采（`2026-12-10..2026-12-24`，11 日 × 5,932 股，6 项原子门禁 6/6 全绿，`job_run_id=793`, `gate_verified=TRUE`, `v3.0`）并获 `LOCAL_AUDIT_PASS` → **待用户二次显式授权后方可执行 Stage 3（5 年全量无长锁断点初始化）** | 新 `'v3.0'` Stage 2 6 项门禁 0 违例、拒绝旧 `'v2.7'` `SUCCESS`、PG 零污染均已实证；Stage 3 严守 `user_confirmed_g3=True` |
| **30** | `19, 25` | **`LOCAL_AUDIT_PASS`（含红线 5 卡返修 `21f7ce7`，待线上终审）** | 构建通用条件事件统计器 `SIGNAL_STATS`（事件平权 + 日期平权 `-4.5%` 基准 + 同板/同 `is_st`/同申万 L2/流通市值容差匹配对照 + 行业净值事件 + ITT/可交易子集双分母 + 诚实四空态）与 **4 套现代多维共振基准模板**（字段级 `decision_at` 显式列投影 + `verify_external_events_pit`） | 已交付 `decision_contract.py`、`signal_templates.py`、`backtest_engine.py`（2,946 行）；原回归 9/9 + 红线 5 卡 6/6 + 既有底座 7/7 共 **22/22 全绿**（详见 `RESULT_V2_P4_STEP30.md` & `RESULT_V2_P4_STEP30_REDLINE_REWORK.md`） |
| **31–35** | `20, 30` | **`LOCAL_AUDIT_PASS`（Batch P4-1..P4-4 全部闭合，全量回归 87/87 PASS + 综合只读审计 PASS；真实 `PRODUCTION` 晋级正例、E06 与 Stage 3 五年实测 `NOT_RUN`）** | **废除旧包适配器**：交付 `pro_v2/factors/` 通用原生插件底座 + `CORE_5_PRO_V2`（对齐现役 `ASSESSABLE / NO_LIMIT_REGIME`）+ 输入版本谱系取证与 10 维波段隔离缓存 + 联合 WLS 中性化；`pro_v2/backtest/portfolio_sim.py` 15 项可对账裁判与四日权责现金账（含待上市红股结清）；迁移 `0008/0009` 三表分离账本 + 跨计划并发锁 + 影子入池提交原子锁 + API/CLI 共享同事务晋级守卫；3 个正式 HTTP 端点（`31/33`）+ `/stocks/screen` 全链波段接因子 + 正式批跑 CLI | 已逐项通过 E01–E05 及 S01–S04 全部独立预期、反例与隔离变异；真实 `'v3.0'` Stage 2（5,932×11）短窗业务零写入与正常/超时/异常退出零残留技术租约实测 PASS；真实晋级正例待 E06 + Stage 3 单独汇报（详见 `RESULT_V2_P4_31_35.md`） |
| **36–37** | `29, 35` | `TODO` | 19 能力族 / 33 端点全方法与 8 主导航收齐（含后置新视觉模块）、轻量个人资产备份恢复与 **T6 1920×1080 内置浏览器全页交互验收** | 33 端点对账 PASS、V2 运行路径 0 旧路由引用、0 Console Error / 0 500、断网冷启动与恢复演练 PASS |
| **38** | `37` + **G1 批准** | `TODO` | 按显式保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由，终验推送 `feat/tushare-pro-v2` | **需用户明确确认（或 `CHATGPT_AUDIT_PASS`）**；全仓 AST 0 死链、静态守卫全绿 |

### 2.1 原生插件按需扩展轨道（202 公开因子 + Astra / AGY 精选 + 自创新维）
按 2026-12-26 拍板口径执行：M6 先交付通用原生插件底座、`CORE_5_PRO_V2`（5 原子 + 1 复合基准）与完整回测/研究闭环，**彻底取消旧包适配器，不提前编写空壳桩代码**；Tushare `doc_id=486` 其余 202 项具名公开因子（`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`）及后续筛选的 Astra / AGY / 自创新维因子均按需逐批以原生插件追加至 `pro_v2/factors/plugins/`，仅按需物化在研/生产因子。

### 2.2 Phase 4（工作项 31–35）分批作战表（Batch P4-1 ~ P4-4｜当前唯一活跃施工队列）

> **说明**：各批引用 `Tushare_Pro_V2_技术详细设计.md` 与 `Tushare_Pro_V2_Phase4_因子与回测详细设计与实施计划.md` 的唯一定义。白天依托「高覆盖多年度合成快照 + 真实 `'v3.0'` Stage 2（5,932×11）短窗快照（业务层零写入，维持现役 `leased_cursor()` 技术租约保护并验零残留租约）」完成 31–35 全功能验收；**E06 独立排程**：Phase 4 维持现役 `'v3.0'` 契约不变，在 Phase 4 之后、Stage 3 之前单开分红四日期契约升级变更（TDD §5.3 三处统一消费 `CURRENT_SCHEMA_CONTRACT_VERSION`、变更表重建、按新版契约重过 Stage 2 门禁并验齐三类证据，Stage 3 入口拒旧 `'v3.0'` 凭据），再按届时单独授权执行真实 Stage 3（~5.22h 下界）与批跑五年实测。严格止损：Phase 4 收口最多 **1 轮综合只读独立审计 + 1 次定向修复复验**；设计复核状态与运行结果严格分列，运行结果统一标 `PASS / FAIL / BLOCKED / NOT_RUN`（开工前以下全部运行验收项均为 `NOT_RUN`）。

| 批次 | 工作项 | 当前状态 | 核心施工范围 | 独立放行硬门禁（引用专项 §5.2 与 TDD §3.4/§6/§8；开工前以下运行验收全为 `NOT_RUN`） |
| :-: | :-: | :---: | :--- | :--- |
| **Batch P4-1** | 31 + `CORE_5_PRO_V2` | **`LOCAL_AUDIT_PASS`**（`676fba6` + E02 返修 `c4b595f` 复核 PASS） | `schemas.py` / `thresholds.py` 单一真相扩展 → `pro_v2/factors/`（`protocol / registry / neutralizer / engine`）+ `plugins/core5.py`（5 原子 + 1 复合） | **E01（设计 PASS / 运行 PASS）**：现役 `ASSESSABLE / NO_LIMIT_REGIME` 满窗正例（20 日 2 涨停=2.0 + 复合有限值、`[0,100]` 中秩 `0/50/100`；单日换 `NO_LIMIT_REGIME/UNKNOWN` 整窗与复合置空）；**E02（冷算+缓存命中全覆 PASS）**：对照 1（版本 A `17:19:59` 原样继承通过严格 PIT）与反例 2（`17:20:01` 修订版本 B 配 A 时间与满足 `<=` 旧序号必拒；缺版本谱系必拒），另覆仅日级分流/上游更晚传播/先晚波段再 W1 缓存一致；复牌不向前补凑/`DATA_MISSING`、中性化 3 反例+风格漂移、全量/增量/断档/跨年/重启等价、≥5 项变异、Stage 2 短窗验 `WARMUP_NOT_READY` |
| **Batch P4-2** | 32（`PORTFOLIO_SIM`） | **`LOCAL_AUDIT_PASS`**（`d79e099` + E03/S02 返修 `629942a` / `544c2d2` 复核 PASS） | `pro_v2/backtest/portfolio_sim.py`：15 项可对账裁判、四账户开盘前 1a→1b 四日权责现金账（`STRICT_DIVIDEND_LEDGER` vs `SIMPLIFIED_EX_DATE_APPROX`、待上市红股同批次占名额结清、除权日停牌参考价）、按入场批次三层全分母守恒、双倍成本逐项定义、科创板严格模式近似建模、三阶段超时释资源 | **E03 & S02（PASS）**：四组黄金手算（`1,094.45`；`08-23`信号/`08-24`买/`08-25`到期对照 `1,093.90` vs 跌停延至 `08-28` 实卖 `1,094.45`；两股抢现金；`100股×10元+分红1.20+送转0.10+除权价8元→权益1,000元` 含同日只入账一次、除权日停牌参考价与卖股后在途现金股息禁买不占名额）+ **反例 E（100 股获配 10 股上市前先卖原 100 股 → 10 股同批次估值/占名额/未成交/标签未提前成熟；分别验至 `div_listdate` 卖出归 `matured_closed_delayed` 且成熟日=`div_listdate` 与样本截断归 `open_unclosed_at_end` 未结分母闭合）**；T+2 卖款禁预支、四类基准与 HAC/Bootstrap、三阶段超时释游标与租约、≥6 项变异、`CORE_5_PRO_V2` 多年度合成串联 |
| **Batch P4-3** | 33 + 34（迁移 `0008/0009` + 7 步流水线） | **`LOCAL_AUDIT_PASS`**（`f1d4788` / `544c2d2` / `171bcbb` 迁移与跨进程并发补验 PASS） | 真库应用迁移 `0008`（`factor_registry_state` + `factor_holdout_plans` + `factor_experiments` 扩展，100% 中文注释 + DB 防线）与前向修正 `0009`（恢复 `0007` 谱系）→ `experiment_store.py` + `research_pipeline.py`（`(factor_id, objective_key)` 双检已消费与 `IN_PROGRESS` 重叠跨计划窗+同事务占用+七维指纹绑定+三态恢复、自动截断门禁、最终结清日 Purge/Embargo、API/CLI 共享唯一同事务晋级守卫、持单一租约+发布共享锁+行锁原子提交 `push_shadow_watch`） | **E04 & S01（PASS；真实晋级正例 `NOT_RUN`）**：迁移 `0008/0009` 已正式落库 `stock_a_v2`，全中文注释与 DB CHECK 拦截非法 `promotion_eligible=TRUE`；合成快照验落账/影子状态/锁快照入池/幂等回滚（绝不冒标 `REAL_LAKE`）；**双 `plan_id` 部分重叠并发反例**（A 提 `IN_PROGRESS` 暂停，B 冲突拒斥不拿第二个占用）+ 跨计划重叠复用与未暴露恢复/已暴露永锁；全套防偷渡晋级拒绝反例；**影子入池提交前并发切快照与并发改影子证据两类反例**；无变更 `NO_CHANGE`；真库单事务回滚异连接零残留 |
| **Batch P4-4** | 35（3 端点 + 批跑 CLI + 收口） | **`LOCAL_AUDIT_PASS`**（四块分层验收 7/7 + 全量回归 87/87 + 综合只读审计 PASS） | `api/queries/factor_backtest_queries.py` + `api/routes/factors_backtest.py` 挂入 `router.py`（`31/33`）+ `/stocks/screen` 全链波段接因子 + 正式批跑 `cli.py` + `frontend/src/api/client.js` + 1 轮综合只读审计与双目录交付 | **E05 & S04 四块分层证据全绿（真实 `PRODUCTION` 晋级与五年实测 `NOT_RUN`）**：① OpenAPI `31/33` 盘点、`PORTFOLIO_SIM + SECTOR_RRG` `422`、四路径统一 `state / signal_state` 映射、`/stocks/screen` W1 未传预设自动降级 `PRICE_BASE`（禁套四维 `BALANCED`）/显式传 5 预设或 `exclude_any_risk_hit` 等晚波段条件 `422`/篡改 W3 不变、单分支隔离变异与既有 5 预设普通请求零退化；② Stage 2 短窗正式读取入口联调（正常与超时/异常退出均零写且 `stock.snapshot_leases=0`）；③ 合成快照 PG 写入带回滚验收；④ 正式批跑 CLI 与 `frontend/src/api/client.js` 实测；全量回归 87/87 PASS + `LOCAL_AUDIT_PASS` |

### 2.3 Phase 0–3 零信任返修与 V3.2 架构重构历史作战表（Batch 1–7｜已全部 `LOCAL_AUDIT_PASS` 归档）

> 对应零信任审计报告 `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md`（**共 85 项根缺陷：30 P0 + 36 净 P1 + 19 P2**；`P1-04/08/09` 为升格别名不另计）。下表逐根逐子项精确拆分「已完成保留 / 退役核销（`SUPERSEDED_BY_V3_ARCH`）/ 保留语义承接批」，杜绝任何子项漏映射、同批重号或误随旧模块核销。

| 批次 | 当前状态 | 85 项缺陷精准映射与子项拆分口径 | 核心改造范围（V3.2 定案） | 独立放行硬门禁 |
| :-: | :---: | :--- | :--- | :--- |
| **Batch 1** | **`LOCAL_AUDIT_PASS`**（原范围保留，契约切换/再穿刺归 B5/B7） | `P0-01, 02, 03, 04, 07a, 18a(随D1退役), 29a(w1_core_freeze裁撤已闭合见B1回执), 30a`；`P1-01..03, 05, 07a(旧约束回归), 28`；`P2-01..03, 15(基础)` | 数据底座、恢复探针（绑定原写库身份）、申万 `industry_code` 下钻、维表实体键、周/月 K、锁文件、迁移 `0004`、`stock_a_v2` 脏行清理、裁撤 `w1_core_freeze` 与 `top10_holders` | 已闭合（见 `RESULT_V2_REWORK_B1.md`；远期 `ex_date` 1 项 P1 修复与 `P1-07b` 新契约再穿刺归 B7） |
| **Batch 2** | **`LOCAL_AUDIT_PASS`**（精华保留；部分拆出保留语义与 Numba 回归归 B5/B6） | **永久保留（B5 Numba 重写必过回归守卫）**：`P0-08a, 10`；`P1-10, 13a(旧核部分), 15, 17a(计算层)`；`P2-07, 16`<br/>**部分退役+保留语义转 B5/B6**：`P0-13`(R2/Priority 核销；`daily_limit_states`→`limit_daily_status` 限价四态转 B5)、`P0-14`(旧 D0/D2 核销；`ma20_slope_atr`/延伸/滞涨转 B5)、`P0-15`(旧锚回放核销；新 K 线注解 ATR/确认日/QFQ 坐标转 B5/B6)、`P0-17`(Episode/Pass 核销；单股缺行情不炸全池转 B5)、`P1-14`(旧 LOO 核销；冲突进五分母防覆盖误抬转 B5)、`P1-16a`(旧孤岛物化核销；`limit_daily_status` 转 B5，按需停牌估价/MFE/MAE/MDD/再板三态转 B6)、`P1-24a`(旧 D1 核销；新注解等号临界转 B5)、`P1-25`(旧 `TREND_CONTINUE` 核销；缺日 `prev_bar` 与 `severe_drop` 三态 OR 转 B5)<br/>**纯旧状态机核销**：`P0-09`(旧 R03 状态机核销；`MKT-02` 共同池差分已由 `MARKET_BREADTH` 独立保留), `P0-12`(纯旧 R03 出生篮子 `u0/h0` 死锁核销；涨停停牌估价唯一归 `P1-16`)；`P1-21a, 22a, 23a, 26`；`P2-08, 10, 11a` | 保留复牌/首日 `pct_chg`、新股 `ordinal` 与哨兵限价过滤、`T\d{5,6}` 退市码、`is_delisting_period` fail-closed、涨停 `excluded_st` 与共性演化；旧状态机移植源码在 B5 直接替换清退 | 已闭合原范围（见 `RESULT_V2_REWORK_B2.md`）；永久保留项与转入 B5/B6 的全部保留语义须在新链独立复验 |
| **Batch 3** | **`LOCAL_AUDIT_PASS`**（黄金保留；向量化重做须在 B5 继承复验） | `P0-19, 20, 21(叠加V3-P0-04/AUDIT-P0-03未知隔离回归), 22, 23(参与轴升级三板amount_ratio20), 29b(行业资金估值回填与8张W4详情表撤回保护，B5重做废coalesce)`；`P1-29, 30, 31a`；`P2-13, 14, 15(fund)` | 龙虎榜 1D 5 键剔 `side` + `MULTI_DAY`、分红/预告全历史 PIT、五灯真实全窗与减持 `begin_date/close_date`、回购演进流、`ALG-26` + `#32 hk_trade_cal`、行业资金估值回填与 8 张 W4 详情表撤回保护 | 已闭合（见 `RESULT_V2_REWORK_B3.md`）；B5 向量化重做时逐项回归保护 |
| **Batch 4** | **`LOCAL_AUDIT_PASS`**（黄金保留；G3 凭据版本绑定归 B5 补强） | `P0-06, 07b, 25, 26(B5补v3.0版本绑定+6项后置门禁原子写SUCCESS), 27, 28(Episode串扰核销，即时日轨/防穿越/退出幂等归B5复验)`；`P1-34a, 37b, 38, 39a`；`P2-04, 05b, 17(B5补10灯位序与子集CHECK), 18` | W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 发布截止窗、8 域增量更新器、断档升序推进、Stage 3 无长锁断点、观察池双轨与停牌展示、Stage 2 门禁框架 | 已闭合（见 `RESULT_V2_REWORK_B4.md`） |
| **Batch 5** | **`LOCAL_AUDIT_PASS`**（`IMPLEMENTED_PENDING_REVIEW`｜R1+R2+R3 收口 0 P0/P1/P2，待线上终审） | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P0-11a(R03/LOO), 16`；`P1-16b, 23b`<br/>**保留必修、承接与 Numba 回归守卫**：`P0-05(三类窗口等价), 08a/10(B2回归), 11b(涨停/共性), 13(limit_daily_status), 14(斜率/延伸/滞涨), 15(新注解引擎ATR/确认日/QFQ), 17(单股缺行情隔离), 21(未知安全隔离), 24(M4向量化增量), 26(6项后置门禁+v3.0绑定+VERIFYING_GATE), 28(纯日轨防穿越), 29b(同覆盖分母废coalesce)`；`P1-06(同契约免父重复sanitize+跨契约禁硬链), 10/15/17a(B2回归), 13b(全阈值集中thresholds.py), 14(冲突进五分母), 16c(limit_daily_status证据), 24a(新注解等号临界), 25(缺日prev_bar与severe_drop/high_vol_stall三态), 34b(仅批写ACTIVE+内部纠错分离), 37a(补缺滚动窗口传播)`；`P2-06(BIT满载与未来极端值不变), 17(10灯子集CHECK与存量清洗)` + **V3.2 全部核心项** | 已按 V3.2 定案完整交付（见 `RESULT_V2_REWORK_B5.md`）：① 物理退役 7 个旧移植文件与基线 5 表，全 `pro_v2/` 达成 **0 老包跨导入 / 0 退役导入**；升级 `'v3.0'` 26 表契约 + `manifest.json` + 跨契约禁硬链 + 同契约免父分区重复清洗；② 落地 `sector_rrg_engine.py`、`scoring_engine.py`、`kline_structure_annotator.py`（已真接 `duckdb_reader.get_kline` 日/周/月视图）与精简 `_numba_price_core.py` / `_numba_limit_core.py` / `rolling_percentiles.py` BIT；③ 升级 `thermometer_engine.py`（三板枚举修复 + 参与轴 `amount_ratio20` 全历史重算）、真库应用前向迁移 `0005`（12 表/134 列 100% 中文注释且 PG 零污染）、`watch_pool_engine/queries`、`m4_materializer`（失败日保护 + W4 撤回清空）、5 步无环 DAG、长停牌 250 `ACTUAL` 按股补齐、下沉 `has_verified_stage2_in_pg` 与 6 项双向精确差集门禁原子化 | 外置回归 31/31 全绿（含独立手算、单分支变异、防未来泄漏、PG 单事务回滚、日/周 K 线投影、6 项门禁正反例）；5,500×1,500 满载实测：纯计算 `31.17s`（含 zstd 落盘 `48.09s`、体积 `2.62 GB`）、单日增量 `< 1.0s`、K 线注解 `1.35 ms`、Stage A Peak RSS `2.35 GB` / Stage C 全量扫描 Peak RSS `7.27 GB`（≤ 8 GB 硬顶，如实披露）；R1 双域 + R2 金融全量/工程定点 + R3 收口签发 `LOCAL_AUDIT_PASS` |
| **Batch 6** | **`LOCAL_AUDIT_PASS`**（`IMPLEMENTED_PENDING_REVIEW`｜金融 R1+R2 与工程 R1+R2 双域 0 P0/P1，待线上终审） | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P1-21b(旧字母序), 22b(旧Priority外包络), 24b(旧D1部分)`；`P2-09a(stock_loo), 12a(旧字段部分)`<br/>**保留必修与承接**：`P0-08b, 15(新注解QFQ坐标)`；`P1-11, 12, 16a(按需路径停牌估价/MFE/MAE/MDD/再板三态), 17b(API保留全退潮行业移除count>0误滤), 18(ST未知/去500行截断/SSE日历), 19, 21c/22c(首页统一去重键与hit_reasons[]), 24c(新箱体上下沿与等号), 27, 31b, 32, 35(其余UI/路由项;alert_valid_mask已在B1/B4闭合,D2已退役), 36`；`P2-05a, 09b(limit-up/board支持sector_level默认L2), 11b, 12b(新榜单/预警/路径显式分页上限), 19` | 已按 TDD §6 与 V3.2 契约完成全部 **28 个已落地 HTTP 端点**（基线 27 + 新增 `GET /api/v2/diagnostics/lineage`；另 5 个属 Phase 4 信号/因子/回测端点维持待建）与既有 Vue 3 全页兼容升级（见 `RESULT_V2_REWORK_B6.md`）：统一 `build_v2_envelope`（含 `sync=False` 异步与冲突 `ok=False` 保留）与 `total_count`；升级 `/stocks/screen`（5 套预设、`LOW_RISK` 硬门槛、`exclude_any_risk_hit` 金融适用掩码与全未知拦截、`gn_code` 仅最新日）、`/market/overview`（温度计预热、RRG 有效旧象限切换防 `UNKNOWN` 首亮、去重 `hit_reasons[]`、`PRICE_BASE_TOP` 风控一致与 `fundamental_risk_evaluated`、4 处 PIT `namechange`）、`/sectors/board`（L1/L2 RRG 尾迹/真价下钻 + L3 11 列恒 `NULL`）、`/limit-up/board`（默认 `as_of_date = trade_date` 零未来泄漏、`min(as_of,T0+30)` 有界路径、`T+20/T+21/缺价` 三分离、真分页、保留全退潮、`sector_level`）、`/stock/kline`（信封+QFQ 按需结构注解）、`/stock/profile` & `/stock/tab`（三态、`f_score_detail` 9 分项禁跨期回填、`FUND_CHANGE` 小数比率百分点、`rzye_diff` 边界不丢日、5 键龙虎榜）、`/watch-pool*` & `/watchlist`（10 灯解码/幂等键/退出规则）、`/status / catalog / diagnostics / diagnostics/lineage` 与 `server.py` 延迟加载；完成既有前端全页修复并新增 `WatchlistPanel.vue` | 外置回归 39/39 全绿（Batch 6 `7/7` + FastAPI/B5/20–24 `24/24` + B3 M4 `8/8`），含 120 股跨年有界路径冷暖分页实测（`cold=35.1ms, warm=66.9ms`）、隔离变异、OpenAPI 28 端点与前端零退役静态审计、真 PG `stock_a_v2` 单事务回滚异连接零污染；`vite build` 零错；金融 R1+R2 与工程/前端 R1+R2 双域独立审计全部签发 `LOCAL_AUDIT_PASS`（0 P0 / 0 P1） |
| **Batch 7** | **`LOCAL_AUDIT_PASS`**（`IMPLEMENTED_PENDING_REVIEW`｜R1 双域 + R2 定点收口 0 P0/P1/P2；Batch 1–7 全部 85 项缺陷本地清零，待线上终审并请示用户放行 Stage 3 与 Phase 4） | `P0-18b, 30b`；`P1-07b(新契约再穿刺), 13c(全阈值回归), 16d(补缺后路径更新), 20, 33, 39b`（合并复核 B1 远期 `ex_date` 1 项 P1） | 已完整交付（见 `RESULT_V2_REWORK_B7.md`）：① 彻底清除 27 个假穿刺/裸删共享 `active_snapshot`/退役引用旧脚本，新建 `test_pro_v2_rework_batch7_v3_full_closure.py`（T01–T10，含 `clean_top_inst` 真清洗、`SnapshotManager(UPSERT_DATES+clear_ranges)` 补缺 `D2>T0` & `D0==T0` 路径刷新、全阈值边界、强业务变异、AST 卫生守卫与真 PG 单事务回滚）；② 源码收敛 6 文件（首页突破/兜底与行业资金阈值收口 `thresholds.py`、门禁 3 排 `PRE/POST_DELISTING` 闭合真实 `851928.SI` 退市股行业边界、门禁 4 `COALESCE` 消 `NULL` 盲区与 `sector_rrg_engine` 空帧 L1/L2=`UNKNOWN`、清 `d1_anchors` 死键、统一 `market_queries` 4 处 PIT `namechange` CTE 与兜底字段、优化 `thermometer_engine` 纯 Polars 聚合与负连板防御）；③ 获用户按 A07 明确授权清理旧 `'v2.7'` 产物并执行真实 `'v3.0'` Stage 2 短窗实采（`2026-12-10..2026-12-24`，11 日 × 5,932 股，`135.03s`）及 5 股 `fina_indicator` 原始比率缩放实测（`abs_err=0.0`） | 4 套 V3.2 永久回归 **33/33 全绿（13.83s，0 跳测、0 未隔离裸删、0 退役导入）**；5,500×1,500 复测温度计 `1.98s`（提速 3.1x）、Peak RSS `6.80 GB`（降 309 MB，≤ 8 GB 硬顶）、单日增量 `1.64s`；真实 `'v3.0'` Stage 2 6 项原子门禁 6/6 零违例（`job_run_id=793`, `gate_verified=TRUE`, `v3.0`）、10 并发 API 压测 0 失败、PG 异连接零脏行；R1 域 1 金融与 R2 域 2 复核均签发 `LOCAL_AUDIT_PASS`（**B1 远期 `ex_date` 复核 PASS**）；**Stage 3 与 Phase 4 维持冻结待用户明确授权** |

---

## 3. 全量请求下界与分段性能验收标准

> **起算日同步提醒**：`config/contracts/pro-v2-regime-calendar.json` 如调整起算日（如 `2020-01-02` 约 ~1,700 交易日），Stage 3 全量初始化前须按实际天数重校请求下界与磁盘预算。

### 3.1 全量请求可检验下界模型（Batch 4 已校准，含 `#32 hk_trade_cal`）
以 5,500 股 × 1,450 交易日作基准模型（经 Batch 4 修复 `index_daily` 区间单次拉取与 `dividend` 去双倍后校准）：按股域（三表×1 + `fina_indicator`×2 + 分红 + 十大流通 + 质押 ≈ 8×5,500 = 44,000 次）+ 逐日域（8 接口×1,450 ≈ 11,600 次）+ 维表/指数/预告快报/`#32 hk_trade_cal`（区间单次拉取）≈ **56,300 次**；单共享限流器 180 次/分钟下理想纯请求下界约 **313 分钟（5.22 小时）**（未计退市股、翻页、重试、原始合并与读回）。

### 3.2 分段性能参考观测（取消强制 30s / 8 GB 硬限制｜优先成熟稳妥确定性实现）
> **2026-12-26 用户最新决定**：取消 `30s` 端到端重算与 `8 GB` Peak RSS 强制硬限制；优先采用简单、稳妥、确定性高的实现（不为极限性能引入脆弱缓存快路或复杂状态机），仍须避免明显会爆内存的写法（如 825 万行整表 `.to_dicts()`）。以下仅保留分段观测维度供压测参考：
- **5 年全量重算（观测耗时与进程树峰值 RSS，不设 30s 硬红线）**：拆分计时观测——① 冷 JIT 首次编译耗时；② 价格双管道与 BIT 估值分位；③ 825 万股日申万 PIT 成员关联；④ 权威涨停、`limit_daily_status` 与行业共性；⑤ L1/L2 全历史 RRG 行业递推；⑥ M4 财报/资金/筹码/温度计物化；⑦ 双榜综合评分；⑧ Parquet 写出与原子发布；
- **常规单日增量（分开网络与本地计算观测）**：分别测典型日、跨年首日、停牌 30/80 日复牌、单源补缺滚动传播与无变化早退；
- **查询（冷暖观测参考）**：10 并发冷暖实测 P50/P95/Max/失败数；另单测 `/limit-up/board` 100+ 出生样本跨年有界路径的冷暖与分页耗时；
- **回测（观测参考）**：声明样本/模式/冷暖，10s HTTP 限时中止并释资源；
- **内存与磁盘（观测参考，不设 8 GB 硬顶）**：压测记录进程树峰值 RSS 与真实分配磁盘块，避免明显全表 `.to_dicts()` 爆内存写法即可。

---

## 4. 关键硬门禁（G1–G5）与独立审计交付规范

### 4.1 修订后五条硬门禁（V3.2 版，与 `.agents/rules/pro-v2-isolation.md` 100% 同步）
| 门禁 | 修订后硬规则 | 触发/放行时机 |
| :---: | :--- | :--- |
| **G1** | **禁止提前删非 `pro_v2/` 老 `dev` 代码与旧路由**：Phase 0–5 全程推进以本地独立只读子 Agent（`Gemini Helium (Medium)`）签发 `LOCAL_AUDIT_PASS` 放行；**进入 Phase 6（工作项 38）退场非 `pro_v2/` 老 `dev` 代码与旧路由前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）**（Pro V2 自身 `src/stock_a/pro_v2/` 内的 V3 架构替换不受 G1 阻碍） | Phase 6 前置 |
| **G2** | **【V3.2 升级】核心算法独立验算与防泄漏硬门禁**：保留成熟项（A 类：离散 100%、连续 `≤ 1e-6`、估值中秩 `≤ 1e-12`，含 B 类缺陷修正确认）须经独立手算 + 关键旧核对照；V3.2 新替代项与 M4 须经极简独立手算反例 + 单分支隔离变异 + 未来截断/极端值篡改零泄漏 + 三类窗口增量全量逐列等价（**取消强制 30s / 8 GB 性能硬顶，优先成熟稳妥确定性实现**） | Batch 5 / Batch 7 收口 |
| **G3** | **全量初始化与真实清理实采分段放行（严守 A07，继续冻结 Stage 3；含 E06 跨契约三处统一版本衔接）**：保留 50 股小试证据 → 须闭合 Batch 5–7、通过 5,500×1,500 满载压测 → **经用户授权执行 Batch 7 清理重跑 `'v3.0'` Stage 2 短窗实测**（先过 6 项精确双向键集门禁再原子写 `SUCCESS` 并绑定实际通过的 `schema_contract_version`，拒绝旧 `'v2.7'` `SUCCESS`）并获 `LOCAL_AUDIT_PASS` → **E06 跨契约衔接（TDD §5.3 三处统一消费 `CURRENT_SCHEMA_CONTRACT_VERSION`）**：后续在 Phase 4 之后单独升级分红四日期至新契约版本（如 `'v3.1'`）时，Stage 2 门禁须对账预期契约、PG 活跃快照、`manifest.json`、经校验的 `snapshot_seq` 与严格交割必需分红日期列并记录该实际通过版本，Stage 3 入口 `has_verified_stage2_in_pg` 消费同一版本规则；放行真实 Stage 3 前须独立验齐三类证据（① 新版完整分红契约通过生成正确凭据；② 旧 `'v3.0'` 凭据不能放行新版入口；③ 新版标记配旧 manifest/错快照/缺必需分红日期不能产生可用凭据）→ 经用户再次明确确认后方可执行 Stage 3（5 年无长锁断点全量初始化），五年 CLI 回测与真实晋级仍单列 | Batch 7 →（如升级 E06 则新版 Stage 2 三类核验）→ 用户放行 → `29` |
| **G4** | **双库双分支物理隔离**：全程 100% 不碰老库 `stock_a`（**不从老库导入数据**），启动强校验当前库确为 `stock_a_v2`，外置测试严禁裸删共享库 `active_snapshot` 或残留脏数据 | 全程 |
| **G5** | **无未来函数、字段级决策时点与双坐标边界**：历史回看、按需 K 线结构、涨停按需路径（默认 `as_of_date = trade_date`）与 Phase 4 回测严守 `trade_date <= T`、`ann_date <= T` 与 `decision_at` 字段级波段白名单（`score_price_base` 纯 W1 17:20 锁死，终态 `score_flow / FULL_4D` 主榜统一 W3 09:05 结算，`EVENING_2110` 物理禁读含 W3 字段）；入观察池冻结入池价与理由；TDX GN 历史与回测物理排除；RAW 与 QFQ/HFQ 禁混用 | 全程 |

### 4.2 审计严格分级、强制止损与诚实分母汇报纪律
1. **审计严格分级与强制止损**：同一阶段最多 **1 轮综合静态审计 + 1 次定向修复验证**；修复并经全量真实上下游串联回归与前端运行态契约测试全绿后，**必须立即转入真机实跑与真实浏览器验收**，严禁无休止纸面零信任循环。单次只读排查可使用 `TypeName: "research"`（`Model: "Gemini Helium (Medium)"`）。
2. **诚实分母汇报**：每份双目录回执（`G:\codex work\Stock A 交付\过程资料\RESULT_*.md` 与 `G:\Google driver sync\Stock_a\RESULT_*.md`，校验字节与 SHA-256）分别按独立集合汇报——**40 项旧阶段 V3.2 裁决（15/4/14/7）、31+1 来源接口（含 `hk_trade_cal`）、19 能力族 / 33 正式端点、31 旧源码单元全路径（11 保留内化 / 20 退役）、V3.2 三大核心引擎、85 项零信任缺陷核销与子项拆账、202 具名公开因子（按需）**，绝不跨集合拼凑虚假完成率。
3. **A30 九项强制核验基线**：全面执行 `Stock_A_开发与独立验收通用清单_含双端提示词.md`（外部规则权威核验、独立手算禁自生预期、边界反例、隔离变异、未来截断/极端值防泄漏、增量全量等价、全链逐层对账、永久自动回归、测试脚本运行前强制自检），交付开头附负责人五行摘要。
