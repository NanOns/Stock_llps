# Stock A Pro V2｜Phase 4（工作项 31–35）因子与回测详细设计与实施计划（V2.2 定稿）

> **生效分支**：`feat/tushare-pro-v2`（严守 G1–G5 与双库物理隔离：唯一连接 `stock_a_v2` 与 `pro_v2.lake_root`，严禁触碰 `dev`/`main`、老库 `stock_a`、生产 `28765` 及未经授权的 Stage 3 实采）  
> **版本状态**：**V2.2 红线清零定稿版（E01 设计复核已 PASS；E02–E06 剩余红线与自检 S01–S05 全闭合，待复核后按用户指令开工）**——四份仓库主规范文档 100% 同步；当前仅完成静态设计修订，本专项全部运行时验收用例均维持 **`NOT_RUN`**（设计复核状态与运行态结果严格分列）  
> **对齐主规范**：[Tushare_Pro_V2_产品需求.md](../requirements/Tushare_Pro_V2_产品需求.md)（§4 F05/F06、§5.2）、[Tushare_Pro_V2_技术详细设计.md](Tushare_Pro_V2_技术详细设计.md)（§1.2、§3.4、§4.1、§5.3、§6、§8）、[Tushare_Pro_V2_开发实施计划.md](Tushare_Pro_V2_开发实施计划.md)（§0.2、§2.2、§4.1）  
> **前期交付基线**：工作项 30 原交付 `RESULT_V2_P4_STEP30.md` 与红线 5 卡返修 `RESULT_V2_P4_STEP30_REDLINE_REWORK.md`（提交 `21f7ce7`，外置回归 `22/22` 全绿）

---

## 1. 现役基线与已拍板范围对齐

### 1.1 现役可复用基线（已闭合，零返工）
- **波段白名单与外部事件 PIT 校验**：`src/stock_a/pro_v2/compute/decision_contract.py`（1,003 行）已闭合 6 张核心派生表 237 列五组互斥白名单、TDX GN 物理排除、北京时间截止 `resolve_decision_cutoff_at`、`verify_external_events_pit`（严格拦截晚到/缺来源证据事件）与目录/租约零 `SELECT *` 显式列投影。
- **三态声明式筛选与共振模板**：`src/stock_a/pro_v2/compute/signal_templates.py`（923 行）已闭合 Kleene 三态编译与 4 套现代共振模板。
- **通用事件统计器 `SIGNAL_STATS`**：`src/stock_a/pro_v2/compute/backtest_engine.py`（2,946 行，接近 3,000 行红线，**本轮严禁继续往该文件追加新代码**）已闭合事件/日期双平权、同态匹配对照、诚实四空态（`READY / LEGALLY_EMPTY / INSUFFICIENT_INPUT / WARMUP_NOT_READY`）、独立路径有效性分母与 10s `_DeadlineGuard`。
- **现役制度日历与分红源**：`config/contracts/pro-v2-regime-calendar.json` 已内置 `stamp_duty_halved_effective: "2023-08-28"` 与 `0.001 / 0.0005` 税率；原始层采集 `src/stock_a/pro_v2/client/tushare_fin_chip_fetcher.py` 已拉取 `record_date / pay_date / ex_date`（尚缺 `div_listdate`），派生快照 `symbol_details/dividend`（`schemas.py`）当前未投出登记日/派息日/红股上市日。
- **现役数据库与路由**：`migrations_v2/` 已应用至 `0007`（其中 `0002_pro_v2_round3_hardening.sql` 已建基础表 `stock.factor_experiments`）；`src/stock_a/pro_v2/api/router.py` 已落地 **28 个**端点，Phase 4 补齐 3 个端点后路由盘点达 `31/33`（余下 2 个个人资产备份恢复端点归 Phase 5 工作项 36）。
- **本机可用真实快照**：`'v3.0'` Stage 2 全池短窗快照（`2026-12-10..2026-12-24`，11 日 × 5,932 股，`gate_verified=TRUE`）随时可供业务层零写入的短窗联调（沿用现役 `leased_cursor()` 快照读租约保护，结束后零残留租约）与预热状态核验；Stage 3 五年全量初始化（机器纯请求下界 ~5.22 小时）留待夜间由用户单独放行挂机执行。

### 1.2 已同步落地的正式范围修订
三份主规范文档（[PRD](../requirements/Tushare_Pro_V2_产品需求.md)、[TDD](Tushare_Pro_V2_技术详细设计.md)、[总实施计划](Tushare_Pro_V2_开发实施计划.md)）已与本专项文档完成 100% 同步：
1. **彻底废除旧包适配器路线**：取消 `v4_adapter.py` 与旧 `AGY_V4 / Astra V4` 离线包 7 项适配验法；系统确立唯一原生通用插件接口，后续凡纳入系统的因子一律直接原生改造实现。
2. **先筑功能底座，暂不铺开海量因子**：首批仅真实注册并运行 **`CORE_5_PRO_V2`**（5 原子 + 1 复合原生插件）作为系统最基础的暂定可检测基准因子，端到端贯通 31–35 全流程；其余 Astra / AGY 精选、Tushare 公开 202 项及自创新维因子归入按需插件扩展池，不提前写空壳桩代码。
3. **同期打通 `/api/v2/stocks/screen` 因子消费**：在 Batch P4-4 一并接通 `POST /api/v2/stocks/screen` 对已注册原生因子的筛选与排序支持，完整闭环 PRD F05。
4. **前端独立可视化后置**：Phase 4 交付后端完整底座、3 个正式 HTTP 端点（`31/33`）、`frontend/src/api/client.js` 客户端封装与正式批跑 CLI；独立「因子实验室与回测工作台」界面留待 Phase 5（工作项 36–37）随 8 主导航与 1920×1080 浏览器验收统一交付。

---

## 2. 总体架构与模块拓扑

```mermaid
flowchart TD
    A["Pro V2 数据湖 ('v3.0' Parquet + DuckDB 游标池)"] --> B["decision_contract.py (237列波段白名单 + verify_external_events_pit)"]
    B --> C["pro_v2/factors/ (通用插件协议 + 声明式 DAG 注册表 + WLS 中性化 + 10维波段隔离缓存引擎)"]
    C0["plugins/core5.py (CORE_5_PRO_V2: 5 原子 + 1 复合)"] -.注册.-> C
    C --> D1["SIGNAL_STATS (compute/backtest_engine.py 现役复用)"]
    C --> D2["PORTFOLIO_SIM (backtest/portfolio_sim.py 15项裁判 + 权责现金账)"]
    TPL["4 套共振模板 / 筛选 DSL (signal_templates.py)"] --> D1
    TPL --> D2
    D1 --> E["7 步防泄漏研究流水线 (backtest/research_pipeline.py)"]
    D2 --> E
    E --> F["PG 三表账本 (迁移 0008: factor_registry_state + factor_holdout_plans + factor_experiments)"]
    E -.锁定同一快照租约入池.-> G["PG stock.watch_pool (entry_source='FACTOR_SIGNAL')"]
    F --> H1["交互 HTTP API (10s熔断: /backtest/run, GET/POST /factors, /stocks/screen)"]
    F --> H2["正式批跑 CLI (5年全量实测 / 多参数批量研究，无10s截断)"]
    D2 --> H1
    D2 --> H2
```

### 2.1 新增与修改文件拓扑（全文件严格 `< 3,000` 行）

| 文件路径 | 批号 | 核心职责 |
| :--- | :-: | :--- |
| `src/stock_a/pro_v2/lake/schemas.py` | P4-1 | 统一收口因子来源/阶段/窗口类型/PIT 标记/中性化状态/公司行为交割模式/回测模式/样本来源/订单拒绝原因等单一枚举（**零修改 `'v3.0'` 26 表 Parquet 契约哈希**） |
| `src/stock_a/pro_v2/compute/thresholds.py` | P4-1/2 | 集中维护中性化最小行业样本（`5`）、截面最小样本、`PORTFOLIO_SIM` 默认费率/最低佣金（`5.0` 元）/滑点/单位（`100` 股）/双倍摩擦系数/HAC 带宽/最少不重叠段等阈值常量（均支持参数覆盖） |
| `src/stock_a/pro_v2/factors/protocol.py` | P4-1 | 通用原生因子插件协议：`FactorSpec`、`FactorPlugin`、`FactorContext`（按 `decision_at` 物理裁剪的只读上下文）、`FactorPanelResult`（含 `signal_state`、`pit_wave_tag`、事件时间戳与覆盖统计） |
| `src/stock_a/pro_v2/factors/registry.py` | P4-1 | 声明式因子注册表：防重名、依赖 DAG 拓扑排序与环拒绝、递归推导最低 `decision_at` 并调 `decision_contract` 物理拦截越界与 TDX GN、规范 `formula_hash` 计算与下游依赖自动失效查询 |
| `src/stock_a/pro_v2/factors/neutralizer.py` | P4-1 | 截面预处理与行业/规模联合 WLS 中性化（TDD §8.1.4 三反例硬化）+ 分层条件排序模式 + Top-K 风格分位漂移诊断 |
| `src/stock_a/pro_v2/factors/engine.py` | P4-1 | 因子执行引擎、纯因子面板 10 维波段隔离失效缓存（含 `decision_at` 与取用二次核验）、官方日历对齐、诚实预热/空态判定与基于真实 `available_at` 溯源的事件表导出 |
| `src/stock_a/pro_v2/factors/plugins/core5.py` | P4-1 | 首批基准插件 **`CORE_5_PRO_V2`**（5 原子 + 1 复合，纯 Polars 向量化，零导入期磁盘 I/O） |
| `src/stock_a/pro_v2/backtest/portfolio_sim.py` | P4-2 | **`PORTFOLIO_SIM` 15 项严格裁判与四日权责现金账引擎**（动态读 `pro-v2-regime-calendar.json` 切税日、三层全分母守恒断言、四类基准、HAC/分块重抽、三阶段超时熔断释资源） |
| `migrations_v2/0008_pro_v2_factor_research_ledger.sql` | P4-3 | 三表分离账本前向迁移（新增 `stock.factor_registry_state`、`stock.factor_holdout_plans`，平滑扩展 `stock.factor_experiments`，100% 原生中文表/列/约束注释） |
| `src/stock_a/pro_v2/backtest/experiment_store.py` | P4-3 | PG 三表事务读写层（强校验 `stock_a_v2`、按 `(factor_id, objective_key)` 的留出窗互斥锁与三态恢复、API/CLI 共享唯一同事务 `FOR UPDATE` 晋级守卫） |
| `src/stock_a/pro_v2/backtest/research_pipeline.py` | P4-3 | 7 步防泄漏研究流水线 + 锁定单一只读快照租约的影子入池器 `push_shadow_watch` |
| `src/stock_a/pro_v2/api/queries/factor_backtest_queries.py` | P4-4 | 3 个新端点的业务查询/执行装配层 + `/stocks/screen` 已注册因子接线适配 |
| `src/stock_a/pro_v2/api/routes/factors_backtest.py` | P4-4 | FastAPI 子路由（`POST /api/v2/backtest/run`、`GET /api/v2/factors`、`POST /api/v2/factors`）并挂入 `router.py` |
| `src/stock_a/pro_v2/cli.py` | P4-4 | **正式批跑 CLI**（承担 5 年全量因子计算、批量回测与完整研究流水线，显式绑定 `snapshot_seq` 与 `oos_settlement_cutoff_date`，与 10s 交互 API 物理分离） |
| `frontend/src/api/client.js` | P4-4 | 新增 3 个端点与筛选因子参数的标准前端客户端封装 |

---

## 3. 三项核心定稿技术规格（直接决定收益、排名与晋级资格）

### 3.1 定稿一：`PORTFOLIO_SIM` 四日权责现金账、分红送转与 15 项可对账裁判规则（工作项 32）

#### A. 分红送转四日权责发生制现金账、在途权益分离与待上市红股结清（杜绝提前花股息、虚增权益与未结标签偷跑）
依据中国 A 股证券登记结算实务与 Tushare `dividend` 字段定义（`record_date / ex_date / pay_date / div_listdate`），组合账本强制拆分为四个独立账户：
- `available_cash`（**唯一可用于开盘买入的可用现金**）
- `receivable_cash_dividend`（已除权确认、但尚未至 `pay_date` 的在途应收股息：**金额于登记日确定、无股票价格敞口，计入总权益 `equity`，严禁用于买单**；即使原股票已全部卖清，在途现金股息仍保留在组合应收户直至 `pay_date` 开盘前结转，且**不占用股票持仓名额**）
- `tradable_shares`（**唯一允许当日卖出的可卖股数**）
- `pending_bonus_shares`（已除权确认、但尚未至 `div_listdate` 的待上市红股/转增股：**仍有股票价格敞口，按当日 `mark_price` 计入总权益估值以保持除权日净值连续，严禁提前卖出**）

**两种显式交割模式（绝不静默偷换）**：
1. **`STRICT_DIVIDEND_LEDGER`（严格四日权责模式——唯一具备 `PRODUCTION` 晋级资格）**：
   - 输入分红表须完整提供 `record_date, ex_date, pay_date, div_listdate, cash_div_tax, stk_div`（仅派现无送转时 `div_listdate` 可空；仅送转无派现时 `pay_date` 可空；有派现缺 `pay_date` 或有送转缺 `div_listdate` 时拒绝宣称严格模式）；
   - **`record_date` 收盘后**：按当日收盘持仓 `shares_on_record` 锁定应得现金分红 `shares_on_record * cash_div_tax`（税前口径，显式披露暂不模拟持股期差别红利税）与应得送转股 `floor(shares_on_record * stk_div)`；
   - **每日开盘前严格两步过账（先 1a 后 1b，再进撮合，覆盖同日与晚到全部情形）**：
     - **阶段 1a（除权登记过账）**：若当日为 `ex_date`，先将登记日锁定的应得现金记入 `receivable_cash_dividend`、应得红股记入 `pending_bonus_shares`（按唯一分红事件键幂等只记一次，保证除权日净值连续）；**除权日停牌特例**：若 `ex_date` 当日该股停牌（`bar_state != 'ACTUAL'`），1a 照常登记应收股息与待上市红股，但当日盯市价须调整为除权参考价 `max((prev_close - cash_div_tax) / (1 + stk_div), 0)` 并标 `MARKED_ESTIMATE`（复牌出现 `ACTUAL` 收盘后即恢复真实 `raw_close`），严禁拿未除权前收盘价重复计价导致权益虚增；
     - **阶段 1b（到期释放结转）**：随后处理当日到期的结转——凡 `pay_date == today` 从 `receivable_cash_dividend` 转入 `available_cash`；凡 `div_listdate == today` 从 `pending_bonus_shares` 转入 `tradable_shares`（若 `ex_date == pay_date` 或 `ex_date == div_listdate` 则同日仅入账一次并于开盘前生效；若晚于 `ex_date` 则在到期前严禁用于买单或卖出）。
2. **`SIMPLIFIED_EX_DATE_APPROX`（兼容现役 `'v3.0'` 派生表 `symbol_details/dividend` 的显式简化模式——物理禁止用于晋级 `PRODUCTION`）**：
   - 当仅传入缺少 `record_date / pay_date / div_listdate` 的现役 `'v3.0'` 派生分红表时，引擎强制标注 `corporate_action_mode="SIMPLIFIED_EX_DATE_APPROX"` 且 **`promotion_eligible=False`**，现役 `'v3.0'` 短窗联调按可用字段明确披露简化模式与晋级限制；完整四日权责账使用合成数据验算；
   - 即便在简化模式下仍实行**保守冻结防偷跑**：`record_date` 推定为 `prev_sse_session(ex_date)`，`ex_date` 当日 1a 记入应收与待上市户（除权日停牌同用除权参考价盯市），延迟至 `next_sse_session(ex_date)` 1b 才释放至 `available_cash` 与 `tradable_shares`。

**原可卖股已卖完、仍有待上市送转红股（`pending_bonus_shares > 0`）的唯一结清与标签成熟规则（E03 定稿）**：
- **归属与计账单位**：每笔 `filled_buys` 对应唯一一个**入场持仓批次（Position Lot）**，结清层分母严格按**入场持仓批次**计数，严禁把拆批卖出重复记成多笔结清；
- **未上市期估值与名额占用**：当原 `tradable_shares`（如 100 股）在到期收盘卖出但仍有 `pending_bonus_shares > 0`（如 10 股未上市红股）时，原可卖股卖款按规则收盘后入账、次日可用；剩余待上市红股**继续归属同一入场持仓批次**，处于未全数结清态（`PENDING_BONUS_SETTLEMENT`），按每日收盘 `mark_price` 计入总权益、**继续占用 1 个活跃持仓名额**（计入 `max_positions` 且受 `reentry_policy="REJECT_IF_HELD"` 约束），严禁提前成交或清零；
- **结清时机与分母归类**：到达 `div_listdate` 开盘前阶段 1b，该剩余红股从 `pending_bonus_shares` 转入 `tradable_shares`；因该批次原计划卖出到期日已过，引擎于 **`div_listdate` 收盘（阶段 3）** 尝试一次性全部卖出（遇停牌/收盘跌停继续顺延，适用严格模式零股一次性全卖规则）。
  - 若在样本内于 `div_listdate`（或其后顺延日）最终卖清全仓，因最终结清晚于原到期日，**整个批次归入 `matured_closed_delayed`**（绝不因原 100 股准时卖出而计入 `matured_closed_normal`）；
  - 若至样本末端 `end_date` 仍未上市或虽已上市因跌停/停牌未能卖出，**整个批次归入 `open_unclosed_at_end`**（同步输出子项 `partially_closed_pending_bonus_count` 便于透明对账）；
- **收益标签成熟日与 OOS 切分边界**：该批次的完整收益标签（合并原可卖股卖款 + 待上市红股最终卖出净额 + 对应已锁定税前现金股息）**仅在最后一笔剩余股份实际卖出清零日方告成熟**；未全数结清前标签**严禁提前成熟**，OOS Purge/Embargo 必须以该最终全部结清日为准，杜绝把仍带股票价格敞口的跨期持仓提前泄露至训练集。

#### B. 15 项严格裁判可对账硬规则（补全三层分母守恒、冲突消歧、双倍成本与科创板规则）
1. **三层全量互斥分母守恒（引擎内强断言，结清层按入场持仓批次 Position Lot 唯一计数）**：
   - 接入守恒：`raw_signals == duplicate_signals + filtered_non_research_signals + filtered_pit_invalid_signals + eligible_signals`
   - 执行守恒：`eligible_signals == filled_buys + rejected_already_held + rejected_open_limit_up + rejected_suspended + rejected_unknown_limit_or_price + rejected_max_positions + rejected_insufficient_cash + rejected_lot_or_capacity_zero + not_due_right_edge`
   - 结清守恒（按入场持仓批次计数）：`filled_buys == matured_closed_normal + matured_closed_delayed + forced_delisted_closed + open_unclosed_at_end`（其中仅卖完原可卖股但仍留待上市红股者：样本内于 `div_listdate` 或顺延日清零计 `matured_closed_delayed`，样本末端仍未清零计 `open_unclosed_at_end` 且在 `partially_closed_pending_bonus_count` 单列说明）
2. **日内四阶段严格时序与冲突消歧（E03 统一）**：
   - **阶段 1（开盘前两步过账）**：**1a** `ex_date` 除权登记入 `receivable_cash_dividend` 与 `pending_bonus_shares` → **1b** 当日到期 `pay_date` 现金转入 `available_cash`、当日到期 `div_listdate` 红股转入 `tradable_shares`；
   - **阶段 2（开盘买入撮合）**：仅动用当前 `available_cash`（**当日收盘卖出资金尚未发生，严禁提前预支给同日开盘买单**）；
     - 同股重入：默认 `reentry_policy="REJECT_IF_HELD"`（已持有且未卖出者新信号记 `rejected_already_held`）；
     - 现金竞争排序：同日待买候选按唯一确定性三键排序 **`(signal_score DESC, factor_rank ASC, ts_code ASC)`**；
     - 现金不足分配：顺序按目标预算 `min(prev_equity * target_weight, available_cash, prior_amount_capacity_cap)` 向下取整合法手数并核 `buy_notional + buy_comm + buy_slippage <= available_cash`；不足 1 最小交易单位（含低消）记 `rejected_insufficient_cash`，默认策略 `CONTINUE_NEXT_AFFORDABLE`（亦支持显式配置 `STOP_ON_FIRST_SHORTFALL`）；
   - **阶段 3（收盘卖出撮合）**：处理到期（`H=1` 为 `T+1` 开买 → `T+2` 收卖）、前期顺延及当日刚上市解冻的剩余待上市红股持仓；停牌或收盘 RAW 跌停顺延至下一交易日继续占仓占资；卖出只能动用 `tradable_shares`（若原可卖股卖完但仍有 `pending_bonus_shares > 0`，该批次继续占名额至全数卖清）；按**实际卖出日**查 `config/contracts/pro-v2-regime-calendar.json` 计印花税（`2023-08-28` 前 `0.1%`，当日及之后 `0.05%`）；卖款净额收盘后入账，自下一交易日开盘起可用；
   - **阶段 4（收盘盯市）**：`equity = available_cash + receivable_cash_dividend + sum((tradable_shares + pending_bonus_shares) * mark_price)`；停牌沿用最后合法收盘价（若当日同时为 `ex_date` 停牌则按除权参考价调整估值，绝不重复计价分红送转）并标 `MARKED_ESTIMATE`；退市 0 残值仅在显式开启 `delist_zero_stress=True` 时生效，普通缺行情/停牌绝不归零。
3. **双倍成本（`cost_multiplier=2.0`）逐项明确口径**：
   - **佣金率与最低佣金**：同步乘以 `cost_multiplier`（如 `0.0003 → 0.0006`、`5.0 元 → 10.0 元`，买卖独立计算、买佣绝不重复扣）；
   - **滑点**：`slippage_bps * cost_multiplier`（买价上浮、卖价下浮）；
   - **印花税**：**法定税率保持真实制度税率不翻倍**（`0.1% / 0.05%`），仅当显式传 `scale_stamp_duty=True`（默认 `False`）时才倍增；回测结果明细强制输出各分项实算费率与总费用拆解。
4. **交易单位与科创板模式诚实建模**：
   - 默认 `board_lot_mode="STANDARD_100"`（全市场统一 100 股整数倍买入，对齐 TDD §8.3.2 `1,094.45` 黄金手算基准）；
   - 可选 `board_lot_mode="STRICT_EXCHANGE"`（**按上交所科创板公开申报数量规则近似建模，仍受日线开/收盘价代理假设约束，不宣称与实盘撮合完全一致**）：
     - 科创板（`688xxx.SH`）买入最低 **200 股**、超过部分按 **1 股**递增；卖出余额 **不足 200 股（含送转产生的零股）必须一次性全部卖出**，`>= 200` 股按 1 股递增；
     - 主板/创业板买入 100 股整数倍；不足 100 股零股必须一次性全部卖出。
5. **四类基准与稳健统计推断**：
   - 同池等权、复用 `SIGNAL_STATS` 同板同 ST 同申万同市值匹配对照、申万行业基准、宽指（如 `399317.SZ`，显式披露价格指数不含股息差）；
   - 按实际全部结清日（含跌停/停牌顺延及待上市红股最终卖出日）执行 OOS Purge/Embargo 切分；输出决策日聚合 `H-1` 与 `2*(H-1)` 多带宽 Newey-West HAC t-stat、日期分块 Bootstrap 置信区间与非重叠相位检验；1,250 会话对应 240 日周期仅约 5 个不重叠段，诚实触发 `INSUFFICIENT_EVIDENCE`。

---

### 3.2 定稿二：`CORE_5_PRO_V2` 基准版本精确公式与边界变更清单（工作项 31）

> **明确版本定位**：本轮原生插件定名为 **`CORE_5_PRO_V2`**（`factor_id="core5_composite"`, `version="2.0.0-pro-v2"`）。它是按照 Pro V2 权威数据湖与时间语义重构的**全新基准版本**（而非旧版 Astra V3.1 的按位克隆）。旧版五年交叉回测结果仅作为“优先选它作基准结构”的立项依据，Pro V2 版本的真实覆盖率、入选名单、换手率与扣费净收益必须在 Pro V2 数据湖上独立重新验证。

#### A. 相对旧版 Astra V3.1 的四项关键口径升级与明确变更
1. **中秩映射精确公式**：闭区间 `[0, 100]`：
   $$\text{midrank}(x_i) = \frac{\text{avg\_rank}(x_i) - 1}{N - 1} \times 100 \in [0, 100]$$
   （3 个互异值为 `0, 50, 100`，`N < 2` 返回 `NULL`）。
2. **涨停判定升级为官方权威源**：`core5_sw_limit_up_count_20` 放弃旧包手算限价代理，直接消费 Pro V2 `limit_daily_status`（由官方 `stk_limit` 与 3 制度日历驱动）。
3. **价格坐标升级为同基连续 HFQ**：不依赖事后全局缩放的后验 QFQ，使用 Pro V2 `price_features_by_sym` 同基连续 `hfq_open / hfq_close` 与落盘 `ret1`。
4. **停牌复牌与未知缺日严格对齐官方会话端点**：统一在左连接 `SSE` 官方交易日历后的时间轴计算；**任一窗口跨入 `DATA_MISSING` 立即整窗截断置 `NULL`**；停牌当日全输出 `NULL`。

#### B. 六个原生插件（5 原子 + 1 复合）逐项精确定义与边界表

| 插件 ID (`version="2.0.0-pro-v2"`) | 方向 | 窗口类型 / 预热 | Pro V2 输入字段（纯 W1） | 精确数学公式与四类边界硬规则（复牌 / 停牌 / 未知缺日 / 无涨跌幅日） | 最低波段 |
| :--- | :-: | :--- | :--- | :--- | :-: |
| `core5_lt_amihud_20` | `+1` | `CROSS_SESSION_R1` 源 + `20` 合法实盘窗 | `price_features_by_sym`: `bar_state`, `ret1`, `raw_amount` | 单日 `amihud_t = |ret1_t| / (raw_amount_t / 1e8)`（`raw_amount > 0`）；**复牌首日**因 `T-1` 停牌致 Pro V2 落盘 `ret1=NULL` → 单日 `amihud_t=NULL`（绝不把多日复牌收益算作单日冲击）；滚窗取最近 20 个无 `DATA_MISSING` 障碍的 `ACTUAL` 日（**含复牌首日在内按 `ACTUAL` 日占位，严禁跳过复牌首日向前补凑**），要求 **20/20 单日值均有效**才输出 `log1p(mean_20)`，否则**整窗置 `NULL`** | `EOD_1720` |
| `core5_ai_amt_uniformity` | `+1` | `TECH_ACTUAL_R1` (`20`) | `price_features_by_sym`: `bar_state`, `raw_amount` | 最近 20 个无 `DATA_MISSING` 障碍的 `ACTUAL` 日（停牌跳过不占位、复牌首日有效成交额入窗），要求 20/20 均有限且 `raw_amount > 0`、`sum_20 > 0`，输出 `-sum_20(raw_amount^2) / (sum_20(raw_amount))^2`；遇缺日或无效值**整窗置 `NULL`** | `EOD_1720` |
| `core5_sw_limit_up_count_20` | `-1` | `TECH_ACTUAL_R1` (`20`) | `limit_daily_status`: `is_limit_up`, `limit_regime_status`；`price_features_by_sym`: `bar_state` | 沿用现役生产枚举（不改既有湖值、不添别名）：单日仅当 `bar_state=='ACTUAL'` 且 **`limit_regime_status=='ASSESSABLE'`** 且 `is_limit_up IS NOT NULL` 时记 `1.0 / 0.0`；**已确认无涨跌幅限制（`NO_LIMIT_REGIME`）、停牌（`SUSPENDED`）、状态未知（`UNKNOWN`）或 `is_limit_up IS NULL` 一律置 `NULL`（严禁填 0）**；最近 20 个无 `DATA_MISSING` 障碍的 `ACTUAL` 日（**严禁跳过无涨跌幅/未知 `ACTUAL` 日向前补凑**）要求 **20/20 全部有效**才输出求和，任一日未知或无涨跌幅限制则**整窗失效置 `NULL`**（覆盖报告记录 `incomplete_reason` 分布） | `EOD_1720` |
| `core5_ai_informed_overnight_snr` | `+1` | `CROSS_SESSION_R1` 隔夜 + `CROSS_SECTION` + `15` 合法实盘窗 | `price_features_by_sym`: `bar_state`, `hfq_open`, `hfq_close`；`daily_cross_section`: `is_research_universe` | **严格官方相邻交易日隔夜收益**：仅当 `T` 与官方前一交易日 `T-1`（SSE 日历）**均为 `ACTUAL`** 且 `hfq_open[T]>0, hfq_close[T-1]>0`（无 `DATA_MISSING`）时算 `ov_t = hfq_open[T] / hfq_close[T-1] - 1`；**复牌首日（`T-1` 停牌）或前日缺数严格置 `NULL`**；当日在 `is_research_universe==True` 有限样本上求 `id_ov_t = ov_t - median_cs(ov_t)`（有效股 `< min_section_size` 整日置 `NULL`）；最近 15 个无 `DATA_MISSING` 障碍的 `ACTUAL` 日（**含复牌首日在内按 `ACTUAL` 日占位，严禁跳过复牌首日向前补凑**）要求 **15/15 `id_ov` 全有限**且 `std_15(ddof=1) > 1e-12`，输出 `mean_15 / std_15`，否则**整窗置 `NULL`** | `EOD_1720` |
| `core5_sw_pv_corr_20` | `+1` | `TECH_ACTUAL_R1` (`20`) | `price_features_by_sym`: `bar_state`, `hfq_close`, `raw_vol` | 最近 20 个无 `DATA_MISSING` 障碍的 `ACTUAL` 日，要求 20/20 均有限且 `max(hfq_close) > min(hfq_close)`、`max(raw_vol) > min(raw_vol)`，输出 `-corr_20(hfq_close, raw_vol)` 并钳位 `[-1, 1]`（明示 `raw_vol` 跨送转除权跳变为本版已知特性）；遇 `DATA_MISSING` 或常量序列**整窗置 `NULL`** | `EOD_1720` |
| `core5_composite` | `+1` | `CROSS_SECTION`（依赖上述 5 项，最大预热 `20`） | `depends_on=(上述 5 项)` + `daily_cross_section.is_research_universe` | 当日仅在 `bar_state=='ACTUAL'`、`is_research_universe==True` 且 5 项原子分量全部有限非空的共同交集上，逐项乘方向符号（`+1,+1,-1,+1,+1`）后按精确 `[0, 100]` 中秩 `100*(avg_rank-1)/(N-1)` 映射再等权平均；缺任一分量者置 `NULL`（禁缺维重归一）；交集股数 `< min_section_size`（集中定义于 `thresholds.py`，默认 `30`、最小硬底 `2`，支持显式参数覆盖便于 3 股手算反例验证 `0/50/100`）标 `DEGENERATE_SECTION` 输出全 `NULL` | `EOD_1720` |

#### C. 波段白名单 vs 历史可见性分验（绑定实际输入版本）+ 10 维波段隔离缓存（E02 最终定稿）
- **两层独立防泄漏校验（沿用工作项 30 红线返修 `21f7ce7`，上游版本取证与事件时间戳校验分层闭环）**：
  1. **字段级白名单校验**：`registry` 递归汇总因子及全部上游 `depends_on` 的 `required_fields`，交 `decision_contract.validate_decision_at_fields` 物理拦截晚波段字段与 TDX GN，并强制只对白名单列做显式 SQL 投影（0 `SELECT *`）；
  2. **事件级历史可见性校验与 `available_at` 真实输入版本溯源（严格 PIT 取证职责在调用 `verify_external_events_pit` 之前完成）**：
     - **输入版本与谱系强绑定（彻底废弃仅凭序号比较签发严格 PIT）**：只有当观测证据明确对应所读快照 `snapshot_seq` 中**实际读到的必要输入版本**（`actual_input_version == evidence_input_version`），**或**有可核验版本谱系证实该输入自更早快照版本 A 起在后续快照中**未经修订、原样继承**至当前快照时，才允许将该观测时间用于严格 PIT 路径；
     - **现役 `wave_source_status` 局限与防伪造硬规**：现役 `stock.wave_source_status` 按 `(trade_date, wave_code, source_name)` 原地覆盖更新，`observed_at` 可变且 `published_snapshot_seq` 可能沿用旧值，因此逐源状态**仅可作为取证线索，单独的 `published_snapshot_seq <= snapshot_seq` 比较或非空 `evidence_source` 文本一律不得签发严格 PIT**；严禁拿决策截止时刻（如硬填 `17:20:00`）、日级 `ann_date`、当前 `active_snapshot.published_at` 补填历史分钟级 `available_at`；**已知截止后晚到修订版本（例如同一 `T` 日 `17:20:01+08:00` 更正为版本 B，当前快照实际读到 B）严禁借用早版本 A 的时间及满足 `published_snapshot_seq <= snapshot_seq` 的旧序号进入严格路径**；
     - **沿依赖取最晚必要时间**：上述版本对账与 `max(available_at)` 聚合须覆盖参与计算的**整个滚动窗口、当日横截面与全部上游 `depends_on` 因子**所需的全部必要输入域，确保每条决策日事件的 `available_at`（带 `+08:00` 时区）不早于全部必要输入的真实可得最晚时刻；
     - **证据缺失或谱系未证实的分流（开工无需补采或扩建数据湖）**：当无法证明观测时间与所读输入版本的对应谱系（含现役仅有覆盖写 `wave_source_status` 缺版本谱系记录、或仅有日级依据）时，按既有分级走非严格近似路径（显式标注 `NON_PIT_WAVE_APPROX` / `UNVERIFIED_RESEARCH_PATH` 与原因），或在严格 PIT 路径（`strict_pit=True`）由上游取证与 `decision_contract.verify_external_events_pit` 显式拒绝（拒绝原因对外可区分，如 `INPUT_VERSION_LINEAGE_UNVERIFIED`、`POST_CUTOFF_REVISION_MISMATCH`、`LATE_EVENT_AFTER_CUTOFF`）；两条路径的状态、原因与有效分母对外完全可区分。
- **纯因子面板 10 维波段隔离失效缓存与取用二次核验**：
  - 缓存存放对象明确限定为按固定输入契约计算的**纯因子面板**（不含未复核事件裁决），采用 **10 维规范失效键**：`cache_key = sha256(snapshot_seq | schema_contract_version | decision_at | factor_id | factor_version | formula_hash | params_hash | neutralize_spec_hash | upstream_versions_hash | as_of_date)`；
  - **取用二次校验**：命中缓存的面板转为 `SIGNAL_STATS` / `PORTFOLIO_SIM` 事件表前，必须再次过字段白名单、决策截止与事件级 `available_at` 证据校验；同一快照、公式、参数与 `as_of_date` 下切换波段（如先跑晚波段再回跑 `EOD_1720`），缓存命中也必须得到与各自冷算逐键一致的名单与严格/近似状态，绝不把晚波段结果带回 W1。

---

### 3.3 定稿三：三表分离账本、预登记留出协议、强绑定 `experiment_id` 晋级事务与锁快照入池（工作项 33–34）

#### A. 前向迁移 `0008_pro_v2_factor_research_ledger.sql`（100% 原生中文表/列/约束注释，E04 & S01 定稿）
不倒改 `0001–0007`，新增 2 张主控表并平滑扩展 `stock.factor_experiments`，物理分离「因子当前权威阶段」、「按研究对象与目标绑定的预登记留出计划」与「每次独立试验不可变记录」：
1. **新增 `stock.factor_registry_state`（主键 `factor_id`）**：`factor_id`、`factor_name`、`category`、全 **7 维生效配置指纹**（`active_version / active_formula_hash / active_params_canonical_json / active_params_hash / active_neutralize_spec_hash / active_upstream_versions_hash / decision_at`）、`current_stage`（`DRAFT / VERIFIED / SHADOW / PRODUCTION / RETIRED`）、`verified_experiment_id`、`shadow_experiment_id`、`production_experiment_id`、`promoted_at`、`promoted_note`、`updated_at`；带阶段强外键 CHECK 约束。如配置变化后需替换为新合格试验，必须先经同一事务校验更新 `active_*` 与 `shadow_experiment_id` 并重入影子观察。
2. **新增 `stock.factor_holdout_plans`（主键 `plan_id`）**：`factor_id`、`objective_key`（绑定同一研究对象与目标口径）、`formula_hash`、`train_end_date`、`validation_start_date`、`validation_end_date`、`oos_settlement_cutoff_date`、`planned_trial_budget`、`consumed_trials`、`holdout_consumed`、`holdout_consumed_experiment_id`（初始 `NULL`，后置外键关联 `factor_experiments(experiment_id)` 避免建表循环阻塞）、`status`（`OPEN / IN_PROGRESS / HOLDOUT_CONSUMED / FAILED_UNEXPOSED / EXHAUSTED / VOIDED`）、`started_at`、`created_at`、`updated_at`。
   - **跨计划已消费与执行中重叠窗同锁双检 + 原子占用（E04 硬规）**：在同一 `(factor_id, objective_key)` 事务锁（`pg_advisory_xact_lock` + 锁 `factor_registry_state` 行）内，**同时检查**两类跨计划重叠区间——① 全部历史已消费（`holdout_consumed = TRUE` / `status = 'HOLDOUT_CONSUMED'`）窗口（重叠一律标 `holdout_reuse_flag = TRUE, promotion_eligible = FALSE`）；② 全部**执行中（`status = 'IN_PROGRESS'`）的跨计划重叠窗口**（无论 `plan_id` 是否不同，只要与执行中窗口重叠即等候或冲突拒斥退出 `HOLDOUT_WINDOW_IN_PROGRESS_CONFLICT`）；并且**「无重叠检查 + 将当前计划置为 `IN_PROGRESS`」必须在同一事务内提交**，确保计划 A 提交 `IN_PROGRESS` 释放事务锁后、结果尚未产出前，重叠窗口的计划 B 绝拿不到第二个占用、同一重叠窗绝不产生两条正式通过；
   - **暴露与崩溃恢复三态边界**：异常失败且经核实未落盘/未向调用方暴露留出指标时，经受控恢复入口将 `IN_PROGRESS` 标 `FAILED_UNEXPOSED` 允许同参重试；一经落盘或暴露立即永久锁 `HOLDOUT_CONSUMED` 绑定唯一 `holdout_consumed_experiment_id`。
3. **平滑扩展 `stock.factor_experiments`（兼顾 `0002` 存量列与 DB 级防线）**：保留 `0002` 既有 `stage` 列仅作**「本次试验发起时的只读阶段快照（非权威当前阶段，权威阶段唯一读 `factor_registry_state.current_stage`）」**；以 `ADD COLUMN IF NOT EXISTS` 补充 `factor_id / objective_key / factor_version / formula_hash / params_canonical_json / params_hash / neutralize_spec_hash / upstream_versions_hash / decision_at / engine_mode / pit_wave_tag / corporate_action_mode / sample_origin (CHECK IS NULL OR IN ('REAL_LAKE','SYNTHETIC_TEST')) / snapshot_seq / snapshot_id / schema_contract_version / holdout_plan_id (REFERENCES stock.factor_holdout_plans(plan_id)) / oos_settlement_cutoff_date / trial_seq_in_plan / holdout_reuse_flag / multiple_testing_trials / double_cost_passed / leakage_check_passed / promotion_eligible`，并增数据库级硬防线 `CHECK (COALESCE(promotion_eligible, FALSE) = FALSE OR (sample_origin = 'REAL_LAKE' AND corporate_action_mode = 'STRICT_DIVIDEND_LEDGER' AND COALESCE(holdout_reuse_flag, TRUE) = FALSE))`。

#### B. API 与 CLI 共用唯一同事务强绑定 `experiment_id` 晋级守卫（E04/E06 定稿）
`promote(factor_id, target_stage="PRODUCTION", experiment_id=..., confirm_promote=True, promoted_note=...)` 须在同一 PG 事务内用 `SELECT ... FOR UPDATE` 同时锁定 `factor_registry_state`、`factor_experiments` 及 `factor_holdout_plans`，逐一核验以下硬条件，缺一立即回滚拒斥：
1. `state.current_stage == 'SHADOW'` 且 **`experiment_id == state.shadow_experiment_id`**（严格绑定当前生效影子证据，严禁跳级或借旧影子证据）；
2. **7 维配置指纹**逐位一致：`factor_id / factor_version / formula_hash / params_hash / neutralize_spec_hash / upstream_versions_hash / decision_at`；
3. `exp.sample_origin == 'REAL_LAKE'`（**合成验收永禁晋级，亦绝不冒标 `REAL_LAKE`**）；
4. `exp.corporate_action_mode == 'STRICT_DIVIDEND_LEDGER'` 且 `exp.snapshot_seq IS NOT NULL` 且 **`exp.schema_contract_version` 属于经核验具备严格分红交割能力的目标契约集合**（不再写死 `'v3.0'`；现役 `'v3.0'` 仅支持简化交割，自动拒斥晋级）；
5. `exp.holdout_plan_id IS NOT NULL`、`plan.holdout_consumed IS TRUE`、`plan.holdout_consumed_experiment_id == exp.experiment_id`、`exp.holdout_reuse_flag IS FALSE`、`exp.oos_settlement_cutoff_date IS NOT NULL`、`exp.promotion_eligible IS TRUE`；
6. `exp.status == 'PASSED'`、`exp.double_cost_passed IS TRUE`、`exp.leakage_check_passed IS TRUE`、`exp.pit_wave_tag != 'UNVERIFIED_RESEARCH_PATH'`；
7. 显式 `confirm_promote is True` 且 `promoted_note` 非空。

#### C. 影子入池（`push_shadow_watch`）严格锁单一租约快照与提交原子护栏（E04 定稿）
整个 `push_shadow_watch` 严格分「同快照只读取数」与「持锁原子提交」两步闭环，杜绝读后切换快照或变更影子证据的 TOCTOU 竞态：
1. **单一只读租约锁快照取数**：持单一 `with ctx.reader.leased_cursor() as leased:` 锁定 `leased.snapshot_seq` 与 `leased.schema_contract_version`（若传 `expected_snapshot_seq` 须一致否则抛 `SNAPSHOT_MISMATCH_CONFLICT`），并在**同一个 `leased` 游标**上计算当日 `SHADOW` 入选名单及直查 `price_features_by_sym` 入池价 `(entry_raw_close, entry_hfq_close, bar_state)`（不重新调用无锁查价函数读取已切换的快照 B）；
2. **写事务原子锁护栏（保护校验直至 `watch_pool` 提交完成）**：进入写 PG `stock.watch_pool` 的同一事务内，先获取现役发布锁的事务级共享锁 **`pg_advisory_xact_lock_shared(PRO_V2_PUBLISH_LOCK_KEY)`**（与 `snapshot_manager` 切换 `active_snapshot` 所持排他 `PRO_V2_PUBLISH_LOCK_KEY` 严格互斥、不阻断多读者并发、事务结束自动释放），并叠加 `SELECT ... FROM stock.active_snapshot WHERE singleton_id = 1 FOR SHARE` 与 `SELECT ... FROM stock.factor_registry_state WHERE factor_id = %s FOR SHARE` 行锁；
3. **锁内终检并原子落盘**：在锁保护下逐一复核——① `active_snapshot.snapshot_seq == leased.snapshot_seq` 且 `schema_contract_version == leased.schema_contract_version`；② `factor_registry_state.current_stage == 'SHADOW'`；③ `factor_registry_state.shadow_experiment_id == expected_shadow_experiment_id` 且 7 维生效配置指纹未变更。任一不符立即回滚抛冲突（`SNAPSHOT_MISMATCH_CONFLICT` / `SHADOW_EVIDENCE_CHANGED_CONFLICT`）；全符则在同一事务内冻结写入 `entry_source='FACTOR_SIGNAL'`、含 `factor_id / version / formula_hash / shadow_experiment_id / snapshot_seq` 的 `entry_reason` 与确定性 `request_idempotency_key` 并 `COMMIT`，保证提交前绝无错配名单、价格或影子证据落库。

---

## 4. 四条消费路径统一响应状态、端点有效组合矩阵与批跑 CLI 分工（E05 定稿）

### 4.1 信封七态与 `signal_state` 统一映射规则（四条路径共用）
`GET /api/v2/factors`、`POST /api/v2/factors(action="evaluate")`、`POST /api/v2/backtest/run` 及 `POST /api/v2/stocks/screen`（接因子模式）统一保留 `build_v2_envelope` 顶层七态，并在业务体同步返回 `signal_state`、`state_reason` 与 `warmup_detail`（`{required_sessions, available_sessions, missing_reasons[]}`）：

| 业务情形 | 顶层信封 `state` | 业务子字段 `signal_state` | 客户端判定语义 |
| :--- | :--- | :--- | :--- |
| 有效结果 | `READY` | `READY` | 正常展示结果与指标 |
| 预热不足（如 11 日短窗查 20 日因子） | `PARTIAL_WARMUP` | `WARMUP_NOT_READY` | 提示需等待更长历史窗口，附 `warmup_detail` |
| 输入全空 / 关键源缺失 | `UNKNOWN`（未就绪源为 `WAIT_SOURCE_READY`） | `INSUFFICIENT_INPUT` | 提示上游输入缺失，不误判为零信号 |
| 输入齐备且已满预热但零触发 | `LEGALLY_EMPTY` | `LEGALLY_EMPTY` | 诚实展示当日合法零命中 |

> **响应示例（Stage 2 11 日短窗调用 `CORE_5_PRO_V2`）**：
> `{"ok": true, "state": "PARTIAL_WARMUP", "snapshot_seq": 1, "schema_contract_version": "v3.0", "trade_date": "2026-12-24", "signal_state": "WARMUP_NOT_READY", "state_reason": "FACTOR_WARMUP_SESSIONS_INSUFFICIENT", "warmup_detail": {"required_sessions": 20, "available_sessions": 11, "missing_reasons": ["core5_lt_amihud_20:11/20"]}}`

### 4.2 三条新端点、`/stocks/screen` 全链波段约束与批跑 CLI 矩阵（E05 & S04 定稿）

> **只读口径精确区分（E05）**：本文所述 Stage 2 短窗及只读端点的「只读 / 业务层零写入」指**对业务数据、试验账本（`factor_*`）、观察池（`watch_pool`）及派生结果缓存零写入**；现役正式读取路径 `DuckDBReader.leased_cursor()` 在 `stock.snapshot_leases` 登记与释放唯一 UUID 读租约属于读取保护机制（防读期间被 GC 回收目录），仍须维持正式租约路径并独立验收请求正常返回及超时/异常退出后均**零残留技术租约**。

| 入口 | 合法模式与来源组合 | 非法组合拒斥与全链波段约束 |
| :--- | :--- | :--- |
| **`POST /api/v2/backtest/run`**（交互有界，硬顶 `timeout_sec <= 10.0`；业务层零写） | ① `mode="SIGNAL_STATS"` 允许 `source_kind ∈ {"FILTER", "TEMPLATE", "FACTOR", "SECTOR_RRG"}`；<br>② `mode="PORTFOLIO_SIM"` 允许 `source_kind ∈ {"FILTER", "TEMPLATE", "FACTOR"}` | `mode="PORTFOLIO_SIM"` + `source_kind="SECTOR_RRG"` 立即 `422` 拒斥（`UNSUPPORTED_MODE_SOURCE_COMBINATION`）；查询/计算/统计重抽三阶段超时及异常退出均须 100% 释放游标与 `snapshot_leases` 技术租约；遵守 §4.1 统一状态映射 |
| **`GET /api/v2/factors`**（业务层零写入，沿用正式租约保护） | 查询已注册原生因子目录（含 `CORE_5_PRO_V2` 6 项、`FactorSpec`、DAG、最低 `decision_at`、当前权威阶段）、指定日覆盖度、`factor_holdout_plans` 与分页 `factor_experiments` 账本 | 预热不足日返回 `state="PARTIAL_WARMUP"` + `signal_state="WARMUP_NOT_READY"`（附 `warmup_detail`），绝不混报 `LEGALLY_EMPTY`；请求结束零残留技术租约 |
| **`POST /api/v2/factors`**（显式按 `action` 分派） | ① 业务只读动作：`evaluate`（计算/中性化/Top-K 风格漂移诊断，业务层零写且零残留租约）；<br>② 受控写动作：`register_plan`、`run_pipeline`、`push_shadow_watch`（锁租约+发布共享锁+行锁原子提交）、`promote`（与 CLI 共享唯一同事务守卫）、`retire` | 缺 `experiment_id` / 未过 `SHADOW` / 非当前影子证据 / 合成来源 / 简化分红模式 / 7 维指纹漂移 / 复用留出期一律 `409/422` 拒斥 |
| **`POST /api/v2/stocks/screen`**（既有端点增量接线；业务层零写） | 可选传 `factor_id`、`decision_at` 与 `factor_min / factor_max / sort_by="factor_value"` 消费已注册因子 | **全链波段约束（S04 闭环，覆盖因子、候选池、预设、风控过滤与排序）**：`EOD_1720` 下未显式传 `preset` 且默认 `ranking_mode="AUTO"` 时自动降级为纯 W1 `PRICE_BASE` 并明示 `ranking_universe_downgraded_for_decision_at=true`（**严禁落入现役四维 `BALANCED` 或 `FULL_4D`**，消费因子默认按 `factor_value DESC` 排序）；显式传 `FULL_4D`、任意四维预设（`BALANCED / MOMENTUM / FLOW_TREND / VALUE_QUALITY / LOW_RISK`）、`exclude_any_risk_hit=True`、`max_unknown_risk`、`safety_status_filter`、`score_tier_filter`、`sw_l2_rrg_quadrant`、`is_margin_eligible`、`gn_code` 或任何晚波段过滤/排序字段立即 `422` 拒斥（`DECISION_AT_SCREEN_VIOLATION`）；`EVENING_2110` 同步拦截全部含 W3 字段及 `gn_code`；未传 `decision_at / factor_id` 的普通请求按既有 5 套预设回归零退化 |
| **正式批跑 CLI**（`python -m stock_a.pro_v2.cli`） | 承担**五年全历史实测、多参数批量研究与大样本重抽**，显式绑定 `snapshot_seq` 与 `oos_settlement_cutoff_date`，不经过 10s HTTP 限流网关，与 API 共用唯一晋级闸门 | 严禁把五年全量终验塞进 10s 交互 HTTP 端点 |

---

## 5. 开发分工与 4 批顺序施工计划（含精确独立验收红线）

### 5.1 角色分工（严守 `AGENTS.md` A27 & `GEMINI.md` §0 / §3）
- **Antigravity 主 Agent**：单主 Agent 顺序小步闭环，承担全部 4 批编码、迁移 `0008`、外置独立手算与变异测试编写自检实跑、真库单事务回滚验零污染、真实 Stage 2 短窗只读联调与双目录回执交付（全局唯一 PG/数据湖写入者）。
- **独立只读审计子 Agent（`research` / `Gemini Helium (Medium)`）**：在 Batch P4-4 全套底座与回归跑绿后执行 **1 轮综合只读代码与金融算法审计** + 至多 **1 次定向修复复验**（严禁无休止纸面循环）。
- **Codex（可选）**：仅在用户显式指派时做只读代码/文档二次审查，不写业务代码。
- **用户**：确认正式文档与开工指令 → 验收 Phase 4 交付 → 择机单独放行夜间 Stage 3 五年全量初始化 → 通过正式批跑 CLI 启动 `CORE_5_PRO_V2` 五年真实数据终验。

### 5.2 四批顺序作战与独立放行门禁（不编造任何人工预计工时｜当前所有运行验收项均为 `NOT_RUN`）

| 批次 | 工作项 | 施工内容 | 独立验收红线（A30 九项核验逐项落地；开工前运行状态全为 `NOT_RUN`） |
| :-: | :-: | :--- | :--- |
| **Batch P4-1** | **31 + `CORE_5_PRO_V2`** | ① 扩展 `schemas.py` 枚举与 `thresholds.py` 阈值；② 落地 `pro_v2/factors/`（`protocol.py`、`registry.py`、`neutralizer.py`、`engine.py`）；③ 原生实现 `plugins/core5.py`（`CORE_5_PRO_V2` 5 原子 + 1 复合） | 外置脚本 `test_pro_v2_p4_step31_factors_core5.py`：<br>① **已满窗正例与中秩手算（E01，设计复核已 PASS，运行态 `NOT_RUN`）**：经现役 `limit_commonality_engine` 或正式写读链生成 `ASSESSABLE` 限价状态，20 个有效 `ACTUAL` 日中 2 日涨停原始计数精确为 `2.0`，其余 4 分量齐备时 `core5_composite` 为有限值且 3 互异值 `[0, 100]` 中秩精确为 `0/50/100`（显式传 `min_section_size=3`）；将其中 1 日换为 `NO_LIMIT_REGIME` 或 `UNKNOWN`，断言该股计数及复合分均置 `NULL`；<br>② **四类边界反例（含 S03）**：复牌首日 `ret1=NULL` 与隔夜 `ov=NULL`（不跨停牌算多日隔夜，且后续 20/15 滚动窗不跳过复牌首日向前补凑）、`DATA_MISSING` 整窗截断、`NO_LIMIT_REGIME`/`UNKNOWN` 涨停计数整窗置 `NULL` 不填 0 且禁向前凑数；<br>③ 中性化 3 反例（稀疏退化标 `DEGENERATE_SECTION`、L1 `<5` 并 `OTHER` 与未知隔离、联合 WLS 权不重平且残差加权和/规模内积 `<1e-10`）+ Top-K 风格漂移诊断；<br>④ **输入版本绑定、历史时点溯源与 10 维跨波段缓存（E02 闭环，冷算+缓存命中全覆盖）**：<br>&nbsp;&nbsp;- **对照 1（原样继承）**：合成输入版本 A 在 `T` 日 `17:19:59+08:00` 已可核验，后续快照仅对该输入原样继承且版本谱系已证实，请求 `EOD_1720`（冷算与缓存命中）均应沿用 A 证据通过严格 PIT，核对严格状态与入选键集；<br>&nbsp;&nbsp;- **反例 2（截止后修订 + 缺谱系）**：同一 `T` 日、同一输入在 `17:20:01+08:00` 更正为版本 B，后续快照实际读到 B，故意给 B 搭配 A 时间与满足 `published_snapshot_seq <= snapshot_seq` 的旧序号，严格路径（冷算与缓存命中）必拒；缺版本谱系同样禁止签发严格状态；逐项核对入选键集、证据状态、拒绝原因与有效分母；<br>&nbsp;&nbsp;- 另覆盖当日 `17:20:00+08:00` 边界入选、仅日级证据分流（严格拒绝 vs 近似标 `NON_PIT_WAVE_APPROX`）、上游因子/窗口更晚可见沿依赖传播、先跑晚波段再回跑 `EOD_1720`（缓存命中与冷算入选键集及状态一致，绝不把晚波段结果带回 W1）、改参数/中性化/上游版本/`as_of_date` 缓存失效与 DAG 环/TDX GN 拒跑；<br>⑤ **全量/增量/断档/跨年/重启逐列等价**（`<=1e-12`，NULL 集合 100% 一致）+ 未来截断/极端篡改零漂移 + ≥5 项单分支隔离变异必失败；<br>⑥ 真实 `'v3.0'` Stage 2（5,932×11）业务零写入短窗联调：独立验 `CORE_5` 返回 **`WARMUP_NOT_READY`**（非 `LEGALLY_EMPTY`），满窗正例由上方 ① 单独验收 |
| **Batch P4-2** | **32（`PORTFOLIO_SIM`）** | ① 落地 `pro_v2/backtest/portfolio_sim.py`；② 接入四日权责现金账（`STRICT_DIVIDEND_LEDGER` 与 `SIMPLIFIED_EX_DATE_APPROX` 显式分离、在途现金与待上市红股结清语义、除权日停牌参考价）与 `pro-v2-regime-calendar.json` 切税日；③ 串联 `CORE_5_PRO_V2` 与工作项 30 模板/匹配对照 | 外置脚本 `test_pro_v2_p4_step32_portfolio_sim.py`：<br>① **四组黄金手算算例 + 待上市红股结清反例（E03 & S02）**：<br>&nbsp;&nbsp;- 算例 A：`1,000` 拒买、`1,005` 买 `100×10` → 2023-08-28 后 `100×11` 卖扣卖佣 `5.0`+`0.05%`税 `0.55` 精准到账 **`1,094.45`**；<br>&nbsp;&nbsp;- 算例 B：**跨切税日 + 卖出顺延（双对照）**：`2023-08-23` 信号、`2023-08-24` 开盘买、按 `H=1` 到期 `2023-08-25`（卖额 `1,100` 元、卖佣 `5.00` 元、无滑点）——`08-25` 正常可卖对照税 `1.10` / 净回款 **`1,093.90`**；`08-25` 跌停顺延至 `2023-08-28` 卖出税 `0.55` / 净回款 **`1,094.45`**；<br>&nbsp;&nbsp;- 算例 C：**两股争抢最后一笔现金**：验证确定性三键排序与买不起/买得起分流及三层全分母守恒；<br>&nbsp;&nbsp;- 算例 D：**四日权责合成核账**：登记日持 `100` 股（价 `10` 元，`available_cash=0`），分红 `1.20` + 送转 `0.10`，除权价 `8` 元 → 除权日权益 **`(100+10)×8+120 = 1,000`** 元；派息与上市均晚于除权时除权开盘 `available_cash=0`（新买单拒买）、`tradable_shares=100`（超卖拒卖），到期分别结转；另覆 `ex_date==pay_date` 与 `ex_date==div_listdate` 同日只入账一次，以及 `ex_date` 停牌按除权参考价估值不虚增权益、卖光股票后在途现金股息不占持仓名额但至 `pay_date` 前禁买；<br>&nbsp;&nbsp;- **反例 E（暂不可卖红股分步结清与标签成熟）**：登记日持 `100` 股并获配 `10` 股（`div_listdate` 晚于原到期日），到期日只卖出原 `100` 股，断言 `10` 股仍归属同批次记在 `pending_bonus_shares` 按 `mark_price` 估值、未上市股未成交、继续占 1 个持仓名额、标签未提前成熟；场景 1 样本覆至 `div_listdate` 时于 `div_listdate` 结转并收盘全卖，核对成交、权益、名额释放、成熟日期=`div_listdate` 且整批次归 `matured_closed_delayed`；场景 2 样本截断在 `div_listdate` 前时核对归入 `open_unclosed_at_end`、`partially_closed_pending_bonus_count` 及三层分母精确守恒；<br>② 双倍成本精确拆解（佣金含低消×2、滑点×2、法定印花税默认不翻倍）；科创板严格模式近似建模（200 起+1 递增、`<200` 零股一次性全卖）；现役 `'v3.0'` 短窗按简化模式披露限制；<br>③ 3 层按入场批次全分母守恒、T+2 收盘卖款禁预支 T+2 开盘买、四类基准、HAC 多带宽 + 分块 Bootstrap + 1,250 会话证据不足诚实判定；<br>④ **三阶段超时释放资源实测**：分别在查询、计算、统计重抽阶段触发超时，验证 100% 释放游标与 `snapshot_leases` 技术租约；<br>⑤ ≥6 项单分支隔离变异必失败 + 用 `CORE_5_PRO_V2` 在多年度合成快照跑通 `SIGNAL_STATS` + `PORTFOLIO_SIM` 单/双倍成本全链串联 |
| **Batch P4-3** | **33 + 34（迁移 `0008` + 7 步流水线）** | ① 真库 `stock_a_v2` 应用前向迁移 `0008_pro_v2_factor_research_ledger.sql`；② 落地 `experiment_store.py` 与 `research_pipeline.py`（按 `(factor_id, objective_key)` 留出窗双检锁与同事务 `IN_PROGRESS` 占用、三态恢复、自动未来截断门禁、最终结清日 Purge/Embargo、多重检验校正、同裁判消融、全留痕、API/CLI 共享唯一同事务晋级守卫、持单一租约+发布共享锁+行锁原子提交的 `push_shadow_watch`、增量早退 `NO_CHANGE`） | 外置脚本 `test_pro_v2_p4_step33_research_pipeline.py`（E04 & S01 诚实口径，**验收数据绝不冒标 `REAL_LAKE`**）：<br>① 迁移 `0008` 100% 中文表/列/约束注释校验 + DB 级 CHECK 拦截非法 `promotion_eligible=TRUE`（配 `SYNTHETIC_TEST` / `SIMPLIFIED_EX_DATE_APPROX` / `holdout_reuse_flag=TRUE`）；<br>② **合成快照正向闭环（不含伪造 `PRODUCTION` 正例）**：预登记计划 → `CORE_5_PRO_V2` 落账（`sample_origin='SYNTHETIC_TEST'`）→ 入 `SHADOW` 并关联 `shadow_experiment_id` → 锁单一租约快照与行锁推观察池（验冻结字段与幂等回滚）；<br>③ **留出窗跨计划并发、防绕过与失败恢复（E04）**：<br>&nbsp;&nbsp;- **双 `plan_id` 部分重叠并发反例**：同一 `(factor_id, objective_key)` 下建两个部分重叠留出窗的不同 `plan_id`，令 A 提交 `IN_PROGRESS`（释放事务锁）后暂停，令 B 尝试进入正式评估，断言 B 冲突拒斥未拿到第二个 `IN_PROGRESS` 占用、同一重叠窗绝不产生两条正式通过；<br>&nbsp;&nbsp;- 保留原计划改参或另建新 `plan_id` 指向已消费重叠窗标 `holdout_reuse_flag=TRUE`、未暴露失败标 `FAILED_UNEXPOSED` 允许同参恢复、已暴露永久锁 `HOLDOUT_CONSUMED` 禁止重开；<br>④ **全套硬防偷渡晋级拒绝反例**：`SYNTHETIC_TEST` 拒绝、`SIMPLIFIED_EX_DATE_APPROX` 拒绝、旧/不支持严格交割契约拒绝、改公式/参数/**中性化/上游版本/`decision_at`** 借旧证据拒绝、引用非当前 `shadow_experiment_id` 拒绝、跳级直升拒绝、留出复用拒绝、含未来泄漏探针 Step 2 拦截记 `REJECTED`；<br>⑤ **真实 `PRODUCTION` 晋级正例**：单列为待 E06 + Stage 3 真实严格交割证据后实测，本批诚实记 **`NOT_RUN`**；<br>⑥ **影子入池提交前并发竞态两类反例（E04）**：在最后一次读到快照与影子证据一致后、提交前，分别并发尝试① 切换 `active_snapshot`、② 更新当前 `shadow_experiment_id`（或切出 `SHADOW`），断言冲突请求被拦截或切换在原入池提交后才生效，PG `watch_pool` 绝不写入错配名单、价格或影子试验记录；另验无变更 `NO_CHANGE` + 真库 `stock_a_v2` 单事务回滚异连接零残留验证 |
| **Batch P4-4** | **35（3 端点 + `/stocks/screen` + 批跑 CLI + 收口）** | ① 落地 `api/queries/factor_backtest_queries.py`、`api/routes/factors_backtest.py` 并挂入 `router.py`；② 打通 `POST /api/v2/stocks/screen` 已注册因子全链波段约束消费；③ 落地正式批跑 `cli.py` 与 `frontend/src/api/client.js` 封装；④ 全量 Phase 4 回归 + 四块分层验收 + **1 轮综合只读独立审计** + 定向修复与双目录回执交付 | 外置脚本 `test_pro_v2_p4_step35_api_e2e.py`，**严格分四块独立出具证据（E05 & S04）**：<br>① **路由合同与 `/stocks/screen` 全链波段反例**：OpenAPI `31/33` 精确盘点（0 旧路由）、`PORTFOLIO_SIM + SECTOR_RRG` `422` 拒斥、四路径统一 `state / signal_state` 映射；`EOD_1720` 按 W1 因子筛选时未传 `preset` + `ranking_mode="AUTO"` 自动降级 `PRICE_BASE` 并明示（不默认套四维 `BALANCED`）、显式传 `FULL_4D` 或四维预设（含 `LOW_RISK`）/`exclude_any_risk_hit` 等晚波段条件 `422` 拒斥、篡改 W3 字段后合法 W1 请求候选键集/总数/排序 100% 不变、既有 5 套预设普通请求零退化；<br>② **真实 `'v3.0'` Stage 2（5,932×11）短窗业务零写入联调与租约清理验收（E05）**：走正式读取入口（维持现役 `leased_cursor()` 技术租约保护）全链调用 `GET /factors`、`POST /factors(evaluate)`、`POST /backtest/run`、`POST /stocks/screen`，分别测试**正常返回**与**超时/异常退出**两类路径，断言 `state="PARTIAL_WARMUP"` + `signal_state="WARMUP_NOT_READY"`、简化分红披露、零 500、**业务表与缓存零写入、请求结束后 `stock.snapshot_leases` 零残留技术租约**；<br>③ **合成多年度快照 PG 写入带回滚验收**：FastAPI TestClient 贯通落账、影子状态、锁快照入池、晋级拒绝反例与单事务回滚异连接零残留（真实 `PRODUCTION` 晋级正例诚实记 `NOT_RUN`）；<br>④ **正式批跑 CLI 实测**：验证批跑 CLI 固定快照/结算截止与共享唯一晋级闸门（五年真实终验由批跑 CLI 在 Stage 3 后承担，当前记 `NOT_RUN`）；<br>⑤ 工作项 30（22 例）+ 既有底座 + P4-1..P4-4 全回归全绿 → 1 轮综合独立只读审计 `LOCAL_AUDIT_PASS` → 推送 `feat/tushare-pro-v2` 并双目录交付 `RESULT_V2_P4_31_35.md`（SHA-256 校验，按勘误编号分列设计复核状态与运行态 `PASS/FAIL/BLOCKED/NOT_RUN`） |

---

## 6. 白天研发验收 vs 夜间 Stage 3 与新版严格交割契约衔接（E06 定稿）

1. **白天（本轮 Phase 4 实施期）**：
   - 保持现役 `'v3.0'` 26 表契约完全不动；使用「高覆盖多年度合成快照（完整四日分红送转、待上市红股分步结清、跨 `2023-08-28` 顺延切税、停牌复牌、退市、现金竞争、1,250+ 会话）」+「真实 `'v3.0'` Stage 2 短窗快照（5,932×11，专验预热状态、业务层零写入与零残留租约联调）」完成 31–35 全闭环交付与审计收口。
2. **Phase 4 之后、Stage 3 之前的独立契约升级变更（E06 前置清单与统一版本来源）**：
   - 将分红 `record_date / pay_date / div_listdate` 的采集、物化与读回列为 Phase 4 之后的独立变更，正式实施前按 TDD §5.3 **三处统一版本来源**（Stage 2 成功凭据记录、门禁 2、Stage 3 入口 `has_verified_stage2_in_pg` 均统一消费单一常量 `CURRENT_SCHEMA_CONTRACT_VERSION`，彻底去除前两处写死的 `'v3.0'`）并定稿核验四项：① 新物理 Schema 契约版本（如 `'v3.1'`，写入 `schemas.py`、`manifest.json`、PG `active_snapshot` 及支持严格分红交割的契约白名单）；② 跨契约切换边界（变更表 `symbol_details/dividend` 阻断硬链接复用并从原始层重建，未变表按 `table_schema_hashes` 核验复用）；③ 新版 Stage 2 门禁四方对账（预期契约版本、PG 活跃快照、`manifest.json`、经校验的 `snapshot_seq` 以及严格交割必需分红日期列）并记录该实际通过版本；④ 晋级守卫反例补齐（验证旧契约 `'v3.0'` 或缺分红四日期字段被晋级闸门自动拒斥）。
3. **新版门禁三类必验证据与夜间真实 Stage 3 五年大考**：
   - **新版 Stage 2 门禁通过后、真实 Stage 3 放行前必验三类证据**：① 新版完整分红契约通过门禁并生成绑定新版本与有效 `snapshot_seq_after` 的正确凭据；② 旧 `'v3.0'` 凭据不能放行新版 Stage 3 入口；③ 新版版本号标记搭配旧 `manifest.json`、错误 `snapshot_seq` 或缺严格交割必需日期列时，门禁必须失败且**不能产生可用 `SUCCESS / gate_verified=TRUE` 凭据**。
   - 严格遵循发布顺序：**契约升级代码落地 → 上述新版契约 Stage 2 三类门禁核验全部通过 → 用户单独授权决定执行真实 Stage 3（~5.22h 纯请求下界） → 正式批跑 CLI 绑定该真实快照与结算截止执行 `CORE_5_PRO_V2` 五年真实回测与独立汇报**；真实五年回测收益及据此产生的真实 `PRODUCTION` 晋级均单独汇报，与本轮合成/短窗验收严格分列。
