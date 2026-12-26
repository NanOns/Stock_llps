# Stock A Pro V2｜Phase 6 因子实验室与实战策略回测系统升级设计

> **生效分支**：`feat/tushare-pro-v2`（严守双库物理隔离：唯一连接 `stock_a_v2` 与 `pro_v2.lake_root`，零修改 `'v3.1'` 26 张 Parquet 数据湖表契约哈希，零破坏 Phase 4 既有回归与合规底盘）  
> **状态**：已获用户批准，按 **Batch Q1–Q5** 顺序小步闭环落地并逐批独立验收。

---

## 1. 升级目标与三大已拍板口径

以现役 `decision_contract.py`（237 列五组波段白名单 + 物理排除 TDX GN）、`portfolio_sim.py`（15 项严格裁判 + 四日权责分红账本 + 制度印花税日历 + 科创板规则）、`experiment_store.py / research_pipeline.py`（7 步防泄漏预登记留出账本）为不可破坏地基，向上构建面向实战选股研究的完整量化工作台：

1. **定期轮动调仓资金可用规则（`PERIODIC_REBALANCE`）**：采用中国 A 股真实银证可用资金规则——调仓日先执行开盘调出卖出（受 A 股 T+1、非停牌、非开盘跌停约束），卖出净所得资金当日即用于买入新调入股（严格扣齐佣金/滑点/印花税，跌停或停牌未成交仓位锁死不释放资金、绝不透支）；原 `FIXED_HOLD` 模式维持既有行为以守护 `1,094.45` 黄金手算基线。
2. **动态止损/止盈默认撮合时机**：默认 **`CLOSE_CONFIRM_NEXT_OPEN`**（收盘价确认触发 → 下一交易日开盘执行，天然满足 A 股 T+1 且消除日内高低点先后路径歧义）；显式可选 `CLOSE_CONFIRM_CLOSE_EXIT`（收盘确认当日收盘执行，要求持仓 `>= 1` 日生效）；不默认引入失真的盘中触价假设。
3. **无旁路文件 & 单机克制**：长周期异步任务与历史回测存档统一落 PG `stock_a_v2`（迁移 `0010`），使用标准库 `ThreadPoolExecutor(max_workers=1)` 单机队列 + `DuckDBReader.leased_cursor()` 心跳续约，不引入 Redis/Celery 等重型组件，也不生成旁路结果文件。

---

## 2. 总体架构拓扑

```mermaid
flowchart TB
    subgraph L1["现有合规底盘（零破坏复用）"]
        LAKE["Pro V2 Parquet 湖 + DuckDBReader(leased_cursor)"]
        CONTRACT["decision_contract.py (237列五组波段白名单 + 禁TDX GN)"]
        SIMCORE["portfolio_sim.py (四日权责账本 / 制度印花税 / 科创板 / 涨跌停裁判)"]
        LEDGER["experiment_store.py + research_pipeline.py (7步防泄漏留出与晋级)"]
    end

    subgraph L2["因子研究层（pro_v2/factors/）"]
        PLUGINS["30 个多维原生因子插件 (core5 + 量价/估值质量/资金情绪/综合预设)"]
        DSL["custom_dsl.py (安全 AST 公式编译器) + composite_builder.py (多因子合成)"]
        ANALYZER["analyzer.py (IC/RankIC、5/10分层、换手自相关、中性化对照、相关性矩阵)"]
    end

    subgraph L3["实战回测与任务层（pro_v2/backtest/）"]
        STRAT["strategy_engine.py (五段式实战策略: 过滤+排序+轮动缓冲带+风控择时)"]
        PERF["performance.py (CAGR/MDD/Sharpe/Sortino/Calmar/热力图/行业与退出归因)"]
        JOBS["async_runner.py (单机轻量线程池 + 租约续约 + PG 进度/取消/持久化)"]
    end

    subgraph L4["API 与前端量化工作台"]
        API["FastAPI 路由: /factors/custom, /strategies, /research/jobs, /backtest/run"]
        UI["FactorLabWorkspace + components/quant/ (4页签 + TradingKlineChart 买卖点复盘)"]
    end

    LAKE --> CONTRACT
    CONTRACT --> PLUGINS
    CONTRACT --> DSL
    PLUGINS --> ANALYZER
    DSL --> ANALYZER
    PLUGINS --> STRAT
    DSL --> STRAT
    SIMCORE --> STRAT
    STRAT --> PERF
    SIMCORE --> PERF
    ANALYZER --> JOBS
    STRAT --> JOBS
    PERF --> JOBS
    JOBS --> API
    LEDGER --> API
    API --> UI
```

---

## 3. 核心模块与契约规范

### 3.1 PG 前向迁移 `migrations_v2/0010_pro_v2_quant_workbench.sql`
在 `stock_a_v2` 的 `stock` schema 内新增 3 张正式表（100% 原生中文表/列/约束/索引注释）：
- **`stock.custom_factor_defs`**：用户自定义公式因子（`EXPRESSION`）与多因子合成器（`COMPOSITE`），主键 `factor_id` 强制 `^custom_[a-z0-9_]+$` 前缀避免与内置因子碰撞。
- **`stock.strategy_configs`**：五段式实战选股策略方案库（`strategy_id BIGINT IDENTITY`），保存可复用/可星标/可对比的声明式策略 JSON 与规范内容哈希。
- **`stock.research_async_jobs`**：单机异步研究任务与历史结果库（`job_id UUID`），支持 `FACTOR_ANALYSIS / STRATEGY_BACKTEST / FACTOR_CORRELATION / PORTFOLIO_SIM / SIGNAL_STATS`，区分轻量 `summary_json`（列表秒开）与完整 `result_json`（详情渲染与多方案 A/B 对比），记录实时进度、取消信号、快照绑定与重启中断收敛状态（`INTERRUPTED`）。

### 3.2 机构级绩效与归因引擎（`pro_v2/backtest/performance.py`）
- 纯函数、零 I/O，统一服务于 `PORTFOLIO_SIM` 与 `STRATEGY_V2`：
  - 日频复利闭合：`r_0 = equity_0 / initial_cash - 1`、`r_t = equity_t / equity_{t-1} - 1`，确保连乘等于 `equity[-1] / initial_cash - 1`；
  - 年化收益 CAGR（252 交易日）、年化波动率（`ddof=1`）、下行波动率（相对日无风险利率）、Sharpe、Sortino、Calmar、最大回撤 MDD（锚点含期初本金 `initial_cash`，含峰日/谷日/修复日/最长水下交易日数）；
  - 基准对齐与相对归因：基准累计/年化、超额累计/年化、CAPM Alpha & Beta、信息比率 IR、归一化净值/超额/水下回撤/仓位日频序列；
  - 交易维度与归因：已结清笔数、胜率、盈亏比、利润因子、期望收益、最大连盈/连亏、平均持仓天数、年化双边与单边换手率、平均仓位利用率、月度/年度收益热力图矩阵、申万 L1 行业归因、退出原因归因。

### 3.3 多维内置因子库 + 自定义安全公式 DSL 与多因子合成器
- **内置因子（30 个）**：保留 `core5.py`（6 个基准）零改动；新增 `momentum_price.py`（8）、`valuation_quality.py`（6）、`flow_sentiment.py`（6）、`composite_presets.py`（4），统一通过 `FactorRegistry` 推导最低波段与依赖。
- **自定义公式 DSL（`factors/custom_dsl.py`）**：Python `ast.parse(..., mode="eval")` 严格白名单编译为 Polars 表达式，禁用 `eval/exec`、负滞后/未来窗口与 TDX GN，自动抽取字段过 `decision_contract`。
- **可视化多因子合成器（`factors/composite_builder.py`）**：支持等权 / 手动权重 / 防泄漏滚动 OOS ICIR 动态加权（严格仅用决策日 `T` 之前已结清的前向 RankIC）、严格交集或显式最低覆盖率重归一、中性化与顺序施密特正交化。

### 3.4 单因子全周期体检与相关性引擎（`factors/analyzer.py`）
- 一次输出多持有期（`[1,3,5,10,20]`）全研究池与可交易子集双口径 IC / RankIC / ICIR / HAC t-stat、每日与累积 RankIC、持有期衰减、5/10 组分层净值与多空/超额曲线、单调性 Spearman、原始 vs 中性化前后对照、秩自相关、Top-K 换手、覆盖率与行业/风格漂移、以及多因子截面秩与 IC 相关性矩阵。

### 3.5 五段式实战策略回测引擎（`backtest/strategy_engine.py`）
- 完整闭合「基础池与 Kleene 三态条件树过滤 → 单/多因子打分 Top-K 与单行业上限 → 定期轮动（N 日/周/月 + 排名缓冲带）或固定持有 → 等权/波动率倒数/打分加权与漂移阈值 → 固定/ATR 止损、固定/移动追踪止盈、MA 破位、宽指均线或温度计择时仓位」，全程严守 A 股 T+1、波段白名单、四日权责账本、涨跌停顺延与三层分母恒等式。

### 3.6 前端量化工作台与 K 线买卖点复盘
- `TradingKlineChart.vue` 增轻量 `tradeMarkers` prop 支持买卖点与退出原因标注；
- `FactorLabWorkspace.vue` 重构为 4 页签（拆分子组件至 `frontend/src/components/quant/`）：因子超市与自定义工坊、Alphalens 单因子体检、实战策略回测器（含交易 K 线复盘抽屉）、历史对比库与 7 步防泄漏留出晋级工作流。

---

## 4. 五批渐进实施与验收看板

| 批次 | 建设主题 | 核心源码产出 | 独立验收红线 | 当前状态 |
| :-: | :--- | :--- | :--- | :-: |
| **Batch Q1** | 数据底座 + 机构级绩效引擎 + 异步任务框架 | `0010` 迁移、`performance.py`、`async_runner.py`、`research_jobs` 路由与查询、旧 `PORTFOLIO_SIM` 接入绩效 | 独立手算净值与风险指标精度 `< 1e-9`；异步取消/异常退出后 `snapshot_leases` 零残留；Phase 4 全套既有回归 100% 通过 | `DONE` |
| **Batch Q2** | 30 个内置原生因子库 + 安全公式 DSL & 多因子合成器 | 4 组 24 个原生因子插件、`custom_dsl.py`、`composite_builder.py`、`/api/v2/factors/custom` CRUD | 极简 2 股 × 3 日独立手算预期；恶意公式/未来滞后/TDX GN/越界波段 100% 编译拦截；滚动 ICIR 防泄漏验证；选股台排序接通 | `IN_PROGRESS` |
| **Batch Q3** | 单因子全周期体检 & 多因子相关性引擎 | `factors/analyzer.py` + 接入 `FACTOR_ANALYSIS` / `FACTOR_CORRELATION` 异步任务 | 3 股 × 5 日手算验 RankIC/分层净值/多空/单调性/换手；右侧 `NOT_DUE` 与不可买剔除；未来收益篡改零泄漏 | `PENDING` |
| **Batch Q4** | 五段式实战策略回测引擎 V2 + 方案库与 A/B 对比 | `strategy_engine.py`、`/api/v2/strategies` CRUD、`/api/v2/research/jobs/compare`、个人资产备份兼容扩展 | A 股 T+1 禁当日止损；缓冲带降换手；移动止盈不看未来；单行业上限；跌停顺延；EOD 温度计择时拦截；三层分母守恒 | `PENDING` |
| **Batch Q5** | 专业量化工作台 UI 重做 + K 线买卖点复盘 + 浏览器验收 | `TradingKlineChart.vue` `tradeMarkers`、`FactorLabWorkspace.vue` 与 `components/quant/*`、`api/client.js` | `npm run build` + `prettier` 全过；1920×1080 内置浏览器端到端真机跑通全流程 | `PENDING` |
