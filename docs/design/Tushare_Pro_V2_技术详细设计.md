# Stock A｜Tushare Pro 2000 积分全量升级与数据湖重构 技术详细设计（FINAL V3.1）

> **文档状态**：FINAL V3.1（`REVISED_20261225_V3_1_AUDIT_CLOSED`｜同步 `PRD FINAL V3.1`，全面闭合 V3.0 独立只读交叉审计 `V3-P0-01..10`、`V3-P1-01..08`、`V3-P2-01..03` 及第 5/6 节全部问题，落实用户 6 项核心口径拍板：三类窗口真增量等价、`ALG-26` 参与轴升级至 `amount_ratio20`、L1/L2 全历史递推项目自定义 RRG 与 L3 基础保留、申万 PIT 左闭右开与停牌 0% 持平组合净值、双榜分离与未知风险隔离、5 步 DAG 字段生产者与补缺传播、观察池 0005 无损保全与纯日轨回看、涨停默认 `as_of_date = trade_date` 与日级限价四态证据、5 表基线退役与跨契约切换保护、Stage 2 后置门禁版本绑定以及 Phase 4 `decision_at` 与 `4a1502c` 完整条款回归｜独立新库 `stock_a_v2`，原生无前缀表）  
> **适用范围**：`feat/tushare-pro-v2` 独立分支（独立新 PG 库 `stock_a_v2` + 全新 Parquet 湖，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **技术栈**：Python 3.12+、`tushare`、`polars`、`numba`、`duckdb 1.5.5`、`pyarrow 24.0.0`、PostgreSQL 16（轻量状态与用户资产库）、FastAPI + Vue 3 前端 `frontend/`

---

## 1. 架构总览、存储契约与隔离边界

### 1.1 双引擎职责与物理隔离原则
- **Parquet 原始层（`lake/raw/`，ZSTD）**：仅由唯一写者在发布锁内合并写入、Polars/Numba 计算引擎只读（`fundamentals/` 与 `chips/` 按 `ts_code` 哈希拆 16 分桶）；**HTTP API / DuckDB 严禁直读 `raw/`**。
- **Parquet 不可变派生快照层（`lake/derived/snapshots/v_<ts>_<seq6>_<rand6>/`）**：包含基础维表镜像 `dims/`、核心时序与横截面表（`price_features_by_sym`、`daily_cross_section`、`sector_daily_metrics`、`limit_events`、`limit_daily_status`、`limit_board_coverage_day`、`market_thermometer`、`tdx_gn_today_only`）以及按年/全历史明细 `symbol_details/`；每个快照元数据与 PG `active_snapshot` 强制绑定 **`schema_contract_version`**（基线 V2 为 `v2.x`，V3 为 `v3.0`）。仅在**同一物理 Schema 契约**下未受影响年份允许走 `safe_hardlink_or_copy`（防 NTFS `WinError 1142`）；正式退役基线 5 张旧表后，真实磁盘分配块稳态目标 `≤ 6–8 GB`，全量重建峰值 `≤ 11 GB`。
- **配置与冷启动解耦**：正式湖根由 `config/runtime.defaults.json` `pro_v2.lake_root`（`G:/Stock_A_Data/lake`）读取，临时工作区由同盘平级 `pro_v2.work_root`（`G:/Stock_A_Data/work_tmp`）读取，强校验同盘且互不包含；支持不依赖旧 BaoStock 凭据的独立冷启动。
- **进程唯一纯内存 DuckDB + 游标池与租约二次复核**：
  - 严禁创建持久化 `.duckdb` 文件；维护进程唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4; SET memory_limit='6GB'`，实例级独立 `duckdb_spill/<pid>_<inst>` 隔离防互删），并发请求经 `main_con.cursor()` 共享 Buffer Pool；
  - 读者向 PG `snapshot_leases` 登记 `lease_token UUID` 后**二次复核活动目录可读性与契约版本**，与 GC 互斥锁配合消除读写竞态，确保新旧契约切换期间活动旧租约完整读完原快照；`latest_views.sql` 写失败仅标待刷新不回滚快照。
- **PostgreSQL 独立新库（`127.0.0.1:5432/stock_a_v2`，原生无前缀表）**：
  - 建连优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 强制覆写 `dbname="stock_a_v2"` 并强校验 `SELECT current_database() = 'stock_a_v2'`；
  - 增量前向迁移记录于 `stock.schema_migrations`（已应用 `0001–0004`，本轮新增 `0005_pro_v2_v3_arch_watch_pool.sql`，严禁倒改历史迁移）。
- **轻量个人资产备份恢复**：`/api/v2/assets/backup|restore` 仅导出用户不可再生资产（`user_watchlist`、`watch_pool` 含保留历史兼容列与透明退出配置、`watch_notes`），不默认导出可重算的 `watch_daily_track`，排除 Token，**不从老库 `stock_a` 导入数据**。

### 1.2 模块目录结构与职责分层（V3.1 精炼版）
严格遵循 `AGENTS.md` A04 与 `GEMINI.md` §5/§6（路由与查询物理分离、阈值集中 `thresholds.py`、单文件 `≤ 3,000 行`、零旧入口兼容壳）：
```text
src/stock_a/pro_v2/
├── config.py                     # 路径同盘校验、31接口契约、波段计划、制度日历与指数合同读取
├── client/
│   ├── rate_limiter.py           # 令牌桶(180次/60s)+跨进程锁+单接口100,000/日账本+三态错误解析
│   ├── tushare_market_fetcher.py # 接口 #1–#18 拉取清洗 + TDX当日只读GN
│   ├── tushare_fin_chip_fetcher.py # 接口 #19–#31 财报/预告快报/筹码/大宗拉取清洗
│   ├── backfill_runner.py        # 无长锁两级刷盘断点续传 + 窗口指纹绑定 + 缺分片硬校验 + 防休眠
│   └── pilot_drill.py            # Stage 1/2 演练与 V3 6项后置门禁（先过门禁再原子写SUCCESS）
├── lake/
│   ├── schemas.py                # 强类型Schema(v3.0)、单位白名单、双层位图字典、sanitize_df
│   ├── table_registry.py         # 派生表分区、日期列、业务唯一键、排序与契约版本注册表
│   ├── snapshot_manager.py       # 锁内合并、跨契约排他切换、同契约免父分区重复sanitize、租约+_trash GC
│   ├── views_renderer.py         # DuckDB latest_views.sql 与中文注释渲染
│   └── duckdb_reader.py          # 进程唯一DuckDB游标池、租约二次复核、动态T日QFQ/周月聚合(含ATR20/前高)
├── compute/
│   ├── thresholds.py             # 全业务冻结阈值、窗口天数、5套评分预设权重与状态关键词单一真相表
│   ├── _common.py                # 无I/O纯函数工具 + 全链唯一申万PIT成员映射 resolve_sw_pit_membership
│   ├── _numba_price_core.py      # @njit并行价格双管道、原子特征、PIT区间匹配与RPS/相对市场加速核
│   ├── _numba_limit_core.py      # @njit并行权威四态涨跌停、连板梯队与共性加速核(已剔旧R03/LOO)
│   ├── price_features.py         # 静态HFQ+RAW、四态bar_state、双管道(ACTUAL序列+日历对齐)、连续量价原语
│   ├── rolling_percentiles.py    # Numba BIT(Fenwick树) 5年估值中秩分位(1250原始窗) + 前60日分位 + RPS中秩
│   ├── core_profile.py           # 正式研究总体判定、RPS5/20/60/120、相对市场、总流通换手与落选原因
│   ├── limit_commonality_engine.py # 权威限价四态/3制度 + limit_events出生表 + limit_daily_status + 分制度共性与演化
│   ├── sector_rrg_engine.py      # 【V3核心】申万PIT五分母、停牌0%持平组合净值、L1/L2全历史自定义RRG与双轨主线分
│   ├── financial_pit_engine.py   # 多期PIT财报面板/单季拆季TTM/FUND_CHANGE/预告快报/改造F-Score/SUE/Sloan
│   ├── fund_flow_engine.py       # 主力资金/北向双轨/两融/龙虎榜1D(5键剔side)&3D/大宗
│   ├── chips_lights_engine.py    # 股东户数/质押/回购/减持(begin_date去重)/五维基本面排雷灯/三正向催化
│   ├── thermometer_engine.py     # 双轨温度计(6维冻结等权)+MKT-02+ALG-26(参与轴升级amount_ratio20)+日级摘要
│   ├── scoring_engine.py         # 【V3核心】五维轻量量价风控灯 + 双榜分离透明评分(W1基础榜 vs 四维主榜) + 未知隔离
│   ├── kline_structure_annotator.py # 【V3核心】单股K线按需纯函数结构注解(独立于limit，0落盘，QFQ坐标)
│   ├── watch_pool_engine.py      # 【V3升级】统一观察池生命周期(双层10灯、当前回撤/拆股/停牌边界、纯日轨投影)
│   └── backtest_engine.py        # SIGNAL_STATS(日期平权+匹配对照) + PORTFOLIO_SIM(15项裁判) + decision_at合同
├── factors/
│   ├── registry.py               # 声明式因子注册表(decision_at/available_at/202公开因子按需扩展/行业规模中性化)
│   └── v4_adapter.py             # AGY_V4与Astra V4统一只读适配器(7项硬证据/零TDX/decision_at绑定)
├── scheduler/
│   ├── pg_state.py               # 增量前向迁移(0001-0005)、PG状态/逐源水印/租约/观察池批写与纠错/契约版本
│   ├── w0_w1_fetcher.py          # W0_PREOPEN + 先daily后W0_EOD_VERIFY + W1独立应有池采集
│   ├── w2_w3_w4_fetcher.py       # W2/W3/W4采集 + 北京时间发布截止窗门禁
│   ├── stock_domain_updater.py   # 8大按股/周频/概念域增量日更(披露指纹去重+周六20%游标+TDX GN)
│   ├── m4_materializer.py        # 向量化增量M4物化 + 同有效成员集行业资金/估值回填(废除coalesce留旧值)
│   ├── pipeline_steps.py         # 【V3核心】线性5步纯向量化计算DAG(价格→涨停→行业RRG→M4→双轨评分)
│   ├── stage3_init_pipeline.py   # Stage 3无长锁分片断点全量初始化流水线(先VERIFYING_GATE再SUCCESS)
│   └── wave_orchestrator.py      # Wave 0–4调度、三类窗口真增量前态控制、断档升序推进与补缺滚动传播
└── api/
    ├── server.py                 # FastAPI原生应用、Host防护、统一异常处理
    ├── router.py                 # 路由装配汇总(仅include_router)
    ├── routes/<domain>.py        # 19能力族 / 33具体HTTP端点声明与参数校验(禁直写业务SQL)
    ├── queries/<domain>_queries.py # 按领域拆分的DuckDB/PG只读查询层(含涨停有界路径实时联查与按需K线注解)
    └── serializers.py            # 零NaN/Inf、双坐标显式标注与snapshot_seq信封
```

### 1.3 全湖统一数据类型与合规铁律
1. **唯一规范代码键 `ts_code`**：兼容 6 位 A 股码、`.BJ` 及退市整理码 `^T\d{5,6}\.(SH|SZ)$`；响应同时返 `ts_code` 与纯 6 位 `code`。
2. **强类型日期与时区**：日期列强制 `pa.date32()`（合法空结束填哨兵 `date(9999, 12, 31)`，**坏日期字符串转空前直接拒绝**）；时刻字段统一带 `Asia/Shanghai` 时区（`TIMESTAMPTZ`）。
3. **百分比统一小数与零 `NaN`/`Inf`**：仅白名单百分数列在采集清洗层单次 `/ 100.0` 转为小数落盘（计算引擎严禁二次换算）；写出 Parquet 与 JSON 序列化前清 `NaN/±Inf` 并启 `allow_nan=False`。
4. **双层风控、正向与评分位图唯一字典（`schemas.py`）**：
   - 基本面五维排雷灯 `risk_flags / risk_valid_mask`（`u8`，bits 0–4）：`high_pledge / heavy_reduction / st_warning / block_discount / cashflow_anomaly`（金融业 `cashflow_anomaly` 独立标不适用，不混入未知计数）；
   - 量价五维风控灯 `tech_risk_flags / tech_risk_valid_mask`（`u8`，bits 0–4）：`overextended / ma20_broken / severe_drop / high_vol_stall / low_liquidity`；
   - 三项正向催化 `positive_flags / positive_valid_mask`（`u8`，bits 0–2）：`active_repurchase / inst_net_buy_5d / holder_num_decline_2q`；
   - 评分维度覆盖掩码 `score_coverage_mask`（`u8`，bits 0–3）：`bit0=momentum / bit1=safety / bit2=flow / bit3=fundamental`；辅以 `score_tier`（`FULL_4D / PARTIAL_COVERAGE / BASE_ONLY`）、`safety_eval_status`（`ALL_VERIFIED / PARTIAL_UNKNOWN / ALL_UNKNOWN`）、`fundamental_applicable_group`（`FINANCIAL / NON_FINANCIAL`）；
   - 观察池统一警报掩码 `alert_flags / alert_valid_mask`（PG `INTEGER`，32 位）：`bits 0–4` 映射 `risk_flags`、`bits 8–12` 映射 `tech_risk_flags`，PG 强制 CHECK 约束 `(alert_flags & ~alert_valid_mask) = 0`。

---

## 2. Tushare Pro 31 接口契约与采集清洗硬化规则

### 2.1 通用采集、翻页、清洗与断点续传红线（Batch 1/3/4 已落地闭合）
1. **翻页完整性**：区分空末页、首分页为空与触顶超限；翻页合并校验首查键集合、去重与稳定排序，异常直接拆片或拒绝 `READY`。
2. **三分离与 `sanitize_df` 强校验**：0 行保 0 行；非空强制校验必需列完整、主键无重复、数值非法串/整数溢出显式拒绝、`bar_state` 非空且在合法枚举、未知列拒绝；缺失 `update_flag` 保留 `NULL/UNKNOWN` 严禁伪造 `'0'`。
3. **断点续传与单写者限流**：窗口指纹绑定 `(domain, start_date, end_date, sorted(codes))`；正行/零行分片缺物理文件或行数失配硬报错；跨进程文件锁累加、北京时间午夜重置并落盘、编程异常零重试。

### 2.2 31 接口核心契约摘要

| # | 接口名 | 关键字段、单位与清洗硬化规则（已落盘生效） |
| :-: | :--- | :--- |
| 1 | `trade_cal` | `exchange='SSE'`；末端超前目标日以证自然周/月闭合。 |
| 2 | `stock_basic` | 按 `SSE/SZSE/BSE × L/D/P` 全字段拉取+触顶分页兜底；保留 `T\d{5,6}` 退市码。 |
| 3 | `namechange` | 保留历史修订公告（禁晚公告裁剪旧 `end_date`），分离 `is_st` 与 `is_delisting_period`（缺失 fail-closed）。 |
| 4 | `disclosure_date` | 驱动按股财报增量探测（披露指纹去重），本身不证明财报已入库；上限 6,000 走分页。 |
| 5 | `daily` | `vol*100` 转股、`amount*1000` 转元；**`pre_close` 为交易所除权参考前收，`pct_chg` 原始为百分数（采集层单次 `/ 100.0` 转小数落盘，下游严禁二次换算）**；校验 OHLC 包络与应有在市集合；触 5,700 拆片恢复。 |
| 6 | `adj_factor` | 独立全量在市池校验（停牌股保留合法除权因子）；核正有限与唯一键。 |
| 7 | `daily_basic` | 万股/万元乘 10,000；总流通 `turnover_rate` 与自由流通 `turnover_rate_f` 分列。 |
| 8 | `index_daily` | 8 大核心指数（含 `399317.SZ`）按区间一次拉取，独立校验挂牌日与会话差集。 |
| 9 | `stk_limit` | 显取 `pre_close`；过滤百万哨兵假限价；按制度日历（含 2026-07-06 主板风险警示 10% 切换）与权威限价转整数分比较，严禁按 ST 名称统一硬推 5%。 |
| 10 | `suspend_d` | `daily(vol>0)` 优先裁决盘中停复牌；W0_EOD_VERIFY 严格位于 `daily` 之后；支持跨日续停继承。 |
| 11 | `moneyflow` | 手×100、万元×10,000 仅标准化一次（`buy/sell_*_amount` 原始万元转元）；净流入占比分母直接取同覆盖 `daily.amount`（`vol==0` 置 `NULL`）。 |
| 12 | `moneyflow_hsgt` | 180 日拆片，接独立 `raw/hk_trade_cal.parquet` 区分港股休市停通、2024-08-19 停披与缺数；仅展净流入不展占比。 |
| 13 | `margin` | 过滤 `SSE/SZSE` 先合再差分 `Δrzye`，供 `thermometer_full`。 |
| 14 | `margin_detail` | 半连接 `stock_basic` 剔 ETF；净买=`rzmre - rzche`。 |
| 15 | `top_list` | 按 `(ts_code, trade_date, reason)` 键，防多原因重复累加。 |
| 16 | `top_inst` | 保留 `MULTI_DAY` 不降级 `UNKNOWN`；原始层按 `(ts_code, trade_date, reason, side, seq_no)`；**1D 汇总层按 5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔 `side`）去重消除双榜双计**。 |
| 17 | `index_classify` | `SW2021` L1/L2/L3 按 `industry_code` 准确下钻，防 `index_code` 混用。 |
| 18 | `index_member_all` | `Y/N` 双拉合并；坏 `out_date` 转空前直接拒绝；**全链统一左闭右开 `in_date <= T < out_date`（同日换行业仅归新行业）**；真实脏数据双区间冲突隔离计入冲突分母；实体键与清洗主键对齐。 |
| 19–21 | `income` / `balancesheet` / `cashflow` | `report_type='1'`；显取 `n_incr_cash_cash_equ`、`n_cashflow_act`、`stot_out_inv_act`、`oper_cost`；流量表年内相减拆季；缺失 `update_flag` 保 `UNKNOWN`。 |
| 22 | `fina_indicator` | `[2018-01-01..today]` 分窗+触顶二分；显式百分数列白名单 `/ 100.0`。 |
| 23 | `dividend` | 全历史修订事件 5 键 `(ts_code, end_date, ann_date, div_proc, ex_date)` 落盘，查询按 `as_of_date` 动态过滤阶段可见性（实施行禁回退 `ann_date`）。 |
| 24 | `forecast` | 去重键纳入 `update_flag`；全历史版本落盘，查询端动态裁决快报优先，首页按 `(prev_open_date, T]` 覆盖周末公告。 |
| 25 | `express` | 可比正基数重算 `n_income / yoy_net_profit - 1`，负转正单列，去 `yoy_dedu_np` 依赖。 |
| 26 | `stk_holdernumber` | 先 `ann_date <= T` 过滤再按不同 `end_date` 降序取末三期严格递减。 |
| 27 | `top10_floatholders` | 仅留十大流通股东（已裁撤 `top10_holders` 死定义）；榜外≠清仓。 |
| 28 | `stk_holdertrade` | 采集显传 `fields` 含 `begin_date/close_date` 支撑宽区间进展去重；比例按同日标准化 `float_share`。 |
| 29 | `pledge_stat` | 废除无证补零；历史标 `NON_PIT_END_DATE`；周频登记（非北交双口径同源）与 10 自然日有效期。 |
| 30 | `repurchase` | 同方案演进流，分离「完成态」与「进行中」，孤立终止/撤回严禁复活旧计划。 |
| 31 | `block_trade` | 合法同值多笔保留且 `row_seq` 顺序无关；区分全日替换与单股补漏；整数分判 `10×price <= 9×close`。 |

---

## 3. Parquet 数据湖瘦身架构、契约切换与轻量 PG 状态库

### 3.1 派生快照目录拓扑（V3.1 精准基线对齐：正式退役 5 张表）
- **正式退役的基线 5 张旧派生表**（对应提交基线 `387f101` `table_registry.py`，在 V3 契约切换中一次性移除 Schema、注册表、物化、视图与中文注释）：
  - `d1_structure_anchors`（改 `/api/v2/stock/kline` 按需实时纯函数计算，0 落盘）
  - `d2_episode_state`（由 PG `watch_pool` 统一承接持续跟踪）
  - `stock_near_miss`（双轨连续评分无需补丁表）
  - `r03_frozen_baskets`（由 `sector_daily_metrics` 自定义 RRG 列替代；并声明停止承诺固定出生篮子留存/收益）
  - `stock_radar_events`（首页高价值异动由派生表 + PG `watch_daily_track` 按统一去重键实时聚合）
  - *注：暂停改动草稿中曾提案拆分但从未发布的 `r03_birth_baskets` 与 `r03_basket_daily_state` 予以直接废弃，不进入正式注册表。*
- **保留并升级的核心派生表（Schema `v3.0` 契约）**：
  1. `price_features_by_sym/year=YYYY/part.parquet`（按 `(ts_code, trade_date)` 排序）：
     - 剔除 9 个旧 `d0_*` 专列；保留通用双管道与原子列：`ts_code, trade_date, bar_state, is_intraday_suspend, missing_cumsum, adj_factor, raw_open/high/low/close/pre_close/vol/amount, hfq_open/high/low/close, hfq_ma5/10/20/60/120/250, hfq_atr20, hfq_prior_high20, hfq_prior_low20, ret1/3/5/20/60, amount_ma20, amount_ratio20, clv, bias20_atr, ma20_slope_atr, pos60, dist_to_high20, volatility20, range_ratio20`。
  2. `daily_cross_section/year=YYYY/part.parquet`（按 `(trade_date, ts_code)` 排序）：
     - 剔除 19 个旧 `d0/d1/d2/r03_loo/priority_v1/risk_level` 状态机列；
     - 保留身份、价格、估值、RPS、M4 指标：`trade_date, ts_code, bar_state, is_research_universe, is_bj, is_st, is_delisting_period, sw_l1_code, sw_l2_code, sw_l3_code, raw_close, pct_chg, raw_amount, up_limit, down_limit, turnover_rate, turnover_rate_f, turnover_pct60, total_mv, circ_mv, pe_ttm, pb, ps_ttm, dv_ttm, pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y, rps5/5_chg1/5_chg3, rps20/20_chg1/20_chg3, rps60, rps120, ma_bull, f_score, sue, sloan_accrual, moneyflow_net_yuan, moneyflow_net_ratio, risk_flags, risk_valid_mask, positive_flags, positive_valid_mask, exclusion_reason`；
     - **新增 V3.1 连续原子、行业背景、未知隔离与双轨评分列**：`bias20_atr, ma20_slope_atr, amount_ratio20, clv, pos60, dist_to_high20, volatility20, sw_l2_price_strength, sw_l2_rrg_quadrant, sw_l2_rs_ratio, sw_l2_rs_momentum, sw_l2_strength_score, tech_risk_flags, tech_risk_valid_mask, score_momentum_w1, score_momentum, score_safety_tech, score_safety_known, score_safety_min, score_safety_max, unknown_risk_count, safety_eval_status, score_flow, is_margin_eligible, score_fundamental, fundamental_applicable_group, score_fundamental_group_pct, score_price_base, score_price_base_rank, composite_score, partial_composite_score, score_tier, score_coverage_mask, composite_rank`。
  3. `sector_daily_metrics/year=YYYY/part.parquet`（按 `(trade_date, sector_level, sector_code)` 排序）：
     - 剔除旧 R03 列（`wilson_lower, qual_tier, rotation_state, has_suspended_birth_member, overlap_score, overlap_conflict_count`）；
     - 保留 PIT 五分母、基础强弱、涨停共性演化与 M4 资金估值列：`trade_date, sector_level, sector_code, sector_name, member_count, active_count, suspended_count, missing_count, conflict_count, coverage_ratio, rs5_pct, rs20_pct, breadth, ma20_width, top1_amount_concentration, limit_up_count, limit_up_count_ex_st, expected_limit_up, excess_limit_up, expected_limit_up_ex_st, excess_limit_up_ex_st, commonality_lift, commonality_lift_ex_st, evolution_*(含ex_st), moneyflow_net_yuan, moneyflow_covered_amount, moneyflow_net_ratio, median_pe_ttm_pct5y`；
     - **新增自定义 RRG（仅 L1/L2 有效，L3 置 NULL）与双轨主线列**：`sector_index_val, rs_raw, rs_momentum_raw, rs_ratio, rs_momentum, rrg_quadrant, rrg_prev_quadrant, rrg_quadrant_streak, sector_price_strength, sector_strength_score, sector_score_coverage_mask`。
  4. `limit_events/year=YYYY/part.parquet`（极轻出生事件表，零跨年反写）+ **`limit_daily_status/year=YYYY/part.parquet`**（极轻日级权威限价四态证据表）+ `limit_board_coverage_day.parquet`：
     - `limit_events` 仅存当日涨停/跌停/炸板出生事实（`trade_date, ts_code, board_group, is_st, limit_regime_status, limit_reason, up_limit, down_limit, raw_close, is_limit_up, is_limit_down, is_broken_limit_up, is_one_word_up, streak_days, streak_status, sw_l2_code, prior_pattern, pre_ret5, pre_pos20`）；删除 `fwd_ret_1d..30d` 等 13 个跨年回写列；
     - **`limit_daily_status`** 仅存全研究池逐日最小限价四态证据（`trade_date, ts_code, limit_regime_status, is_limit_up, is_limit_down, is_broken_limit_up`，按 `(ts_code, trade_date)` 排序，ZSTD 极致压缩），同时服务 Step 5 `severe_drop` 三态 OR 与涨停按需路径精确区分「后续从未再板 `FALSE` / 曾再板 `TRUE` / 某日限价未知 `UNKNOWN`」。
  5. `market_thermometer.parquet`、`tdx_gn_today_only.parquet`、`dims/*.parquet` 与 11 张 `symbol_details/*`（保留 Batch 3 `clear_ranges` 撤回保护）。

### 3.2 快照发布、契约前向切换与性能硬化协议
- **显式写模式与契约版本绑定**：`FULL_PARTITION` / `UPSERT_DATES(target_dates)` / `UPSERT_SYMBOL_DAY` / `CLEAR_RANGE(explicit_range)`；快照 `manifest.json` 与 PG `active_snapshot` 强制登记 `schema_contract_version`（V3 为 `v3.0`）；Stage 2/3、日更、诊断、备份恢复与 DuckDB Reader 统一核验契约身份。
- **V2 → V3 排他切换与回退红线（闭合 `V3-P0-08`）**：
  - 仅在 **父快照与新快照 `schema_contract_version` 一致且目标表物理列契约未变更** 时，才允许未触及年份硬链接复用及脏年跳过父快照 `sanitize_df`；
  - 跨契约升级（V2 → V3）时，凡 Schema 发生变更的派生表（`price_features_by_sym / daily_cross_section / sector_daily_metrics / limit_events / limit_daily_status`）**严禁硬链接旧契约历史年份**，必须按 `FULL_PARTITION` 从权威原始层全历史重建并原子发布新快照（同契约不变表如 `dims/*` 与未改动的 `symbol_details/*` 允许核验后复用）；
  - 发布在独立 `_staging` 完成，通过 PG `snapshot_leases` 保证旧活动租约读完原快照、失败则原子回退原 `active_snapshot` 不损坏现役视图；真实历史重刷、清理与发布仍须按 `AGENTS.md` A07 与 G3 获得明确授权。
- **同契约日更优化分项验收（闭合 `P1-06`）**：在同契约 `UPSERT_DATES` 中，对父快照已发布历史行跳过重复 `sanitize_df`（仅校验增量新行），但脏年仍会读取合并排序写出该年分区；文档与压测严格区分**「免父分区重复清洗」**与**「免整年重写」**两项指标，不混淆宣称。

### 3.3 轻量 PG 状态库与 `0005` 观察池统一生命周期前向迁移（闭合 `V3-P0-06`）
在既有 `0001–0004`（含 `0004` 已实现的 `INTEGER` 32 位警报掩码与 `chk_watch_pool_exit_consistent`）基础上，新增 **`migrations_v2/0005_pro_v2_v3_arch_watch_pool.sql`**（严守 A10 不倒改旧迁移，全表/列/约束附原生中文注释）：
1. **迁移前只读盘点与无损保全**：
   - 执行 `0005` 前先只读盘点 `watch_pool` 存量中除 `episode_id` 外相同的历史碰撞组；**保留既有 `episode_id` 列（标 `@deprecated` 历史兼容列）与全部 `watch_id`、日轨、笔记、冻结入池价与入池理由，绝不删列撞键或暴力合并丢记录**；
   - 唯一业务身份键保持兼容 `(ts_code, strategy_track, entry_source, strategy_id, entry_date, COALESCE(episode_id, ''))`（新记录 `episode_id` 恒为 `NULL`，靠 `strategy_id` 区分多策略），并新增可选 `request_idempotency_key TEXT`（部分唯一索引 `WHERE request_idempotency_key IS NOT NULL`）防重复提交；
   - `strategy_track` CHECK 扩展支持 `'SWING_TRACK'`, `'TREND_TRACK'`, `'FACTOR_TRACK'`, `'MANUAL_TRACK'`（同时兼容旧值 `'D2_SHORT_MID'`, `'LONG_ACCUM_S1_S4'` 防旧行破坏）；`d2_state` 列保留但标 `@deprecated`（不再参与退出或驱动状态，新写入恒置 `'NOT_APPLICABLE'`）；同步更新读写层与资产备份恢复字段。
2. **双层 10 灯位图强约束与未评估态**：
   - 沿用 `0004` 的 `INTEGER`（32 位），收口十灯位序（`bits 0–4` 基本面五灯、`bits 8–12` 量价五灯），在 `watch_pool` 与 `watch_daily_track` 均新增 CHECK 约束 **`(alert_flags & ~alert_valid_mask) = 0`**（命中位必为有效位子集）；
   - 新增 `track_signal_status TEXT NOT NULL DEFAULT 'UNEVALUATED'`（枚举：`UNEVALUATED / HEALTHY / ALERT_TRIGGERED / STOP_TRIGGERED / NOT_APPLICABLE`），**存量未评估旧行与无日轨日期默认 `'UNEVALUATED'`，严禁默认 `'HEALTHY'`**；
   - `watch_daily_track` 新增 **`current_drawdown_hfq DOUBLE PRECISION`**（当日相对截至当日最高收盘的当前回撤，与历史最大回撤 `max_drawdown_hfq` 严格分列）与 **`synced_snapshot_seq BIGINT`**（记录日轨所据快照序号）；`watch_pool` 同步增加 `last_synced_snapshot_seq BIGINT`。
3. **系统策略透明退出规则与 5 类硬边界反例**：
   - 新增透明退出配置列：`stop_loss_pct`（`< 0 AND > -1`）、`max_drawdown_exit_pct`（`< 0 AND > -1`，基于 `current_drawdown_hfq`）、`exit_on_ma20_break BOOLEAN NOT NULL DEFAULT FALSE`、`max_hold_sessions INTEGER CHECK (> 0)`；
   - **5 类必测硬边界**：① 入池 100 → 最高 120 → 随后 105：`current_drawdown_hfq = -12.5%`、历史 `max_drawdown_hfq` 保留全程最深回撤，两者独立分列；② 拆股 RAW 100→50 但 HFQ 连续时**绝不触发**价格型止损/回撤/MA20 退出；③ 缺价或非 `ACTUAL`（`hfq_close IS NULL` / 陈旧价）**严禁自动触发**价格型退出；④ 停牌日不触发价格型止损，但时间到期 `max_hold_sessions` 按官方交易日独立触发退出（停牌视图估值仍沿用最近 `ACTUAL` 并标注基准日）；⑤ 手工 `entry_source = 'MANUAL'` 或 `strategy_track = 'MANUAL_TRACK'` 在任何配置组合下**永不自动退出**。
4. **纯日轨历史投影、实时/纠错分离与并发保护**：
   - `project_watch_record_as_of(as_of_date)` 严格仅消费 `trade_date <= min(as_of_date, eff_exit_date)` 的日轨、笔记与退出事实；**若截至 `as_of_date` 无日轨记录，警报置 `alert_flags=0, alert_valid_mask=0, track_signal_status='UNEVALUATED'`，严禁回退读取 `watch_pool` 主表最新 `alert_flags`**（彻底堵死 D9 污染 D5）；
   - 常规日更 `sync_watch_pool_daily_tracks` 仅对 `watch_status = 'ACTIVE'` 批量 SQL 写入（`P1-34b`），并通过事务与行锁（`SELECT ... FOR UPDATE`）防并发覆盖，支持快照已发布但日轨失败时按 `snapshot_seq` 幂等重试；授权历史纠错（如行情重刷后修订已退出或早发现退出的记录）走独立显式修复接口，与实时日更物理分离；
   - 视图层分离展示 `last_actual_trade_date`（最后实际成交日）、`track_data_date`（日轨数据日）、`synced_snapshot_seq`（快照序号）与停牌沿用上日时的超额基准日 `bench_ref_date`（闭合 `V3-P2-03`）。
5. **契约版本与 Stage 2 门禁字段**：
   - `active_snapshot` 新增 `schema_contract_version TEXT NOT NULL DEFAULT 'v2.7'`（V3 发布写 `'v3.0'`）；`job_runs` 新增 `schema_contract_version TEXT` 与 `gate_verified BOOLEAN NOT NULL DEFAULT FALSE`，支撑 G3 版本绑定验证。

---

## 4. Polars + Numba 向量化计算引擎与 V3.1 核心算法精确规格

### 4.1 价格双管道、三类窗口依赖与 K 线聚合（闭合 `V3-P0-01 / P1-03`）
1. **双管道隔离（废除旧第三管道 `D0_SESSION_R2`）**：
   - **管道 A（`TECH_ACTUAL_R1` 合法实际成交序列）**：仅使用 `bar_state == 'ACTUAL'` 推进 `MA5/10/20/60/120/250`、`ATR20`（21 根有效 K 线算 20 个相邻 TR，前缀缺口检至前收）、`prior_high20 / prior_low20`（严格前 20 根不含今日）、`amount_ma20`、`amount_ratio20 = raw_amount / mean(prev_20_actual_amount)`（同步承接 `ALG-26` 参与轴 M 类升级）、**`clv = (hfq_close - hfq_low) / (hfq_high - hfq_low) ∈ [0, 1]`**（统一 `[0, 1]` 尺度；一字 `H == L` 时按有效 `pct_chg > 0 → 1.0`、`< 0 → 0.0`、`== 0 → 0.5`，`pct_chg` 缺失置 `NULL`）、`bias20_atr = (hfq_close - hfq_ma20) / hfq_atr20`（`hfq_atr20 <= 1e-6 * hfq_close` 置 `NULL`）、`ma20_slope_atr = (hfq_ma20 - hfq_ma20[t-5]) / hfq_atr20`（沿用原 `ma_slope20_atr` 公式并统一列名为 `ma20_slope_atr`）、`pos60`、`dist_to_high20 = hfq_close / hfq_prior_high20 - 1`、`volatility20`、`range_ratio20`。遇 `DATA_MISSING` 截断清零，遇 `SUSPENDED` 保持前态但停牌当日不产生新指标；
   - **管道 B（`CROSS_SESSION_R1` 官方交易日历端点）**：用于 `RPS5/20/60/120`、1/3 日 RPS 变化、相对市场超额收益与 `MKT-02` 宽度，先左连接 `SSE` 官方交易日历对齐，严禁跨缺日差分；
   - **闭合周期窗口**：周/月 K 线按自然周/自然月完整官方会话边界聚合，区分 `CLOSED/UNFINISHED` 与 `COMPLETE/INCOMPLETE`。
2. **四种分位算法严格隔离（Numba BIT 加速）**：
   - RPS 横截面：`100 × (小于数 + 0.5 × (等于数 - 1)) / (N - 1)`，`1e-9` 分桶防复权尾差；
   - `turnover_pct60` / `pos60`：严格前 60 根 `ACTUAL`（不含今日）+ 一半平值；
   - 5 年估值中秩分位（`PE_TTM / PB / dv_ttm`）：**先保留最近 1,250 根 `ACTUAL` 原始窗口（含前 1,249 根 + 今日；非正值与空值均照样占位计数），再在窗内滤正值**，有效正值 `< 250` 置空，中秩公式 `(小于数 + 0.5 × 等于数) / 总数`，采用 Fenwick 树（BIT）+ `@njit(parallel=True)` 压至 `O(N×T×log 1250)`（坐标压缩索引实现须通过未来极端值反例验证历史排名严格不变）；
   - 温度计 250 日分位：含当日官方会话，中秩 `100 × (小于数 + 0.5 × 同值数) / N`。
3. **K 线日/周/月聚合（Batch 1 已闭合）**：空 `bar_state` 拒映 `ACTUAL`；缺口周 OHLC/量额置空，补齐 `ATR20` 与 `prior_high20`，停牌/退市仅在可证无除权下安全回退 QFQ 因子，否则返回 `COORD_SCALE_UNAVAILABLE`。

### 4.2 【V3 核心引擎 1】申万 PIT 行业项目自定义 RRG 与双轨主线分（`sector_rrg_engine.py`，闭合 `V3-P0-02/03, P1-01/02/08`）
1. **唯一规范 PIT 成员映射与五分母（供价格截面、涨停共性、RRG、M4 与下钻共用）**：
   - 在 `_common.py` 沉淀唯一纯函数 `resolve_sw_pit_membership`，全链统一采用**左闭右开 `in_date <= T < out_date`**（同日退出 A、进入 B 仅归属 B）；
   - 若因源数据异常导致同股同日在同层级命中 $\ge 2$ 个有效行业区间，归入 `conflict_symbols`（隔离不入单行业收益分子，但**强制计入涉事行业的 `conflict_count` 与应有分母 `member_count`**，严禁剥离虚抬覆盖率）；
   - 对每个行业 $s$ 与官方交易日 $t$ 透出五分母：`member_count`（应有研究池总数 = `active + suspended + missing + conflict`）、`active_count`（`ACTUAL` 且 `pct_chg` 有限非空）、`suspended_count`（已证实 `SUSPENDED`）、`missing_count`（真实缺数/非有限）、`conflict_count`（双区间冲突）；
   - 覆盖门禁（合格观察必要条件）：`member_count >= 5`、`(active_count + suspended_count) / member_count >= 0.80`（即真实缺数+冲突 $\le 20\%$）且 `active_count / member_count >= 0.50`（防超半数停牌行业伪净值）。
2. **停牌 0% 持平组合等权净值与全历史直接递推（仅 L1/L2 计算 RRG，L3 仅保留基础指标/涨停共性）**：
   - 满足覆盖门禁且基准指数 `399317.SZ`（由配置合同读取）当日有有效正收盘 $B(t) > 0$ 时，称为该行业的一个**合格观察**：
     - 组合等权日收益（停牌估值持平为 `0.0`，例如 5 股中 4 股各涨 10%、1 股停牌 → `40% / 5 = 8%`）：
       $$r_s(t) = \frac{1}{\text{active\_count} + \text{suspended\_count}} \sum_{i \in E_s(t)} \text{pct\_chg}_i(t)$$
     - 净值递推：$I_s(t) = I_s(t_{\text{prev\_valid}}) \times (1 + r_s(t))$（分段首个合格日初始化 $I_s(t_0) = 1000.0$，恢复首日作新分段基准不跨缺口计收益）；
   - **断段、基准缺失与全历史递推规则**：
     - 基准 $B(t)$ 缺失或 $\le 0$ 时，当日**不推进任何行业净值与 EMA**，全行业 `rrg_quadrant = 'UNKNOWN'`；
     - 某行业非合格日不计入合格观察序列，且 `rrg_quadrant = 'UNKNOWN'`、**中断并重置 `rrg_quadrant_streak = 0`**；
     - 若某行业连续超过 **5 个官方交易日**不满足合格观察，则**切断分段**，重置净值与 EMA 预热状态（恢复后重新从第 1 个合格观察起算）；
     - **全历史直接递推（彻底废除 120 日冷启动）**：L1(31)+L2(134) ≈ 165 行业 × 1,500 日仅 24.7 万行，日更与历史修订均直接从权威起点全历史递推（预期 `< 30 ms`），天然保证全量、增量与历史修订绝对零尾差。
3. **项目自定义 RRG 坐标（全因果、精确预热第 60 / 70 / 74 合格观察）**：
   - 本公式为**项目自定义 RRG 坐标**（不声称等价专有 JdK 指标）；同步落盘相对基准趋势原值 `rs_raw`、`rs_momentum_raw` 与同层相对位置 `rs_ratio`、`rs_momentum`：
   - 沿行业当前分段的合格观察序号 $k = 1, 2, \dots$ 递推标准 EMA（前 $m$ 期简单均值 SMA 播种，$\alpha = 2/(m+1)$）：
     - $RS_s(k) = 100 \times I_s(k) / B(k)$；
     - $E_{10}(k) = \text{EMA}_{10}(RS_s)(k)$（$k \ge 10$），$E_{60}(k) = \text{EMA}_{60}(RS_s)(k)$（$k \ge 60$）；
     - 强度原值：$R_{\text{raw}, s}(k) = E_{10}(k) / E_{60}(k) - 1$（**最早在第 60 个合格观察产出**）；
     - 10 阶滞后差：$M_{\text{raw}, s}(k) = R_{\text{raw}, s}(k) - R_{\text{raw}, s}(k - 10)$（沿合格观察序号滞后 10 阶，**最早在第 70 个合格观察产出**）；
     - 5 日动量平滑：$M_{\text{sm}, s}(k) = \text{EMA}_5(M_{\text{raw}, s})(k)$（第 70..74 共 5 期 SMA 播种，**最早在第 74 个合格观察产出**，第 73 个尚不足返回 `NULL`）。
   - **当日同层级稳健横截面标准化（防止单极端行业挤压）**：
     - 在当日同层级（L1 池或 L2 池，要求当日有有效原值的行业数 $\ge 5$）上分别对 $R_{\text{raw}}$ 与 $M_{\text{sm}}$ 计算稳健尺度 $s_{\text{MAD}} = 1.4826 \times \text{median}(|x - \text{med}|)$；若 $s_{\text{MAD}} > 10^{-12}$，先将极端值缩尾至 $[\text{med} - 3.5 s_{\text{MAD}}, \text{med} + 3.5 s_{\text{MAD}}]$，再计算样本均值与样本标准差（`ddof=1`）；若标准差 $\sigma \le 10^{-12}$（全等值/近零方差退化），当日同层相对坐标置 `UNKNOWN`（原值 `rs_raw / rs_momentum_raw` 仍可读以判断全行业同步跑赢基准）；
     - 标准化并截尾 `[-3.0, +3.0]`：`rs_ratio` $= 100 + 10 \times \text{clip}(z_R, -3, 3) \in [70, 130]`，`rs_momentum` $= 100 + 10 \times \text{clip}(z_M, -3, 3) \in [70, 130]$；
     - 四象限严格边界：`rs_ratio >= 100 & rs_momentum >= 100 → LEADING`；`>= 100 & < 100 → WEAKENING`；`< 100 & < 100 → LAGGING`；`< 100 & >= 100 → IMPROVING`；任一为空 → `UNKNOWN`。
4. **行业主线双轨得分与「Top1 成交额集中度防独狼惩罚」（杜绝 W1→W2 跳水）**：
   - 全市场当日合法零涨停（所有行业 `excess_limit_up == 0`）时，涨停聚集分位统一置中性 **`50.0`**（对排序严格中性）；
   - **W1 固定价格基础强弱 `sector_price_strength`**（绝不消费 W2 资金，供 `score_price_base` 锁定）：`0.40 * RRG分(0.6*P(rs_ratio)+0.4*P(rs_momentum)) + 0.35 * 广度分(0.5*P(ma20_width)+0.5*P(breadth)) + 0.25 * 涨停聚集分(P(excess_limit_up))`（RRG 预热未满前以 `rs20_pct` 代位 RRG 分并在 `sector_score_coverage_mask` 标明）；
   - **W2 完整主线综合得分 `sector_strength_score`**（严格要求 RRG/价格、广度、资金、涨停 4 块齐全方可结算，**缺资金时不重归一**）：`0.40 * RRG分 + 0.25 * 广度分 + 0.20 * 资金共振分(P(moneyflow_net_yuan / moneyflow_covered_amount)) + 0.15 * 涨停聚集分(P(excess_limit_up))`；
   - **「Top1 成交额集中度防独狼惩罚」**：当 `top1_amount_concentration > 0.50` 时，双轨分均扣减 `min(20.0, 40.0 * (top1_amount_concentration - 0.50))`（截断 `[0, 100]`；准确反映成交额集中度，不冒充单股收益贡献度）；`commonality_lift` 与行业 `median_pe_ttm_pct5y` 同步落盘供看板展示与筛选，不重复入分。

### 4.3 【V3 核心引擎 2】五维量价风控灯与双榜分离连续评分（`scoring_engine.py`，闭合 `V3-P0-04, P1-03/04`）
- **作用对象**：当日 `is_research_universe = True` 且 `bar_state == 'ACTUAL'` 的正式研究证券；非研究总体与停牌股评分与排名均为 `NULL`。
- **五维轻量量价风控灯（`tech_risk_flags / tech_risk_valid_mask`，阈值集中 `thresholds.py`）**：
  - bit 0 `overextended`：`bias20_atr >= 3.0`；
  - bit 1 `ma20_broken`：`hfq_close < hfq_ma20 * 0.97`（依赖 `hfq_close > 0` 且 `hfq_ma20 > 0`）；
  - bit 2 `severe_drop`：**严格三态 OR**——已证 `pct_chg <= -0.08` 或已证 `is_limit_down == True` 即 `TRUE`（即使另一项缺失）；两者均已证为假才 `FALSE`；其余（如已知 `-0.05` 但限价状态未知）置 `UNKNOWN`（`valid_mask = 0`，绝不标安全）；
  - bit 3 `high_vol_stall`：`bias20_atr >= 2.0` 且 `amount_ratio20 >= 2.0` 且 `clv < 0.40`（`clv ∈ [0, 1]`；`amount_ma20 <= 0` 或无量时 `amount_ratio20` 为空，该位标 `UNKNOWN`）；
  - bit 4 `low_liquidity`：`amount_ma20 < 20_000_000.0`；
  - 停牌、复牌、无量、零均额、除权（HFQ 连续 + 交易所参考前收 `pct_chg`）分别按有效输入判定，缺必要输入时 `valid_mask = 0`。
- **四维子分与未知隔离细则（横截面中秩 `P(x)` 仅在当日研究总体有效非空集上计算）**：
  1. **量价动量双轨**：
     - **`score_momentum_w1`**（纯 W1 锁定）：`RPS20`(0.35) + `RPS60`(0.25) + `P(ma20_slope_atr)`(0.20) + `sw_l2_price_strength`(0.20，行业预热未满回退 `sw_l2_rs20_pct`)；要求 `RPS20` 非空且至少 3 项有效，按有效项权重比例归一；
     - **`score_momentum`**（全维用）：将第 4 项替换为 W2 完整 `sw_l2_strength_score`（W2 未到前为空）。
  2. **安全低拥挤（已知/未知/不适用彻底分离）**：
     - **`score_safety_tech`**（纯 W1 锁定）：起点 `100.0`，扣减 `bias20_atr > 2.0 → min(25, 12.5*(bias20_atr-2))` + 量价灯已核命中扣分（`ma20_broken: 15, severe_drop: 20, high_vol_stall: 12, low_liquidity: 15`），截断 `[0, 100]`；
     - **全维安全输出**：分离「金融业不适用（`cashflow_anomaly` 不计入适用灯池）」与「适用但未知」；计算：① `score_safety_known`（在 `score_safety_tech` 基础上扣减基本面五灯已核命中项：`st: 25, high_pledge: 18, heavy_reduction: 15, cashflow_anomaly: 15, block_discount: 10`，截断 `[0, 100]`）；② `unknown_risk_count`（适用但 `valid_mask == 0` 的量价+基本面风险灯个数）；③ 诚实区间 `score_safety_max = score_safety_known`、`score_safety_min = max(0, score_safety_known - sum(所有未知适用灯的对应扣分))`；④ `safety_eval_status`（`ALL_VERIFIED` 当 `unknown_risk_count == 0`、`PARTIAL_UNKNOWN` 当部分未知、`ALL_UNKNOWN` 当全未知）；
     - **主榜安全分取值红线**：严禁未知适用风险取得已核满分 `100` 的同等资格！进入主榜的安全分取保守期望 `score_safety = score_safety_known - 0.5 * (score_safety_max - score_safety_min)`（或等价于每个未知适用灯按半额不确定性扣分），且 `LOW_RISK` 预设与首页安全雷达强制硬门槛 **`unknown_risk_count == 0` 且零基本面重雷**。
  3. **`score_flow`（资金与筹码，bit 2）**：
     - `flow_5d_ratio` 分位 (0.40)：`Σ(近5会话有效主力净额) / Σ(同有效日 daily.amount)`（需至少 4 有效日）；
     - `flow_20d_ratio` 分位 (0.25)：`Σ(近20会话有效主力净额) / Σ(同有效日 daily.amount)`（需至少 16 有效日）；
     - 近 5 日 1D 机构净买正向 (0.15)：已核命中 100 / 已核未中 50；
     - 融资净买占流通市值分位 (0.10)：仅在当日两融标的池上排分位；非两融标的显式标 `is_margin_eligible = False`、赋政策中性 `50.0`（展示适用性标志）；
     - 回购与户数连降正向 (0.10)：两项各 50%（已核命中 100 / 已核未中 50，至少 1 项已核）；
     - 当日 W2 主力资金未覆盖或 `flow_5d_ratio` 与 `flow_20d_ratio` 均空时 `score_flow = NULL`。
  4. **`score_fundamental`（财务与估值，bit 3）**：
     - 显式落盘 `fundamental_applicable_group = 'FINANCIAL' | 'NON_FINANCIAL'`；
     - 非金融股：改造 `F-Score/9×100`(0.30) + `P(sue)`(0.25) + `P(-sloan_accrual)`(0.15) + 估值性价比 `100 - 0.5*(pe_ttm_pct5y + pb_pct5y)*100`（负 PE/PB 不给高分，单有效取单值）(0.20) + 近期业绩高增长/扭亏催化(0.10)；有效项 `< 2` 置 `NULL`；
     - 金融股：剔除不适用的 F-Score 与 Sloan，按 `P(sue)`(0.45) + 估值性价比(0.36) + 业绩催化(0.19) 合成（有效项 `< 2` 置 `NULL`）；
     - 为消除两套量尺隐性偏斜，同步计算并落盘**同适用组内横截面中秩分位 `score_fundamental_group_pct`**（主榜综合分默认消费 `score_fundamental_group_pct` 以确保金融与非金融同尺可比，同时保留原始 `score_fundamental` 供个股拆解）。
- **双榜分离与 5 套风格预设矩阵（集中于 `thresholds.py`）**：
  - **W1 固定基础榜（`score_price_base` / `score_price_base_rank`）**：`0.65 * score_momentum_w1 + 0.35 * score_safety_tech`，W1 17:20 就绪即锁死，**绝不被晚间 W2/W4/W3 改写**；
  - **四维全齐主榜（`composite_score` / `composite_rank`）**：**严格要求四维全齐（`score_coverage_mask == 0b1111`，`score_tier = 'FULL_4D'`）**方可产出主榜 `composite_score` 与 `composite_rank`（稳定并列键 `(composite_score DESC, score_price_base DESC, rps20 DESC, ts_code ASC)`）；任意一维缺失的标的 `composite_score = NULL, composite_rank = NULL`，仅在独立字段输出 `partial_composite_score` 并标 `score_tier = 'PARTIAL_COVERAGE' | 'BASE_ONLY'` 归入「部分维度区」，彻底杜绝缺数抬高排名！
  - **5 套预设精确四维权重（`momentum / safety / flow / fundamental`，全部复用相同 `FULL_4D` 可比性规则）**：
    - `BALANCED`（均衡全维）：`0.35 / 0.25 / 0.25 / 0.15`；
    - `MOMENTUM`（强势动量）：`0.50 / 0.20 / 0.20 / 0.10`；
    - `FLOW_TREND`（资金趋势）：`0.30 / 0.20 / 0.40 / 0.10`；
    - `VALUE_QUALITY`（价值质量）：`0.15 / 0.25 / 0.15 / 0.45`；
    - `LOW_RISK`（排雷稳健）：`0.20 / 0.45 / 0.15 / 0.20`，**附加硬门槛：`unknown_risk_count == 0` 且基本面五灯命中数为 0**。

### 4.4 【V3 核心引擎 3】单股 K 线按需纯函数结构注解器（`kline_structure_annotator.py`，闭合 `V3-P1-05`）
- 零落盘、仅在 `/api/v2/stock/kline`（`coord=QFQ`，语义 `FORWARD_ADJUSTED`）时计算（目标 `< 3ms`）；**固定基于 `<= T` 的最近至多 250 根 `ACTUAL` 日 K 计算，独立于前端传入的 `limit` 参数**；周/月 K 线视图仅做日 K 锚点日期落入对应周/月柱的只读投影（标 `source_period='daily'`）；若 `T` 日缺可用复权因子则返回 `COORD_SCALE_UNAVAILABLE` 且不输出伪注解：
  1. **`SWING_HIGH / SWING_LOW`（最右侧唯一极值 + 右 2 确认日）**：对窗口 `[i-2..i+2]`（仅 `2 <= i <= N - 3`，末端 2 根严禁提前确认），`SWING_HIGH` 须满足 `H[i] >= H[i-2], H[i-1]` 且 `H[i] > H[i+1], H[i+2]` 且 `H[i] > min(H[i-2..i+2])`（确保 `[9,10,10,9,8]` 唯一在第二个 `10` 处成顶，杜绝双顶或零顶；`SWING_LOW` 对称）；显式输出 `confirmed_at_date = trade_date[i+2]`，返回最近至多 6 个；
  2. **`BOX_SUPPORT / BOX_RESISTANCE`**：取含 `T` 日在内最近 20 根与 60 根 `ACTUAL` 的 `min(low) / max(high)` 形成上下沿，警戒线为 `box_low - 0.5 * atr20(T)`（统一使用 `T` 日 `hfq_atr20` 缩放至 `T` 日 QFQ 坐标），返回触碰次数及截至 `T` 日收盘是否跌破警戒线（`close(T) < box_low - 0.5 * atr20(T)` 标 `BROKEN`）；
  3. **`UNFILLED_GAP_UP / UNFILLED_GAP_DOWN`**：近 120 根内相邻两根合法 `ACTUAL`（允许跨已证实 `SUSPENDED`，**严禁跨 `DATA_MISSING`**）在同基 `HFQ / adj_factor(T)` 坐标下严格不相交——向上 `low[i] > high[i-1]`（区间 `[high[i-1], low[i]]`）、向下 `high[i] < low[i-1]`（拆股 RAW 100→50 但 HFQ 连续不生假缺口）；逐日扫描 `[i+1 .. T]`，向上缺口 `min_low <= gap_low`（含等号）标 `FILLED`、侵入区间未达下沿标 `PARTIAL_FILLED`、未侵入标 `UNFILLED`（向下对称），返回未完全回补的最近至多 4 个；
  4. **`VOLUME_BAR_SUPPORT`**：近 60 根内同时满足 `close > open`、`amount_ratio20 >= 1.5`、`clv >= 0.70`（`[0, 1]` 尺度）、`pct_chg >= 0.03` 的放量强阳线，支撑带为 `[open, (open + close) / 2]`，有效跌破定义为后续任意 `ACTUAL` 日收盘严格 `< open`，保留最近至多 3 条。

### 4.5 保留并已闭合的核心新旧引擎规格（温度计 / 财报 PIT / 资金筹码 / 涨停共性）
- **市场温度计与 `ALG-26` 四轴**：6 维冻结等权不重权（`< 2024-08-19` EOD 5 / FULL 6；`>= 2024-08-19` EOD 4 / FULL 5），250 日中秩分位；`ALG-26` 趋势轴（`399317.SZ` `C > MA20 AND MA20 > MA20[t-5]`）、宽度轴（`MKT-02`）、压力轴（跌停占比且覆盖 `>= 0.80`）与 2 日滞后保持冻结；**参与轴正式升级为管道 A（ACTUAL 序列）全市场 `amount_ratio20` 中位数（M 类升级）**；真实接入 `hk_trade_cal`。
- **财报多期 PIT / 拆季 / `FUND_CHANGE` / F-Score / SUE / Sloan**：Batch 3 已闭合全部口径（预告下限 `>= 30%` 快报优先、分红全历史按阶段可见、SUE 单一利润口径且 1%/99% 缩尾仅限研究总体、改造 F-Score 9 分项与金融排除、Sloan 质量负方向）。
- **涨停四态、分制度共性与按需路径数学（闭合 `V3-P0-07`）**：权威 `stk_limit` 四态 + 3 历史制度（含 2026-07-06 主板 ST 10%）+ 连板梯队 + 行业×制度×ST 期望/`commonality_lift`/跨日演化（含/不含 ST 双口径，保留全退潮行业）；取消 `limit_events` 跨年回写，按需路径查询沿用旧内核经验证数学（同基 HFQ、最多 20 日已证实停牌估价——`T+20` 停牌估价 / `T+21` 超龄未知 / 已到期缺价三分离、盘中 `hfq_high/low` 算 MFE/MAE、收盘峰值算 MDD）并结合 `limit_daily_status` 精确输出再板三态（`TRUE / FALSE / UNKNOWN`）。

---

## 5. 五波段调度（Wave 0–4）、线性 5 步 DAG 与真增量加速协议

### 5.1 线性 5 步纯向量化计算 DAG 与字段生产者契约（闭合 `V3-P0-05`）

| 步骤 | 核心模块与职责 | 关键产出字段（落盘 vs 显式内存传递） | 最早可用波段与时序边界 |
| :-: | :--- | :--- | :--- |
| **Step 1** | 价格双管道 + BIT 估值分位 + 横截面 | 落盘：`price_features_by_sym`（含 `hfq_ma20, bias20_atr, ma20_slope_atr, amount_ma20, amount_ratio20, clv`）与 `daily_cross_section` 价格/RPS/估值骨架；内存传递：`hfq_close / hfq_ma20 / amount_ma20` | W1 `17:20`（`daily / adj_factor / daily_basic / suspend_d / sw_members` 就绪） |
| **Step 2** | 涨停四态、连板、日级限价状态与行业共性 | 落盘：`limit_events`、`limit_daily_status`（`is_limit_up / is_limit_down / limit_regime_status`）、`limit_board_coverage_day`；内存传递：行业分制度涨停共性与 `is_limit_down` 三态 | W1 `17:20`（`stk_limit` 就绪） |
| **Step 3** | 申万 PIT 五分母 + L1/L2 全历史自定义 RRG + L3 基础指标 | 落盘：`sector_daily_metrics`（含五分母、`sector_price_strength` 及 L1/L2 RRG 列）；内存传递：`sw_l2_price_strength / sw_l2_rs20_pct / rrg` | 基础强弱 W1 `17:20`；RRG 依赖 `399317.SZ`（`17:20` 已齐即出，否则 `18:00` 指数复探补齐） |
| **Step 4** | M4 向量化增量物化 + 行业资金/估值回填 + 双轨温度计 | 落盘：11 张 `symbol_details/*`、`market_thermometer`、回填 `daily_cross_section`（M4 财务/资金/五灯/三正向）与 `sector_daily_metrics`（**由同一规范有效成员集聚合 `moneyflow_net_yuan` 分子与同覆盖成交额 `moneyflow_covered_amount` 分母，严禁局部覆盖配全行业分母；废除聚合为空时 `coalesce` 留旧值，明确区分撤回置空/合法零/异常留父快照**）并结算完整 `sector_strength_score`；内存传递：`flow_5d_ratio / flow_20d_ratio / margin_net_buy_ratio / is_margin_eligible` | 温度计 EOD 指数齐备后；资金/龙虎/大宗 W2 `20:30–21:05`；财报/筹码 W4 `21:00`；两融 W3 次晨 `09:05` |
| **Step 5** | 五维量价风控灯 + 双榜分离综合评分 + 观察池批写 | 落盘：完整 `daily_cross_section`（W1 锁定 `score_price_base / score_price_base_rank`，四维全齐结算 `composite_score / composite_rank`，缺维归 `partial_composite_score` 与 `score_tier`）→ 原子发布快照 → 批量同步 `ACTIVE` 观察池日轨（记录 `synced_snapshot_seq`） | Step 4 严禁反向读取 Step 5 评分定义总体，DAG 严格无环；W1 出基础榜，W2/W4/W3 按到达刷新全维榜 |

### 5.2 三类窗口真增量前态规则与单源补缺滚动传播（闭合 `V3-P0-01 / P0-05 / P0-24 / P1-37a`）
1. **按三类窗口精确声明真增量前态（彻底废除固定 265 会话与 120 日冷启动）**：
   - **`ACTUAL` 窗口指标（`MA250 / ATR20 / prior_high20 / amount_ratio20 / pos60`）**：对每只股票回溯至最近合法断点（`DATA_MISSING`）或凑满所需最少 `ACTUAL` 根数（如 MA250 需前 249 根 `ACTUAL`；**严禁只取固定 265 个官方会话导致停牌 30/80 日后全量与增量不等价**），或从同血缘父快照恢复精确前态；
   - **5 年估值中秩分位**：为每股保留前 1,249 根 `ACTUAL` 原始窗口（含非正值与空值占位），到期后再在窗内滤正值，经 BIT 增量更新并验证与全量等价 `<= 1e-12`；
   - **官方会话窗口指标（`RPS5/20/60/120`、温度计与 `ALG-26`）**：按嵌套窗口拉取官方会话（如温度计需满足 MA60 + 250 日分位 + 20 日均额嵌套最大窗，不少于 310 个有效官方会话）；
   - **申万 L1/L2 RRG 轮动**：直接从权威起点全历史递推（~24.7 万行，预期 `< 30 ms`），彻底消除任何截窗尾差；
   - **M4 明细表（财报/分红/预告/股东/质押/回购/十大流通）**：按当日新到变更股集合做向量化局部增量更新，严禁日更重算重写 5,500 股全历史。
2. **单源补缺定向最小重算与滚动窗口传播契约**：
   - 补 `D` 日 **主力资金流 (`moneyflow`)** → 传播重算 `[D, D+19]` 官方会话（覆盖 5 日 `D..D+4` 与 20 日 `D..D+19` 滚动资金比）的个股/行业资金特征、横截面 `score_flow / composite_score / composite_rank` 与受影响观察池评估；
   - 补 `D` 日 **龙虎榜 (`top_list / top_inst`)** → 传播重算 `[D, D+4]` 官方会话的机构 5 日净买正向与评分；
   - 补 `D` 日 **两融 (`margin / margin_detail`)** → 仅重算 `D` 日（及 `margin` 次日差分 `D+1`）的 `thermometer_full`、个股融资分项与评分；
   - 补 `D` 日 **大宗交易 (`block_trade`)** → 传播重算 `[D, D + 30 自然日]` 内官方会话的 `block_discount` 排雷灯、安全分与观察池预警；
   - 补 **财报/预告/快报/股东/质押/回购/减持** → 按公告 `ann_date` / `end_date` 仅向受影响标的传播刷新 `[生效日, latest]` 对应域与评分，不触发全市场价格/涨停重算。

### 5.3 波段截止窗、Stage 3 无长锁断点与 Stage 2 V3 原子门禁（闭合 `V3-P0-09`）
- 保留 Batch 4 已闭合的 W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 北京时间发布截止窗、8 域增量更新器 `stock_domain_updater.py` 与 Stage 3 无长锁分片断点 `stage3_init_pipeline.py`；
- **Stage 2/3 后置质量门禁原子化改造（彻底堵死假绿与旧 V2.7 绕过）**：
  1. `run_minimal_init / run_stage2_short_window` 在发布快照完成后，**严禁先写 `status='SUCCESS'`**；先以 `status='VERIFYING_GATE'` 提交中间态，待 `_run_post_init_quality_gate`（V3 6 项门禁）全部通过后，再原子更新为 `status='SUCCESS', gate_verified=TRUE, schema_contract_version='v3.0'`；若中途崩溃或任一项失败，直接落 `FAILED` 且绝不留假 `SUCCESS`；
  2. `has_verified_stage2_in_pg` 强制核验存在 **`job_kind='STAGE2_SHORT_WINDOW' AND status='SUCCESS' AND gate_verified=TRUE AND schema_contract_version='v3.0'`** 且绑定有效 `snapshot_seq_after` 与覆盖范围的记录，**彻底拒绝旧 V2.7 `SUCCESS` 充当 V3 放行凭据**（仍叠加 50 股小试、独立审计 `LOCAL_AUDIT_PASS` 与用户显式放行）；
  3. **三分层验证与 6 项逐日逐域精确双向键集门禁**：
     - **Stage 2 真实全池短窗（10–20 日）**：严格区分「达到预热应产出的精确键集（双向差集 `expected - actual` 与 `actual - expected`、数量、排名连续性、`alert_flags & ~alert_valid_mask == 0`、物理规则）」与「尚未成熟应返回的精确状态集（如 RRG 第 74 日前与 MA250 返回 `WARMUP_INSUFFICIENT / UNKNOWN`，绝不借短窗虚标 RRG 通过）」；
     - **独立足量合成算例（≥5 行业 × ≥80 日）**：专项核验 RRG 第 59/60、69/70、73/74 观察、连续缺 5/6 日断段重置、四象限、双榜分离与未知安全隔离；
     - **5,500×1,500 本机真实满载压测**：专项核验分段计时与进程树峰值 RSS 内存。

---

## 6. DuckDB 只读 API 精确契约（19 能力族 × 33 具体端点分批总表，闭合 `V3-P1-06 / P2-02,03`）

所有响应统一带 `snapshot_seq`、`schema_contract_version` 与 `trade_date`，区分七态提示，前端以 `AbortController` 防切日竞态。基线 `387f101` 已有 **27** 个路由方法声明，连同后续批次补齐的 **6** 个端点共 **33** 个具体 HTTP 端点（归属 **19** 个能力族）：

| 族 | 方法与路径 | 核心参数与 V3.1 合同细则 | 交付批次 |
| :-: | :--- | :--- | :---: |
| 1 | `GET /api/v2/catalog` | 空湖可达初始化，返回可选交易日、各域覆盖与 `schema_contract_version` | B1 已落 / B6 升级 |
| 2 | `GET /api/v2/status` | `?trade_date=`；日级总态 + `wave_source_status` W0–W4 逐源迟到/失权/合法零 | B1/B4 已落 / B6 对齐 |
| 3 | `GET /api/v2/stocks/resolve` | `?query=&limit=&trade_date=`；纯码歧义、历史别名、退市 `T` 码、`.BJ` 与指数 | B1 已落 |
| 4 | `GET /api/v2/market/overview` | `?trade_date=`；温度计 + L2 RRG 切换/共性跃升 Top 15（按 `(sector_level, sector_code)` 去重）+ 已核无重雷综合强榜/突破 Top 30（按 `ts_code` 去重，保留完整 `hit_reasons[]` 数组、确定性排序与总数透明，防静默截断）+ 涨停速览 + 1D 5 键机构 Top 10 + 业绩高增长 Top 30 + 观察池预警 | B2/B3 已落 / B6 升级 |
| 5 | `POST /api/v2/stocks/screen` | 全维白名单筛选 + 5 套预设动态重权；默认主榜仅排 `score_tier='FULL_4D'`（W1 仅用 `score_price_base`），显式返回 `ranking_universe / score_tier / unknown_risk_count / total_count` 与稳定分页；`gn_code` 严限 `latest && observed_date == latest` | B2 已落 / B6 升级 |
| 6 | `GET /api/v2/stock/kline` | `?ts_code=&coord=QFQ\|RAW\|HFQ&period=daily\|weekly\|monthly&limit=&trade_date=`（`coord=QFQ` 对应语义 `FORWARD_ADJUSTED`，`RAW` 对应 `RAW_UNADJUSTED`）；返 `MA5/10/20/60 + ATR20 + prior_high20` + 独立于 `limit` 的按需 QFQ 结构注解 + `period_status / period_integrity` | B1 已落 / B6 接注解 |
| 7 | `GET /api/v2/stock/profile` | `?ts_code=&trade_date=`；量价画像、双轨评分与未知计数、申万 L1/L2/L3 中文名与 L2 RRG 象限/得分、双层 10 灯 + 三正向、`is_st` 三态保留、最新日 TDX GN 与落选原因 | B1–B3 已落 / B6 升级 |
| 8 | `GET /api/v2/stock/tab` | `?ts_code=&name=fund\|finance\|chips&trade_date=&limit=`；同查看日防穿越，补齐 F-Score 9 分项/SUE/Sloan/`FUND_CHANGE`/融资净买/60 日龙虎榜明细 | B3 已落 / B6 补全 |
| 9 | `GET /api/v2/limit-up/board` | `?trade_date=&as_of_date=&horizon=1..30&exclude_st=&board_group=&sector_level=L2\|L1\|L3&ts_code=&page=&page_size=`；**默认 `as_of_date = trade_date`（复盘显式传 `as_of_date` 并返 `is_post_event_review`）**；按需有界窗口 `min(as_of, T0+30会话)` 联查 `price_features_by_sym + limit_daily_status` 算收益/MFE/MAE/MDD/停牌估价/再板三态；真实总数分页（移除 `LIMIT 500`）；保留当日全退潮行业（移除 `count > 0` 误滤）；支持 `sector_level` 参数（默认 L2） | B2 已落 / B6 重构 |
| 10 | `GET /api/v2/sectors/board` | `?trade_date=&sector_level=L1\|L2\|L3&sector_code=&trail_days=10&ts_code=`；L1/L2 返项目自定义 RRG 坐标/尾迹/象限/连续天数 + `sector_price_strength / sector_strength_score` + 五分母 + 资金/涨停/估值 + PIT 成分下钻；L3 返基础指标/资金/涨停共性与成分下钻（RRG 列置 `NULL`） | B2 已落 / B6 升级 |
| 11 | `GET/POST /api/v2/watch-pool`、`POST /watch-pool/{watch_id}/exit`、`DELETE /watch-pool/{watch_id}`、`GET/POST /watch-pool/{watch_id}/notes`（共 6 端点） | 按 `trade_date` 纯日轨截断；展示双层 10 灯与 `UNEVALUATED`、透明止损/当前回撤配置、分列 `last_actual_trade_date / track_data_date / synced_snapshot_seq / bench_ref_date`；独立授权纠错入口与常规只更 `ACTIVE` 分离 | B4 已落 / B5–B6 升级 |
| 12 | `GET /api/v2/diagnostics/lineage` | 基于落盘质量证据投影缺口、单位、资格与评分覆盖拆解 | **B6 新增** |
| 13 | `GET /api/v2/assets/backup` & `POST /api/v2/assets/restore`（2 端点） | 轻量个人资产包导出与事务化冲突校验恢复（含观察池新字段与历史兼容键） | **P5（工作项 36）** |
| 14 | `POST /api/v2/backtest/run` | `SIGNAL_STATS`（日期平权 + 匹配对照）与 `PORTFOLIO_SIM`（15 项裁判），强制 `decision_at` 合同与 10s 熔断释资源 | **P4（工作项 32）** |
| 15 | `GET/POST /api/v2/factors`（2 端点） | 因子目录、覆盖度、方向、`factor_experiments` 试验账本、对比与人工确认晋级 | **P4（工作项 31/33）** |
| 16 | `GET/POST/DELETE /api/v2/watchlist`（3 端点） | 自选股分组 CRUD，与观察池物理隔离 | B4 已落 / B6 接 UI |
| 17 | `GET /api/v2/initialize/status` & `POST /api/v2/initialize/run`（2 端点） | 初始化模式选择、Stage 2/3 分段门禁（版本绑定）与断点续传 | B1/B4 已落 / B6 升级 |
| 18 | `GET /api/v2/jobs/runs`、`POST /jobs/trigger`、`GET /jobs/plan`、`POST /jobs/cancel`、`POST /jobs/recover`（5 端点） | 五波段状态、计划预览、重试、协作取消与跨重启恢复 | B4 已落 / B6 接 UI |
| 19 | `GET /api/v2/diagnostics` | 当前库名、`schema_contract_version`、数据截止、分域缺口、磁盘可用空间与真实块占用、未成熟路径日历计数 | B1/B4 已落 / B6 补全 |

> **Batch 6 前端最低可用范围（新视觉模块后置）**：Batch 6 仅要求既有页面（`TopBar / Overview / TradingKlineChart / StockFundamentalTabs / SectorsBoard / LimitUpBoard / WatchPoolView / OperationsCenter`）完成 V3.1 新字段接线、既有 Bug 修复（顶栏绿灯、残缺周月 K 禁绘、分页/轮询、`watchlist` 与 `jobs/{plan,cancel,recover}` 接入）及 `vite build` 零错；全新 RRG 交互图形、新版首页模块与新版选股视觉维持后置至 Phase 5。

---

## 7. 旧业务 40 项（`data_jobs_errors.py:551–592`）与 31 旧源码单元 V3.1 全量重评裁决

### 7.1 全部 40 项旧业务阶段唯一覆盖裁决总表（择优采用 + 现代升级）

> 裁决四分类：**保留/换源升级（15 项）**｜**轻量化改写（4 项）**｜**现代方案平替（14 项）**｜**正式裁撤（7 项）**，合计 40/40 逐行核对无矛盾。

| 行 | 旧阶段 | V3.1 裁决 | V3.1 最终落点、平替方案与保留/退役边界 |
| :-: | :--- | :---: | :--- |
| 552 | `BUSINESS_RESET` | **正式裁撤** | 由空湖初始化、区间重算与个人资产恢复替代，禁触老库 |
| 553 | `SOURCE_BAOSTOCK_PRICES` | **换源保留** | Tushare `daily + adj_factor`，保留真价/交易所参考前收/连续前收三语义与 RAW+静态 HFQ |
| 554 | `SOURCE_BAOSTOCK_UNIVERSE` | **换源保留** | `stock_basic + namechange` 按日重建在市/停牌/ST/退市整理期身份，缺档留在应有分母 |
| 555 | `SOURCE_BAOSTOCK_MARKET_INDICES` | **换源保留** | 8 大核心指数（含 `399317.SZ`）独立时间轴与共同会话校验 |
| 556 | `FUND_QUARTER` | **换源升级** | Tushare 三表 + `fina_indicator` 多期 PIT 面板、拆季、TTM 与 V4 6 表 26 列映射 |
| 557 | `FUND_CHANGE` | **保留** | 保留独立财报变化发现（方向/可比期/原值/异常解释），与 F-Score/SUE/Sloan 互补 |
| 558 | `FUND_VALUATION` | **保留** | 日频估值 + `PE_TTM / PB / dv_ttm` 5 年中秩分位（先截 1,250 原始 `ACTUAL` 再滤正值，BIT 加速） |
| 559 | `SOURCE_SECTOR_MEMBERS` | **换源升级** | 申万 2021 PIT 左闭右开 `in_date <= T < out_date` 全链共用映射；TDX GN 严格仅当日展示 |
| 560 | `PRICE_LIMITS` | **换源升级** | 权威 `stk_limit` 四态 + 3 历史制度日历（含 2026-07-06 主板 ST 10%），过滤哨兵限价，落 `limit_daily_status` |
| 561 | `LIMIT_UP_LADDER` | **保留** | 涨停/跌停/炸板/一字与连板梯队（精确与左截尾下界分列），供给温度计与涨停专题 |
| 562 | `LIMIT_RESEARCH_EVENTS` | **轻量化改写** | 仅保留极轻当日出生快照 `limit_events`（含事前位置、当时制度与 L2 行业），零跨年回写 |
| 563 | `LIMIT_RESEARCH_DAY` | **轻量化改写** | 取消日更落盘，改有界 DuckDB 按 `<= as_of_date` 联查 `price_features_by_sym + limit_daily_status`（默认 `as_of_date = trade_date`） |
| 564 | `LIMIT_RESEARCH_OUTCOME` | **轻量化改写** | 同上，继承同基 HFQ、20 日停牌估价、MFE/MAE/MDD 与再板三态，供交互与回测共用 |
| 565 | `LIMIT_COMMONALITY` | **保留** | 分行业×制度×ST 期望、超额聚集 `commonality_lift` 及跨日演化（含/不含 ST 双口径、保留全退潮行业） |
| 566 | `CROSS_SECTION` | **保留扩展** | 全研究总体中秩 `RPS5/20/60/120` 及 1/3 日变化、相对市场超额收益 |
| 567 | `MARKET_BREADTH` | **保留** | `MKT-02` 全市场共同池 3 日宽度差，已纳入 `market_thermometer` |
| 568 | `CORE_PROFILE` | **轻量化改写** | 裁撤 `D0_SESSION_R2` 与旧 Seed/D2 门；保留双管道连续量价原语（MA/ATR/CLV `[0,1]`/bias20_atr/ma20_slope_atr/pos60/amount_ratio20/换手）+ 5 维量价风控灯 |
| 569 | `MARKET_PARTICIPATION` | **保留** | 三板 `amount_ratio20`（升级至 ACTUAL 口径）中位数与 20 日均额 250 日分位，并入 `market_thermometer` |
| 570 | `MARKET_INDICES_ENV` | **保留** | 严格保持 `ALG-26` 趋势/宽度/压力轴冻结公式及 2 日滞后，参与轴升级至 `amount_ratio20` |
| 571 | `D0_D1` | **现代平替** | **D0** 由无状态连续量价原语 + 声明式选股/回测模板替代；**D1** 改 `kline_structure_annotator.py` 单股 K 线按需计算（保留右 2 确认日、箱体上下沿与有效跌破语义） |
| 572 | `STATIC_RESEARCH` | **现代平替** | 合并为 `daily_cross_section` 的 `is_research_universe` 与 `exclusion_reason`，资格与落选原因严分 |
| 573 | `FOCUS_FORMAL` | **现代平替** | 由双轨透明评分强榜与首页高价值异动雷达替代（风控已核资格与排序分列） |
| 574 | `FOCUS_RESEARCH_CONTEXT` | **现代平替** | 由 PG `watch_pool` 入池冻结理由/基准价/触发依据 + 个股 `profile` 实时四维拆解替代 |
| 575 | `SECTOR_PULSE` | **现代平替** | 由申万 L1/L2 自定义 RRG `rs_momentum` 与象限切换替代 |
| 576 | `R03_SECTOR_NATIVE` | **保留精炼** | 保留申万 PIT L1/L2/L3 五分母覆盖门禁、收益排名、宽度、MA20 宽度、Top1 成交额集中度、资金流与估值分位；删 Wilson/离散 `qual_tier` |
| 577 | `SECTOR_TRANSITION` | **现代平替** | 由 `rrg_prev_quadrant → rrg_quadrant` 首次确认切换与连续合格会话数替代 |
| 578 | `R03_SECTOR_ROTATION` | **现代平替** | 正式裁撤 10 步 Rotation 与 `r03_frozen_baskets`；由申万 L1/L2 RRG 组合等权净值平替，**明确停止承诺固定出生篮子的历史留存或收益能力** |
| 579 | `R03_SECTOR_OVERLAP` | **正式裁撤** | 裁撤旧 GN 主题聚簇与 `overlap_score` 列；冲突检测与 `conflict_count` 保留进 PIT 五分母门禁 |
| 580 | `SECTOR_FOLLOWUP` | **现代平替** | 行业 RRG 象限切换事件路径改由 Phase 4 回测引擎按净值标的与成熟口径按需统计 |
| 581 | `R03_SECTOR_LOO` | **现代平替** | 正式裁撤 `O(N×T×K)` 逐股全历史 LOO；由 Top1 成交额防独狼惩罚 + 宽度/资金/涨停共振平替，**明确改称「行业背景得分」，不再使用「同业 LOO 确认」措辞** |
| 582 | `D2_LIFECYCLE` | **现代平替** | 正式裁撤 `d2_episode_state` 与 P16 12 步状态机；由 PG `watch_pool`（纯日轨历史截断 + 双层 10 灯 + 透明退出）统一承接 |
| 583 | `FORWARD_PATH` | **现代平替** | 归入 Phase 4 `backtest_engine` 的 `SIGNAL_STATS` 模式按需计算 T0 收盘观察路径（与组合成交分离） |
| 584 | `COHORT_STATS` | **现代平替** | 归入 Phase 4 `backtest_engine` 的 `SIGNAL_STATS` 按需统计（保留事件/日期分母与右端删失） |
| 585 | `FORMAL_FOCUS` | **现代平替** | 研究信号历史按需从评分/因子重建；用户 `watch_pool` 仅记录真实入池实录 |
| 586 | `FORMAL_COHORT` | **正式裁撤** | 13 条旧规则随 D0/D2/R03 退场；4 套现代模板保留 TRUE/FALSE/UNKNOWN 与对照候选资格 |
| 587 | `FORMAL_BENCHMARK_M5` | **正式裁撤** | 裁撤旧耦合壳，将「同板/同申万/同市值匹配对照」与 ITT/可交易子集对照吸收进 Phase 4 正式合同 |
| 588 | `FORMAL_STRUCTURE_EVENTS` | **正式裁撤** | 随 D1 落盘退场；按需结构重建严守当时已确认锚（`confirmed_at_date <= T`），禁拿今日注解回填 |
| 589 | `FEP_BASELINE` | **正式裁撤** | 裁撤旧耦合壳，将「按决策日日期平权聚合」保留进 Phase 4 `SIGNAL_STATS` 通用统计 |
| 590 | `OBSERVATION_SEGMENTS` | **现代平替** | 用户入池轨迹归 PG `watch_pool + watch_daily_track`；未入池历史信号路径归 Phase 4，两者不混 |
| 591 | `RPS_PULSE_GROUPS` | **正式裁撤** | 前端零消费，由 `daily_cross_section` 连续 RPS 变动列 + `backtest_engine` 按条件分组统计覆盖 |

### 7.2 31 个旧源码单元精确全路径归属与退役索引（闭合第 5.2 节）
- **保留核心逻辑并向量化（10 个精确原始模块路径）**：
  - `src/stock_a/research/core.py`（去旧门）、`src/stock_a/research/cross_section.py`、`src/stock_a/sources/baostock/turnover.py`、`src/stock_a/research/fundamental.py`（估值中秩 + `FUND_CHANGE`）、`src/stock_a/research/limit_up_ladder.py`、`src/stock_a/research/limit_research.py`（出生事实 + 路径数学继承）、`src/stock_a/research/limit_commonality.py`、`src/stock_a/research/sector_native.py`（五分母/宽度/集中度）、`src/stock_a/research/source_market_breadth.py`、`src/stock_a/research/market_indices.py`（`ALG-26` 四轴）。
- **已由 V3 现代引擎平替，Pro V2 对应移植文件在 Batch 5 物理清退（21 个精确原始模块路径）**：
  - `src/stock_a/research/profile.py`、`src/stock_a/research/sector_rotation.py`、`src/stock_a/research/sector_overlap.py`、`src/stock_a/research/d0_launch_raw.py`、`src/stock_a/research/d0_pb_continue.py`、`src/stock_a/research/d0_price_facts.py`、`src/stock_a/research/d0_prior_observation.py`、`src/stock_a/research/d0_shape_comparison.py`、`src/stock_a/research/admission.py`、`src/stock_a/research/breakout.py`、`src/stock_a/research/structure.py`、`src/stock_a/research/d1_impulse.py`、`src/stock_a/research/state.py`、`src/stock_a/research/risk.py`、`src/stock_a/research/priority_radar.py`、`src/stock_a/domain/market_presentation.py`、`src/stock_a/research/entry_history/history_timeline.py`、`src/stock_a/domain/formal_structure_events.py`、`src/stock_a/domain/formal_cohort_registration.py`、`src/stock_a/domain/formal_forward_benchmarks.py`、`src/stock_a/research/source_fep_baseline.py`。
  - *隔离注记*：上述非 `pro_v2/` 老 `dev` 原始文件（及其同名 `application/`、`storage/` 模块）严格遵守 **G1 门禁**保留至 Phase 6（工作项 38）获准后退场；`src/stock_a/pro_v2/compute/` 下已无消费者的旧移植文件（`d0_engine.py / d1_structure_engine.py / d2_lifecycle_engine.py / risk_priority_engine.py / radar_near_miss.py / profile_gates.py / sector_r03_engine.py`）在 Batch 5 直接物理替换。

---

## 8. 动态因子体系、决策时点合同与 Phase 4 完整可检验规格（闭合 `V3-P0-10 / P1-07`）

### 8.1 声明式因子注册表与决策时点 `decision_at` 合同（`pro_v2/factors/registry.py`）
1. **双正交分类**：来源 `category`（`PROPRIETARY / PUBLIC_486 / FUND_CHIP_2000 / V4_PROMOTED / AI_CANDIDATE`）与研究阶段 `stage`（`DRAFT / VERIFIED / SHADOW / PRODUCTION / RETIRED`）严格分列。
2. **窗口、实际可见时刻与波段防泄漏合同（闭合 `V3-P0-10`）**：
   - 窗口类型覆盖 `TECH_ACTUAL_R1 / CROSS_SESSION_R1 / FISCAL_QUARTER / CALENDAR_DAYS / EVENT_WINDOW / CROSS_SECTION`（移除 `D0_SESSION_R2`），拒绝环依赖并明示必需前置期；
   - **决策时点四元组**：每套因子筛选白名单、4 套现代共振模板与 `AGY_V4 / Astra V4` 适配器必须显式声明 `(decision_at, input_visible_cutoff, first_tradable_at, warmup_and_missing_policy)`：
     - `EOD_1720`（T 日盘后核心）：仅允许消费 W1 可见字段（如 `score_price_base`、价格原子、涨停出生），**物理禁止读取 W2/W4/W3**，首个可交易点 `T+1` 开盘；
     - `EVENING_2110`（T 日晚间全维，不含次晨 W3）：允许消费 W1 + W2 + W4（`ann_date <= T` 且非次日公布），首个可交易点 `T+1` 开盘；
     - `NEXT_OPEN_0905`（T+1 盘前，含 W3 两融）：允许消费 W1–W4 全维，仅当确认 09:05 在可下单时刻（09:15 集合竞价）之前方可作 `T+1` 开盘信号，否则顺延至 `T+1` 盘中/收盘或 `T+2` 开盘；
     - 若历史事实仅存日级日期、缺乏精确波段时间戳以证明可见时刻，必须限制可运行模板或在结果元信息显式标 **`NON_PIT_WAVE_APPROX`**（与不做三套永久冻结实录完全相容）；
   - 细化复权 PIT 标记（区分为「当时已冻结」「时间表假设重建」「后验修订」）；**本地 TDX GN 在全部因子与回测路径物理排除**。
3. **行业/规模中性化三项反例硬化**：稀疏零膨胀截尾后须复查有效数、方差与秩（退化标 `DEGENERATE_SECTION`）；申万 L1 `n_ind < 5` 并入 `OTHER` 后仍不足则停用，行业未知禁混入；行业与 `log(circ_mv)` 联合控制采用同行业同权重分别去均值再回归或一次联合加权回归，核验权重 `sqrt(circ_mv)` 与残差正交性。

### 8.2 动态因子分期扩展与去重策略
- **目录分母透明**：Tushare `doc_id=486` 公开正文具名公式 **202 项**（Alpha101 31 / Growth 15 / Liquidity 35 / Momentum 20 / Quality 59 / Reversal 3 / Risk 25 / Size 3 / Value 11），缺公式 **99 项**标 `FORMULA_UNAVAILABLE`；
- **M6 先交付框架与代表项，202 公开因子按需扩展**：M6 完成声明式框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环；`yoy_roe` 与 `delta_roe` 公式不同独立注册不去重（ROA 同理）；`fcf_to_market` 须用 `n_cashflow_act - stot_out_inv_act`；仅按需物化在研/生产因子。

### 8.3 通用信号统计、15 项严格回测裁判与 V4 七项硬核验（完整回归 `4a1502c` 细则）
1. **`SIGNAL_STATS` 匹配对照与双平权精确规格**：
   - 支持对任意筛选表达式、因子分段或 4 套现代多维共振模板计算 T0 收盘基准后续 `1/3/5/10/20/30` 日收益、MFE/MAE/回撤；保留完整事件与右端删失分母，并同时区分 **ITT 全信号分母** 与 **可交易子集分母**；
   - **事件平权 vs 日期平权强制双报**：按决策日先求当日均值再对日期等权平均（手算基准反例：某日 100 股各 `+1%`、另一日 1 股 `-10%`，日期平权为 `(+1% + (-10%)) / 2 = -4.5%`）；
   - **同板/同申万/同市值匹配对照合同**：在决策时点 `T` 从当日有效研究总体（剔除当日触发信号本身）筛选候选对照：优先同板别 + 同申万 L2 + `|ln(circ_mv_c / circ_mv_s)| <= 0.30` 取最近邻至多 5 只等权；同 L2 有效对照 `< 3` 只时降级至同板别 + 同申万 L1 + 规模容差，仍不足时标 `INSUFFICIENT_MATCH` 并记录回退层级，绝不静默拿全市场冒充精确对照。
2. **`PORTFOLIO_SIM` 15 项裁判硬规则**：
   - ① 决策日 `T` 与可见时刻 `decision_at` 严格分离（周末补录禁回填周五 17:20，W4/W3 禁冒充 T 日 17:20）；
   - ② 事件分母守恒（原始/重复/合规/成交/未成交/未卖/成熟/终止）；
   - ③ `T+1` 开盘 RAW 限价拒买（不看盘中最低价，明示开盘价代理假设）；
   - ④ 基于此前可知成交额的容量、100 股交易单位/零股规则与费后现金约束（禁拿买入日收盘额算开盘股数）；
   - ⑤ `H=1` 为 `T+1` 开买 → `T+2` 收卖（`H=5` 为 `T+6`），与 `SIGNAL_STATS` 的 `T+5` 严格分列；
   - ⑥ 跌停/停牌顺延占用仓位资金，右端未到期单列；
   - ⑦ 公司行为：数量与费用走 RAW、连续表现用同基 HFQ，逐笔派息不重复计复权，退市 0 残值为压力假设（缺行情/暂停不归零）；
   - ⑧ `2023-08-28` 按**实际卖出日**切换印花税（`0.1% → 0.05%`）+ 佣金 5 元低消/滑点/双倍成本；
   - ⑨ 完整组合会计（初始现金/目标权重/最大持仓/开平顺序/净值=现金+持仓市值/**T+2 收盘卖款严禁提前用于 T+2 开盘买**）；
   - ⑩ 四类基准（同池等权/同板同申万同市值匹配对照/申万行业基准/宽指，披露价格指数股息差）；
   - ⑪ 按**实际结算或标签可知日**切分样本外（防连续跌停与重叠标签跨期泄漏）；
   - ⑫ 按决策日聚合 + 报告 `H-1` 与更长 HAC 带宽敏感性、日期分块重抽、非重叠相位；
   - ⑬ 1,250 会话/240 周期仅约 5 个不重叠段，诚实允许并输出「证据不足」；
   - ⑭ 交互单次（10s 超时中止并释放资源）与批量优化队列分离，不挤占日更；
   - ⑮ 必备逐日手算基准：零费例 1,000 现金买 100×10 → 次日收 11 权益 1,100；开启 5 元最低佣金与 100 股单位时，1,000 拒买、1,005 可买且买后现金 0、收 11 权益 1,100；2023-08-28 后卖出 100×11 扣卖佣 5 与 0.05% 税（0.55）到账 **`1,094.45`**（买佣不重复扣）；开涨停拒买；收跌停顺延至 9；卖前新信号不提前复用资金。
3. **自动发现/验证/持续优化 7 步防泄漏流程**：显式目标与预算 → 白名单算子、`decision_at` 与未来截断不变性校验 → 逐窗训练防泄漏与重叠事件分组隔离 → 验证期单次留出 + 多重检验校正 + `factor_experiments` 全记录 → 同裁判增量对比（原模型/加一/去一/基准/双倍成本）→ 通过后入影子观察、人工确认晋级 → 按新输入或标签成熟增量触发（无变更不重跑 5 年）。
4. **`AGY_V4 / Astra V4` 七项独立硬核验**：① 8 指数挂牌/共同会话/6 位纯码防冲突；② `pcfNcfTTM` 用 `n_incr_cash_cash_equ` 统一元单位，与经营净流/汇率影响三组对照；③ 除权日三前收盘（交易所参考/昨真收/昨连续）与总流通换手小数对照；④ 6 表 26 列逐列映射与 2018→2022 初最多 16 完整季的 **21 季不可达诚实降级声明**；⑤ `pub_offset_days` 映射到首个可交易决策点（必测**周五/长假/盘后更正**）；⑥ `ma120/250` 与闭合/局部周月逐日**先比缺值集合再比数值误差**；⑦ Astra 额外日历/复权/`CAP20` 行业代理标探索组标签并物理隔离，严禁入严格组；先同源比策略，再同策略比换源。
