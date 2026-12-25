# Stock A｜Tushare Pro 2000 积分全量升级与数据湖重构 技术详细设计（FINAL V3.0）

> **文档状态**：FINAL V3.0（`REVISED_20261225_V3_SELECTIVE_UPGRADE`｜同步 `PRD FINAL V3.0`：在保留 2026-12-24 实用收敛与 Batch 1–4 零信任修复成果的基础上，正式落实用户拍板的**「择优采用 + 现代升级」架构重构**：裁撤旧 `D0 / D1(落盘) / D2 / R03(Rotation/冻结篮子/逐股LOO) / Priority V1 / 五维量价 R1–R11 / Near-Miss / 旧 13 规则` 与 6 张重型派生表；升级为**申万 PIT 行业 RRG 轮动引擎 + 透明四维连续综合评分与五维量价风控灯 + 单股 K 线按需纯函数结构注解 + 观察池统一生命周期（迁移 `0005`）+ 线性 5 步纯向量化调度 DAG + 通用信号统计与 15 项裁判回测体系**｜独立新库 `stock_a_v2`，原生无前缀表）  
> **适用范围**：`feat/tushare-pro-v2` 独立分支（独立新 PG 库 `stock_a_v2` + 全新 Parquet 湖，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **技术栈**：Python 3.12+、`tushare`、`polars`、`numba`、`duckdb 1.5.5`、`pyarrow 24.0.0`、PostgreSQL 16（轻量状态与用户资产库）、FastAPI + Vue 3 前端 `frontend/`

---

## 1. 架构总览、存储契约与隔离边界

### 1.1 双引擎职责与物理隔离原则
- **Parquet 原始层（`lake/raw/`，ZSTD）**：仅由唯一写者在发布锁内合并写入、Polars/Numba 计算引擎只读（`fundamentals/` 与 `chips/` 按 `ts_code` 哈希拆 16 分桶）；**HTTP API / DuckDB 严禁直读 `raw/`**。
- **Parquet 不可变派生快照层（`lake/derived/snapshots/v_<ts>_<seq6>_<rand6>/`）**：包含基础维表镜像 `dims/`、核心时序与横截面表（`price_features_by_sym`、`daily_cross_section`、`sector_daily_metrics`、`limit_events`、`limit_board_coverage_day`、`market_thermometer`、`tdx_gn_today_only`）以及按年/全历史明细 `symbol_details/`；未受影响年份走 `safe_hardlink_or_copy`（防 NTFS `WinError 1142`）。裁撤 6 张重型旧派生表后，真实磁盘分配块稳态目标 `≤ 6–8 GB`，全量重建峰值 `≤ 11 GB`。
- **配置与冷启动解耦**：正式湖根由 `config/runtime.defaults.json` `pro_v2.lake_root`（`G:/Stock_A_Data/lake`）读取，临时工作区由同盘平级 `pro_v2.work_root`（`G:/Stock_A_Data/work_tmp`）读取，强校验同盘且互不包含；支持不依赖旧 BaoStock 凭据的独立冷启动。
- **进程唯一纯内存 DuckDB + 游标池与租约二次复核**：
  - 严禁创建持久化 `.duckdb` 文件；维护进程唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4; SET memory_limit='6GB'`，实例级独立 `duckdb_spill/<pid>_<inst>` 隔离防互删），并发请求经 `main_con.cursor()` 共享 Buffer Pool；
  - 读者向 PG `snapshot_leases` 登记 `lease_token UUID` 后**二次复核活动目录可读性**，与 GC 互斥锁配合消除读写竞态；`latest_views.sql` 写失败仅标待刷新不回滚快照。
- **PostgreSQL 独立新库（`127.0.0.1:5432/stock_a_v2`，原生无前缀表）**：
  - 建连优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 强制覆写 `dbname="stock_a_v2"` 并强校验 `SELECT current_database() = 'stock_a_v2'`；
  - 增量前向迁移记录于 `stock.schema_migrations`（已应用 `0001–0004`，本轮新增 `0005_pro_v2_v3_arch_watch_pool.sql`，严禁倒改历史迁移）。
- **轻量个人资产备份恢复**：`/api/v2/assets/backup|restore` 仅导出用户不可再生资产（`user_watchlist`、`watch_pool`、`watch_notes`），不默认导出可重算的 `watch_daily_track`，排除 Token，**不从老库 `stock_a` 导入数据**。

### 1.2 模块目录结构与职责分层（V3.0 精炼版）
严格遵循 `AGENTS.md` A04 与 `GEMINI.md` §5/§6（路由与查询物理分离、阈值集中 `thresholds.py`、单文件 `≤ 3,000 行`、零旧入口兼容壳）：
```text
src/stock_a/pro_v2/
├── config.py                     # 路径同盘校验、31接口契约、波段计划、制度日历与指数合同读取
├── client/
│   ├── rate_limiter.py           # 令牌桶(180次/60s)+跨进程锁+单接口100,000/日账本+三态错误解析
│   ├── tushare_market_fetcher.py # 接口 #1–#18 拉取清洗 + TDX当日只读GN
│   ├── tushare_fin_chip_fetcher.py # 接口 #19–#31 财报/预告快报/筹码/大宗拉取清洗
│   ├── backfill_runner.py        # 无长锁两级刷盘断点续传 + 窗口指纹绑定 + 缺分片硬校验 + 防休眠
│   └── pilot_drill.py            # Stage 1/2 演练与 V3 6项健康质量门禁
├── lake/
│   ├── schemas.py                # 强类型Schema、单位白名单、双层位图字典(基本面5灯+量价5灯+3正向)、sanitize_df
│   ├── table_registry.py         # 派生表分区、日期列、业务唯一键与排序元数据注册表
│   ├── snapshot_manager.py       # 锁内合并、显式范围替换、免父快照重复sanitize优化、PG租约+_trash安全GC
│   ├── views_renderer.py         # DuckDB latest_views.sql 与中文注释渲染
│   └── duckdb_reader.py          # 进程唯一DuckDB游标池、租约二次复核、动态T日QFQ/周月聚合(含ATR20/前高)
├── compute/
│   ├── thresholds.py             # 全业务冻结阈值、窗口天数、评分权重预设与状态关键词单一真相表
│   ├── _common.py                # 无I/O纯函数公共小工具
│   ├── _numba_price_core.py      # @njit并行价格双管道、基础原子特征、PIT区间匹配与RPS/相对市场加速核
│   ├── _numba_limit_core.py      # @njit并行权威四态涨跌停、连板梯队与出生事件加速核(已剔旧R03/LOO)
│   ├── price_features.py         # 静态HFQ+RAW、四态bar_state、双管道(ACTUAL序列+日历对齐)、连续量价原语
│   ├── rolling_percentiles.py    # Numba BIT(Fenwick树) 5年估值中秩分位 + 前60日分位 + RPS中秩
│   ├── core_profile.py           # 正式研究总体判定、RPS5/20/60/120、相对市场、总流通换手与落选原因
│   ├── limit_commonality_engine.py # 权威限价四态/3制度 + 轻量化涨停出生表 + 申万分制度共性与演化
│   ├── sector_rrg_engine.py      # 【V3核心】申万PIT L1/L2/L3基础指标 + JdK RRG相对轮动 + 行业资金/估值/主线评分
│   ├── financial_pit_engine.py   # 多期PIT财报面板/单季拆季TTM/FUND_CHANGE/预告快报/改造F-Score/SUE/Sloan
│   ├── fund_flow_engine.py       # 主力资金/北向双轨/两融/龙虎榜1D(5键剔side)&3D/大宗
│   ├── chips_lights_engine.py    # 股东户数/质押/回购/减持(begin_date去重)/五维基本面排雷灯/三正向催化
│   ├── thermometer_engine.py     # 双轨温度计(6维冻结等权不重权)+MKT-02宽度+ALG-26冻结四轴+日级摘要
│   ├── scoring_engine.py         # 【V3核心】五维轻量量价风控灯 + 四维连续综合评分(0-100) + 5套风格预设
│   ├── kline_structure_annotator.py # 【V3核心】单股K线按需纯函数结构注解(高低点/箱体/缺口/放量阳线，0落盘)
│   ├── watch_pool_engine.py      # 【V3升级】统一观察池生命周期(双层10灯警报+透明止损/回撤退出+停牌沿用上日)
│   └── backtest_engine.py        # 通用信号统计(含日期平权+匹配对照)+15项严格裁判组合仿真+自动研究循环
├── factors/
│   ├── registry.py               # 声明式因子注册表(实际可见时刻/DAG传递/202公开因子按需扩展/行业规模中性化)
│   └── v4_adapter.py             # AGY_V4与Astra V4统一只读适配器(7项硬证据/零TDX)
├── scheduler/
│   ├── pg_state.py               # 增量前向迁移、PG状态/逐源水印/租约/观察池批量读写
│   ├── w0_w1_fetcher.py          # W0_PREOPEN + 先daily后W0_EOD_VERIFY + W1独立应有池采集
│   ├── w2_w3_w4_fetcher.py       # W2/W3/W4采集 + 北京时间发布截止窗门禁
│   ├── stock_domain_updater.py   # 8大按股/周频/概念域增量日更(披露指纹去重+周六20%游标+TDX GN)
│   ├── m4_materializer.py        # 向量化增量M4物化(财报/资金/筹码/五灯/温度计+行业回填)
│   ├── pipeline_steps.py         # 【V3核心】线性5步纯向量化计算DAG(价格→涨停共性→行业RRG→M4→多维评分)
│   ├── stage3_init_pipeline.py   # Stage 3无长锁分片断点全量初始化流水线
│   └── wave_orchestrator.py      # Wave 0–4调度、真增量前态窗口控制、断档升序推进与单源补缺
└── api/
    ├── server.py                 # FastAPI原生应用、Host防护、统一异常处理
    ├── router.py                 # 路由装配汇总(仅include_router)
    ├── routes/<domain>.py        # 19个正式/api/v2路由声明与参数校验(禁直写业务SQL)
    ├── queries/<domain>_queries.py # 按领域拆分的DuckDB/PG只读查询层(含涨停T+1..30实时联查与按需K线注解)
    └── serializers.py            # 零NaN/Inf、双坐标显式标注与snapshot_seq信封
```

### 1.3 全湖统一数据类型与合规铁律
1. **唯一规范代码键 `ts_code`**：兼容 6 位 A 股码、`.BJ` 及退市整理码 `^T\d{5,6}\.(SH|SZ)$`；响应同时返 `ts_code` 与纯 6 位 `code`。
2. **强类型日期与时区**：日期列强制 `pa.date32()`（合法空结束填哨兵 `date(9999, 12, 31)`，**坏日期字符串转空前直接拒绝**）；时刻字段统一带 `Asia/Shanghai` 时区（`TIMESTAMPTZ`）。
3. **百分比统一小数与零 `NaN`/`Inf`**：仅白名单百分数列 `/ 100.0`；写出 Parquet 与 JSON 序列化前清 `NaN/±Inf` 并启 `allow_nan=False`。
4. **双层风控与正向位图唯一字典（`schemas.py`）**：
   - 基本面五维排雷灯 `risk_flags / risk_valid_mask`（`u8`，bits 0–4）：`high_pledge / heavy_reduction / st_warning / block_discount / cashflow_anomaly`；
   - 量价五维风控灯 `tech_risk_flags / tech_risk_valid_mask`（`u8`，bits 0–4）：`overextended / ma20_broken / severe_drop / high_vol_stall / low_liquidity`；
   - 三项正向催化 `positive_flags / positive_valid_mask`（`u8`，bits 0–2）：`active_repurchase / inst_net_buy_5d / holder_num_decline_2q`；
   - 评分维度覆盖掩码 `score_coverage_mask`（`u8`，bits 0–3）：`bit0=momentum / bit1=safety / bit2=flow / bit3=fundamental`；
   - 观察池统一警报掩码 `alert_flags / alert_valid_mask`（PG `INTEGER`，32 位）：`bits 0–4` 映射 `risk_flags`、`bits 8–12` 映射 `tech_risk_flags`（预留扩展位不冲突）。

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
| 5 | `daily` | `vol*100` 转股、`amount*1000` 转元；校验 OHLC 包络与当日应有在市集合；触 5,700 拆片恢复。 |
| 6 | `adj_factor` | 独立全量在市池校验（停牌股保留合法除权因子）；核正有限与唯一键。 |
| 7 | `daily_basic` | 万股/万元乘 10,000；总流通 `turnover_rate` 与自由流通 `turnover_rate_f` 分列。 |
| 8 | `index_daily` | 8 大核心指数（含 `399317.SZ`）按区间一次拉取，独立校验挂牌日与会话差集。 |
| 9 | `stk_limit` | 显取 `pre_close`；过滤百万哨兵假限价；按制度日历转整数分比较。 |
| 10 | `suspend_d` | `daily(vol>0)` 优先裁决盘中停复牌；W0_EOD_VERIFY 严格位于 `daily` 之后；支持跨日续停继承。 |
| 11 | `moneyflow` | 手×100、万元×10,000 仅标准化一次；净流入占比分母直接取同日 `daily.amount`（`vol==0` 置 `NULL`）。 |
| 12 | `moneyflow_hsgt` | 180 日拆片，接独立 `raw/hk_trade_cal.parquet` 区分港股休市停通、2024-08-19 停披与缺数；仅展净流入不展占比。 |
| 13 | `margin` | 过滤 `SSE/SZSE` 先合再差分 `Δrzye`，供 `thermometer_full`。 |
| 14 | `margin_detail` | 半连接 `stock_basic` 剔 ETF；净买=`rzmre - rzche`。 |
| 15 | `top_list` | 按 `(ts_code, trade_date, reason)` 键，防多原因重复累加。 |
| 16 | `top_inst` | 保留 `MULTI_DAY` 不降级 `UNKNOWN`；原始层按 `(ts_code, trade_date, reason, side, seq_no)`；**1D 汇总层按 5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔 `side`）去重消除双榜双计**。 |
| 17 | `index_classify` | `SW2021` L1/L2/L3 按 `industry_code` 准确下钻，防 `index_code` 混用。 |
| 18 | `index_member_all` | `Y/N` 双拉合并；坏 `out_date` 转空前直接拒绝；双行业区间冲突隔离告警；实体键与清洗主键对齐。 |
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

## 3. Parquet 数据湖瘦身架构、发布机制与轻量 PG 状态库

### 3.1 派生快照目录拓扑（V3.0 瘦身：正式裁撤 6 张旧状态机表）
- **正式裁撤的 6 张旧派生表**（彻底移除 Schema、注册表、物化与视图定义）：
  - `d1_structure_anchors`（改 `/api/v2/stock/kline` 按需实时纯函数计算，0 落盘）
  - `d2_episode_state`（由 PG `watch_pool` 统一承接持续跟踪）
  - `stock_near_miss`（连续四维评分天然平滑，无需补丁表）
  - `r03_birth_baskets` & `r03_basket_daily_state`（由 `sector_daily_metrics` RRG 列替代）
  - `stock_radar_events`（首页高价值异动由 `sector_daily_metrics` + `daily_cross_section` + `forecast_express` + `top_list_inst` + PG `watch_daily_track` 实时聚合，零状态冗余表）
- **保留并升级的核心派生表（Schema 契约）**：
  1. `price_features_by_sym/year=YYYY/part.parquet`（按 `(ts_code, trade_date)` 排序）：
     - 剔除 9 个旧 `d0_*` 专列；保留通用双管道与原子列：`ts_code, trade_date, bar_state, is_intraday_suspend, missing_cumsum, adj_factor, raw_open/high/low/close/pre_close/vol/amount, hfq_open/high/low/close, hfq_ma5/10/20/60/120/250, hfq_atr20, hfq_prior_high20, hfq_prior_low20, ret1/3/5/20/60, amount_ma20, amount_ratio20, clv, bias20_atr, ma20_slope_atr, pos60, dist_to_high20, volatility20, range_ratio20`。
  2. `daily_cross_section/year=YYYY/part.parquet`（按 `(trade_date, ts_code)` 排序）：
     - 剔除 19 个旧 `d0/d1/d2/r03_loo/priority_v1/risk_level` 状态机列；
     - 保留身份、价格、估值、RPS、M4 指标：`trade_date, ts_code, bar_state, is_research_universe, is_bj, is_st, is_delisting_period, sw_l1_code, sw_l2_code, sw_l3_code, raw_close, pct_chg, raw_amount, up_limit, down_limit, turnover_rate, turnover_rate_f, turnover_pct60, total_mv, circ_mv, pe_ttm, pb, ps_ttm, dv_ttm, pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y, rps5/5_chg1/5_chg3, rps20/20_chg1/20_chg3, rps60, rps120, ma_bull, f_score, sue, sloan_accrual, moneyflow_net_yuan, moneyflow_net_ratio, risk_flags, risk_valid_mask, positive_flags, positive_valid_mask, exclusion_reason`；
     - **新增 V3 连续原子、行业联动与透明评分列**：`bias20_atr, ma20_slope_atr, amount_ratio20, clv, pos60, dist_to_high20, volatility20, sw_l2_rrg_quadrant, sw_l2_rs_ratio, sw_l2_rs_momentum, sw_l2_strength_score, tech_risk_flags, tech_risk_valid_mask, score_momentum, score_flow, score_fundamental, score_safety, score_price_base, composite_score, score_coverage_mask, composite_rank`。
  3. `sector_daily_metrics/year=YYYY/part.parquet`（按 `(trade_date, sector_level, sector_code)` 排序）：
     - 剔除旧 R03 列（`wilson_lower, qual_tier, rotation_state, has_suspended_birth_member, overlap_score, overlap_conflict_count`）；
     - 保留 PIT 基础强弱、涨停共性演化与 M4 资金估值列：`trade_date, sector_level, sector_code, sector_name, member_count, active_count, coverage_ratio, rs5_pct, rs20_pct, breadth, ma20_width, top1_concentration, limit_up_count, limit_up_count_ex_st, expected_limit_up, excess_limit_up, expected_limit_up_ex_st, excess_limit_up_ex_st, commonality_lift, commonality_lift_ex_st, evolution_*(含ex_st), moneyflow_net_yuan, median_pe_ttm_pct5y`；
     - **新增 RRG 与主线综合列**：`sector_index_val, rs_raw, rs_ratio, rs_momentum, rrg_quadrant, rrg_prev_quadrant, rrg_quadrant_streak, sector_strength_score, sector_score_coverage_mask`。
  4. `limit_events/year=YYYY/part.parquet`（极轻出生事件表，零跨年反写）+ `limit_board_coverage_day.parquet`：
     - 仅存当日权威四态涨跌停出生事实（`trade_date, ts_code, board_group, is_st, limit_regime_status, limit_reason, up_limit, down_limit, raw_close, is_limit_up, is_limit_down, is_broken_limit_up, is_one_word_up, streak_days, streak_status, sw_l2_code, prior_pattern, pre_ret5, pre_pos20`）；删除 `fwd_ret_1d..30d` 等 13 个跨年回写列，T+1..30 路径改由 DuckDB 按 `<= as_of_date` 实时联查 `price_features_by_sym` 计算。
  5. `market_thermometer.parquet`、`tdx_gn_today_only.parquet`、`dims/*.parquet` 与 11 张 `symbol_details/*`（Batch 3 已补全 `clear_ranges` 撤回保护，全部原样保留）。

### 3.2 快照发布与性能硬化协议
- **显式写模式**：`FULL_PARTITION` / `UPSERT_DATES(target_dates)` / `UPSERT_SYMBOL_DAY` / `CLEAR_RANGE(explicit_range)`；实体键表走 anti-join 合并。
- **日更 `UPSERT_DATES` 零重扫优化（闭合 `P1-06`）**：父快照分区已通过历史发布校验，合并新日数据时**仅对增量新行执行 `sanitize_df`**，跳过对父快照数百万旧行重复类型清洗与校验；仅在涉及年份写出新分区，未触及年份硬链接复用。
- **断档与历史纠错**：日常断档/跨年/单源补缺按官方日历升序连续推进；上游历史静默错误走指定区间重刷或重新初始化。

### 3.3 轻量 PG 状态库与 `0005` 观察池统一生命周期前向迁移
在既有 `0001–0004`（12 表，全部带完整原生中文注释）基础上，新增 **`migrations_v2/0005_pro_v2_v3_arch_watch_pool.sql`**（严守 A10 不倒改旧迁移，全列附中文注释）：
1. **解耦 D2 状态机，扩展清晰策略轨道**：`watch_pool.strategy_track` CHECK 扩展支持 `'SWING_TRACK'`, `'TREND_TRACK'`, `'FACTOR_TRACK'`, `'MANUAL_TRACK'`（同时兼容既有枚举防旧行破坏）；`d2_state` 退役退出决策，新增 `track_signal_status TEXT NOT NULL DEFAULT 'HEALTHY'`（枚举：`HEALTHY / ALERT_TRIGGERED / STOP_TRIGGERED / NOT_APPLICABLE`）；
2. **新增系统策略透明退出规则配置列（手工 `MANUAL_TRACK` 仍永不自动退出）**：
   - `stop_loss_pct DOUBLE PRECISION CHECK (stop_loss_pct IS NULL OR (stop_loss_pct < 0.0 AND stop_loss_pct > -1.0))`（单笔累计亏损止损阈值，如 `-0.08`）
   - `max_drawdown_exit_pct DOUBLE PRECISION CHECK (max_drawdown_exit_pct IS NULL OR (max_drawdown_exit_pct < 0.0 AND max_drawdown_exit_pct > -1.0))`（从高点收盘回撤止盈止损阈值，如 `-0.10`）
   - `exit_on_ma20_break BOOLEAN NOT NULL DEFAULT FALSE`（是否收盘跌破 MA20 触发自动退出）
   - `max_hold_sessions INTEGER CHECK (max_hold_sessions IS NULL OR max_hold_sessions > 0)`（可选最大观察交易日数）
3. **双层 10 灯警报掩码统一（复用 `0004` 已升 32 位 `INTEGER`）**：`alert_flags` / `alert_valid_mask` 统一以 `bits 0–4` 存基本面五灯、`bits 8–12` 存量价五灯；`sync_watch_pool_daily_tracks` 仅更新 `watch_status = 'ACTIVE'` 记录并改批量 SQL 写回（闭合 `P1-34b`）。

---

## 4. Polars + Numba 向量化计算引擎与 V3.0 核心算法精确规格

### 4.1 价格双管道、原子特征与 K 线聚合（精简提速）
1. **双管道隔离（废除旧第三管道 `D0_SESSION_R2`）**：
   - **管道 A（`TECH_ACTUAL_R1` 合法实际成交序列）**：仅使用 `bar_state == 'ACTUAL'` 序列推进 `MA5/10/20/60/120/250`、`ATR20`（21 根有效 K 线算 20 个相邻 TR，前缀缺口检至前收）、`prior_high20 / prior_low20`（严格前 20 根不含今日）、`amount_ma20`、`amount_ratio20 = raw_amount / mean(prev_20_actual_amount)`（替代旧 `d0_amr20`）、`clv = (2C-H-L)/(H-L)`（一字 `H==L` 时 `pct_chg>0` 置 `1.0`、`<0` 置 `0.0`、`==0` 置 `0.5`）、`bias20_atr = (hfq_close - hfq_ma20) / hfq_atr20`（`hfq_atr20 <= 1e-6 * hfq_close` 置 `NULL`）、`ma20_slope_atr = (hfq_ma20 - hfq_ma20[t-5]) / hfq_atr20`、`pos60`、`dist_to_high20 = hfq_close / hfq_prior_high20 - 1`、`volatility20`、`range_ratio20`。遇 `DATA_MISSING` 截断清零，遇 `SUSPENDED` 保持前态但停牌当日不产生新指标；
   - **管道 B（`CROSS_SESSION_R1` 官方交易日历端点）**：用于 `RPS5/20/60/120`、1/3 日 RPS 动量变化、相对市场超额收益与 `MKT-02` 宽度，先左连接 `SSE` 官方交易日历对齐，严禁跨缺日差分。
2. **四种分位算法严格隔离（Numba BIT 加速）**：
   - RPS 横截面：`100 × (小于数 + 0.5 × (等于数 - 1)) / (N - 1)`，`1e-9` 分桶防复权尾差；
   - `turnover_pct60` / `pos60`：严格前窗（不含今日）+ 一半平值；
   - 5 年估值中秩分位（`PE_TTM / PB / dv_ttm`）：先截最近 1,250 根 `ACTUAL` 再滤正值，有效 `< 250` 置空，中秩公式 `(小于数 + 0.5 × 等于数) / 总数`，采用 Fenwick 树（BIT）+ `@njit(parallel=True)` 将复杂度压至 `O(N×T×log 1250)`；
   - 温度计 250 日分位：含当日，中秩 `100 × (小于数 + 0.5 × 同值数) / N`。
3. **K 线日/周/月聚合（Batch 1 已闭合）**：空 `bar_state` 拒映 `ACTUAL`；周/月 `CLOSED/UNFINISHED` 与 `COMPLETE/INCOMPLETE` 分离，缺口周 OHLC/量额置空，补齐 `ATR20` 与 `prior_high20`，停牌/退市在可证无除权下安全回退 QFQ 因子。

### 4.2 【V3 核心引擎 1】申万 PIT 行业 RRG 相对轮动与综合主线（`sector_rrg_engine.py`）
1. **PIT 行业等权净值重建（零成员漂移、零未来泄露）**：
   - 对申万 L1 与 L2（独立层级计算）每个行业 $s$ 及每个官方交易日 $t$：
     - 应有研究池成员 $M_s(t)$：PIT `in_date <= t < out_date` 且 `is_research_universe = True`；
     - 有效成交成员 $E_s(t)$：$M_s(t)$ 中 `bar_state == 'ACTUAL'` 且 `pct_chg` 有限非空者；
     - 覆盖门禁：$|M_s(t)| \ge 5$ 且 `coverage_ratio` $= |E_s(t)| / |M_s(t)| \ge 0.80$；
     - 满足门禁时等权日收益 $r_s(t) = \frac{1}{|E_s(t)|} \sum_{i \in E_s(t)} \text{pct\_chg}_i(t)$，净值递推 $I_s(t) = I_s(t_{\text{prev}}) \times (1 + r_s(t))$（首合格日 $I_s(t_0) = 1000.0$）；不满足门禁时当日不更新净值与 EMA、当日 `rrg_quadrant = 'UNKNOWN'`，连续超过 5 个官方交易日不满足门禁则重置 EMA 预热。
2. **相对强弱与双平滑动量（全因果、齐次不变）**：
   - 基准指数由配置合同读取 `399317.SZ`（国证 A 指）收盘 $B(t)$；相对强弱 $RS_s(t) = 100 \times I_s(t) / B(t)$（基准缺失或 $\le 0$ 时当日全行业置 `UNKNOWN`）；
   - 沿合格序列递推标准 EMA（前 $k$ 期均值冷启动，严禁前视）：
     - $E_{10}(t) = \text{EMA}_{10}(RS_s)(t)$，$E_{60}(t) = \text{EMA}_{60}(RS_s)(t)$（满 60 合格日可用）；
     - 强度原值：$R_{\text{raw}, s}(t) = E_{10}(t) / E_{60}(t) - 1$；
     - 动量原值：$M_{\text{raw}, s}(t) = R_{\text{raw}, s}(t) - R_{\text{raw}, s}(t - 10)$，5 日平滑 $M_{\text{sm}, s}(t) = \text{EMA}_5(M_{\text{raw}, s})(t)$（满 73 合格日可用）。
3. **当日同层级横截面标准化（JdK 100 中枢）与四象限**：
   - 在当日 $t$ 同层级（L1 池或 L2 池，要求有效行业数 $\ge 5$）上分别对 $R_{\text{raw}}$ 与 $M_{\text{sm}}$ 做横截面样本标准化（`ddof=1`，$\sigma \le 10^{-12}$ 退化置 `UNKNOWN`），截尾 `[-3.0, +3.0]`：
     - `rs_ratio` $= 100 + 10 \times \text{clip}(z_R, -3, 3) \in [70, 130]$
     - `rs_momentum` $= 100 + 10 \times \text{clip}(z_M, -3, 3) \in [70, 130]$
   - 四象限严格边界：`rs_ratio >= 100 & rs_momentum >= 100 → LEADING`；`>= 100 & < 100 → WEAKENING`；`< 100 & < 100 → LAGGING`；`< 100 & >= 100 → IMPROVING`；任一为空 → `UNKNOWN`；同步输出 `rrg_prev_quadrant` 与同象限连续交易日数 `rrg_quadrant_streak`。
4. **行业主线综合得分 `sector_strength_score`（0–100，防独狼惩罚）**：
   - 同层级有效行业横截面中秩分位融合：RRG 强度动量分 `0.40`（`0.6*P(rs_ratio) + 0.4*P(rs_momentum)`）+ 广度健康分 `0.25`（`0.5*P(ma20_width) + 0.5*P(breadth)`）+ 资金共振分 `0.20`（`P(moneyflow_net_yuan / sector_amount)`，W2 未到时按已到维度权重重归一并在 `sector_score_coverage_mask` 标明，绝不填 0）+ 涨停聚集分 `0.15`（`P(excess_limit_up)`）；
   - **独狼惩罚**：若 `top1_concentration > 0.50`，扣减 `min(20.0, 40.0 * (top1_concentration - 0.50))`，结果截断 `[0, 100]`。
   - 全量规模复杂度：~165 行业 × 1,500 日 ≈ 24.7 万行，实测预期 `< 0.15s`。

### 4.3 【V3 核心引擎 2】五维量价风控灯与四维透明连续综合评分（`scoring_engine.py`）
- **作用对象**：当日 `is_research_universe = True` 且 `bar_state == 'ACTUAL'` 的正式研究证券；非研究总体与停牌股总分与排名为 `NULL`。
- **五维轻量量价风控灯（`tech_risk_flags / tech_risk_valid_mask`，阈值统一收口 `thresholds.py`）**：
  - bit 0 `overextended`：`bias20_atr >= 3.0`；
  - bit 1 `ma20_broken`：`hfq_close < hfq_ma20 * 0.97`；
  - bit 2 `severe_drop`：`pct_chg <= -0.08` 或 `is_limit_down == True`；
  - bit 3 `high_vol_stall`：`bias20_atr >= 2.0` 且 `amount_ratio20 >= 2.0` 且 `clv < 0.40`；
  - bit 4 `low_liquidity`：`amount_ma20 < 20_000_000.0`；
  - 每位缺失必要输入时 `valid_mask` 置 0、不猜安全。
- **四维连续子分（0–100，横截面中秩算子 `P(x)` 仅在当日研究总体有效非空集上计算，绝不填 0 伪造）**：
  1. **`score_momentum`（bit 0，W1 可用）**：`RPS20` (0.35) + `RPS60` (0.25) + `P(ma20_slope_atr)` (0.20) + 所属 L2 行业 `sw_l2_strength_score`（预热未满回退 `sw_l2_rs20_pct`）(0.20)；要求 `RPS20` 非空且至少 3 项有效，按有效项权重比例归一；
  2. **`score_safety`（bit 1，W1 可用基础安全，W4 后叠加五灯）**：起点 `100.0`，连续延伸扣分 `bias20_atr > 2.0 → min(25, 12.5*(bias20_atr-2))` + 量价灯扣分（`ma20_broken: 15`, `severe_drop: 20`, `high_vol_stall: 12`, `low_liquidity: 15`）+ 基本面五灯扣分（`st: 25`, `high_pledge: 18`, `heavy_reduction: 15`, `cashflow_anomaly: 15`, `block_discount: 10`，仅在对应 `risk_valid_mask` 为 1 且命中时扣分；未知不扣亦不加，独立以五灯 `UNKNOWN` 提示），截断 `[0, 100]`；
  3. **`score_flow`（bit 2，W2/W3/W4 激活）**：5 日主力净流入占比分位 (0.40) + 20 日主力净流入占比分位 (0.25) + 近 5 日 1D 机构净买正向 (0.15，命中 100 / 已核未中 50) + 融资净买占流通市值分位 (0.10，非两融标的置中位 50 不惩罚) + 回购与户数连降正向 (0.10)；W2 主力资金未覆盖当日直接置 `NULL`；
  4. **`score_fundamental`（bit 3，财报 PIT 就绪可用）**：改造 `F-Score / 9 × 100` (0.30，金融业自动剔除重归一) + `P(sue)` (0.25) + `P(-sloan_accrual)` (0.15，金融业排除) + 估值性价比 `100 - 0.5*(pe_ttm_pct5y + pb_pct5y)*100` (0.20，负 PE/PB 不给高性价比分) + 近期业绩高增长/扭亏催化 (0.10)；有效项 `< 2` 置 `NULL`。
- **双轨总分与 5 套风格预设（全部集中于 `thresholds.py`）**：
  - `score_price_base`（W1 17:20 即全池可用）：`0.65 * score_momentum + 0.35 * score_safety`；
  - `composite_score`（默认均衡权重：`0.35 / 0.25 / 0.25 / 0.15`）：至少具备 `momentum + safety` 两核时按 `score_coverage_mask` 中已就绪子分的原始权重比例归一化输出；同步计算全市场当日 `composite_rank`（稳定并列键 `(composite_score DESC, score_price_base DESC, rps20 DESC, ts_code ASC)`）；
  - API 筛选支持 5 套预设实时重权：`BALANCED / MOMENTUM / FLOW_TREND / VALUE_QUALITY / LOW_RISK`。

### 4.4 【V3 核心引擎 3】单股 K 线按需纯函数结构注解器（`kline_structure_annotator.py`）
- 零落盘、仅在 `/api/v2/stock/kline`（`FORWARD_ADJUSTED` 模式）时针对已截断 `<= T` 且已缩放至 `T` 日 QFQ 坐标的最近至多 250 根 `ACTUAL` 日 K 实时计算（耗时 `< 3ms`）：
  1. `SWING_HIGH / SWING_LOW`：标准 5 根（左 2 右 2）局部极值，仅 `idx <= N - 3` 标 `CONFIRMED`，末端 2 根严禁提前确认，零未来泄露；返回最近至多 6 个；
  2. `BOX_SUPPORT / BOX_RESISTANCE`：近 20/60 根合法高低价平台支撑/阻力区间带与警戒线（下沿 `- 0.5 × ATR20`）；
  3. `UNFILLED_GAP_UP / UNFILLED_GAP_DOWN`：近 120 根内跳空缺口，严格按 `[i+1 .. T]` 实测高低价检测回补状态，仅返未完全回补的最近至多 4 个；
  4. `VOLUME_BAR_SUPPORT`：近 60 根内 `amount_ratio20 >= 1.5`、`clv >= 0.70` 且 `pct_chg >= 0.03` 的放量强阳线开盘与实体中位支撑带（标明截至 `T` 是否已被收盘有效跌破），保留最近至多 3 条。

### 4.5 保留并已闭合的核心新旧引擎规格（温度计 / 财报 PIT / 资金筹码 / 涨停共性）
- **市场温度计与 `ALG-26` 四轴**：6 维冻结等权不重权（`< 2024-08-19` EOD 5 / FULL 6；`>= 2024-08-19` EOD 4 / FULL 5），250 日中秩分位；`ALG-26` 趋势轴（`399317.SZ` `C > MA20 AND MA20 > MA20[t-5]`）、参与轴（`amount_ratio20` 中位数）、压力轴（跌停占比且覆盖 `>= 0.80`）与 `MKT-02` 宽度严格保持冻结公式；真实接入 `hk_trade_cal`。
- **财报多期 PIT / 拆季 / `FUND_CHANGE` / F-Score / SUE / Sloan**：Batch 3 已闭合全部口径（预告下限 `>= 30%` 快报优先、分红全历史按阶段可见、SUE 单一利润口径且 1%/99% 缩尾仅限研究总体、改造 F-Score 9 分项与金融排除、Sloan 质量负方向）。
- **涨停四态与分制度行业共性**：权威 `stk_limit` 四态 + 3 历史制度（含 2026-07-06 主板 ST 10%）+ 连板梯队 + 行业×制度×ST 期望/`commonality_lift`/跨日演化（含 ST / 不含 ST 双口径）；取消 `limit_events` 日更跨年远期回写。

---

## 5. 五波段调度（Wave 0–4）、线性 5 步 DAG 与真增量加速协议

### 5.1 线性 5 步纯向量化计算 DAG（`pipeline_steps.py`）
彻底剥离旧 `D0/D1/D2/R03/Priority` 重状态机和 `limit_events` 跨年回写，调度流水线收敛为清晰的 5 步线性 DAG：
1. **Step 1（价格底座与横截面）**：`build_price_panel → compute_price_features(双管道) → compute_valuation_pct5y(BIT) → compute_core_cross_section(RPS/相对市场/换手)`；
2. **Step 2（涨停生态与行业共性）**：`build_limit_events_and_coverage(轻量化出生表) → compute_sector_limit_commonality_and_evolution`；
3. **Step 3（申万 PIT 行业基础与 RRG 轮动）**：`build_sector_native_and_rrg(L1/L2/L3 净值与 JdK RRG)`；
4. **Step 4（M4 财报/资金/筹码/五灯/温度计与行业回填）**：`materialize_m4_domain`（全量改向量化按股/事件增量，禁止每日重写全历史明细）→ `backfill_sector_daily_metrics_m4`（回填行业主力资金、估值分位并结算 `sector_strength_score`）；
5. **Step 5（多维综合评分与量价风控灯）**：`compute_composite_scores_and_ranks`（在 M4 与行业 RRG 全完备之后统一结算，纯 Polars 列式 `< 0.2s`：W1 出 `score_price_base`，W2/W3/W4 到达后刷新全维 `composite_score` 与 `composite_rank`）→ 原子发布快照 → 批量同步 `ACTIVE` 观察池日轨。

### 5.2 真增量前态窗口与防伪增量（闭合 `P0-05 / P0-24 / P1-06 / P1-37a`）
- **废除 2,300d 伪增量**：裁撤跨年 D0/D1/D2/R03 状态机后，常规单日日更仅加载各模块真实必要滚动预热窗：
  - 价格双管道与原子特征：加载最近 `265` 个官方交易日（满足 MA250 + ATR20）；
  - 5 年估值分位：基于父快照 1,250 根 `ACTUAL` 缓存做单日增量（`rolling_percentiles.py` 已验证等价 `<= 1e-12`）；
  - 申万 RRG 轮动：加载父快照最近有效行业净值与 EMA 前态（或最近 `120` 交易日重算，`< 15ms`）；
  - 温度计与 `ALG-26`：加载最近 `310` 交易日（满足 MA60 + 250 日分位）；
  - M4 明细表（财报/分红/预告/股东/质押/回购/十大流通）：按当日新到变更股集合做局部增量更新，严禁日更重算重写 5,500 股全历史！
- **单源补缺定向最小重算**：远期单源小缺口（如补 1 天龙虎榜或两融）仅触发对应 M4 域与受影响日评分刷新，不触发全市场价格/涨停重算。

### 5.3 波段截止窗、Stage 3 无长锁断点与 Stage 2 V3 质量门禁
- 保留 Batch 4 已闭合的 W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 北京时间发布截止窗、8 域增量更新器 `stock_domain_updater.py`、Stage 3 无长锁分片断点 `stage3_init_pipeline.py` 与共享库零污染铁律；
- **Stage 2/3 后置质量门禁（`pilot_drill.py:_run_post_init_quality_gate` 升级 6 项）**：① 物理自洽 0 违例；② `daily_cross_section` 正式研究池 `score_price_base IS NOT NULL` 覆盖达标且 `composite_rank > 0` 非空；③ `tech_risk_valid_mask > 0` 非空；④ `sector_daily_metrics` L2 行业基础指标（预热满足时含 RRG）与 `moneyflow_net_yuan`（W2 就绪时）非空；⑤ `market_thermometer` 非空无违例；⑥ PG 状态与租约异连接零残留。

---

## 6. DuckDB 只读 API 精确契约（19 个正式路由 V3.0 升级）

所有响应统一带 `snapshot_seq` 与 `trade_date`，区分七态提示，前端以 `AbortController` 防切日竞态：
1. `/api/v2/catalog`：空湖可达初始化，返回历史可选日与各域覆盖；
2. `/api/v2/status`：返回日级总态 + `wave_source_status` 逐源迟到/失权/合法零明细（整合 W0–W4 全波段）；
3. `/api/v2/stocks/resolve`：处理纯码歧义、历史别名、退市 `T` 码、`.BJ` 与指数同名；
4. `/api/v2/market/overview`：消费 `market_thermometer` + `sector_daily_metrics`（L2 RRG 象限切换与领涨 Top 15）+ `daily_cross_section`（无重雷综合强榜/放量突破 Top 30）+ `limit_events` & `limit_board_coverage_day` + `top_list_inst`（1D 5 键机构 Top 10）+ `forecast_express`（高增长/扭亏 Top 30）+ PG 观察池当日预警；
5. `/api/v2/stocks/screen`（POST）：全维白名单（量价原子特征、L2 RRG 象限、四维子分、综合分、资金/两融、估值 5 年分位、F-Score/SUE/Sloan、五维基本面排雷灯、五维量价风控灯、三正向催化与已注册通用因子）；支持 5 套风格预设与动态权重排序，默认 `composite_score DESC`（W1 未到 W2 时透明标注覆盖位图并以 `score_price_base` 兜底）；`gn_code` 严限 `latest && observed_date == latest`；
6. `/api/v2/stock/kline`：日周月 `sessions` 清晰，返 `MA5/10/20/60` + `ATR20` + `prior_high20` + **按需实时计算且已对齐当前 `T` 日 QFQ 坐标的结构注解**（波段高低点/箱体/未补缺口/放量阳线支撑）+ `period_status / period_integrity`；
7. `/api/v2/stock/profile`：返回完整量价画像、四维子分与综合排名、所属申万 L1/L2/L3 行业中文名及当前 L2 RRG 象限/得分、双层 10 灯（基本面 5 灯 + 量价 5 灯）+ 三正向、历史更名、最新日 TDX GN（历史日排除）与落选解释；
8. `/api/v2/stock/tab`：`name=fund|finance|chips`，与主屏同查看时刻严格防穿越，完整输出 F-Score 9 分项/SUE/Sloan/`FUND_CHANGE`/融资净买/60 日龙虎榜明细；
9. `/api/v2/limit-up/board`：当日涨跌停/炸板/连板梯队 + 分制度申万行业共性演化（含/不含 ST 精确过滤，取消 500 行静默截断）；选定历史日或展开个股时由 DuckDB 按 `<= as_of_date` 实时联查 `price_features_by_sym` 返回 **T+1..30 路径表现（收益/MFE/MAE/回撤/是否再板）**；
10. `/api/v2/sectors/board`：申万 L1/L2/L3 RRG 轮动看板（当日 `rs_ratio / rs_momentum / rrg_quadrant / streak`、近 N 日轮动尾迹、`sector_strength_score`、资金流、涨停聚集、宽度/集中度、估值分位与 PIT 成分股下钻）；
11. `/api/v2/watch-pool`：按 `watch_id` 定位，展示双层 10 灯预警、透明止损/回撤配置、停牌沿用上日收益、`POST .../exit`、日期化笔记与限当日 `DELETE ...?mode=undo`；
12. `/api/v2/diagnostics/lineage`：基于落盘质量证据投影，展示缺口、单位、资格与评分覆盖拆解；
13. `/api/v2/assets/backup` & `/restore`：轻量个人资产包导出与事务化冲突校验恢复；
14. `/api/v2/backtest/run`：支持 `SIGNAL_STATS`（日期平权 + 匹配对照）与 `PORTFOLIO_SIM`（15 项裁判），支持引用预计算因子与 4 套现代多维共振模板，10s 熔断释放资源；
15. `/api/v2/factors`：因子目录、覆盖度、方向、`factor_experiments` 试验账本、对比与人工确认晋级；
16. `/api/v2/watchlist`：自选股分组 CRUD，与观察池物理隔离；
17. `/api/v2/initialize/status` & `/run`：初始化模式选择、Stage 2/3 分段门禁与断点续传；
18. `/api/v2/jobs/runs` & `/trigger`（含 `/plan`, `/cancel`, `/recover`）：五波段状态、计划预览、重试、取消与恢复；
19. `/api/v2/diagnostics`：当前库名、数据截止、分域缺口、磁盘可用空间与快照真实占用。

---

## 7. 旧业务 40 项（`data_jobs_errors.py:551–592`）与 31 旧源码单元 V3.0 全量重评裁决

### 7.1 全部 40 项旧业务阶段唯一覆盖裁决总表（择优采用 + 现代升级）

> 裁决四分类：**保留/换源升级（14 项）**｜**轻量化改写（4 项）**｜**现代方案平替（14 项）**｜**正式裁撤（8 项）**，合计 40/40 零遗漏。

| 行 | 旧阶段 | V3.0 裁决 | V3.0 最终落点、平替方案与理由 |
| :-: | :--- | :---: | :--- |
| 552 | `BUSINESS_RESET` | **正式裁撤** | 由空湖初始化、区间重算与个人资产恢复替代，禁触老库 |
| 553 | `SOURCE_BAOSTOCK_PRICES` | **换源保留** | Tushare `daily + adj_factor`，RAW + 静态 HFQ，除权零雪崩 |
| 554 | `SOURCE_BAOSTOCK_UNIVERSE` | **换源保留** | `stock_basic + namechange` 按日重建在市/停牌/ST/退市整理期身份 |
| 555 | `SOURCE_BAOSTOCK_MARKET_INDICES` | **换源保留** | 8 大核心指数（含 `399317.SZ`）独立时间轴与风格剪刀差 |
| 556 | `FUND_QUARTER` | **换源升级** | Tushare 三表 + `fina_indicator` 多期 PIT 面板、拆季与 TTM，兼容 6 表 26 列 |
| 557 | `FUND_CHANGE` | **保留** | 保留独立财报变化发现（方向/可比期/原值/异常解释），与 F-Score/SUE/Sloan 互补 |
| 558 | `FUND_VALUATION` | **保留** | 日频估值 + `PE_TTM / PB / dv_ttm` 5 年滚动中秩分位（Numba BIT 加速） |
| 559 | `SOURCE_SECTOR_MEMBERS` | **换源升级** | 申万 2021 PIT L1/L2/L3 主战层；TDX GN 严格仅最新日只读展示 |
| 560 | `PRICE_LIMITS` | **换源升级** | 权威 `stk_limit` 四态 + 3 历史制度日历（含 2026-07-06 主板 ST 10%），过滤哨兵限价 |
| 561 | `LIMIT_UP_LADDER` | **保留** | 涨停/跌停/炸板/一字与连板梯队（左截尾标下界），供给温度计与涨停专题 |
| 562 | `LIMIT_RESEARCH_EVENTS` | **轻量化改写** | 仅保留极轻当日出生快照 `limit_events`（含前置位置与 L2 行业），零跨年回写 |
| 563 | `LIMIT_RESEARCH_DAY` | **轻量化改写** | 取消日更落盘与 1..30 逐日刷写，改 DuckDB 按 `<= as_of_date` 实时联查 `price_features_by_sym` |
| 564 | `LIMIT_RESEARCH_OUTCOME` | **轻量化改写** | 同上，T+1..30 收益/MFE/MAE/回撤改按需实时查询或交 Phase 4 回测引擎批量统计 |
| 565 | `LIMIT_COMMONALITY` | **保留** | 分行业×制度×ST 期望、超额聚集 `commonality_lift` 及跨日演化（含/不含 ST 双口径），直喂行业主线评分 |
| 566 | `CROSS_SECTION` | **保留扩展** | 全研究总体中秩 `RPS5/20/60/120` 及 1/3 日变化、相对市场超额收益 |
| 567 | `MARKET_BREADTH` | **保留** | `MKT-02` 共同池 3 日宽度差，已纳入 `market_thermometer` |
| 568 | `CORE_PROFILE` | **轻量化改写** | 裁撤 `D0_SESSION_R2` 第三管道与复杂 Seed/D2 离散门；保留干净连续量价原子特征（MA/ATR/CLV/bias20_atr/ma20_slope_atr/pos60/amount_ratio20/换手）+ 5 维量价风控灯 |
| 569 | `MARKET_PARTICIPATION` | **保留** | 三板 `amount_ratio20` 中位数与 20 日均额 250 日分位，并入 `market_thermometer` |
| 570 | `MARKET_INDICES_ENV` | **保留** | 严格保持 `ALG-26` 冻结四轴环境及 2 日滞后，与双轨温度计旁列互补 |
| 571 | `D0_D1` | **现代平替** | **D0** 由无状态连续量价特征 + 声明式选股/回测共振模板替代；**D1** 取消全市场落盘，改 `kline_structure_annotator.py` 单股 K 线实时按需计算 |
| 572 | `STATIC_RESEARCH` | **现代平替** | 合并为 `daily_cross_section` 的 `is_research_universe` 与 `exclusion_reason`，剔除旧 D0 三层准入枚举 |
| 573 | `FOCUS_FORMAL` | **现代平替** | 由透明四维综合评分强榜与首页高价值异动雷达替代 |
| 574 | `FOCUS_RESEARCH_CONTEXT` | **现代平替** | 由 PG `watch_pool` 入池冻结理由/基准价 + 个股 `profile` 实时四维拆解替代 |
| 575 | `SECTOR_PULSE` | **现代平替** | 由申万 L2 RRG `rs_momentum` 加速与象限切换（`LAGGING→IMPROVING→LEADING`）替代 |
| 576 | `R03_SECTOR_NATIVE` | **保留精炼** | 保留申万 PIT L1/L2/L3 覆盖门禁、收益排名、宽度、MA20 宽度、Top1 集中度、资金流与估值分位；删 Wilson/三档离散 `qual_tier` |
| 577 | `SECTOR_TRANSITION` | **现代平替** | 由 `rrg_prev_quadrant → rrg_quadrant` 象限切换与连续天数替代 |
| 578 | `R03_SECTOR_ROTATION` | **现代平替** | 正式裁撤 10 步 Rotation 状态机与 `r03_birth_baskets / r03_basket_daily_state`；由申万 PIT RRG 相对轮动 + 行业主线综合得分平替 |
| 579 | `R03_SECTOR_OVERLAP` | **正式裁撤** | 取消旧 GN 主题聚簇与 `overlap_score` 列，仅保留清洗层双行业冲突数据质检 |
| 580 | `SECTOR_FOLLOWUP` | **现代平替** | 行业轮动后续表现改由 Phase 4 回测引擎对 RRG 象限切换事件按需统计 |
| 581 | `R03_SECTOR_LOO` | **现代平替** | 正式裁撤 `O(N×T×K)` 逐股全历史 LOO；由 `top1_concentration` 独狼惩罚 + `ma20_width` + 资金/涨停共振平替 |
| 582 | `D2_LIFECYCLE` | **现代平替** | 正式裁撤 `d2_episode_state` 与 P16 12 步状态机；由 PG `watch_pool`（双层 10 灯警报 + 透明止损/回撤退出）统一承接 |
| 583 | `FORWARD_PATH` | **现代平替** | 归入 Phase 4 `backtest_engine` 的 `SIGNAL_STATS` 模式按需计算任意条件的 T0 观察路径 |
| 584 | `COHORT_STATS` | **现代平替** | 归入 Phase 4 `backtest_engine` 的 `SIGNAL_STATS` 按需条件统计 |
| 585 | `FORMAL_FOCUS` | **现代平替** | 归入首页高价值异动与 `watch_pool` 策略入池体系，不再维护平行系统 Episode 状态 |
| 586 | `FORMAL_COHORT` | **正式裁撤** | 13 条旧规则全绑定已裁撤的 D0/D2/R03 状态机，随之一并退场；由 4 套现代多维共振模板接替 |
| 587 | `FORMAL_BENCHMARK_M5` | **正式裁撤** | 裁撤旧耦合壳，将「同板/同市值/同行业对照基准」思想吸收进 Phase 4 回测四类基准 |
| 588 | `FORMAL_STRUCTURE_EVENTS` | **正式裁撤** | 随 D1 落盘状态机一并退场 |
| 589 | `FEP_BASELINE` | **正式裁撤** | 裁撤旧 3 入口×4 条件耦合，将「按决策日日期平权聚合」统计法吸收进 Phase 4 `SIGNAL_STATS` |
| 590 | `OBSERVATION_SEGMENTS` | **现代平替** | 由 PG `watch_pool` + `watch_daily_track` 统一记录真实观察周期起止与逐日轨迹 |
| 591 | `RPS_PULSE_GROUPS` | **正式裁撤** | 前端零消费，由 `daily_cross_section` 连续 RPS 列 + `backtest_engine` 按需分组统计替代 |

### 7.2 31 个旧源码单元 V3.0 归属与退役索引
- **保留核心逻辑并向量化（10 个）**：`core.py`（去旧门）、`cross_section.py`、`sources/baostock/turnover.py`、`fundamental.py`（估值中秩 + `FUND_CHANGE`）、`limit_up_ladder.py`、`limit_research.py`（仅出生事实）、`limit_commonality.py`、`sector_native.py`（基础宽度/集中度）、`source_market_breadth.py`、`market_indices.py`（`ALG-26` 四轴）。
- **已由 V3 现代引擎替代，Pro V2 对应移植文件在 Batch 5 物理清退（21 个）**：`profile.py`（复杂离散门）、`sector_rotation.py`、`sector_overlap.py`、`d0_launch_raw.py` / `d0_pb_continue.py` / `d0_price_facts.py` / `d0_prior_observation.py` / `d0_shape_comparison.py` / `admission.py`、`breakout.py` / `structure.py` / `d1_impulse.py`、`state.py`、`risk.py` / `priority_radar.py`、`domain/market_presentation.py`、`entry_history/history_timeline.py`、`domain/formal_structure_events.py` / `domain/formal_cohort_registration.py` / `domain/formal_forward_benchmarks.py` / `source_fep_baseline.py`。
  - *隔离注记*：`src/stock_a/` 下老 `dev` 原始文件严格遵守 **G1 门禁**保留至 Phase 6（工作项 38）获准后退场；`src/stock_a/pro_v2/compute/` 下已无消费者的旧移植文件（`d0_engine.py / d1_structure_engine.py / d2_lifecycle_engine.py / risk_priority_engine.py / radar_near_miss.py / profile_gates.py / sector_r03_engine.py`）在 Batch 5 直接替换为新引擎以减负 ~10,000+ 行冗余代码。

---

## 8. 动态因子体系（202 项按需扩展 + V4 全覆盖）、中性化修正与回测裁判

### 8.1 声明式因子注册表（`pro_v2/factors/registry.py`）
1. **双正交分类**：来源 `category`（`PROPRIETARY / PUBLIC_486 / FUND_CHIP_2000 / V4_PROMOTED / AI_CANDIDATE`）与研究阶段 `stage`（`DRAFT / VERIFIED / SHADOW / PRODUCTION / RETIRED`）严格分列。V3 全部连续原子特征、申万 RRG 坐标与四维子分天然作为一等原料直连因子库。
2. **窗口与实际可见时刻推导**：窗口类型精简为 `TECH_ACTUAL_R1 / CROSS_SESSION_R1 / FISCAL_QUARTER / CALENDAR_DAYS / EVENT_WINDOW / CROSS_SECTION`（已移除 `D0_SESSION_R2`）；以每项输入事实实际可见时刻 `available_at` 最大值推导因子可用时刻，拒绝环依赖；TDX GN 严禁入任何因子。
3. **行业/规模中性化三项反例硬化**：稀疏零膨胀截尾后核有效数与方差（退化标 `DEGENERATE_SECTION`）；申万 L1 `n_ind < 5` 并入 `OTHER` 后仍不足则停用，行业未知禁混入；行业与 `log(circ_mv)` 联合控制采用同行业去均值或一次联合加权回归，核验残差正交性。

### 8.2 动态因子分期扩展与去重策略
- **M6 先交付框架与代表项，202 公开因子按需扩展**：M6 完成声明式因子框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环上线；Tushare `doc_id=486` 其余 **202 项具名公开因子**作为按需扩展池分批补齐（`yoy_roe` 与 `delta_roe` 公式不同独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`）；仅持久化在研/生效因子，杜绝稠密膨胀。

### 8.3 通用信号统计与 15 项严格回测裁判（`backtest_engine.py`）
1. **双模式严格分离**：
   - **`SIGNAL_STATS`（通用条件事件统计，吸收旧 Forward / M5 / FEP 精华）**：支持对任意筛选表达式、因子分段或 4 套现代多维共振模板计算 T0 收盘基准后续 `1/3/5/10/20/30` 日收益、MFE/MAE/回撤；强制同时输出**事件平权**与**按决策日日期平权**结果（防大样本日主导），并支持**同板/同市值/同行业匹配对照基准**；
   - **`PORTFOLIO_SIM`（真实组合账户仿真，15 项裁判硬规则）**：① 决策日 `T` 与可见时刻分离；② 事件分母守恒；③ `T+1` 开盘 RAW 限价拒买；④ 基于此前可知成交额的容量、100 股单位与费后现金约束；⑤ `H=1` 为 `T+1` 开买 `T+2` 收卖；⑥ 跌停/停牌顺延占资，右端未到期单列；⑦ 公司行为（数量费用 RAW、连续表现 HFQ、派息不重计、退市 0 残值压力假设）；⑧ `2023-08-28` 分段印花税（`0.1% → 0.05%`）+ 佣金 5 元低消/滑点/双倍成本；⑨ 完整组合会计（**T+2 收盘卖款不可提前供 T+2 开盘买**）；⑩ 四类基准（同池等权/同板同市值同行业对照/申万行业基准/宽指）；⑪ 按**实际结算或标签可知日**切分样本外；⑫ 按决策日聚合 + `H-1` 与更长 HAC 带宽敏感性 + 日期分块重抽；⑬ 1,250 会话长周期诚实允许输出「证据不足」；⑭ 单次交互 10s 超时中止释资源；⑮ 必备逐日手算基准（1,000 现金零费例→1,100；5 元佣金 1,000 拒买、1,005 买 100×10 卖 100×11 扣 5 佣与 0.05% 税到账 1,094.45；开涨停拒买；收跌停顺延到 9）。
2. **自动研究 7 步流程与 `AGY_V4 / Astra V4` 七项硬核验**：完整保留原 §8.3.2 与 §8.3.3 的 7 步防泄漏校验、`factor_experiments` 全记录、影子观察→人工确认晋级机制，以及 `AGY_V4 / Astra V4` 七项硬核验（8 指数、`pcfNcfTTM`、三前收盘、6 表 26 列、`pub_offset_days`、`ma120/250` 周月、`CAP20` 探索标记，先同源比策略再比换源）。
