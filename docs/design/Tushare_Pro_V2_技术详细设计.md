# Stock A｜Tushare Pro 2000 积分全量升级与数据湖重构 技术详细设计（FINAL V3.2）

> **文档状态**：FINAL V3.2（`REVISED_20261225_V3_2_SWARM_AUDIT_CLOSED`｜同步 `PRD FINAL V3.2` 与 `实施计划 V3.2`，全面闭合四路 Swarm 零信任交叉审计全部 9 P0 / 16 P1 / 8 P2 与 20 项 Batch 5 编码模糊条款，落实用户拍板三大推荐口径：`score_price_base` 17:20 纯 W1 锁死、终态 `score_flow / FULL_4D` 主榜统一 W3 09:05 结算且 `EVENING_2110` 物理禁读 W3 字段、`amount_ma20` 严格不含今日；**版本映射**：文档 `V3.2` 对应物理数据湖/PG Schema 契约版本 `'v3.0'`，基线旧版统一标识为 `'v2.7'`｜独立新库 `stock_a_v2`，原生无前缀表）  
> **适用范围**：`feat/tushare-pro-v2` 独立分支（独立新 PG 库 `stock_a_v2` + 全新 Parquet 湖，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **技术栈**：Python 3.12+、`tushare`、`polars`、`numba`、`duckdb 1.5.5`、`pyarrow 24.0.0`、PostgreSQL 16（轻量状态与用户资产库）、FastAPI + Vue 3 前端 `frontend/`

---

## 1. 架构总览、存储契约与隔离边界

### 1.1 双引擎职责与物理隔离原则
- **Parquet 原始层（`lake/raw/`，ZSTD）**：仅由唯一写者在发布锁内合并写入、Polars/Numba 计算引擎只读（`fundamentals/` 与 `chips/` 按 `ts_code` 哈希拆 16 分桶）；**HTTP API / DuckDB 严禁直读 `raw/`**。
- **Parquet 不可变派生快照层（`lake/derived/snapshots/v_<ts>_<seq6>_<rand6>/`）**：包含基础维表镜像 `dims/`、核心时序与横截面表（`price_features_by_sym`、`daily_cross_section`、`sector_daily_metrics`、`limit_events`、`limit_daily_status`、`limit_board_coverage_day`、`market_thermometer`、`tdx_gn_today_only`）以及按年/全历史明细 `symbol_details/`；每个快照 `<snapshot_dir>/manifest.json` 与 PG `active_snapshot` 强制绑定 **`schema_contract_version`**（基线旧版统一为 `'v2.7'`，V3 物理契约为 `'v3.0'`，`schemas.py` 声明常量 `CURRENT_SCHEMA_CONTRACT_VERSION = "v3.0"`）。仅在**同一物理 Schema 契约**下未受影响年份允许走 `safe_hardlink_or_copy`（防 NTFS `WinError 1142`）；取消强制 `30s / 8 GB` 性能与内存硬顶，优先成熟稳妥确定性实现（避免整表 `.to_dicts()` 明显爆内存写法；磁盘稳态体积仅作观测参考）。
- **配置与冷启动解耦**：正式湖根由 `config/runtime.defaults.json` `pro_v2.lake_root`（`G:/Stock_A_Data/lake`）读取，临时工作区由同盘平级 `pro_v2.work_root`（`G:/Stock_A_Data/work_tmp`）读取，强校验同盘且互不包含；支持不依赖旧 BaoStock 凭据的独立冷启动。
- **进程唯一纯内存 DuckDB + 游标池与租约二次复核**：
  - 严禁创建持久化 `.duckdb` 文件；维护进程唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4; SET memory_limit='6GB'`，实例级独立 `duckdb_spill/<pid>_<inst>` 隔离防互删），并发请求经 `main_con.cursor()` 共享 Buffer Pool；
  - 读者向 PG `snapshot_leases` 登记 `lease_token UUID` 后**二次复核活动目录可读性与契约版本**，与 GC 互斥锁配合消除读写竞态，确保新旧契约切换期间活动旧租约完整读完原快照；`latest_views.sql` 写失败仅标待刷新不回滚快照。
- **PostgreSQL 独立新库（`127.0.0.1:5432/stock_a_v2`，原生无前缀表）**：
  - 建连优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 强制覆写 `dbname="stock_a_v2"` 并强校验 `SELECT current_database() = 'stock_a_v2'`；
  - 增量前向迁移记录于 `stock.schema_migrations`（已应用 `0001–0004`，本轮新增 `0005_pro_v2_v3_arch_watch_pool.sql`，严禁倒改历史迁移）。
- **轻量个人资产备份恢复**：`/api/v2/assets/backup|restore` 仅导出用户不可再生资产（`user_watchlist`、`watch_pool` 含保留历史兼容列与透明退出配置、`watch_notes`），不默认导出可重算的 `watch_daily_track`，排除 Token，**不从老库 `stock_a` 导入数据**。

### 1.2 模块目录结构与职责分层（V3.2 精炼版）
严格遵循 `AGENTS.md` A04 与 `GEMINI.md` §5/§6（**文件拆分唯一红线为 `3,000 行`**，禁对 `< 3,000` 行存量代码/Vue 视图机械拆包；单一枚举/契约真相；零旧入口兼容壳）：
```text
src/stock_a/pro_v2/
├── config.py                     # 路径同盘校验、31+1接口契约、波段计划、制度日历与指数合同读取
├── client/
│   ├── rate_limiter.py           # 令牌桶(180次/60s)+跨进程锁+单接口100,000/日账本+三态错误解析
│   ├── tushare_market_fetcher.py # 接口 #1–#18 与 #32 hk_trade_cal 拉取清洗 + TDX当日只读GN
│   ├── tushare_fin_chip_fetcher.py # 接口 #19–#31 财报/预告快报/筹码/大宗拉取清洗
│   ├── backfill_runner.py        # 无长锁两级刷盘断点续传 + 窗口指纹绑定 + 缺分片硬校验 + 防休眠
│   └── pilot_drill.py            # Stage 1/2 演练与 V3 6项后置门禁（先VERIFYING_GATE再原子写SUCCESS）
├── lake/
│   ├── schemas.py                # 强类型Schema(CURRENT_SCHEMA_CONTRACT_VERSION="v3.0")、单位白名单、位图字典、sanitize_df
│   ├── table_registry.py         # 派生表分区、日期列、业务唯一键、排序与契约版本注册表
│   ├── view_comments.py          # DuckDB 派生视图与列级原生中文注释元数据
│   ├── snapshot_manager.py       # 锁内合并、manifest.json、跨契约排他切换、同契约免父分区重复sanitize、租约+_trash GC
│   ├── views_renderer.py         # DuckDB latest_views.sql 与位图列展开渲染
│   └── duckdb_reader.py          # 进程唯一DuckDB游标池、租约二次复核(透出schema_contract_version)、动态T日QFQ/周月聚合
├── compute/
│   ├── thresholds.py             # 全业务冻结阈值、窗口天数、5套评分预设权重与状态关键词单一真相表
│   ├── _common.py                # 无I/O纯函数工具、SW_FINANCIAL_L1_CODES、全链唯一申万PIT resolve_sw_pit_membership
│   ├── _numba_price_core.py      # @njit并行价格双管道(去D0、左闭右开PIT、RAW整数分CLV)、原子特征与RPS加速核
│   ├── _numba_limit_core.py      # @njit并行权威四态涨跌停、连板梯队与共性加速核(从零精简新建，彻底剔除旧R03/LOO)
│   ├── price_features.py         # 静态HFQ+RAW、四态bar_state、双管道(ACTUAL序列+日历对齐)、连续量价原语
│   ├── rolling_percentiles.py    # Numba BIT(Fenwick树) 5年估值中秩分位(1250原始窗) + 前60日分位 + RPS中秩
│   ├── core_profile.py           # 正式研究总体判定、RPS5/20/60/120、相对市场、总流通换手与落选原因
│   ├── limit_commonality_engine.py # 权威限价四态/3制度 + limit_events出生表 + limit_daily_status + 分制度共性与演化
│   ├── sector_rrg_engine.py      # 【V3核心】申万PIT五分母互斥、每日再平衡0%停牌净值、L1/L2同日相对收益RRG与双轨主线分
│   ├── financial_pit_engine.py   # 多期PIT财报面板/单季拆季TTM/内化FUND_CHANGE/预告快报/改造F-Score/SUE/Sloan
│   ├── fund_flow_engine.py       # 主力资金/北向双轨/两融/龙虎榜1D(5键剔side)&3D/大宗
│   ├── chips_lights_engine.py    # 股东户数/质押/回购/减持(begin_date去重)/五维基本面排雷灯/三正向催化
│   ├── thermometer_engine.py     # 双轨温度计(6维全历史重算)+MKT-02+ALG-26(三板amount_ratio20)+内化market_presentation
│   ├── scoring_engine.py         # 【V3核心】五维轻量量价风控灯 + 17:20锁死基础榜 + W3 09:05全维主榜 + 统一半额未知隔离
│   ├── kline_structure_annotator.py # 【V3核心】单股K线按需纯函数结构注解(独立于limit，0落盘，QFQ坐标)
│   ├── watch_pool_engine.py      # 【V3升级】统一观察池生命周期(双层10灯、当前回撤/拆股/停牌5边界、纯日轨投影、内部纠错)
│   └── backtest_engine.py        # SIGNAL_STATS(日期平权+同态匹配对照+行业净值事件) + PORTFOLIO_SIM(15项裁判) + decision_at
├── factors/
│   ├── registry.py               # 声明式因子注册表(字段级decision_at白名单/变更传播/202公开因子按需扩展/行业规模中性化)
│   └── v4_adapter.py             # AGY_V4与Astra V4统一只读适配器(7项硬证据/零TDX/decision_at绑定)
├── scheduler/
│   ├── pg_state.py               # 增量前向迁移(0001-0005)、PG状态/逐源水印/租约/观察池批写与内部纠错/契约版本
│   ├── w0_w1_fetcher.py          # W0_PREOPEN + 先daily后W0_EOD_VERIFY + W1独立应有池采集
│   ├── w2_w3_w4_fetcher.py       # W2/W3/W4采集 + 北京时间发布截止窗门禁
│   ├── stock_domain_updater.py   # 8大按股/周频/概念域增量日更(披露指纹去重+周六20%游标+TDX GN)
│   ├── m4_materializer.py        # 向量化增量M4物化 + 同有效成员集行业资金/估值回填(按wave_source_status废除coalesce)
│   ├── pipeline_steps.py         # 【V3核心】线性5步纯向量化计算DAG(价格→涨停→行业RRG→M4→双轨评分)
│   ├── stage3_init_pipeline.py   # Stage 3无长锁分片断点全量初始化(入口强制has_verified_stage2_in_pg+先VERIFYING_GATE)
│   └── wave_orchestrator.py      # Wave 0–4调度、三类窗口真增量前态控制、断档升序推进与补缺滚动传播
└── api/
    ├── server.py                 # FastAPI原生应用、Host防护、统一异常处理
    ├── common.py                 # 公共筛选请求模型、白名单校验、分页与预设参数解析
    ├── router.py                 # 路由装配汇总(仅include_router)
    ├── routes/<domain>.py        # 19能力族 / 33具体HTTP端点声明与参数校验(禁直写业务SQL)
    ├── queries/<domain>_queries.py # 按领域拆分的DuckDB/PG只读查询层(含涨停有界路径实时联查与按需K线注解)
    └── serializers.py            # 零NaN/Inf、双坐标显式标注、schema_contract_version与snapshot_seq统一信封
```

### 1.3 全湖统一数据类型与合规铁律
1. **唯一规范代码键 `ts_code`**：兼容 6 位 A 股码、`.BJ` 及退市整理码 `^T\d{5,6}\.(SH|SZ)$`；响应同时返 `ts_code` 与纯 6 位 `code`。
2. **强类型日期与时区**：日期列强制 `pa.date32()`（合法空结束填哨兵 `date(9999, 12, 31)`，**坏日期字符串转空前直接拒绝**）；时刻字段统一带 `Asia/Shanghai` 时区（`TIMESTAMPTZ`）。
3. **百分比统一小数与零 `NaN`/`Inf`**：仅白名单百分数列在采集清洗层单次 `/ 100.0` 转为小数落盘（计算引擎严禁二次换算）；写出 Parquet 与 JSON 序列化前清 `NaN/±Inf` 并启 `allow_nan=False`。
4. **双层风控、正向与评分位图唯一字典（`schemas.py`）**：
   - 基本面五维排雷灯 `risk_flags / risk_valid_mask`（`u8`，bits 0–4）：`high_pledge / heavy_reduction / st_warning / block_discount / cashflow_anomaly`（金融业 `cashflow_anomaly` 独立标不适用，不混入未知计数）；
   - 量价五维风控灯 `tech_risk_flags / tech_risk_valid_mask`（`u8`，bits 0–4）：`overextended / ma20_broken / severe_drop / high_vol_stall / low_liquidity`；
   - 三项正向催化 `positive_flags / positive_valid_mask`（`u8`，bits 0–2）：`active_repurchase / inst_net_buy_5d / holder_num_decline_2q`（保留现役 `schemas.py` 与可读视图原键名 `holder_num_decline_2q` 保回归兼容；真实口径为股东户数按不同 `end_date` 连续 3 期严格递减，即 2 次下降，非必季度）；
   - 个股评分维度覆盖掩码 `score_coverage_mask`（`u8`，bits 0–3）：`bit0=score_momentum(全维)`、`bit1=score_safety(全维)`、`bit2=score_flow(全维)`、`bit3=score_fundamental`（`bit0/1` 严格对应全维而非 W1 专版）；辅以 `score_tier`（`FULL_4D / PARTIAL_COVERAGE / BASE_ONLY`，非研究/停牌股为 `NULL`）、`safety_eval_status`（`ALL_VERIFIED / PARTIAL_UNKNOWN / ALL_UNKNOWN`）、`fundamental_applicable_group`（`FINANCIAL / NON_FINANCIAL / UNKNOWN`）；
   - 行业主线分覆盖掩码 `sector_score_coverage_mask`（`u8`，bits 0–4，仅 L1/L2 有效，L3 置 `NULL`）：`bit0=rrg_ready(已满74观察)`、`bit1=rrg_fallback_rs20(预热期rs20_pct代位)`、`bit2=breadth(宽度与MA20宽度齐)`、`bit3=limit_up(涨停聚集齐)`、`bit4=moneyflow(W2行业资金覆盖率>=80%)`；
   - 观察池统一警报掩码 `alert_flags / alert_valid_mask`（PG `INTEGER`，32 位）：`bits 0–4` 映射 `risk_flags`、`bits 8–12` 映射 `tech_risk_flags`，PG 强制 CHECK 约束 `(alert_flags & ~alert_valid_mask) = 0`。

---

## 2. Tushare Pro 31+1 接口契约与采集清洗硬化规则

### 2.1 通用采集、翻页、清洗与断点续传红线（Batch 1/3/4 已落地闭合）
1. **翻页完整性**：区分空末页、首分页为空与触顶超限；翻页合并校验首查键集合、去重与稳定排序，异常直接拆片或拒绝 `READY`。
2. **三分离与 `sanitize_df` 强校验**：0 行保 0 行；非空强制校验必需列完整、主键无重复、数值非法串/整数溢出显式拒绝、`bar_state` 非空且在合法枚举、未知列拒绝；缺失 `update_flag` 保留 `NULL/UNKNOWN` 严禁伪造 `'0'`。
3. **断点续传与单写者限流**：窗口指纹绑定 `(domain, start_date, end_date, sorted(codes))`；正行/零行分片缺物理文件或行数失配硬报错；跨进程文件锁累加、北京时间午夜重置并落盘、编程异常零重试。

### 2.2 31 个主盘后接口 + `#32 hk_trade_cal` 核心契约摘要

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
| 32 | `hk_trade_cal` | 辅助日历接口（区间单次拉取，落盘 `raw/hk_trade_cal.parquet`），专门用于精确区分港股休市停通与北向资金数据缺失。 |

---

## 3. Parquet 数据湖瘦身架构、契约切换与轻量 PG 状态库

### 3.1 派生快照目录拓扑（V3.2 精准基线对齐：正式退役 5 张表，30 → 26 表）
- **正式退役的基线 5 张旧派生表**（对应提交基线 `387f101` `table_registry.py`，在 V3 契约切换中一次性移除 Schema、注册表、物化、视图与中文注释）：
  - `d1_structure_anchors`（改 `/api/v2/stock/kline` 按需实时纯函数计算，0 落盘）
  - `d2_episode_state`（由 PG `watch_pool` 统一承接持续跟踪）
  - `stock_near_miss`（双轨连续评分无需补丁表）
  - `r03_frozen_baskets`（由 `sector_daily_metrics` 自定义 RRG 列替代；并声明停止承诺固定出生篮子留存/收益）
  - `stock_radar_events`（首页高价值异动由派生表 + PG `watch_daily_track` 按统一去重键实时聚合）
  - *注：旧草稿中曾提案拆分但从未发布的 `r03_birth_baskets` 与 `r03_basket_daily_state` 已清理废弃，不进入正式注册表。*
- **保留并升级的核心派生表（Schema `'v3.0'` 契约，精确区分保留 / 改名 / 新增 / 删除列）**：
  1. `price_features_by_sym/year=YYYY/part.parquet`（按 `(ts_code, trade_date)` 排序，相对 `HEAD` 39 列 → V3.2 **40 列**）：
     - **删除（10 列）**：9 个旧 `d0_*` 专列 + 旧列 **`hfq_atr20_prev`**；
     - **原样保留（29 列）**：`ts_code, trade_date, bar_state, is_intraday_suspend, missing_cumsum, adj_factor, raw_open/high/low/close/pre_close/vol/amount, hfq_open/high/low/close, hfq_ma5/10/20/60/120/250, hfq_atr20, hfq_prior_high20, ret1/3/5/20`；
     - **新增（11 列，`float64`；标注对应旧 `core_profile` 内存名）**：`hfq_prior_low20`、`ret60`、`amount_ma20`（旧算名 `liquidity_mean20`）、`amount_ratio20`、`clv`、`bias20_atr`、`ma20_slope_atr`（旧算名 `ma_slope20_atr`）、`pos60`、`dist_to_high20`（旧算名 `dist_high20_atr`，改为比例差见 §4.1）、`volatility20`（旧算名 `vol20`）、`range_ratio20`（旧算名 `range_ratio`）。
  2. `daily_cross_section/year=YYYY/part.parquet`（按 `(trade_date, ts_code)` 排序，相对 `HEAD` 64 列 → V3.2 **85 列**）：
     - **删除（19 列）**：旧 `d0/d1/d2/r03_loo/priority_v1/risk_level` 状态机列；
     - **原样保留（45 列）**：`trade_date, ts_code, bar_state, is_research_universe, is_bj, is_st, sw_l1_code, sw_l2_code, sw_l3_code, raw_close, pct_chg, raw_amount, up_limit, down_limit, turnover_rate, turnover_rate_f, turnover_pct60, total_mv, circ_mv, pe_ttm, pb, ps_ttm, dv_ttm, pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y, rps5/5_chg1/5_chg3, rps20/20_chg1/20_chg3, rps60, rps120, ma_bull, f_score, sue, sloan_accrual, moneyflow_net_yuan, moneyflow_net_ratio, risk_flags, risk_valid_mask, positive_flags, positive_valid_mask, exclusion_reason`；
     - **新增 V3.2 列（40 列，含 `is_delisting_period`、`sw_l2_rs20_pct`、`score_safety` 与落盘资金比；低基数代码/枚举列在 `schemas.py` 沿用现役 `cat = pa.dictionary(pa.uint32(), pa.string())`）**：`is_delisting_period (bool), bias20_atr, ma20_slope_atr, amount_ratio20, clv, pos60, dist_to_high20, volatility20, flow_5d_ratio, flow_20d_ratio, margin_net_buy_ratio, sw_l2_rs20_pct (float64), sw_l2_price_strength, sw_l2_rrg_quadrant (cat), sw_l2_rs_ratio, sw_l2_rs_momentum, sw_l2_strength_score, tech_risk_flags (u8), tech_risk_valid_mask (u8), score_momentum_w1, score_momentum, score_safety_tech, score_safety_known, score_safety_min, score_safety_max, score_safety (float64), unknown_risk_count (u8), safety_eval_status (cat), score_flow, is_margin_eligible (bool), score_fundamental, fundamental_applicable_group (cat), score_fundamental_group_pct, score_price_base, score_price_base_rank (i32), composite_score, partial_composite_score, score_tier (cat), score_coverage_mask (u8), composite_rank (i32)`（`views_renderer.py` 同步展开 `tech_risk_flags` 与 `score_coverage_mask` 注释视图）。
  3. `sector_daily_metrics/year=YYYY/part.parquet`（按 `(trade_date, sector_level, sector_code)` 排序，相对 `HEAD` 40 列 → V3.2 **51 列**）：
     - **删除 6 列**：旧 R03 列（`wilson_lower, qual_tier, rotation_state, has_suspended_birth_member, overlap_score, overlap_conflict_count`）；
     - **原样保留（33 列）**：`trade_date, sector_level, sector_code, sector_name, member_count, active_count, rs5_pct, rs20_pct, breadth, ma20_width, limit_up_count, limit_up_count_ex_st, expected_limit_up, excess_limit_up, expected_limit_up_ex_st, excess_limit_up_ex_st, commonality_lift, commonality_lift_ex_st, evolution_*(含ex_st，13列), moneyflow_net_yuan, median_pe_ttm_pct5y`；
     - **显式改名（1 列）**：`top1_amount_concentration`（原 `top1_concentration`）；
     - **新增 PIT 五分母、同覆盖资金与 RRG/双轨列（17 列）**：`suspended_count (i32), missing_count (i32), conflict_count (i32), coverage_ratio (float64), moneyflow_covered_amount (float64), moneyflow_net_ratio (float64)` + **11 个 RRG/双轨列（仅 L1/L2 有效，L3 全部恒置 `NULL`）**：`sector_index_val (float64), rs_raw (float64), rs_momentum_raw (float64), rs_ratio (float64), rs_momentum (float64), rrg_quadrant (cat), rrg_prev_quadrant (cat), rrg_quadrant_streak (i32), sector_price_strength (float64), sector_strength_score (float64), sector_score_coverage_mask (u8)`。
  4. `limit_events/year=YYYY/part.parquet`（极轻出生事件表，零跨年反写）+ **`limit_daily_status/year=YYYY/part.parquet`**（极轻日级权威限价四态证据表）+ `limit_board_coverage_day.parquet`：
     - `limit_events` 仅存当日涨停/跌停/炸板出生事实（`trade_date, ts_code, board_group, is_st, limit_regime_status, limit_reason, up_limit, down_limit, raw_close, is_limit_up, is_limit_down, is_broken_limit_up, is_one_word_up, streak_days, streak_status, sw_l2_code, prior_pattern, pre_ret5, pre_pos20`）；**删除全部 14 个跨年回写列**（`fwd_ret_{1,3,5,10,20,30}d` 6 列 + `fwd_maturity_mask / fwd_estimated_mask / fwd_maturity_status / fwd_last_matured_date` 4 列 + `fwd_mfe_30d / fwd_mae_30d / fwd_mdd_30d / fwd_ever_relimit` 4 列）；
     - **`limit_daily_status` 完整注册表契约**：6 列显式 PyArrow 类型——`trade_date (pa.date32())`, `ts_code (cat)`, `limit_regime_status (cat)`, `is_limit_up (pa.bool_())`, `is_limit_down (pa.bool_())`, `is_broken_limit_up (pa.bool_())`（`cat = pa.dictionary(pa.uint32(), pa.string())` 与 `schemas.py` 对齐）；纳入 `YEAR_PARTITIONED_SNAPSHOT_TABLES`（按 `year=YYYY` 分区）、主日期列 `trade_date`、业务唯一键 `(ts_code, trade_date)`、排序 `(ts_code, trade_date)`、原生中文注释写入 `view_comments.py`，同时服务 Step 5 `severe_drop` 三态 OR 与涨停按需路径再板三态（`TRUE / FALSE / UNKNOWN`）。
  5. `market_thermometer.parquet`、`tdx_gn_today_only.parquet`、`dims/*.parquet` 与全部 **11 张 `symbol_details/*`** 明细表：
     - **W4 8 张按股/周频/季频表（走 Batch 3 `clear_ranges` 撤回保护）**：`symbol_details/fundamentals_pit`, `dividend`, `forecast_express`, `holdernumber`, `holdertrade`, `pledge`, `repurchase`（7 张单表）+ `symbol_details/top10`（按 `end_date` 年分区）；
     - **W2/W3 3 张逐日交易流表（按 `trade_date` 年分区，走 `UPSERT_DATES / CLEAR_RANGE` 逐日刷新）**：`symbol_details/moneyflow_margin`, `symbol_details/top_list_inst`, `symbol_details/block_trade`。

### 3.2 快照发布、契约前向切换与性能硬化协议
- **显式写模式、`manifest.json` 契约与全链版本透出**：
  - 写模式限定 `FULL_PARTITION` / `UPSERT_DATES(target_dates)` / `UPSERT_SYMBOL_DAY` / `CLEAR_RANGE(explicit_range)`；
  - 每次发布在 `<snapshot_dir>/manifest.json` 原子写出最小必填 Schema：`{"schema_contract_version": "v3.0", "snapshot_seq": <int>, "built_at": "<ISO8601+08:00>", "table_schema_hashes": {"<table_name>": "<sha256>"}}`，并与 PG `active_snapshot.schema_contract_version` 强绑定；
  - **旧快照无 `manifest.json` 识别降级规则（闭合 `AUDIT-P0-08`）**：读取历史物理快照目录若无 `manifest.json`，一律按基线旧契约 **`'v2.7'`** 识别；`ActiveSnapshotRecord`、`LeasedSnapshotCursor` 与 `build_v2_envelope` 全链强制透出 `schema_contract_version`，Stage 2/3、日更、诊断与备份恢复统一核验。
- **V2 (`'v2.7'`) → V3 (`'v3.0'`) 排他切换与回退红线（闭合 `V3-P0-08`）**：
  - 仅在 **父快照与新快照 `schema_contract_version` 一致且 `table_schema_hashes[table]` 未变更** 时，才允许未触及年份硬链接复用及脏年跳过父快照 `sanitize_df`；
  - 跨契约升级（`'v2.7'` → `'v3.0'`）时，`snapshot_manager.py` 强制阻断硬链接复用所有 Schema 变更表（`price_features_by_sym / daily_cross_section / sector_daily_metrics / limit_events / limit_daily_status`），必须按 `FULL_PARTITION` 从权威原始层全历史重建并原子发布新快照（同契约不变表如 `dims/*` 与未改动的 `symbol_details/*` 核验 hash 一致后允许复用）；
  - 发布在独立 `_staging` 完成，通过 PG `snapshot_leases` 保证旧活动租约读完原快照、失败则原子回退原 `active_snapshot` 不损坏现役视图；真实历史重刷、清理与发布仍须按 `AGENTS.md` A07 与 G3 获得明确授权。
- **同契约日更优化分项验收（闭合 `P1-06`）**：在同契约 `UPSERT_DATES` 中，对父快照已发布历史行跳过重复 `sanitize_df`（仅校验增量新行），但脏年仍会读取合并排序写出该年分区；文档与压测严格区分**「免父分区重复清洗」**与**「免整年重写」**两项指标，不混淆宣称。

### 3.3 轻量 PG 状态库与 `0005` 观察池统一生命周期前向迁移（闭合 `V3-P0-06 / AUDIT-P0-01,07`）
在既有 `0001–0004`（含 `0004` 已实现的 `INTEGER` 32 位警报掩码、`chk_watch_pool_exit_consistent` 与 `chk_watch_daily_track_finite_metrics`）基础上，新增 **`migrations_v2/0005_pro_v2_v3_arch_watch_pool.sql`**（严守 A10 不倒改旧迁移，全部新表/列/改约束附原生中文注释）：
1. **迁移前只读盘点、存量脏掩码清洗与无损保全**：
   - 执行 `0005` 前先只读盘点 `watch_pool` 存量中除 `episode_id` 外相同的历史碰撞组，**同时盘点 `watch_pool` 与 `watch_daily_track` 中 `(alert_flags & ~alert_valid_mask) <> 0` 的历史脏行**（`0002/0004` 加 `alert_valid_mask DEFAULT 0` 未回填旧行）；
   - **先清洗再加 CHECK（闭合 `AUDIT-P0-07`）**：对存量 `(alert_flags & ~alert_valid_mask) <> 0` 行执行 `UPDATE ... SET alert_valid_mask = alert_valid_mask | alert_flags` 并记录迁移审计；**对 `alert_flags = 0 AND alert_valid_mask = 0` 的存量旧行，同步置 `track_signal_status = 'UNEVALUATED'`，绝不落入 `'HEALTHY'`**；随后再添加子集 CHECK 约束；
   - **保留既有 `episode_id` 列（标 `@deprecated` 历史兼容列）与全部 `watch_id`、日轨、笔记、冻结入池价与入池理由**；唯一业务身份键保持兼容 `(ts_code, strategy_track, entry_source, strategy_id, entry_date, COALESCE(episode_id, ''))`（新记录 `episode_id` 恒为 `NULL`），新增可选 `request_idempotency_key TEXT`（部分唯一索引 `WHERE request_idempotency_key IS NOT NULL`，为 `POST /api/v2/watch-pool` 可选入参、**不纳入个人资产备份**防跨恢复冲突）；
   - 显式 `DROP CONSTRAINT IF EXISTS watch_pool_strategy_track_check` 后重建 `strategy_track` CHECK 支持 `'SWING_TRACK'`, `'TREND_TRACK'`, `'FACTOR_TRACK'`, `'MANUAL_TRACK'`（兼容旧值 `'D2_SHORT_MID'`, `'LONG_ACCUM_S1_S4'`，`watch_pool_queries` 新建默认迁至 `'SWING_TRACK'`）；`watch_pool.d2_state` 与 `watch_daily_track.d2_state` 双表均标 `@deprecated`（新写入恒 `'NOT_APPLICABLE'`）；`0002` 已在 PG 约束层彻底移除 `'LEGACY_IMPORTED'`，应用层继续硬拒绝。
2. **双层 10 灯位图强约束、`track_signal_status` 双表落位与有限值约束扩展**：
   - 沿用 `0004` 的 `INTEGER`（32 位），收口十灯位序（`bits 0–4` 基本面五灯、`bits 8–12` 量价五灯），在 `watch_pool` 与 `watch_daily_track` 均新增 CHECK **`(alert_flags & ~alert_valid_mask) = 0`**；
   - **`track_signal_status TEXT NOT NULL DEFAULT 'UNEVALUATED'` 双表均加**（`watch_pool` 存最新日轨状态、`watch_daily_track` 存当日状态；枚举 `UNEVALUATED / HEALTHY / ALERT_TRIGGERED / STOP_TRIGGERED / NOT_APPLICABLE`），存量未评估旧行与无日轨日期恒 `'UNEVALUATED'`；
   - `watch_daily_track` 新增 **`current_drawdown_hfq DOUBLE PRECISION`**（当日相对截至当日最高收盘的当前回撤，与历史最大回撤 `max_drawdown_hfq` 严格分列）与 **`synced_snapshot_seq BIGINT`**；`watch_pool` 新增 `last_synced_snapshot_seq BIGINT`；**同步 `DROP/ADD` 扩展 `0004` 的 `chk_watch_daily_track_finite_metrics`**，增加 `current_drawdown_hfq IS NULL OR (current_drawdown_hfq > '-Infinity'::double precision AND current_drawdown_hfq <= 0.0)` 防 `NaN/Inf/正数`。
3. **系统策略透明退出规则与 5 类精确执行边界**：
   - 新增退出配置列：`stop_loss_pct`（`< 0 AND > -1`）、`max_drawdown_exit_pct`（`< 0 AND > -1`，基于 `current_drawdown_hfq`）、`exit_on_ma20_break BOOLEAN NOT NULL DEFAULT FALSE`、`max_hold_sessions INTEGER CHECK (> 0)`；
   - **5 类必测硬边界与精确执行契约**：
     1. 回撤双列：入池 100 → 最高 120 → 随后 105，`current_drawdown_hfq = -12.5%`、历史 `max_drawdown_hfq` 保留全程最深回撤；
     2. 拆股与缺价免疫：拆股 RAW 100→50 但 HFQ 连续，以及缺价/非 `ACTUAL`（`hfq_close IS NULL`/陈旧价）**绝不触发**价格型止损/回撤/MA20 退出；
     3. 停牌到期独立触发：停牌日不触发价格型止损，但时间到期 `max_hold_sessions` 按官方交易日独立触发退出——**停牌到期退出时 `exit_hfq_close = NULL`**（并在退出备注/视图标注停牌估值基准日 `last_actual_trade_date`）；
     4. 计数、优先级与终日轨：**入池当日 `holding_sessions = 0`（自动退出自 `holding_sessions >= 1` 的下一官方交易日起判定）**；同日多条件命中按固定主因优先级 **`STOP_LOSS > MAX_DRAWDOWN > MA20_BREAK > MAX_HOLD`** 写入 `exit_reason` 并在附加元数据保留全部触发列表；退出当日写入最终一条 `track_signal_status = 'STOP_TRIGGERED'` 日轨，次日起停止写入；
     5. 手工永不自动退出：`entry_source = 'MANUAL'` 或 `strategy_track = 'MANUAL_TRACK'` 在任何配置组合下永不自动退出。
4. **纯日轨历史投影、实时/纠错分离与并发保护**：
   - `project_watch_record_as_of(as_of_date)` 严格仅消费 `trade_date <= min(as_of_date, eff_exit_date)` 的日轨、笔记与退出事实；若截至 `as_of_date` 无日轨，警报置 `alert_flags=0, alert_valid_mask=0, track_signal_status='UNEVALUATED'`，严禁回退 `watch_pool` 主表最新掩码；
   - 常规日更 `sync_watch_pool_daily_tracks` 仅对 `watch_status = 'ACTIVE'` 批量 SQL 写入（`P1-34b`）并加 `SELECT ... FOR UPDATE` 行锁，支持按 `snapshot_seq` 幂等重试；授权历史纠错走**受控内部 Service / CLI 入口（不占第 34 个 HTTP 端点）**，与实时日更物理分离；
   - 视图层分离展示 `last_actual_trade_date`、`track_data_date`、`synced_snapshot_seq` 与停牌超额基准日 `bench_ref_date`。
5. **契约版本、`job_runs` 状态扩展与 Stage 2 门禁约束（闭合 `AUDIT-P0-01`）**：
   - `active_snapshot` 新增 `schema_contract_version TEXT`（回填存量 `'v2.7'` 后设为 `NOT NULL` 且**不保留 `'v2.7'` 长期默认**，强制新发布显式传 `'v3.0'`）；
   - `job_runs` 必须执行四项 DDL：① **`DROP CONSTRAINT IF EXISTS job_runs_status_check` 并重建 CHECK 纳入 `'VERIFYING_GATE'`**（`('RUNNING','VERIFYING_GATE','SUCCESS','WAIT_SOURCE_READY','SUSPENDED_QUOTA','FAILED','CANCELLED')`）及更新列中文注释；② 新增 `schema_contract_version TEXT`（**先将存量 `job_runs` 行回填 `'v2.7'` 且不留长期默认**）、`gate_verified BOOLEAN NOT NULL DEFAULT FALSE`、`coverage_start_date DATE`、`coverage_end_date DATE`；③ 新增两条表级一致性护栏——`CHECK (NOT gate_verified OR (status = 'SUCCESS' AND schema_contract_version IS NOT NULL))` 与豁免旧 `'v2.7'` 历史行的 **`CHECK (schema_contract_version = 'v2.7' OR job_kind <> 'STAGE2_SHORT_WINDOW' OR status <> 'SUCCESS' OR (gate_verified = TRUE AND schema_contract_version IS NOT NULL))`**（既保存量库无损升级又不漏 V3 防线）；④ 同步要求 **`jobs/recover` 同时扫描 `status IN ('RUNNING', 'VERIFYING_GATE')`** 防门禁期崩溃锁盘，API 与前端 `OperationsCenter` 白名单同步放行 `'VERIFYING_GATE'`。

---

## 4. Polars + Numba 向量化计算引擎与 V3.2 核心算法精确规格

### 4.1 价格双管道、三类窗口依赖与 K 线聚合（闭合 `V3-P0-01 / P1-03 / P1-01,05`）
1. **双管道隔离（废除旧第三管道 `D0_SESSION_R2`，全部公式唯一锁定）**：
   - **管道 A（`TECH_ACTUAL_R1` 合法实际成交序列，沿有效 `ACTUAL` 序号 $a$ 推进，遇 `DATA_MISSING` 截断清零，遇 `SUSPENDED` 保持前态但停牌当日不产新指标）**：
     - `MA5/10/20/60/120/250`（含今日最近 $W$ 根 `ACTUAL` `hfq_close` 均值）；**`ma_bull = (hfq_close > hfq_ma20) AND (hfq_ma5 > hfq_ma10) AND (hfq_ma10 > hfq_ma20)`**（保留现役冻结 20 日成熟口径，任一缺失置 `NULL`）；
     - `ATR20`（21 根有效 `ACTUAL` 算 20 个相邻 TR，前缀缺口检至前收）；
     - `hfq_prior_high20 / hfq_prior_low20`（严格前 20 根不含今日 `[a-20..a-1]` 的 `max(hfq_high) / min(hfq_low)`）；
     - **`amount_ma20`（用户拍板唯一口径）**：严格**不含今日**的前 20 根 `ACTUAL` 成交额均值 `mean(raw_amount[a-20..a-1])`（与现役 `liquidity_mean20` 及 `amount_ratio20` 分母完全一致）；**`amount_ratio20 = raw_amount[a] / amount_ma20[a]`**（任一为空或 `amount_ma20 <= 0` 时置 `NULL`；同步承接 `ALG-26` 参与轴 M 类升级）；
     - **`clv`（RAW 整数分精确计算，消除 HFQ float64 84.2% 临界翻转）**：利用同日 `adj_factor > 0` 恒约分性质，统一以 `RAW` 整数分（`round(raw * 100)`）计算 `clv = (raw_close_fen - raw_low_fen) / (raw_high_fen - raw_low_fen)`，校验 OHLC 包络并钳位 `[0.0, 1.0]`（脏数据 `C > H` 或 `C < L` 置 `NULL`）；一字板 `H == L` 按有效 `pct_chg > 0 → 1.0`、`< 0 → 0.0`、`== 0 → 0.5`，`pct_chg` 缺失置 `NULL`；
     - `bias20_atr = (hfq_close - hfq_ma20) / hfq_atr20`（`hfq_atr20 <= 1e-6 * hfq_close` 置 `NULL`）；
     - `ma20_slope_atr = (hfq_ma20[a] - hfq_ma20[a-5]) / hfq_atr20[a]`（`a >= 24` 即第 25 根 `ACTUAL` 起算）；
     - **`pos60`（唯一锁现役箱体位置 `[0, 1]`）**：`(hfq_close[a] - min(hfq_low[a-59..a])) / (max(hfq_high[a-59..a]) - min(hfq_low[a-59..a])) ∈ [0, 1]`（区间宽 `<= 1e-9 * hfq_close` 置 `NULL`）；
     - `dist_to_high20 = hfq_close / hfq_prior_high20 - 1`（`hfq_prior_high20 <= 0` 置 `NULL`）；
     - `volatility20`：最近 20 个相邻 `ACTUAL` 对数收益 $\ln(C_j / C_{j-1})$ 的样本标准差（`ddof=1`，需 21 根 `ACTUAL`）；
     - `range_ratio20 = (HHV5 - LLV5) / (HHV20 - LLV20)`（含今日 5/20 根 `ACTUAL` 极差比，分母 `<= 0` 置 `NULL`）。
   - **管道 B（`CROSS_SESSION_R1` 官方交易日历端点）**：用于 **`ret1/3/5/20/60`（落盘）与 `ret120`（供 `RPS120`）**、`RPS5/20/60/120`、1/3 日 RPS 变化、相对市场超额收益与 `MKT-02` 宽度，先左连接 `SSE` 官方交易日历对齐；**`ret{k}` 按官方交易日历端点 `T` 与 `T-k` 计算 `hfq_close[T] / hfq_close[T-k] - 1`（要求 `T` 与 `T-k` 均为 `ACTUAL` 且 `[T-k..T]` 无 `DATA_MISSING` 障碍；`T-k` 停牌置 `NULL`，严禁跨停牌凑 `ACTUAL` 根数或跨缺日差分）**；
   - **闭合周期窗口**：周/月 K 线按自然周/自然月完整官方会话边界聚合，区分 `CLOSED/UNFINISHED` 与 `COMPLETE/INCOMPLETE`。
2. **四种分位算法严格隔离（Numba BIT 加速）**：
   - RPS 横截面：`100 × (小于数 + 0.5 × (等于数 - 1)) / (N - 1)`，`1e-9` 分桶防复权尾差；
   - **`turnover_pct60`**：严格前 60 根 `ACTUAL`（不含今日）+ 一半平值（`pos60` 走上述箱体位置公式，不混用）；
   - 5 年估值中秩分位（`PE_TTM / PB / dv_ttm`）：**先保留最近 1,250 根 `ACTUAL` 原始窗口（含前 1,249 根 + 今日；非正值与空值均照样占位计数），再在窗内滤正值**，有效正值 `< 250` 置空，中秩公式 `(小于数 + 0.5 × 等于数) / 总数`，采用 Fenwick 树（BIT）+ `@njit(parallel=True)` 压至 `O(N×T×log 1250)`（坐标压缩索引实现须通过未来极端值反例验证历史排名严格不变）；
   - 温度计 250 日分位：含当日官方会话，中秩 `100 × (小于数 + 0.5 × 同值数) / N`。
3. **K 线日/周/月聚合（Batch 1 已闭合）**：空 `bar_state` 拒映 `ACTUAL`；缺口周 OHLC/量额置空，补齐 `ATR20` 与 `prior_high20`，停牌/退市仅在可证无除权下安全回退 QFQ 因子，否则返回 `COORD_SCALE_UNAVAILABLE`。

### 4.2 【V3 核心引擎 1】申万 PIT 行业项目自定义 RRG 与双轨主线分（`sector_rrg_engine.py`，闭合 `V3-P0-02/03, AUDIT-P0-02, P1-01/02/08`）
1. **唯一规范 PIT 成员映射与五分母互斥规则（供价格截面、涨停共性、RRG、M4 与下钻共用）**：
   - 在 `_common.py` 沉淀唯一纯函数 `resolve_sw_pit_membership`，全链统一采用**左闭右开 `in_date <= T < out_date`**（同日退出 A、进入 B 仅归属 B）；
   - 按 `(ts_code, trade_date, sector_level)` 去重不同 `sector_code` 数 $\ge 2$ 判定冲突，归入 `conflict_symbols`（隔离不入单行业收益分子，**在 `daily_cross_section` 中对应层级的 `sw_l*_code` 置 `NULL` 不炸全池**，但强制计入涉事行业的 `conflict_count` 与应有分母 `member_count`）；
   - 对每个行业 $s$ 与官方交易日 $t$ 透出五分母，**强制互斥优先级为 `conflict` > `active`（`ACTUAL` 且 `pct_chg` 有限） > `suspended`（已证实停牌） > `missing`（缺数/非有限）**，恒等保障 `member_count = active + suspended + missing + conflict`；
   - 覆盖门禁（合格观察必要条件）：`member_count >= 5`、`(active_count + suspended_count) / member_count >= 0.80` 且 `active_count / member_count >= 0.50`。
2. **停牌 0% 持平每日再平衡净值与同日相对收益全历史递推（仅 L1/L2 计算 RRG，L3 全部 11 个 RRG/主线列恒置 `NULL`）**：
   - 满足覆盖门禁且基准指数 `399317.SZ`（由配置合同读取）当日与前 1 官方会话均正有效（$B(t) > 0 \land B(t-1) > 0$，首分段首日仅要求 $B(t_0) > 0$）时，称为该行业的一个**合格观察**：
     - **每日等权再平衡组合日收益**（停牌估值持平 `0.0`，复牌首日以当日 `daily.pct_chg` 按 `1/(active+suspended)` 权重计入；注：`daily.pct_chg` 为交易所参考前收四舍五入至 `1e-4` 小数，新股首日无涨跌幅极值按真实收益计入）：
       $$r_s(t) = \frac{1}{\text{active\_count} + \text{suspended\_count}} \sum_{i \in E_s(t)} \text{pct\_chg}_i(t)$$
     - 展示净值递推：$I_s(t) = I_s(t_{\text{prev\_valid}}) \times (1 + r_s(t))$（分段首个合格日初始化 $I_s(t_0) = 1000.0$，仅作净值展示与行业事件路径）；
     - **RRG 核心相对强度改按同日相对收益递推（闭合 `AUDIT-P0-02`，消除缺 1–5 日跨度错配导致的 -13.74% 虚假暴跌）**：分段首个合格日初始化 $RS_s(t_0) = 100.0$；后续任意合格日令 $r_B(t) = B(t)/B(t-1) - 1$：
       $$RS_s(t) = RS_s(t_{\text{prev\_valid}}) \times \frac{1 + r_s(t)}{1 + r_B(t)}$$
       （无缺口连续日与 $100 \times I_s/B$ 仅差全局常数、对 $E_{10}/E_{60}-1$ 精确齐次等价；缺 1–5 日不断段恢复首日 0 漂移）；
   - **断段、基准缺失与全历史递推规则**：
     - 基准 $B(t)$ 或 $B(t-1)$ 缺失/非正时，当日不推进任何行业净值与 EMA，全行业 `rrg_quadrant = 'UNKNOWN'` 且**计入连续非合格日计数器**；
     - 某行业非合格日不计入合格观察序列，且 `rrg_quadrant = 'UNKNOWN'`、**中断并重置 `rrg_quadrant_streak = 0`**；
     - 连续超过 **5 个官方交易日**不满足合格观察，则**切断分段**重置净值、`RS` 与 EMA 预热状态（基准连续缺 `> 5` 日整层重置）；
     - **全历史直接递推（废除 120 日冷启动）**：L1(31)+L2(134) ≈ 165 行业 × 1,500 日仅 24.7 万行，日更与历史修订均从权威起点直接递推（预期 `< 30 ms`），天然零尾差。
3. **项目自定义 RRG 坐标（全因果、精确预热第 60 / 70 / 74 合格观察）**：
   - 本公式为**项目自定义 RRG 坐标**（不声称等价专有 JdK 指标）；沿当前分段合格观察序号 $k = 1, 2, \dots$ 递推标准 EMA（前 $m$ 期 SMA 播种，$\alpha = 2/(m+1)$）：
     - $E_{10}(k) = \text{EMA}_{10}(RS_s)(k)$（$k \ge 10$），$E_{60}(k) = \text{EMA}_{60}(RS_s)(k)$（$k \ge 60$）；
     - 强度原值：`rs_raw` $= R_{\text{raw}, s}(k) = E_{10}(k) / E_{60}(k) - 1$（**第 60 个合格观察首出**）；
     - 10 阶滞后差：$M_{\text{raw}, s}(k) = R_{\text{raw}, s}(k) - R_{\text{raw}, s}(k - 10)$（**第 70 个合格观察首出**）；
     - 5 日动量平滑：**落盘列 `rs_momentum_raw` 唯一存储平滑后的 $M_{\text{sm}, s}(k) = \text{EMA}_5(M_{\text{raw}, s})(k)$**（第 70..74 共 5 期 SMA 播种，**第 74 个合格观察首出**，第 73 个返回 `NULL`）。
   - **当日同层级稳健横截面标准化（唯一锁定用原始值算 `z`）**：
     - 在当日同层级（L1 池或 L2 池，要求当日有有效原值的行业数 $\ge 5$）上分别对 $R_{\text{raw}}$ 与 $M_{\text{sm}}$ 计算 $s_{\text{MAD}} = 1.4826 \times \text{median}(|x - \text{med}|)$；若 $s_{\text{MAD}} > 10^{-12}$，缩尾至 $[\text{med} - 3.5 s_{\text{MAD}}, \text{med} + 3.5 s_{\text{MAD}}]$ **仅用于估计稳健均值 $\mu_w$ 与样本标准差 $\sigma_w$（`ddof=1`）**；若 $\sigma_w \le 10^{-12}$（全等/近零方差退化），当日同层 **`rs_ratio / rs_momentum`（`float64`）置 `NULL`、`rrg_quadrant` 置 `'UNKNOWN'`**（原值 `rs_raw / rs_momentum_raw` 仍可读）；
     - 对**原始值 $x$** 标准化并截尾 `[-3.0, +3.0]`：$z = \text{clip}((x - \mu_w) / \sigma_w, -3, 3)$，`rs_ratio` $= 100 + 10 z_R \in [70, 130]`，`rs_momentum` $= 100 + 10 z_M \in [70, 130]$；
     - 四象限严格边界：`rs_ratio >= 100 & rs_momentum >= 100 → LEADING`；`>= 100 & < 100 → WEAKENING`；`< 100 & < 100 → LAGGING`；`< 100 & >= 100 → IMPROVING`；任一为 `NULL` → `'UNKNOWN'`；
     - **`rrg_prev_quadrant` 与异动防误报**：`rrg_prev_quadrant` 唯一取**前一个官方交易日**的 `rrg_quadrant`（首日 `'UNKNOWN'`）；首页“新切入 `LEADING / IMPROVING`”强制要求有效旧象限切换 **`rrg_prev_quadrant IN ('WEAKENING', 'LAGGING')` 且 `rrg_quadrant IN ('LEADING', 'IMPROVING')`**（排除第 74 日首亮与 `'UNKNOWN'` 恢复误报）。
4. **行业主线双轨得分与「Top1 成交额集中度防独狼惩罚」（仅 L1/L2 计算，L3 恒置 `NULL`）**：
   - 同层级排名算子 $P(x)$ 唯一定义为**当日同层级满足覆盖门禁且非空的行业池中秩 `100 × (less + 0.5 × (eq - 1)) / (N - 1)`**（`N < 5` 置 `NULL`；非合格行业双轨主线分均为 `NULL`）；全市场当日合法零涨停时涨停聚集分位统一置中性 **`50.0`**；
   - **W1 价格基础强弱 `sector_price_strength`（L1/L2，待 `399317.SZ` 齐备同步点亮，与 PRD §3.1 严格一致）**：`0.40 * RRG分(0.6*P(rs_ratio)+0.4*P(rs_momentum)) + 0.35 * 广度分(0.5*P(ma20_width)+0.5*P(breadth)) + 0.25 * 涨停聚集分(P(excess_limit_up))`（`rs20_pct` 代位规则**仅适用于 L1/L2 基准齐备但 RRG 预热未满 74 日期间**，置 `bit1=1`；满 74 日后用真 RRG 置 `bit0=1`；若当日 `399317.SZ` 指数尚未到齐，则 `sector_price_strength` 与 `sector_strength_score` 等待指数齐备后点亮，杜绝 17:20→18:00 二次跳变）；
   - **W2 完整主线综合得分 `sector_strength_score`（L1/L2）**：严格要求 RRG/预热代位、广度、W2 行业资金（**增设最低资金覆盖率门槛 `moneyflow_covered_active / active_count >= 0.80`**）与涨停聚集 4 块齐全方可结算（缺资金时不重归一）：`0.40 * RRG分(L1/L2 预热未满 74 日允许 `rs20_pct` 代位并标 `bit1=1`) + 0.25 * 广度分 + 0.20 * 资金共振分(P(moneyflow_net_yuan / moneyflow_covered_amount)) + 0.15 * 涨停聚集分(P(excess_limit_up))`；
   - **L3 行业边界锁定**：L3 行业不计算 RRG 与双轨主线得分，`sector_index_val .. sector_score_coverage_mask` 全部 11 列恒置 `NULL`；
   - **「Top1 成交额集中度防独狼惩罚」**：当 `top1_amount_concentration > 0.50` 时，双轨分均扣减 `min(20.0, 40.0 * (top1_amount_concentration - 0.50))`（截断 `[0, 100]`）；`commonality_lift` 与 `median_pe_ttm_pct5y` 同步落盘展示不重复入分。

### 4.3 【V3 核心引擎 2】五维量价风控灯与双榜分离连续评分（`scoring_engine.py`，闭合 `V3-P0-04, AUDIT-P0-03/05/06, P1-03/04`）
- **作用对象**：当日 `is_research_universe = True` 且 `bar_state == 'ACTUAL'` 的正式研究证券；非研究总体与停牌股评分、排名及 `score_tier` 均为 `NULL`。
- **五维轻量量价风控灯（`tech_risk_flags / tech_risk_valid_mask`，阈值集中 `thresholds.py`）**：
  - bit 0 `overextended`：`bias20_atr >= 3.0`（`bias20_atr IS NULL` 时 `valid_mask = 0`）；
  - bit 1 `ma20_broken`：`hfq_close < hfq_ma20 * 0.97`（依赖 `hfq_close > 0` 且 `hfq_ma20 > 0`）；
  - bit 2 `severe_drop`：**严格 Kleene 三态 OR**——已证 `pct_chg <= -0.08` 或已证 `is_limit_down == True` 即 `TRUE`；两者均已证为假才 `FALSE`（**新股前 5 日等 `limit_regime_status == 'NO_LIMIT'` 显式映射为 `is_limit_down = FALSE`**）；其余置 `UNKNOWN`（`valid_mask = 0`）；
  - bit 3 `high_vol_stall`：**严格 Kleene 三态 AND**（`bias20_atr >= 2.0` AND `amount_ratio20 >= 2.0` AND `clv < 0.40`；任一条件已证为假即 `FALSE`，全非假且至少一缺失才 `UNKNOWN`，`clv` 走 RAW 整数分 `[0, 1]`）；
  - bit 4 `low_liquidity`：`amount_ma20 < 20_000_000.0`（不含今日前 20 根 `ACTUAL` 均额）。
- **四维子分与统一未知隔离细则（横截面中秩 `P(x)` 仅在当日研究总体有效非空集上计算）**：
  1. **量价动量双轨（闭合 `AUDIT-P0-06` 推荐 A）**：
     - **`score_momentum_w1`（17:20 纯 W1 一次锁死，零指数依赖）**：`RPS20`(0.35) + `RPS60`(0.25) + `P(ma20_slope_atr)`(0.20) + **`sw_l2_rs20_pct`(0.20，纯 W1 行业相对强度，不依赖 18:00 `399317.SZ` 复探 RRG)**；要求 `RPS20` 非空且至少 3 项有效，按有效项权重比例归一；
     - **`score_momentum`（全维用，bit 0）**：W2 未就绪时整列置 `NULL`；W2 就绪后将第 4 项替换为 `sw_l2_strength_score`（单股所属行业无主线分时允许用前 3 项且 `RPS20` 非空按权归一）。
  2. **安全低拥挤（唯一先合成后截断公式，闭合 `AUDIT-P0-03`）**：
     - **统一 10 灯不确定性扣分表**：量价 5 项——`bias20_atr/overextended: 12.5`（连续项 `bias20_atr > 2.0` 扣 `min(25, 12.5*(bias20_atr-2))`，当 `bias20_atr` 缺失即 bit 0 未知时计 1 个未知项且潜在扣分 `12.5`）、`ma20_broken: 15`、`severe_drop: 20`、`high_vol_stall: 12`、`low_liquidity: 15`；基本面适用灯——`st: 25`、`high_pledge: 18`、`heavy_reduction: 15`、`block_discount: 10`（非金融股另含 `cashflow_anomaly: 15`，金融股该灯不适用不计入未知；若 `fundamental_applicable_group == 'UNKNOWN'` 即申万 L1 缺失/冲突，保守按非金融适用 5 灯计未知，`cashflow_anomaly` 记未知 15 分，且因 `score_fundamental = NULL` 仍不入 `FULL_4D` 主榜）；
     - 设已知量价扣分 $D_{\text{tech}}$、未知量价潜在扣分 $U_{\text{tech}}$、已知基本面扣分 $D_{\text{fund}}$、未知基本面适用灯潜在扣分 $U_{\text{fund}}$，**一律先合成再统一截断 `[0, 100]`**（废除两种不等价写法）：
       - **纯 W1 `score_safety_tech`** $= \text{clip}(100 - D_{\text{tech}} - 0.5 \cdot U_{\text{tech}}, 0, 100)$（若量价 5 项全未知则置 `NULL`）；
       - **全维安全输出**：`score_safety_known = score_safety_max` $= \text{clip}(100 - D_{\text{tech}} - D_{\text{fund}}, 0, 100)$；`score_safety_min` $= \text{clip}(100 - D_{\text{tech}} - D_{\text{fund}} - U_{\text{tech}} - U_{\text{fund}}, 0, 100)$；`unknown_risk_count` = 适用但 `valid_mask == 0` 的量价+基本面灯个数；`safety_eval_status` $\in \{\text{ALL\_VERIFIED}, \text{PARTIAL\_UNKNOWN}, \text{ALL\_UNKNOWN}\}$；
       - **主榜保守分 `score_safety`（bit 1）**：$= \text{clip}(100 - D_{\text{tech}} - D_{\text{fund}} - 0.5 \cdot (U_{\text{tech}} + U_{\text{fund}}), 0, 100)$；**退化红线：当 `safety_eval_status == 'ALL_UNKNOWN'` 或基本面适用灯已核数 `== 0`（W4 五灯全未知）时，`score_safety = NULL` 且 `score_coverage_mask` `bit1 = 0`，严禁混入 `FULL_4D` 主榜**。
  3. **`score_flow`（资金与筹码，bit 2；闭合 `AUDIT-P0-05` 推荐 A）**：
     - **W3 闸门（防 21:00 非两融抢跑与 `EVENING_2110` 泄漏）**：次晨 W3 `margin_detail` 当日未就绪前，**全市场（含非两融标的）终态 `score_flow` 统一置 `NULL`**（不结算 `FULL_4D` 主榜）；
     - W3 就绪后计算 5 子项（要求当日 W2 主力资金覆盖且 `flow_5d_ratio` 或 `flow_20d_ratio` 至少 1 项有效，否则置 `NULL`；其余已核子项按有效权重比例重归一）：
       - `flow_5d_ratio` 分位 (0.40)：`Σ(近5会话有效主力净额) / Σ(同有效日 daily.amount)`（需至少 4 有效日）；
       - `flow_20d_ratio` 分位 (0.25)：`Σ(近20会话有效主力净额) / Σ(同有效日 daily.amount)`（需至少 16 有效日）；
       - 近 5 日 1D 机构净买正向 (0.15)：已核命中 100 / 已核未中 50；
       - `margin_net_buy_ratio` 分位 (0.10)：**双元单位 `margin_net_buy_ratio = (rzmre - rzche) / circ_mv_yuan`**，仅在当日两融标的池上排分位；非两融标的标 `is_margin_eligible = False`、赋政策中性 `50.0`；
       - 回购与户数连降正向 (0.10)：两项各 50%（已核命中 100 / 已核未中 50；仅 1 项已核时取该已核项分值，两项均未知视为缺失）。
  4. **`score_fundamental`（财务与估值，bit 3）**：
     - **金融适用组精确判据**：对齐 `_common.SW_FINANCIAL_L1_CODES = {'801780.SI', '801790.SI'}`（申万 L1 银行/非银金融）判 `'FINANCIAL'`，其余有效 L1 判 `'NON_FINANCIAL'`，**行业缺失或冲突时置 `'UNKNOWN'` 且 `score_fundamental = NULL`**；
     - **业绩催化子项（0.10 / 0.19）精确定义**：窗口 `ann_date ∈ (T - 90 自然日, T]` 内最新有效公告（同报告期快报优先于预告），命中高增长/扭亏 `= 100`、已核未命中 `= 50`、近 90 日无预告快报 `= NULL`（不计入有效项分母）；
     - **估值性价比子项（0.20 / 0.36）**：`100 - 0.5*(pe_ttm_pct5y + pb_pct5y)*100`（单有效取单值；**PE 与 PB 同为负或空时该子项置 `NULL`，不计入有效项分母**）；
     - 非金融股：`F-Score/9×100`(0.30) + `P(sue)`(0.25) + `P(-sloan_accrual)`(0.15) + 估值性价比(0.20) + 业绩催化(0.10)；金融股：`P(sue)`(0.45) + 估值性价比(0.36) + 业绩催化(0.19)；两者均要求有效项 `>= 2`（按权归一），`< 2` 置 `NULL`；
     - 同适用组内横截面中秩分位 **`score_fundamental_group_pct`**（与全篇横截面 `P(x)` 统一采用中秩 `100*(less+0.5*(eq-1))/(N-1) ∈ [0, 100]`，同组有效股数 `< 5` 置 `NULL`；主榜综合分默认消费该值）。
- **双榜分离、`score_tier` 分界与 5 套风格预设矩阵（集中于 `thresholds.py`）**：
  - **W1 固定基础榜（`score_price_base` / `score_price_base_rank`）**：`0.65 * score_momentum_w1 + 0.35 * score_safety_tech`（两者均非空方可出分），W1 17:20 就绪即一次锁死，**绝不被 18:00 指数复探或晚间 W2/W4/W3 改写**；
  - **四维全齐主榜（`composite_score` / `composite_rank`，统一于次晨 W3 09:05 结算）**：落盘默认采用 `BALANCED` 权重，**严格要求四维全齐（`score_coverage_mask == 0b1111`，`score_tier = 'FULL_4D'`，`partial_composite_score = NULL`）**，稳定并列键 `(composite_score DESC, score_price_base DESC, rps20 DESC, ts_code ASC)`；
  - **部分维度区与基础区分界**：非研究/停牌股 `score_tier = NULL`；仅 W1 基础分可用（`score_price_base IS NOT NULL` 且无全维子分）标 `score_tier = 'BASE_ONLY'`（`partial_composite_score = NULL`）；W2/W4/W3 具备至少 1 个全维子分但不满 4 维时，标 `score_tier = 'PARTIAL_COVERAGE'`、`composite_score = NULL, composite_rank = NULL`，并在独立字段按 `BALANCED` 已就绪维度权重比例归一输出 `partial_composite_score`；
  - **5 套预设精确四维权重（`momentum / safety / flow / fundamental`，全部复用 `FULL_4D` 可比性规则）**：
    - `BALANCED`（均衡全维）：`0.35 / 0.25 / 0.25 / 0.15`；
    - `MOMENTUM`（强势动量）：`0.50 / 0.20 / 0.20 / 0.10`；
    - `FLOW_TREND`（资金趋势）：`0.30 / 0.20 / 0.40 / 0.10`；
    - `VALUE_QUALITY`（价值质量）：`0.15 / 0.25 / 0.15 / 0.45`；
    - `LOW_RISK`（排雷稳健）：`0.20 / 0.45 / 0.15 / 0.20`，**附加硬门槛：`unknown_risk_count == 0` 且基本面五灯命中数为 0；未达硬门槛者直接剔出 `LOW_RISK` 排名（`rank = NULL`）**。

### 4.4 【V3 核心引擎 3】单股 K 线按需纯函数结构注解器（`kline_structure_annotator.py`，闭合 `V3-P1-05 / AUDIT-P0-04 / P1-05`）
- 零落盘、仅在 `/api/v2/stock/kline`（`coord=QFQ`，语义 `FORWARD_ADJUSTED`）时计算（目标 `< 3ms`）；**固定基于 `<= T` 的最近至多 250 根 `ACTUAL` 日 K 计算，独立于前端 `limit`**；返回全部计算出的有效水平线/锚点并显式附 **`in_visible_window: bool`**；周/月 K 线视图仅做日 K 锚点日期落入对应周/月柱的只读投影（标 `source_period='daily'`，同柱多锚按数组返回）；若 `T` 日缺可用复权因子则返回 `COORD_SCALE_UNAVAILABLE` 且不输出伪注解：
  1. **`SWING_HIGH / SWING_LOW`（最右侧唯一极值 + 右 2 确认日）**：对窗口 `[i-2..i+2]`（仅 `2 <= i <= N - 3`，末端 2 根严禁提前确认），`SWING_HIGH` 须满足 `H[i] >= H[i-2], H[i-1]` 且 `H[i] > H[i+1], H[i+2]` 且 `H[i] > min(H[i-2..i+2])`（确保 `[9,10,10,9,8]` 唯一在第二个 `10` 处成顶；`SWING_LOW` 对称）；显式输出 `confirmed_at_date = trade_date[i+2]`，**高低点分别返回最近至多 6 个**；
  2. **`BOX_SUPPORT / BOX_RESISTANCE`（闭合 `AUDIT-P0-04`，严格不含 `T` 日）**：取**严格不含 `T` 日的前 20 根与前 60 根 `ACTUAL`（`[T-20..T-1]` 与 `[T-60..T-1]`，遇 `DATA_MISSING` 截断不足则不输出该周期箱体）**的 `min(low) / max(high)` 形成上下沿，警戒线 `guard_low = box_low - 0.5 * atr20(T)`（统一使用 `T` 日 `hfq_atr20` 缩放至 `T` 日 QFQ 坐标），收盘跌破判定 **`close(T) < guard_low` 标 `BROKEN`**（否则 `INTACT`）；触碰次数唯一定义为窗内满足 `low[k] <= box_low + 0.10 * atr20(T)`（下沿）或 `high[k] >= box_high - 0.10 * atr20(T)`（上沿）的 `ACTUAL` 根数；
  3. **`UNFILLED_GAP_UP / UNFILLED_GAP_DOWN`（带浮点与跳动容差防除权 1-ULP 幽灵缺口）**：近 120 根内相邻两根合法 `ACTUAL`（允许跨已证实 `SUSPENDED`，**严禁跨 `DATA_MISSING`**）在同基 `HFQ / adj_factor(T)` 坐标下设容差 `eps = max(1e-6 * high[i-1], 0.005 * adj[i] / adj[T])`（向下对称），向上缺口 **`low[i] > high[i-1] + eps`**（区间 `[high[i-1], low[i]]`）、向下缺口 **`high[i] < low[i-1] - eps`**；逐日扫描 `[i+1 .. T]`，向上缺口 `min_low <= gap_low` 标 `FILLED`、严格侵入 `gap_low < min_low < gap_high` 标 `PARTIAL_FILLED`、`min_low >= gap_high` 标 `UNFILLED`（向下对称）；**若 `[i+1..T]` 含 `DATA_MISSING` 且此前未完全回补，标 `FILL_STATE_UNKNOWN` 并排除出 `UNFILLED`**；上下双向合计按发生日降序返回未完全回补的最近至多 4 个；
  4. **`VOLUME_BAR_SUPPORT`**：近 60 根内同时满足 `close > open`、`amount_ratio20 >= 1.5`、`clv >= 0.70`（RAW 整数分 `[0, 1]`）、`pct_chg >= 0.03` 的放量强阳线，支撑带 `[open, (open + close) / 2]`，有效跌破定义为后续任意 `ACTUAL` 日收盘严格 `< open`（若 `[i+1..T]` 含 `DATA_MISSING` 且未见跌破则标 `UNKNOWN` 并排除出已核支撑），**仅保留未有效跌破的最近至多 3 条**。

### 4.5 保留并已闭合的核心新旧引擎规格（温度计 / 财报 PIT / 资金筹码 / 涨停共性）
- **市场温度计与 `ALG-26` 四轴**：6 维冻结等权不重权（`< 2024-08-19` EOD 5 / FULL 6；`>= 2024-08-19` EOD 4 / FULL 5），250 日中秩分位（全历史直接重算，废除 310 会话截窗）；成交额先按日求沪深三板 `ACTUAL` 总成交额再取 20 会话均值；涨跌家数基于三板 `ACTUAL` 且 `pct_chg > 0 / < 0`；`ALG-26` 趋势轴（`399317.SZ` `C > MA20 AND MA20 > MA20[t-5]`）、宽度轴（`MKT-02`）、压力轴（跌停占比且覆盖 `>= 0.80`）与 2 日滞后保持冻结；**参与轴正式升级为管道 A（`ACTUAL` 序列）沪深三板研究总体（非退市整理期）`amount_ratio20` 中位数（M 类升级；Batch 5 同步核验原 `0.8/1.2` 分档阈值在新口径下的适用性）**；真实接入 `#32 hk_trade_cal`。
- **财报多期 PIT / 拆季 / `FUND_CHANGE` / F-Score / SUE / Sloan**：Batch 3 已闭合全部口径（预告下限 `>= 30%` 快报优先、分红全历史按阶段可见、SUE 单一利润口径且 1%/99% 缩尾仅限研究总体、改造 F-Score 9 分项与金融排除、Sloan 质量负方向）。
- **涨停四态、分制度共性与按需路径数学（闭合 `V3-P0-07`）**：权威 `stk_limit` 四态 + 3 历史制度（含 2026-07-06 主板 ST 10%）+ 连板梯队 + 行业×制度×ST 期望/`commonality_lift`/跨日演化（含/不含 ST 双口径，保留全退潮行业）；取消 `limit_events` 跨年回写，按需路径查询沿用旧内核经验证数学（同基 HFQ、最多 20 日已证实停牌估价——`T+20` 停牌估价 / `T+21` 超龄未知 / 已到期缺价三分离、盘中 `hfq_high/low` 算 MFE/MAE、收盘峰值算 MDD）并结合 `limit_daily_status` 精确输出再板三态（`TRUE / FALSE / UNKNOWN`）。

---

## 5. 五波段调度（Wave 0–4）、线性 5 步 DAG 与真增量加速协议

### 5.1 线性 5 步纯向量化计算 DAG 与字段生产者契约（闭合 `V3-P0-05 / P1-08`）

| 步骤 | 核心模块与职责 | 关键产出字段（落盘 vs 传递/父快照复用） | 最早可用波段与时序边界 |
| :-: | :--- | :--- | :--- |
| **Step 1** | 价格双管道 + BIT 估值分位 + 横截面 | 落盘：`price_features_by_sym`（含 `hfq_close, hfq_ma20, bias20_atr, ma20_slope_atr, amount_ma20, amount_ratio20, clv`）与 `daily_cross_section` 价格/身份/RPS/估值骨架（含 `pct_chg, sw_l1_code, sw_l2_code, is_st, is_research_universe, bar_state, rps20, rps60`） | W1 `17:20`（`daily / adj_factor / daily_basic / suspend_d / sw_members` 就绪） |
| **Step 2** | 涨停四态、连板、日级限价状态与行业共性 | 落盘：`limit_events`、`limit_daily_status`（`limit_regime_status / is_limit_up / is_limit_down / is_broken_limit_up`）、`limit_board_coverage_day`；内存传递行业分制度涨停共性 | W1 `17:20`（`stk_limit` 就绪） |
| **Step 3** | 申万 PIT 五分母 + L1/L2 同日相对收益 RRG + L3 基础指标 | 落盘：`sector_daily_metrics`（含五分母、`rs20_pct`、`sector_price_strength` 及 L1/L2 RRG 列；L3 RRG/主线列恒 `NULL`） | `rs20_pct` 与基础指标 W1 `17:20`；RRG 依赖 `399317.SZ`（`17:20` 已齐即出，否则 `18:00` 指数复探补齐） |
| **Step 4** | M4 向量化增量物化 + 行业资金/估值回填 + 双轨温度计 | 落盘：11 张 `symbol_details/*`、`market_thermometer`（全历史重算）、回填 `daily_cross_section`（M4 财务/资金/`flow_5d_ratio / flow_20d_ratio / margin_net_buy_ratio / is_margin_eligible`/五灯/三正向）与 `sector_daily_metrics`（**由同一规范有效成员集聚合 `moneyflow_net_yuan` 分子与 `moneyflow_covered_amount` 分母；强制读取 `wave_source_status` 判定 `LEGALLY_EMPTY` 置空 vs `FAILED/WAIT` 留父快照，彻底废除 `pl.coalesce` 留旧值**）并结算完整 `sector_strength_score` | 温度计 EOD 指数齐备后；资金/龙虎/大宗 W2 `20:30–21:05`；财报/筹码 W4 `21:00`；两融 W3 次晨 `09:05` |
| **Step 5** | 五维量价风控灯 + 双榜分离综合评分 + 观察池批写 | 落盘：完整 `daily_cross_section`（**W1 17:20 一次锁死 `score_price_base / score_price_base_rank`**；W2+W4 刷新单维子分与 `partial_composite_score`；**次晨 W3 09:05 统一结算终态 `score_flow` 与四维全齐主榜 `composite_score / composite_rank`**）→ 原子发布快照 → 批量同步 `ACTIVE` 观察池日轨（记录 `synced_snapshot_seq`）。**局部重算契约**：W2/W4/W3 仅跑 Step 4–5 时，统一从父快照直读 `price_features_by_sym`、`limit_daily_status`、`sector_daily_metrics` 与 `daily_cross_section` 基础列，严禁依赖已释放内存变量 | Step 4 严禁反向读取 Step 5 评分定义总体，DAG 严格无环 |

### 5.2 三类窗口真增量前态规则与单源补缺滚动传播（闭合 `V3-P0-01 / P0-05 / AUDIT-P0-09 / P1-37a`）
1. **按三类窗口精确声明真增量前态（彻底废除固定 265 会话、310 温度计截窗与 120 日 RRG 冷启动）**：
   - **`ACTUAL` 窗口指标（`MA250 / ATR20 / prior_high20 / amount_ma20 / amount_ratio20 / pos60 / volatility20`）**：对每只股票回溯至最近合法断点（`DATA_MISSING`）或凑满所需最少 `ACTUAL` 根数（如 MA250 需前 249 根 `ACTUAL`），或从同血缘父快照恢复精确前态；
   - **5 年估值中秩分位（无旁路文件）**：真增量按受影响股票直接轻量切片读取最近 1,250 根 `ACTUAL` 对应的 `raw/daily_basic`（含非正值与空值占位），到期后再在窗内滤正值经 BIT 更新（**不落额外 BIT 状态文件**，验与全量等价 `<= 1e-12`）；
   - **官方会话窗口指标（`RPS5/20/60/120`）**：按所需官方会话回溯窗口左连接 `SSE` 日历计算；
   - **市场温度计与 `ALG-26`**：5 年单表仅 ~1,500 行（重算 `< 5 ms`），**废除 310 会话截窗**，改为基于日级聚合数组从权威起点全历史直接重算，天然消除 65 日 NaN 与 2 日滞后冷启动不等价；
   - **申万 L1/L2 RRG 轮动**：直接从权威起点全历史递推（~24.7 万行，预期 `< 30 ms`），彻底消除任何截窗尾差；
   - **M4 明细表（8 张 W4 表）**：按当日新到变更股集合做向量化局部增量更新，严禁日更重算重写 5,500 股全历史。
2. **单源补缺定向最小重算与滚动窗口传播契约（不静默改写历史观察池）**：
   - 补 `D` 日 **W1 核心源（`daily / adj_factor / daily_basic / stk_limit / sw_members`）** → 按受影响股/行业重算 `[D, latest]` 的 Step 1–3 与对应评分（其中单股 `daily_basic` 仅刷新该股 5 年估值窗；`stk_limit` 仅刷新 `D` 日限价四态与连板向后延续链）；
   - 补 `D` 日 **主力资金流 (`moneyflow`)** → 传播重算 `[D, D+19]` 官方会话（覆盖 5 日与 20 日滚动资金比）的个股/行业资金特征、横截面 `score_flow / composite_score / composite_rank`；
   - 补 `D` 日 **龙虎榜 (`top_list / top_inst`)** → 传播重算 `[D, D+4]` 官方会话的机构 5 日净买正向与评分；
   - 补 `D` 日 **两融 (`margin / margin_detail`)** → 个股融资分项与评分重算 `D` 日，**`market_thermometer`（`thermometer_full` 含 `Δrzye` 250 日分位）直接全历史重算（闭合 `AUDIT-P0-09`）**；
   - 补 `D` 日 **大宗交易 (`block_trade`)** → 传播重算 `[D, D + 30 自然日]` 内官方会话的 `block_discount` 排雷灯与安全分；
   - 补 **财报/预告/快报/股东/质押/回购/减持** → 按公告 `ann_date / end_date` 仅向受影响标的传播刷新 `[生效日, latest]` 对应域与评分，不触发全市场价格/涨停重算；
   - **观察池纠错物理隔离红线**：上述所有历史单源补缺均**仅刷新 Parquet 派生表与当日 `ACTIVE` 观察池**，并在诊断事件中记录「受影响历史观察池待纠错日期区间」，**严禁自动静默覆写历史 `watch_daily_track` 或推翻已归档退出**（须经受控内部 Service/CLI 纠错入口显式执行）。

### 5.3 波段截止窗、Stage 3 无长锁断点与 Stage 2 V3 原子门禁（闭合 `V3-P0-09 / AUDIT-P0-01 / P1-12`）
- 保留 Batch 4 已闭合的 W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 北京时间发布截止窗、8 域增量更新器 `stock_domain_updater.py` 与 Stage 3 无长锁分片断点 `stage3_init_pipeline.py`；
- **Stage 2/3 后置质量门禁原子化与入口防旁路改造**：
  1. `run_minimal_init / run_stage2_short_window` 在发布快照完成后，**严禁先写 `status='SUCCESS'`**；先以 `status='VERIFYING_GATE'` 提交中间态（依赖 `0005` 扩展的 `job_runs_status_check`），待 `_run_post_init_quality_gate`（下列 V3 6 项门禁）全部通过后，再原子更新为 `status='SUCCESS', gate_verified=TRUE, schema_contract_version='v3.0'` 及 `coverage_start_date / coverage_end_date`；若中途崩溃（由 `jobs/recover` 扫描 `'VERIFYING_GATE'` 回收）或任一项失败，直接落 `FAILED` 且绝不留假 `SUCCESS`；
  2. **`has_verified_stage2_in_pg(conn)` 下沉至 `stage3_init_pipeline.py` 入口**（彻底消除外部布尔参数 `stage2_verified` 旁路），强制核验存在 **`job_kind='STAGE2_SHORT_WINDOW' AND status='SUCCESS' AND gate_verified=TRUE AND schema_contract_version='v3.0'`** 且绑定有效 `snapshot_seq_after` 与覆盖范围的记录，**拒绝旧 `'v2.7'` `SUCCESS` 充当 V3 放行凭据**（仍叠加 50 股小试、独立审计 `LOCAL_AUDIT_PASS` 与用户显式放行）；
  3. **V3 6 项后置质量门禁完整清单（`_run_post_init_quality_gate` 逐项硬验，缺一即 `FAILED`）**：
     - **门禁 1（原层物理自洽与在市覆盖）**：`daily` OHLC 包络/非负量额/复权因子正有限/应有在市池差集为 0；
     - **门禁 2（契约版本与 `manifest.json` 完备性）**：活动快照存在 `<snapshot_dir>/manifest.json`、PG 与 manifest 的 `schema_contract_version == 'v3.0'`、26 张正式表注册表与 `table_schema_hashes` 齐全、5 张退役旧表物理不存在；
     - **门禁 3（应成熟精确双向键集差集）**：对短窗内已达预热条件的核心域（`price_features_by_sym`、`daily_cross_section` 身份/基础价、`limit_daily_status`、`sector_daily_metrics` 基础指标与五分母），验证 `expected_keys - actual_keys == ∅` 且 `actual_keys - expected_keys == ∅`；
     - **门禁 4（未成熟指标精确状态集）**：短窗（10–20 日）尚未满预热的指标（如 RRG 第 74 日前、`MA250`、5 年估值分位）必须诚实返回 `NULL / UNKNOWN / PARTIAL_WARMUP`，严禁伪造非空值或用短窗冒充 RRG 成熟通过；
     - **门禁 5（双榜分离与位图数学不变量）**：`daily_cross_section` 满足 `FULL_4D` 与 `score_coverage_mask == 0b1111` 充要一致、`ALL_UNKNOWN` 不入主榜、双层风控位图 `(flags & ~valid_mask) == 0` 且零 `NaN/±Inf`；PG 观察池满足 `(alert_flags & ~alert_valid_mask) == 0`；
     - **门禁 6（行业五分母守恒与 L3 边界）**：`sector_daily_metrics` 每行精确满足 `member_count == active_count + suspended_count + missing_count + conflict_count`、`coverage_ratio` 精确一致，且全部 L3 行的 11 个 RRG/双轨主线列恒为 `NULL`。
  4. **三分层验证分工**：Stage 2 真实全池短窗（10–20 日）专验上述 6 项门禁；独立足量合成算例（≥5 行业 × ≥80 日）专验 RRG 第 59/60/69/70/73/74 观察、缺 5/6 日与双榜数学；5,500×1,500 本机真实满载压测专验分段耗时与进程树峰值 RSS。

---

## 6. DuckDB 只读 API 精确契约（19 能力族 × 33 具体端点分批总表，闭合 `V3-P1-06 / P1-11 / P2-01..03`）

所有 HTTP 响应（**含 `/api/v2/stock/kline`**）统一走 `build_v2_envelope` 信封，必含 `snapshot_seq`、`schema_contract_version`、`trade_date` 与标准**七态状态枚举**（`READY / PARTIAL_WARMUP / WAIT_SOURCE_READY / LEGALLY_EMPTY / NOT_AVAILABLE_IN_2000_TIER / COORD_SCALE_UNAVAILABLE / UNKNOWN`），前端以 `AbortController` 防切日竞态。基线 `387f101` 已有 **27** 个路由方法声明，连同后续批次补齐的 **6** 个端点共 **33** 个具体 HTTP 端点（归属 **19** 个能力族；观察池历史纠错定性为受控内部 Service/CLI 入口，不另增第 34 个 HTTP 端点）：

| 族 | 方法与路径 | 核心参数与 V3.2 合同细则 | 交付批次 |
| :-: | :--- | :--- | :---: |
| 1 | `GET /api/v2/catalog` | 空湖可达初始化，返回可选交易日、各域覆盖与 `schema_contract_version` | B1 已落 / B6 升级 |
| 2 | `GET /api/v2/status` | `?trade_date=`；日级总态 + `wave_source_status` W0–W4 逐源迟到/失权/合法零 | B1/B4 已落 / B6 对齐 |
| 3 | `GET /api/v2/stocks/resolve` | `?query=&limit=&trade_date=`；纯码歧义、历史别名、退市 `T` 码、`.BJ` 与指数 | B1 已落 |
| 4 | `GET /api/v2/market/overview` | `?trade_date=`；温度计 + L2 RRG 有效旧象限切换/共性跃升 Top 15（按 `(sector_level, sector_code)` 去重）+ 已核无重雷综合强榜/突破 Top 30（按 `ts_code` 去重，保留完整 `hit_reasons[]`、确定性排序与总数透明，防静默截断）+ 涨停速览 + 1D 5 键机构 Top 10 + 业绩高增长 Top 30 + 观察池预警 | B2/B3 已落 / B6 升级 |
| 5 | `POST /api/v2/stocks/screen` | 全维白名单筛选（含 `flow_5d_ratio / flow_20d_ratio / margin_net_buy_ratio`）+ 5 套预设动态重权；默认主榜仅排 `score_tier='FULL_4D'`（W1/晚间未满 4 维切 `score_price_base`），**统一返回 `total_count`**（替换旧 `total`）、`ranking_universe / score_tier / unknown_risk_count` 与稳定分页；`gn_code` 严限 `latest && observed_date == latest` | B2 已落 / B6 升级 |
| 6 | `GET /api/v2/stock/kline` | `?ts_code=&coord=QFQ\|RAW\|HFQ&period=daily\|weekly\|monthly&limit=&trade_date=`（走统一信封含 `schema_contract_version`；`coord=QFQ` 对应语义 `FORWARD_ADJUSTED`，`RAW` 对应 `RAW_UNADJUSTED`）；返 `MA5/10/20/60 + ATR20 + prior_high20` + 独立于 `limit` 的按需 QFQ 结构注解（含 `in_visible_window: bool` 与周月同柱多锚数组）+ `period_status / period_integrity` | B1 已落 / B6 接注解 |
| 7 | `GET /api/v2/stock/profile` | `?ts_code=&trade_date=`；量价画像、双轨评分与未知计数、资金比拆解、申万 L1/L2/L3 中文名与 L2 RRG 象限/得分、双层 10 灯 + 三正向、**严格保留 `is_st` 三态（`true/false/null`，严禁 `bool(None)` 折为 `false`）**、最新日 TDX GN 与落选原因 | B1–B3 已落 / B6 升级 |
| 8 | `GET /api/v2/stock/tab` | `?ts_code=&name=fund\|finance\|chips&trade_date=&limit=`；同查看日防穿越，补齐 F-Score 9 分项/SUE/Sloan/`FUND_CHANGE`/融资净买/60 日龙虎榜明细 | B3 已落 / B6 补全 |
| 9 | `GET /api/v2/limit-up/board` | `?trade_date=&as_of_date=&horizon=1..30&exclude_st=&board_group=&sector_level=L2\|L1\|L3&ts_code=&page=&page_size=`；**默认 `as_of_date = trade_date`（复盘显式传 `as_of_date` 并返 `is_post_event_review`）**；按需有界窗口 `min(as_of, T0+30会话)` 联查 `price_features_by_sym + limit_daily_status`（日历查询显式过滤 `exchange='SSE'`）算收益/MFE/MAE/MDD/停牌估价/再板三态；真实总数分页（移除 `LIMIT 500`）；保留当日全退潮行业（移除 `count > 0` 误滤）；严格排除 `is_st IS NULL` 混入非 ST；支持 `sector_level` 参数（默认 L2） | B2 已落 / B6 重构 |
| 10 | `GET /api/v2/sectors/board` | `?trade_date=&sector_level=L1\|L2\|L3&sector_code=&trail_days=10&ts_code=`；L1/L2 返项目自定义 RRG 坐标/尾迹/象限/连续天数 + `sector_price_strength / sector_strength_score` + 五分母 + 资金/涨停/估值 + PIT 成分下钻；**L3 返基础指标/资金/涨停共性与成分下钻，11 个 RRG 与双轨主线列恒置 `NULL`** | B2 已落 / B6 升级 |
| 11 | `GET/POST /api/v2/watch-pool`、`POST /api/v2/watch-pool/{watch_id}/exit`、`DELETE /api/v2/watch-pool/{watch_id}`、`GET/POST /api/v2/watch-pool/{watch_id}/notes`（共 6 端点） | 按 `trade_date` 纯日轨截断；`POST /api/v2/watch-pool` 支持退出配置列与可选 `request_idempotency_key`；展示双层 10 灯与 `UNEVALUATED`、透明止损/当前回撤配置、分列 `last_actual_trade_date / track_data_date / synced_snapshot_seq / bench_ref_date`；历史纠错走受控内部 Service/CLI 入口（不占 HTTP 端点） | B4 已落 / B5–B6 升级 |
| 12 | `GET /api/v2/diagnostics/lineage` | `?trade_date=&ts_code=`（`ts_code` 可选）；基于落盘质量证据返回 `{trade_date, schema_contract_version, domain_coverage[], unit_checks[], universe_exclusion_breakdown[], score_tier_counts{}, watch_repair_pending_ranges[]}` | **B6 新增** |
| 13 | `GET /api/v2/assets/backup` & `POST /api/v2/assets/restore`（2 端点） | 轻量个人资产包导出与事务化冲突校验恢复（含观察池新字段与历史兼容键，排除 `request_idempotency_key` 与 Token） | **P5（工作项 36）** |
| 14 | `POST /api/v2/backtest/run` | `SIGNAL_STATS`（日期平权 + 同态匹配对照 + 行业净值事件）与 `PORTFOLIO_SIM`（15 项裁判），强制字段级 `decision_at` 合同与 10s 熔断释资源 | **P4（工作项 32）** |
| 15 | `GET/POST /api/v2/factors`（2 端点） | 因子目录、覆盖度、方向、`factor_experiments` 试验账本、对比与人工确认晋级 | **P4（工作项 31/33）** |
| 16 | `GET/POST/DELETE /api/v2/watchlist`（3 端点） | 自选股分组 CRUD，与观察池物理隔离 | B4 已落 / B6 接 UI |
| 17 | `GET /api/v2/initialize/status` & `POST /api/v2/initialize/run`（2 端点） | 初始化模式选择、Stage 2/3 分段门禁（版本绑定、含 `'VERIFYING_GATE'` 展示）与断点续传 | B1/B4 已落 / B6 升级 |
| 18 | `GET /api/v2/jobs/runs`、`POST /api/v2/jobs/trigger`、`GET /api/v2/jobs/plan`、`POST /api/v2/jobs/cancel`、`POST /api/v2/jobs/recover`（5 端点） | 五波段状态（含 `'VERIFYING_GATE'`）、计划预览、重试、协作取消与跨重启恢复（扫描 `'RUNNING'` 与 `'VERIFYING_GATE'`） | B4 已落 / B6 接 UI |
| 19 | `GET /api/v2/diagnostics` | 当前库名、`schema_contract_version`、数据截止、分域缺口、磁盘可用空间与真实块占用、未成熟路径日历计数 | B1/B4 已落 / B6 补全 |

> **Batch 6 前端最低可用范围（新视觉模块后置）**：Batch 6 仅要求既有页面（`TopBar / Overview / TradingKlineChart / StockFundamentalTabs / SectorsBoard / LimitUpBoard / WatchPoolView / OperationsCenter`）完成 V3.2 新字段接线、既有 Bug 修复（顶栏绿灯、残缺周月 K 禁绘、分页/轮询、`VERIFYING_GATE` 状态展示、`watchlist` 与 `jobs/{plan,cancel,recover}` 接入）及 `vite build` 零错；全新 RRG 交互图形、新版首页模块与新版选股视觉维持后置至 Phase 5。

---

## 7. 旧业务 40 项（`data_jobs_errors.py:551–592`）与 31 旧源码单元 V3.2 全量重评裁决

### 7.1 全部 40 项旧业务阶段唯一覆盖裁决总表（择优采用 + 现代升级）

> 裁决四分类：**保留/换源升级（15 项）**｜**轻量化改写（4 项）**｜**现代方案平替（14 项）**｜**正式裁撤（7 项）**，合计 40/40 逐行核对无矛盾。

| 行 | 旧阶段 | V3.2 裁决 | V3.2 最终落点、平替方案与保留/退役边界 |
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
| 569 | `MARKET_PARTICIPATION` | **保留升级** | 沪深三板研究总体 `amount_ratio20`（G2 M 类升级至管道 A `ACTUAL` 口径，B5 核验 `0.8/1.2` 分档阈值）中位数与三板 20 日均额 250 日分位，并入 `market_thermometer` |
| 570 | `MARKET_INDICES_ENV` | **保留升级** | 严格保持 `ALG-26` 趋势/宽度/压力轴冻结公式及 2 日滞后，参与轴按 G2 M 类升级至三板 `amount_ratio20` |
| 571 | `D0_D1` | **现代平替** | **D0** 由无状态连续量价原语 + 声明式选股/回测模板替代；**D1** 改 `kline_structure_annotator.py` 单股 K 线按需计算（保留右 2 确认日、箱体上下沿与有效跌破语义） |
| 572 | `STATIC_RESEARCH` | **现代平替** | 合并为 `daily_cross_section` 的 `is_research_universe` 与 `exclusion_reason`，资格与落选原因严分 |
| 573 | `FOCUS_FORMAL` | **现代平替** | 由双轨透明评分强榜与首页高价值异动雷达替代（风控已核资格与排序分列） |
| 574 | `FOCUS_RESEARCH_CONTEXT` | **现代平替** | 由 PG `watch_pool` 入池冻结理由/基准价/触发依据 + 个股 `profile` 实时四维拆解替代 |
| 575 | `SECTOR_PULSE` | **现代平替** | 由申万 L1/L2 自定义 RRG `rs_momentum` 与象限切换替代 |
| 576 | `R03_SECTOR_NATIVE` | **保留精炼** | 保留申万 PIT L1/L2/L3 五分母覆盖门禁、收益排名、宽度、MA20 宽度、Top1 成交额集中度、资金流与估值分位；删 Wilson/离散 `qual_tier` |
| 577 | `SECTOR_TRANSITION` | **现代平替** | 由 `rrg_prev_quadrant → rrg_quadrant` 首次确认切换与连续合格会话数替代 |
| 578 | `R03_SECTOR_ROTATION` | **现代平替** | 正式裁撤 10 步 Rotation 与 `r03_frozen_baskets`；由申万 L1/L2 RRG 组合等权净值平替，**明确停止承诺固定出生篮子的历史留存或收益能力** |
| 579 | `R03_SECTOR_OVERLAP` | **正式裁撤** | 裁撤旧 GN 主题聚簇与 `overlap_score` 列；冲突检测与 `conflict_count` 保留进 PIT 五分母门禁 |
| 580 | `SECTOR_FOLLOWUP` | **现代平替** | 行业 RRG 象限切换事件路径由 Phase 4 `SIGNAL_STATS` 按行业净值标的 `sector_index_val`（见 §8.3.1）按需统计 |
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

### 7.2 31 个旧源码单元精确全路径归属与退役索引（闭合第 5.2 节与 `P1-09`）
- **保留核心逻辑并向量化/内化（11 个精确原始模块路径）**：
  - `src/stock_a/research/core.py`（去旧门）、`src/stock_a/research/cross_section.py`、`src/stock_a/sources/baostock/turnover.py`、`src/stock_a/research/fundamental.py`（估值中秩 + `FUND_CHANGE`，B5 将 `compare_reports` 独立内化入 `pro_v2/compute/`）、`src/stock_a/research/limit_up_ladder.py`、`src/stock_a/research/limit_research.py`（出生事实 + 路径数学继承）、`src/stock_a/research/limit_commonality.py`、`src/stock_a/research/sector_native.py`（五分母/宽度/集中度）、`src/stock_a/research/source_market_breadth.py`、`src/stock_a/research/market_indices.py`（`ALG-26` 四轴）、**`src/stock_a/domain/market_presentation.py`（`thermometer_engine.py` 现役直接复用其 4 个展示分档函数，B5 独立内化迁入 `pro_v2/compute/` 实现 0 跨老包导入）**。
- **已由 V3 现代引擎平替，Pro V2 对应移植文件在 Batch 5 物理清退（20 个精确原始模块路径）**：
  - `src/stock_a/research/profile.py`、`src/stock_a/research/sector_rotation.py`、`src/stock_a/research/sector_overlap.py`、`src/stock_a/research/d0_launch_raw.py`、`src/stock_a/research/d0_pb_continue.py`、`src/stock_a/research/d0_price_facts.py`、`src/stock_a/research/d0_prior_observation.py`、`src/stock_a/research/d0_shape_comparison.py`、`src/stock_a/research/admission.py`、`src/stock_a/research/breakout.py`、`src/stock_a/research/structure.py`、`src/stock_a/research/d1_impulse.py`、`src/stock_a/research/state.py`、`src/stock_a/research/risk.py`、`src/stock_a/research/priority_radar.py`、`src/stock_a/research/entry_history/history_timeline.py`、`src/stock_a/domain/formal_structure_events.py`、`src/stock_a/domain/formal_cohort_registration.py`、`src/stock_a/domain/formal_forward_benchmarks.py`、`src/stock_a/research/source_fep_baseline.py`。
  - *隔离注记*：上述非 `pro_v2/` 老 `dev` 原始文件（及其同名 `application/`、`storage/` 模块）严格遵守 **G1 门禁**保留至 Phase 6（工作项 38）获准后退场；`src/stock_a/pro_v2/compute/` 下已无消费者的旧移植文件（`d0_engine.py / d1_structure_engine.py / d2_lifecycle_engine.py / risk_priority_engine.py / radar_near_miss.py / profile_gates.py / sector_r03_engine.py`）在 Batch 5 直接物理替换。

---

## 8. 动态因子体系、决策时点合同与 Phase 4 完整可检验规格（闭合 `V3-P0-10 / AUDIT-P0-05 / P1-07,14`）

### 8.1 声明式因子注册表与字段级决策时点 `decision_at` 合同（`pro_v2/factors/registry.py`）
1. **双正交分类**：来源 `category`（`PROPRIETARY / PUBLIC_486 / FUND_CHIP_2000 / V4_PROMOTED / AI_CANDIDATE`）与研究阶段 `stage`（`DRAFT / VERIFIED / SHADOW / PRODUCTION / RETIRED`）严格分列。
2. **窗口、字段级波段白名单与防泄漏合同（闭合 `V3-P0-10 / AUDIT-P0-05`）**：
   - 窗口类型覆盖 `TECH_ACTUAL_R1 / CROSS_SESSION_R1 / FISCAL_QUARTER / CALENDAR_DAYS / EVENT_WINDOW / CROSS_SECTION`（移除 `D0_SESSION_R2`），拒绝环依赖并明示必需前置期；
   - **字段 → 最晚可见波段硬白名单（执行引擎物理校验，越界直接拒绝运行）**：
     - **`EOD_1720`（T 日 17:20 盘后核心）**：仅允许消费纯 W1 字段（`price_features_by_sym`、`limit_events`、`limit_daily_status`、`sw_l2_rs20_pct`、`score_momentum_w1`、`score_safety_tech`、`score_price_base / score_price_base_rank`、`tech_risk_flags / tech_risk_valid_mask`），**物理禁止读取 18:00 复探 RRG 与全部行业双轨列（`rs_ratio / rs_momentum / rrg_quadrant / sector_price_strength / sector_strength_score / sw_l2_price_strength / sw_l2_rrg_quadrant / sw_l2_rs_ratio / sw_l2_rs_momentum / sw_l2_strength_score`）、温度计及全部 W2/W4/W3 字段**；首个可交易点 `T+1` 开盘；
     - **`EVENING_2110`（T 日 21:10 晚间深度，不含次晨 W3）**：允许消费 W1 + 18:00 RRG + `thermometer_eod` + W2 主力资金/北向/龙虎/大宗（`flow_5d_ratio / flow_20d_ratio / moneyflow_* / sector_strength_score / score_momentum`）+ W4 财报/筹码/五灯（`score_safety / score_fundamental / score_fundamental_group_pct / risk_flags / risk_valid_mask / positive_flags / positive_valid_mask`），**物理禁止读取所有受次晨 W3 覆写或依赖 W3 的列（`score_flow / composite_score / composite_rank / partial_composite_score / score_tier / score_coverage_mask / is_margin_eligible / thermometer_full / margin*`；晚间无 W3 综合分由回测引擎按三维现场合成）**；首个可交易点 `T+1` 开盘；
     - **`NEXT_OPEN_0905`（T+1 09:05 盘前全维，含 W3 两融）**：允许消费 W1–W4 全维（含 `score_flow / composite_score / composite_rank / thermometer_full / margin*`）；确认 09:05 早于 09:15 集合竞价时首个可交易点为 `T+1` 开盘（`H=1` 为 `T+1` 开买 → `T+2` 收卖，涨停拒买）；若显式配置顺延至 `T+1` 收盘或 `T+2` 开盘，则 `H=1` 对应精确顺延买卖点（`T+1` 收买→`T+2` 收卖，或 `T+2` 开买→`T+3` 收卖）且按实际买入点 RAW 限价执行涨停拒买；
     - **4 套基准共振模板 `decision_at` 锁定**：模板 ①（RRG + 放量突破 + 主力资金）、模板 ②（低估值 + F-Score/SUE）、模板 ③（户数连降 + 回购 + 机构席位）仅消费 W1+W2+W4 字段，锁定 **`EVENING_2110`**；模板 ④（五灯全核无雷 + 综合评分主榜 Top N）消费 `composite_score`，锁定 **`NEXT_OPEN_0905`**；
     - **历史波段时间戳诚实标注**：对历史仅存日级 `ann_date` 而无时分戳的 W4 财报/公告因子，回测元信息默认显式标注 **`NON_PIT_WAVE_APPROX`**（与不做三套永久冻结实录完全相容）；
   - **细化复权 PIT 标记与变更传播（无损回归 `4a1502c`）**：区分为「当时已冻结」「时间表假设重建」「后验修订」；**父公式或中性化变动沿依赖图自动失效至全部子因子与消费者；入观察池时同步冻结当时触发因子名称与入池理由**；本地 TDX GN 在全部因子与回测路径物理排除。
3. **行业/规模中性化三项反例硬化（无损回归 `4a1502c`）**：稀疏零膨胀截尾后须复查有效数、方差与秩（退化标 `DEGENERATE_SECTION`）；申万 L1 `n_ind < 5` 并入 `OTHER` 后仍不足则停用，行业未知禁混入；同时控制行业与 `log(circ_mv)` 时须在同行业同权重下分别去均值再回归或一次联合加权回归（**先去行业再回归原规模会重引行业暴露**）；明确 `sqrt(circ_mv)` 权重用途并**校验 WLS 矩阵接口是否对权重自动平方**，验证行业残差加权和与规模加权内积趋零。

### 8.2 动态因子分期扩展与去重策略
- **目录分母透明**：Tushare `doc_id=486` 公开正文具名公式 **202 项**（Alpha101 31 / Growth 15 / Liquidity 35 / Momentum 20 / Quality 59 / Reversal 3 / Risk 25 / Size 3 / Value 11），缺公式 **99 项**标 `FORMULA_UNAVAILABLE`；
- **M6 先交付框架与代表项，202 公开因子按需扩展**：M6 完成声明式框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环；`yoy_roe` 与 `delta_roe` 公式不同独立注册不去重（ROA 同理）；按路径标签分批核验（含 `alpha101_25 / alpha101_101` 齐次性核验、`fcf_to_market` 须用 `n_cashflow_act - stot_out_inv_act`、`750–1320` 日长窗需 `1,321` 价点）；仅按需物化在研/生产因子。

### 8.3 通用信号统计、15 项严格回测裁判与 V4 七项硬核验（完整回归 `4a1502c` 细则）
1. **`SIGNAL_STATS` 匹配对照、双平权与行业净值事件精确规格**：
   - 支持对任意个股筛选表达式、因子分段、4 套现代多维共振模板以及**行业 RRG 象限切换事件（标的取 `sector_daily_metrics.sector_index_val`，承接 §7.1 行 580 `SECTOR_FOLLOWUP`）**计算 T0 收盘基准后续 `1/3/5/10/20/30` 日收益、MFE/MAE/回撤；保留完整事件与右端删失分母，并同时区分 **ITT 全信号分母** 与 **可交易子集分母**；
   - **事件平权 vs 日期平权强制双报**：按决策日先求当日均值再对日期等权平均（手算基准反例：某日 100 股各 `+1%`、另一日 1 股 `-10%`，日期平权为 `(+1% + (-10%)) / 2 = -4.5%`）；
   - **同板/同 ST/同申万/同市值匹配对照合同**：在决策时点 `T` 从当日有效研究总体（剔除当日触发信号本身）筛选候选对照：优先同板别 + **同 `is_st` 同态** + 同申万 L2 + `|ln(circ_mv_c / circ_mv_s)| <= 0.30` 取最近邻至多 5 只等权；同 L2 有效对照 `< 3` 只时降级至同板别 + 同 `is_st` + 同申万 L1 + 规模容差，仍不足时标 `INSUFFICIENT_MATCH` 并记录回退层级，绝不静默拿全市场冒充精确对照。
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
   - ⑩ 四类基准（同池等权/同板同 ST 同申万同市值匹配对照/申万行业基准/宽指，披露价格指数股息差）；
   - ⑪ 按**实际结算或标签可知日**切分样本外（防连续跌停与重叠标签跨期泄漏）；
   - ⑫ 按决策日聚合 + 报告 `H-1` 与更长 HAC 带宽敏感性、日期分块重抽、非重叠相位**（禁拿 `√240` 当实测膨胀倍）**；
   - ⑬ 1,250 会话/240 周期仅约 5 个不重叠段，诚实允许并输出「证据不足」；
   - ⑭ 交互单次（10s 超时中止并释放资源）与批量优化队列分离，不挤占日更；
   - ⑮ 必备逐日手算基准：零费例 1,000 现金买 100×10 → 次日收 11 权益 1,100；开启 5 元最低佣金与 100 股单位时，1,000 拒买、1,005 可买且买后现金 0、收 11 权益 1,100；2023-08-28 后卖出 100×11 扣卖佣 5 与 0.05% 税（0.55）到账 **`1,094.45`**（买佣不重复扣）；开涨停拒买；收跌停顺延至 9；卖前新信号不提前复用资金。
3. **自动发现/验证/持续优化 7 步防泄漏流程**：显式目标与预算 → 白名单算子、`decision_at` 与未来截断不变性校验 → 逐窗训练防泄漏与重叠事件分组隔离 → 验证期单次留出 + 多重检验校正 + `factor_experiments` 全记录 → 同裁判增量对比（原模型/加一/去一/基准/双倍成本）→ 通过后入影子观察、人工确认晋级 → 按新输入或标签成熟增量触发（无变更不重跑 5 年）。
4. **`AGY_V4 / Astra V4` 七项独立硬核验**：① 8 指数挂牌/共同会话/6 位纯码防冲突；② `pcfNcfTTM` 用 `n_incr_cash_cash_equ` 统一元单位，与经营净流/汇率影响三组对照；③ 除权日三前收盘（交易所参考/昨真收/昨连续）与总流通换手小数对照；④ 6 表 26 列逐列映射与 2018→2022 初最多 16 完整季的 **21 季不可达诚实降级声明**；⑤ `pub_offset_days` 映射到首个可交易决策点（必测**周五/长假/盘后更正**）；⑥ `ma120/250` 与闭合/局部周月逐日**先比缺值集合再比数值误差**；⑦ Astra 额外日历/复权/`CAP20` 行业代理标探索组标签并物理隔离，严禁入严格组；先同源比策略，再同策略比换源。
