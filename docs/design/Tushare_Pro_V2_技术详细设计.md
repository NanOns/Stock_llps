# Stock A｜Tushare Pro 2000 积分全量升级与数据湖重构 技术详细设计（FINAL V2.7）

> **文档状态**：FINAL V2.7（`REVISED_AFTER_20261225_ZERO_TRUST_AUDIT`｜吸收 2026-12-24 实用口径拍板 + **2026-12-25 Phase 0–3 零信任深审后用户拍板定案**：冻结 G3 Stage 3 与 Phase 4 先按 Batch 1–7 返修、龙虎榜 1D 5 键剔 `side`、ALG-26 趋势/压力轴恢复旧核冻结公式、R03 停牌估价出生 `U0/H0` 按有效交易成员计算、观察池停牌日沿用最近实际收盘展示、拆分 `r03_birth_baskets` + `r03_basket_daily_state`、裁撤 `w1_core_freeze` 与 `top10_holders` 死定义、补齐 W2/W4 北京时间发布截止窗门禁与共享库零污染测试铁律｜独立新库 `stock_a_v2`，原生无前缀表）  
> **适用范围**：`feat/tushare-pro-v2` 独立分支（独立新 PG 库 `stock_a_v2` + 全新 Parquet 湖，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **技术栈**：Python 3.12+、`tushare`、`polars`、`numba`、`duckdb 1.5.5`、`pyarrow 24.0.0`、PostgreSQL 16（轻量状态与用户资产库）、原生 ES Module 前端 `web/product/`

---

## 1. 架构总览、存储契约与隔离边界

### 1.1 双引擎职责与物理隔离原则
- **Parquet 原始层（`lake/raw/`，ZSTD）**：仅由唯一写者在发布锁内合并写入、Polars 计算引擎只读（`fundamentals/` 与 `chips/` 按 `ts_code` 哈希拆 16 分桶）；**HTTP API / DuckDB 严禁直读 `raw/`**。
- **Parquet 不可变派生快照层（`lake/derived/snapshots/v_<ts>_<seq6>_<rand6>/`）**：包含基础维表镜像 `dims/`、派生特征表、窄事件表（`d1_structure_anchors` 等）与按年分区 API 明细 `symbol_details/`；未受影响年份走 `safe_hardlink_or_copy`（防 NTFS `WinError 1142`）。磁盘容量按真实分配块计量（不以硬链接逻辑容量当实占），稳态目标 ≤ 8–10 GB，全量重建峰值 ≤ 13 GB。
- **配置与冷启动解耦**：数据湖正式路径由 `config/runtime.defaults.json` 的 `pro_v2.lake_root`（`G:/Stock_A_Data/lake`，仅含正式数据可直接整目录备份）显式读取，运行临时工作区由同盘平级的 `pro_v2.work_root`（`G:/Stock_A_Data/work_tmp`，存放 `_staging/_inbox/_trash`）读取，强校验 `_staging`、`_trash` 与 `snapshots` 同盘；`pro_v2/config.py` 须支持在退役旧链后以最小配置独立冷启动，不强依赖旧 BaoStock 凭据或旧 profile 约束。
- **进程唯一纯内存 DuckDB + 游标池与租约二次复核**：
  - 严禁创建持久化 `.duckdb` 文件；HTTP 进程维护全局唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4; SET memory_limit='6GB'; SET temp_directory='G:/codex_tmp/duckdb_spill/<pid>'`，禁设失效参数 `enable_object_cache`），并发请求经 `main_con.cursor()` 共享 Buffer Pool；
  - **消除读与回收交错竞态**：读者向 PG `snapshot_leases` 登记 `lease_token UUID` 后，**必须二次复核当前 `active_snapshot_dir` 与目录可读性**；回收前复查租约；长查询支持自动续期或受控时间上界；外部查看器（DataGrip/DBeaver）不登记租约，`latest_views.sql` 提示有效期并在 GC 遇 `PermissionError` 时跳过下轮重试。
- **PostgreSQL 独立新库（`127.0.0.1:5432/stock_a_v2`，原生无前缀表）**：
  - 建连优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 并强制覆写 `dbname="stock_a_v2"`，强校验 `SELECT current_database() = 'stock_a_v2'`；
  - **增量前向迁移记录**：`pg_state.py` 维护 `stock.schema_migrations` 仅执行未应用的前向迁移脚本（`0001_pro_v2_init.sql`、`0002_...sql` 等，按开发顺序递增编号，已执行脚本不追改），杜绝重跑重复执行一次性数据迁移；表数以真实业务与证据职责为准，不因僵化“8 表”目标丢弃必要状态。
- **备份与恢复（实用轻量口径）**：
  - **轻量个人资产包（`/api/v2/assets/backup|restore`）**：仅导出用户不可再生资产（`user_watchlist`、`watch_pool`、`watch_notes` 及必要入池证据），**不默认导出可重算的 `watch_daily_track` 全历史**，按真实字节测算与 `2 MB` 导入上限匹配；导入须验证 `watch_id` 重映射、重复导入、部分冲突、失败回滚与关联完整性，排除 Token；**不从老库 `stock_a` 导入数据**，不做复杂的离线全湖灾备重建演练（数据湖错漏直接重初始化）。

### 1.2 模块目录结构与规模原则
遵循 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`，职责单一清晰，**取消僵化 15,000 行总配额与 1,000 行单文件配额**，严禁把生产逻辑挪到外置测试脚本压行数）：
```text
src/stock_a/pro_v2/
├── config.py                     # 路径同盘校验、31接口契约、波段计划、脱敏Token读取
├── client/
│   ├── rate_limiter.py           # 令牌桶(180次/60s)+单接口100,000/日账本+三态错误解析+单写者互斥
│   ├── tushare_market_fetcher.py # 接口 #1–#18 拉取清洗 + TDX当日只读GN
│   ├── tushare_fin_chip_fetcher.py # 接口 #19–#31 财报/预告快报/筹码/大宗拉取清洗
│   └── backfill_runner.py        # 两级刷盘断点续传 + 窗口成员日期绑定 + 缺分片硬校验 + 防休眠
├── lake/
│   ├── schemas.py                # 强类型Schema、单位白名单、唯一位图字典、sanitize_df入口强校验
│   ├── snapshot_manager.py       # 锁内合并、显式范围替换、commit丢失安全恢复、PG租约+_trash安全GC
│   └── duckdb_reader.py          # 进程唯一DuckDB游标池、租约二次复核、动态T日QFQ/周月聚合(含ATR/前高)
├── compute/
│   ├── price_features.py         # 静态HFQ+RAW、四态bar_state、三管道、Core/Profile/RPS/换手
│   ├── rolling_percentiles.py    # Numba 5年估值分位(中秩等价旧核、先截1250再滤正值)+单日增量
│   ├── d0_d1_structure.py        # D0四场景+父峰/准入 + D1十种结构与窄事件锚表
│   ├── d2_priority_core.py       # D2 P16两遍纯Python Reducer(修CORE死锁)+P17五维量价风险/Priority/Radar/Near-Miss
│   ├── limit_commonality_engine.py # 权威限价四态/3制度 + 涨停事件/1..30成熟 + 制度分层共性(修名录外污染)
│   ├── sector_r03_engine.py      # 申万PIT L2主战层 R03(Wilson/10步Rotation停牌兼容/逐股真LOO/Overlap审计)
│   ├── money_and_chips.py        # 主力资金/北向双轨/两融/龙虎榜1D&3D/五维基本面风险灯/三正向催化
│   ├── fundamentals_pit.py       # 多期PIT财报面板/单季拆季TTM/FUND_CHANGE/预告快报/改造F-Score/SUE/Sloan
│   ├── market_thermometer.py     # 双轨温度计(6维冻结不重权)+MKT-02宽度+四轴环境+日级输入摘要
│   ├── section_materializer.py   # 按年流式物化daily_cross_section与按年分区symbol_details
│   ├── watch_tracker.py          # 观察池(策略身份/日期化笔记/观察收益，不导入老库)
│   ├── formal_cohort_stats.py    # 13规则正负样本/M5控制组/结构首事件/Forward路径/FEP日期平权(按需统计)
│   └── backtest_engine.py        # AST白名单+信号统计+组合账户仿真(15项裁判规则)+自动研究循环
├── factors/
│   ├── registry.py               # 声明式因子注册表(实际可见时刻/DAG传递/202公开因子分批核验/行业规模中性化)
│   └── v4_adapter.py             # AGY_V4与Astra V4统一只读适配器(7项硬证据/语义去重映射/零TDX)
├── scheduler/
│   ├── wave_orchestrator.py      # Wave 0–4调度、逐源状态追踪、Gap Detector、全依赖收敛传播
│   └── pg_state.py               # 增量前向迁移、PG状态/逐源水印/租约/观察池读写
└── api/
    ├── router.py                 # 19个正式/api/v2路由(含DELETE撤销、血缘、备份恢复、因子试验与回测)
    └── serializers.py            # 零NaN/Inf、双坐标显式标注与snapshot_seq/可见性信封
```

### 1.3 全湖统一数据类型与合规铁律
1. **唯一规范代码键 `ts_code`**：全湖直接以 `ts_code` 为唯一证券主键（`000001.SZ` / `600000.SH` / `430047.BJ`，兼容 7 位退市码 `^T\d{6}\.(SH|SZ)$`），指数与股票分表存放无同码冲突，不为极少数历史换码股额外维护跨代码主体合并表；路由提供 `normalize_ts_code()`，响应同时返 `ts_code` 与纯 6 位 `code`。
2. **强类型日期与时区**：所有日期列强制 `pa.date32()`（合法空结束填哨兵 `date(9999, 12, 31)`，**坏日期字符串必须在转空前直接拒绝，严禁静默转空再填哨兵**）；所有时刻字段（`available_at` / `observed_at` / `decision_at`）统一带明确时区（`TIMESTAMPTZ` / `Datetime(time_zone="Asia/Shanghai")`）。
3. **百分比单位统一小数与零 `NaN`/`Inf`**：仅对白名单百分数列 `/ 100.0`（比率/倍数列原值保留）；写出 Parquet 与 JSON 序列化前清 `NaN/±Inf` 并启 `allow_nan=False`。
4. **同端口零侵入挂载**：`preview_http.py` 补 `do_DELETE`、按 `/api/v2/` 分发并定向放宽请求体上限（`backtest/run` 与 `stocks/screen` 至 `64 KB`，`assets/restore` 至 `2 MB`）；V2 启动模式完全跳过老库 `DataJobCoordinator` 与旧迁移自检，老库 `stock_a` 零连接零写入。

---

## 2. Tushare Pro 31 接口契约与二轮审计 P0/P1 硬化规则

### 2.1 通用采集与清洗红线（逐条闭合第 02 册探针 01–09 / 19–21）
1. **翻页完整性（探针 01、02）**：
   - 严格区分**空末页（正常结束）**、**首个分页为空（异常/合法空核验）**与**真超过最大页上限（如 30 页恰满仍需显式策略）**，不得把正常整页结束误报超上限；
   - **禁止静默丢数**：翻页合并后必须核对与首查键的包含关系、页间重复与稳定排序；若初查 4 行翻页只回 1 行或无法证明完整性，必须拆片重试或直接报错拒绝 `READY`。
2. **必填键、实际唯一键与修订选择三分离（探针 03、04、06、07）**：
   - 严禁用“已有列交集 + `keep='last'`”静默去重（输入顺序不得决定业务结果）；
   - **`sanitize_df()` 发布入口强校验**：0 行空表保持 0 行；非空表强制检查必需字段集完整、实际唯一键无未解释冲突、数值解析失败不静默转 `NULL`（如 `'oops'` 必须拒绝）、状态列非空且在合法枚举内、未知额外列不得静默吞掉；
   - **禁止伪造更正证据**：源表不含 `update_flag` 时保留 `NULL/UNKNOWN`，严禁自动补 `'0'` 并据此参与新旧报表裁决。
3. **断点续传与限流安全（探针 19、20、21）**：
   - **分片丢失硬校验**：`_flush_pending_inbox` 仅对实际读取成功且行数、范围相符并归并进 `raw/` 的分片登记 `MERGED`；正行数分片缺失物理文件严禁返回成功，零行分片须有独立完成证据；
   - **窗口指纹绑定**：`batch_window_id` 必须绑定实际股票成员集合（或有序成员指纹）与日期范围，调用方换池或改变批大小时先验输入再决定跳过，严禁盲跳既有 `b0000`；
   - **单写者共享限流**：限流账本由进程唯一写者共享；若存在独立初始化与日更并发入口，必须经 PG/文件互斥锁序列化，原子文件替换不能替代多实例累加；模拟并验证无权零重试、分钟频控休眠退避、日额挂起与跨午夜重置。

### 2.2 31 接口逐项契约与硬化要点

| # | 接口名 | 必核字段、键语义与二轮审计硬化规则 |
| :-: | :--- | :--- |
| 1 | `trade_cal` | `exchange='SSE'`，`cal_date -> trade_date`；**拉取末端须超前目标日以证明自然周/月闭合**，维护覆盖末端并核跨年/长假。 |
| 2 | `stock_basic` | 按 `SSE/SZSE/BSE × L/D/P` 显传全量字段分拉并保留触顶分页兜底；直接以 `ts_code` 为唯一证券主键，区分 B 股/ETF/非股票。 |
| 3 | `namechange` | 核实原 `end_date` 是否含末日（不与行业规则盲目平移）；同生效日多条公告保留公告时点，防晚更正倒灌过去；分离 `is_st`、退市整理、空名。 |
| 4 | `disclosure_date` | 保留 `actual_date / pre_date / modify_date`；仅驱动拉取，**不能证明财报已入库**；上限 6,000 走分页，覆盖改约/周末/首次缺报后补。 |
| 5 | `daily` | `vol*100` 转股、`amount*1000` 转元；触 5,700 抛错并提供拆片恢复；**必须核对当日应有上市集合**，少数缺失与全批未到分离。 |
| 6 | `adj_factor` | **严禁把 `daily` 集合照搬给停牌日因子**（停牌日仍可能有合法除权因子）；核正有限、同键唯一、突变复核、历史修订与重缩放传播。 |
| 7 | `daily_basic` | 万股/万元均乘 10,000；总流通 `turnover_rate` 与自由流通 `turnover_rate_f` 分列；正 PE 可用率 ≠ 行完整率，零股息与缺失分离。 |
| 8 | `index_daily` | 8 大核心指数（含 `399317.SZ`）按各自挂牌日与应有会话核日期差集；确认成交量单位与零量以支持量回归。 |
| 9 | `stk_limit` | 显取 `pre_close`；按名录过滤、制度资格核验、转整数分比较 OHLC 越界；对账除权参考与昨真实收盘。 |
| 10 | `suspend_d` | `S/R` 事件与时段 ≠ 全天停牌结论；`daily(vol>0)` 优先裁决盘中停复牌；四组必测：盘中复牌有量、跨日无新事件、无量缺行、停牌中除权。 |
| 11 | `moneyflow` | 手×100、万元×10,000 **仅标准化一次**；大单+特大单净额与全口径分列；**严禁用双边成交相加取大（`GREATEST(daily.amount, mf_total)`）压低占比**，成交额占比分母直接取同日 `daily.amount`（`vol==0` 置 `NULL`）。 |
| 12 | `moneyflow_hsgt` | 180 日拆片，字符串转 `Float64`；沪深分项、港股休市停通、2024-08-19 停披与真实零四分；**仅展示北向净流入，不展示北向成交占比**（无双边总成交额字段）。 |
| 13 | `margin` | 显过滤 `exchange_id IN ('SSE','SZSE')` 先核齐再差分；总表用于市场温度计，不与三板个股明细强行相等。 |
| 14 | `margin_detail` | 半连接 `stock_basic` 剔 ETF；分离两融资格外、资格变化、停牌、补录与缺数；净买=`买入额 - 偿还额`，余额差仅作交叉核验。 |
| 15 | `top_list` | 按 `(ts_code, trade_date, reason)` 键，多原因上榜不得重复累加同一笔净额；与席位表不同粒度。 |
| 16 | `top_inst` | 保留本账号 2000 档实测证据但不推断通用永久权限（失权仅降级依赖项）；**`board_span` 覆盖中文/数字写法/多期限/空原因（未知不入当日净买；显式保留 `MULTI_DAY` 语义不得降级为 `UNKNOWN`）**；`side` 为榜侧非交易正负；**原始层保留明细并以 `(ts_code, trade_date, reason, side, seq_no)` 为键；1D 汇总层（2026-12-25 拍板升级）按 5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔除 `side`）去重后汇总机构净买，消除同席位同时上榜买五与卖五时的双倍计数**。 |
| 17 | `index_classify` | `SW2021` L1/L2/L3 逐层核 `src`、行业码与指数码关系，父码缺失不假定 `index_code == industry_code`；保留已撤历史行业解释能力。 |
| 18 | `index_member_all` | `Y/N` 双拉合并，触顶拆 L2/L3；**坏 `out_date` 在转空前直接拒绝**（探针 04），合法空结束填 `9999-12-31`；同股同日双行业冲突禁止靠输入顺序裁决，隔离受影响股并告警；全量修订移除的旧区间须撤回不可只追加。 |
| 19–21 | `income` / `balancesheet` / `cashflow` | `report_type='1'`；显取关键列（含 `cashflow.n_incr_cash_cash_equ`、`n_cashflow_act` 与 **`stot_out_inv_act`**，后者供 `fcf_to_market` 使用，01 即补入 `schemas.py`）；存量表禁 TTM 求和；流量表年内累计相减拆季；缺失 `update_flag` 保留 `UNKNOWN`（探针 06）。 |
| 22 | `fina_indicator` | `[2018-01-01..today]` 分窗+触顶二分；显式百分数列白名单 `/ 100.0`，比率/周转/每股原值保留；缺更正依据禁按回包顺序随机留一行。 |
| 23 | `dividend` | 按阶段时刻（预案/实施/除权/派息）保留全历史修订事件落盘，**严禁在物化期按最终日压平删旧预案**；查询端按 `as_of_date` 动态过滤阶段可见性，后发实施行严禁提前泄露；同报告期多次分红与送转合计防重复。 |
| 24 | `forecast` | 指定公告日分支补分页防截断；依据 T1 实测接口实含 `update_flag` 与 `first_ann_date`，去重键纳入 `update_flag`（`(ts_code, end_date, pit_ann_date, type, update_flag)`）防同日修订版随机吞行；物化层保留全部历史公告版本，查询端按 `as_of_date` 动态裁决版本与快报优先，首页高增长按 `(prev_open_date, T]` 覆盖周末公告。 |
| 25 | `express` | 指定公告日补分页；`yoy_net_profit` 为上年净利金额（元），可比正基数重算 `n_income / yoy_net_profit - 1`，负转正单列，零基数不可定义；**移除 `yoy_dedu_np` 主筛依赖**。 |
| 26 | `stk_holdernumber` | 先按 `ann_date <= T` 过滤，再按**不同 `end_date` 降序**取末三期严格递减；补发旧期不冒充最新期。 |
| 27 | `top10_floatholders` | 核比例分母与持仓单位；榜外 ≠ 清仓；别名合并须有证据；**2026-12-25 拍板明确：仅保留十大流通股东 `top10_floatholders`，正式裁撤代码中 0 生产/0 消费的 `top10_holders` 死定义**。 |
| 28 | `stk_holdertrade` | **采集时必须显式传 `fields` 请求 `begin_date` 与 `close_date`**（Tushare 默认返回 11 列不含该两列）以支撑区间进展公告去重；键加入实际起止/公告辅助字段防同人同日同方向同数量吞两笔；比例按同日已标准化 `float_share` 流通股本（不可证标 `UNKNOWN`）。 |
| 29 | `pledge_stat` | 区分周末截止日与可观测日；历史标 `NON_PIT_END_DATE`；**废除无证补零工具（探针 05）**，真实清零、暂缺与全量未出现三态分离。 |
| 30 | `repurchase` | 按同方案演进（预案→通过→实施→终止/撤销）取可见最新阶段再判 90 日窗；**严禁过滤终止行后复活旧计划**。 |
| 31 | `block_trade` | 核服务端 `offset/limit` 与前缀拆片支持；保留合法同值两笔；**严格区分全日权威替换（`full_day`）与单股补漏（`symbol_day`）（探针 18）**，空日清零须显式指定范围。 |

---

## 3. Parquet 数据湖、必要前态存储与安全发布机制

### 3.1 目录拓扑（补齐必要前态、窄事件表与摘要证据）
在原拓扑基础上，新增并加固以下关键存储契约：
- `derived/snapshots/v_.../d1_structure_anchors/year=YYYY/part.parquet`（**新增窄事件表**）：仅存真实创建的 D1 十类结构锚（`anchor_id`, `ts_code`, `anchor_type`, `source_event_id`, `created_date`, `testable_date`, `upper_bound`, `lower_bound`, `invalidation_line`, `obs_state`, `test_segment_count`, `accepted_date`, `confirmed_date`, `invalidated_date`, `reason`），供 K 线图、D2 与结构首事件共用，日截面仅留摘要；
- `derived/snapshots/v_.../d2_episode_state/year=YYYY/part.parquet`（**补齐完整前态**）：每条存活/待观察 Episode 必须持久化可无损续算的完整前态——`episode_id`, `parent_episode_id`, `ts_code`, `trade_date`, `episode_class`（`CORE/FORMAL`）, `last_valid_state`, `health_bucket`, `qual_lower_bound`, `qual_upper_bound`, `linked_anchor_id`, `downgrade_target`, `downgrade_streak`, `no_improve_streak`, `frozen_improve_baseline`, `last_improve_date`, `last_valid_session`, `termination_reason`, `track_until_date`, `is_left_censored`；
- `derived/snapshots/v_.../r03_birth_baskets/year=YYYY/part.parquet` + `r03_basket_daily_state/year=YYYY/part.parquet`（**2026-12-25 拍板拆分原 `r03_frozen_baskets`，根治 5 年 ~1,100 万行写放大**）：
  - `r03_birth_baskets`（出生冻结成员静态表，每 `event_id` 仅在出生日落盘 1 次）：冻结 `event_id`, `sector_code`, `birth_date`, 成员代码与权重、前日价 `b`、出生日价 `p`、逐端 `quote_mode` 与 `quote_age`、以及三留存初始集合（`seed_set / rising_set / strong_set`）；
  - `r03_basket_daily_state`（每日篮子状态摘要表，每活跃事件每日仅 1 行）：存 `trade_date`, `event_id`, `sector_code`, `prev_mature_state`, `accepted_once`, `valid_followup_count`, `weakening_streak`, `rearm_ready`, 当日两重收益、三留存率与状态转移；
- **正式裁撤死表定义（2026-12-25 拍板）**：删除全仓 0 生产/0 消费的 `w1_core_freeze` 目录、Schema 与注册表声明（及 `top10_holders` 死定义），不留空壳表；
- **全市场个股风险明细与观察池**：`daily_cross_section` 须完整落盘或配独立窄表保留全市场每只股的 R2 `risk_level` / 主因 / 6 项暴露标签（严禁仅留 Radar 1% 标的而丢弃 99%）；观察池 `watch_daily_track` 当日明细对停牌日如实记 `hfq_close=NULL`，但读取与展示层沿用最近 `ACTUAL` 交易日收盘计算观察收益并显式标注「停牌沿用上日（含最新实际交易日）」。
- `derived/snapshots/v_.../limit_events/year=YYYY/part.parquet`：分离出生事件表（冻结前置形态/制度/原日行业/资格）、逐日观察事实（1..30 交易日每日触达/暂停/开板/缺失）与独立期限成熟表（各期限独立成熟不互相阻断）；
- `derived/snapshots/v_.../market_thermometer.parquet`：除 `thermometer_eod` / `thermometer_full` 总分外，持久化**6 项原值、6 项 250 日分位、分母覆盖率、`mkt02_breadth_delta3`、四轴原始值与 2 日滞后状态、以及相对昨日变化原因摘要**。

### 3.2 快照发布、范围合并与常规故障安全协议（闭合第 02 册探针 16、18）
1. **显式写模式（探针 16）**：`publish_snapshot()` 与 `merge_df_into_raw()` 严禁隐式“传入局部行即覆盖整年/整日”。必须显式声明范围模式（保障断档补日与单源缺日补齐不误删已有数据）：
   - `FULL_PARTITION`：仅在传入完整年度/分桶时允许整文件替换；
   - `UPSERT_DATES(target_dates)` / `UPSERT_SYMBOL_DAY(ts_code, trade_date)`：与父快照未触及行合并后再写，并独立核验未触及行零丢失；
   - `CLEAR_RANGE(explicit_range)`：主动清空或登记合法零行必须显式传范围与完成证据；传入空表绝不静默删旧日也不冒充已核零行；未知 `table_payloads` 键直接拒绝。
2. **常规原子提交与租约安全**：
   - Parquet 统一先写临时文件再原子重命名，最后在同一 PG 事务内原子提交水印、观察池跟踪与 `active_snapshot` 切换；`latest_views.sql` 写失败仅标「视图待刷新」，不回滚已发布数据；
   - 读者向 `snapshot_leases` 登记租约后二次复核活动目录可读性，防止读与 GC 冲突。
3. **断档重算与历史静默错漏处理**：
   - 日常**断档日更、跨年更新与单源某交易日缺失补齐**按官方日历升序补拉受影响交易日，顺次推进滚动特征与 D0/D1/D2/R03/涨停跨年状态；
   - 若发现历史数据存在上游静默更正（如历史复权因子改数、错价或跨年行业撤回），直接通过**指定区间重刷或重新进行数据初始化**处理，不做复杂的静默差异自动探测与跨年反推状态机。

### 3.3 轻量 PG 状态与用户资产库（原生无前缀表，增量前向演进）
在 `migrations_v2/0001_pro_v2_init.sql` 既有 8 张原生无前缀表（`wave_watermark`、`active_snapshot`、`backfill_checkpoint`、`job_runs`、`user_watchlist`、`watch_pool`、`watch_daily_track`、`snapshot_leases`）基础上，按开发顺序增量前向新增迁移（已执行脚本不追改）：
1. `stock.schema_migrations`（工作项 01 落地）：记录已应用迁移版本号与校验和，防止 `pg_state.py` 重跑重复执行；
2. `stock.wave_source_status`（最迟工作项 09 落地）：`(trade_date, wave_code, source_name)` 主键，记录逐接口状态（`READY / WAIT_SOURCE_READY / LEGALLY_EMPTY / UNSUPPORTED_TIER / FAILED / TRUNCATED`）、期望池数、实际数、差集摘要、下次探测时间与 `observed_at`，支撑**单源某交易日缺失（行情、指数、龙虎榜、两融、大宗等）独立追踪与后续自动补齐**；
3. `stock.watch_pool` / `stock.watch_daily_track` / `stock.watch_notes` 硬化：
   - `watch_pool` 增加 `strategy_id TEXT NOT NULL DEFAULT ''` 并**替换旧索引 `uq_watch_pool_biz`**（允许同日同股多策略并行不撞键），移除 `LEGACY_IMPORTED`；增加退出一致性 CHECK（`watch_status = 'EXITED'` 必有 `exit_date` 且 `TRIM(exit_reason) <> ''`；非 `MANUAL` 入池必有非空 `entry_reason`；手工缺价允许待定但禁算伪收益）；
   - `watch_daily_track` 增加 `alert_valid_mask SMALLINT NOT NULL DEFAULT 0`（区分未知与未命中）；
   - 新增 `stock.watch_notes(watch_id, note_date, content, created_at)` 支持逐日历史截断复盘笔记；
4. `stock.factor_experiments`：记录因子/策略试验次数、候选表达式、方向、窗口、训练截止、失败原因、已使用验证期与对照结果。

---

## 4. Polars + Numba 向量化计算引擎与冻结金融口径

### 4.1 价格底座、三管道与 K 线聚合硬化（闭合第 02 册探针 10–15）
1. **价格齐次性与坐标边界**：`H(t) = RAW(t) × A(t)`，`Q(t|T) = H(t) / A(T)`；同股正比例缩放下 MA/ATR/前高/动态观察线/冻结线同步缩放；固定绝对价差、跨股价格排名与含固定常数的 Alpha 不享受齐次性。`T` 日停牌仅在能证明期间无除权调整时允许回退旧因子，否则返 `COORD_SCALE_UNAVAILABLE`。
2. **三管道与前缀缺口**：
   - `TECH_ACTUAL_R1`：前缀缺口检查必须覆盖 `TR` 所用的前一个实际收盘与本窗之间（20 根价格仅产生 19 项相邻 TR，ATR20 需 21 根有效 K 线）；
   - `CROSS_SESSION_R1`：固定会话端点；
   - `D0_SESSION_R2`：D0 连续窗；D1 的 `PIVOT_*` 与 `RANGE_*` 按实际交易序列计算，不强塞管道 C；`ffill` 严禁穿过 `DATA_MISSING`。
3. **K 线与周/月聚合修复（探针 10–13）**：
   - **空 `bar_state` 严禁乐观映为 `ACTUAL`**（探针 13），缺失必须显式标 `UNKNOWN` 或拒绝；
   - **日线低层不静默替代日期**（探针 12）：上层按 `trade_cal` 与名录核验 `T` 行，仅在显式 `align=prev` 或获准停牌回退时取前值；
   - **周/月闭合性与完整性物理分离**（探针 10–11）：必须证明 `trade_cal` 覆盖自然周期末才能判 `CLOSED`；周期内存在 `DATA_MISSING` 时显式标 `period_integrity='INCOMPLETE'`，严禁把缺口周静默输出为完整高低量额与均线；先取足历史再截显示区间，不满窗 MA 置 `NULL`；日 K 线同步投影 `hfq_atr20` 与 `hfq_prior_high20`。

### 4.2 四种分位算法严格隔离（含用户 A1/A3 拍板口径）
严禁四种分位共用同一默认 `rank`：
1. **RPS 横截面排名**：`100 × (较小数 + 0.5 × (同值数 - 1)) / (N - 1)`，`N < 2` 未知，全同为 `50`；`ret` 按 `1e-9` 分桶防复权尾差拆散涨停并列，显式登记为 B 类量化精度调整；
2. **前 60 收盘位置与 `turnover_pct60`**：严格用严格前窗（**不含今日**）+ 一半平值；
3. **5 年滚动估值分位（用户 A1/A3 拍板）**：仅 `PE_TTM`、`PB`、`dv_ttm` 计算 5 年分位（`PS_TTM`、总/流通市值、换手仅展示原值）；仅取 `ACTUAL` 行**先截最近 1,250 根（可能跨 5 个以上自然年，展示真实起止与有效数）再过滤正值**；**并列采用与现役旧核 `research/fundamental.py:66` 完全等价的中秩公式 `(小于数 + 0.5 × 等于数) / 总数`**（全同 250 样本返回 `0.5`，归属 A 类等价，全量 Numba 与单日增量误差 ≤ `1e-12`）；有效正样本 `< 250` 置 `NULL`；当前 `PE <= 0` 不给低分位；股息率仅排正值时标注「正股息样本分位」；
4. **市场温度计 250 日分位**：含当日、中秩公式 `100 × (较小数 + 0.5 × 同值数) / N`、取值 `0–100`。

### 4.3 市场温度计（用户拍板）、财报与三大新算法精确规格
- **市场温度计 6 维冻结（总分等权平均）**：
  1. 趋势与剪刀差：`HS300/MA60 - 1` 与风格剪刀差（沪深 300 vs 中证 1000 20 日收益差）各取 250 日分位等权合成；保留独立指数趋势；
  2. 成交额：**先算三板 20 日均额，再取 250 日分位**；
  3. 涨跌家数：**有界 `上涨 / (上涨 + 下跌)`**（全平 `UNKNOWN`），旁列旧 `MKT-02`；
  4. 封板率与高度：可限价触板为分母（无触板 `UNKNOWN`），连板下界不冒充精确；
  5. 北向：`< 2024-08-19` 纳入净买入分位，`>= 2024-08-19` 剔除，**仅展示北向净流入，不展示北向成交占比**；
  6. 两融：`Δrzye`（融资余额变化，`SSE+SZSE` 先合再差分），仅入 `thermometer_full`。
  - **等权、ALG-26 四轴冻结与严格禁任意重权**：制度切换前（`< 2024-08-19`）`thermometer_eod` 5 维等权、`thermometer_full` 6 维等权；切换后（`>= 2024-08-19`）分别为 4 维、5 维等权；同一制度期内任一必要维度缺数时，总分置 `UNKNOWN`（如 80、60、40、未知不可给 60），页面展示已知分项；**四轴环境中的趋势轴与压力轴（2026-12-25 拍板确认）严格恢复并锁定 ALG-26 冻结公式**——趋势轴 `C > MA20 AND MA20 > MA20[t-5]`（与 `HS300/MA60 - 1` 温度计子维物理分离）、压力轴 `跌停数 / 可判定数` 且覆盖率 `>= 0.8`，与现役旧核 `market_indices.py` 100% Parity；同时 `m4_materializer` 必须真实接入 `hk_closed_dates` 区分港股休市停通与数据缺失；
- **R03 停牌估价出生篮子（2026-12-25 拍板 B 类登记）**：确认停牌 `<= 20` 日以 `MARKED_ESTIMATE` 出生时，`U0/H0` 动量占比按有效交易成员（剔除停牌成员）计算并保留 `has_suspended_birth_member=True` / 估价出生标记，避免仅因个别停牌股导致整篮子永久卡死 `UNKNOWN`；
- **观察池停牌日收益展示（2026-12-25 拍板）**：底层 `watch_daily_track` 在停牌日如实记停牌与 `hfq_close=NULL`（不伪造停牌价），但上层 `project_watch_record_as_of` 与前端在停牌日查看时沿用最近一个 `ACTUAL` 交易日收盘价展示累计观察收益与超额收益，并显式标注「停牌沿用上日（含最新实际交易日）」。
- **财报多期 PIT 面板与拆季**：
  - 按 `(ts_code, end_date, report_type='1')` 在 `pit_ann_date <= T` 下确定每期可见值（非全表一条首行）；缺失修订日或同日多条冲突修订标志显式标冲突，不靠字符串排序猜次序；
  - 流量拆季：Q1 用累计，Q2–Q4 减同年上一可比可得累计（不硬求两公告同日），缺中报禁把 Q3 累计当单季；TTM = 4 已知单季和 或 同口径本期累计 + 上年全年 - 上年同期；资产负债表禁求和；
  - 保留 `FUND_CHANGE`（变化方向、可比期、原值与异常解释）；快报用 `n_income` 与 `yoy_net_profit`（金额）重算，扭亏单列，零基数不可定义；**正基数业绩预告取区间下限 `>= 0.30` 命中高增长（0.29–0.50 不命中，0.30–0.50 恰命中），同公司同报告期同时有预告与快报时以快报优先**。
- **事件窗口统一口径**：净减持 90 日、折价大宗 30 日、回购 90 日均统一按**自然日（含当日）**。
- **改造 F-Score 9 项 / SUE / Sloan**：
  - **改造 F-Score**：1. `ROA_TTM > 0`（零不通过、平均资产非正未知）；2. `CFO_TTM > 0`（经营净流非现金净增加）；3. `ΔROA > 0`（持平不通过）；4. `CFO_TTM > 归母净利_TTM`（注明合并经营流与归母口径差、双负情形明确披露）；5. 资产负债率下降（总杠杆）；6. 流动比率上升（流动负债 0 未知、金融不套）；7. 经期间生效送转连乘还原后 `总股本 <= 上年同期 × 1.005`（送转不可证降级，回购抵消增发不解释为未融资）；8. `Δ毛利率_TTM > 0`；9. `Δ资产周转率_TTM > 0`。银行/非银依当时行业判 `NOT_APPLICABLE_FINANCIAL_SECTOR`（行业不明不默认工业）；全部适用项可算才给总分，缺项显示分项与原因。
  - **SUE**：统一固定单一利润口径（优先扣非归母，**严禁一期扣非一期归母混拼**）；`ΔQ(t) = Q(t) - Q(t-4)`，最早需 `t-12` 单季；`std(ΔQ[t-8..t-1], ddof=1)` 不含当期 `t`，分母 `max(std, 0.05 * median(|ΔQ|))`，8 差全零分母为 0 必置 `UNKNOWN`；横排截尾仅用同可见截面，保留原值与截尾值；明示按披露事件或交易日维持及陈旧天数。
  - **Sloan 应计**：`(TTM 归母净利 - TTM 经营净现金流) / 平均总资产`，注明归母与合并现金流边界；值大表示利润相对现金偏高（**质量因子方向为负**）；金融业不适用。

---

## 5. 五波段调度（Wave 0–4）、断档日更、跨年更新与单源缺日补齐

- **顺序防死锁与逐源独立推进**：`W0_PREOPEN`（09:05，晚开机不伪造不死等）→ `W1` 先取 `daily` 再执行 `W0_EOD_VERIFY` 裁决盘中停复牌 → `adj_factor / daily_basic / sw_industry_members`（各源应有池独立，不统一减停牌）→ 达 `CORE_READY`；18:00 指数由 `wave_source_status` 持续追踪（即使 `W1=READY` 扫描仍发现单项未齐）→ 齐后亮 `thermometer_eod`；`W2`（20:30 资金/北向/榜单、21:05 大宗独立点亮，不阻塞 `W4`）→ `W4`（21:00 公告域按自然日扫过周末 + 按股域固定批次续拉 + 周六 20% 游标轮询）→ `W3`（次晨 09:05 拉 T 日两融，全必需源齐升 `ALL_READY` 与 `thermometer_full`）。W4 晚于 W3 时允许温度计先就绪。
- **断档日更、跨年更新与单源某交易日缺失支持（正常使用必保）**：
  - **断档日更与跨年连续推进**：自动扫描上次已完成交易日至最新交易日之间的所有断档日（含跨年/长假），按官方日历升序逐日补齐与递推，确保跨年 Parquet 分区、除权、停牌除权及 D0/D1/D2/R03/涨停跨年状态连续不断链，结果与连续日更一致；
  - **单源某交易日缺失自动补齐**：通过 `wave_source_status` 按 `(trade_date, wave_code, source_name)` 追踪行情、指数、资金流、龙虎榜、大宗、两融、公告等缺口日；某日单源缺失或失败不阻塞其他波段，后续日更/重跑自动定向补拉缺失交易日的该来源并触发受影响下游重算，无缺口来源不重复拉取；
- **W2/W4 北京时间发布截止窗门禁（2026-12-25 拍板硬化）**：针对当日交易日 `td == today_shanghai()`，在对应源官方发布截止时间之前（W2 资金/北向/榜单 `20:30`、大宗 `21:05`；W4 公告 `21:00`；W3 两融次交易日 `09:05`）接口返回空表时，**一律记为 `WAIT_SOURCE_READY` 并严禁清空同日已有数据或提前焊死为 `LEGALLY_EMPTY`**；仅超过截止窗后确认为空方允许记 `LEGALLY_EMPTY`；
- **全量 5 年初始化分段短锁与断点协议（2026-12-25 拍板硬化）**：严禁在单个 `publish_lock_guard` 长事务内连续数小时执行网络采集与反复重写整年分区；5 年全量采集须经 `BackfillRunner` 无长锁分片落 `_inbox` + 防休眠 + 协作式取消 + 配额挂起 + 短锁批量合桶，`index_daily` 按日期区间一次拉取（禁按 8 指数×1,700 日逐日轮询），Stage 2 实测须在 `stock.job_runs` 统一写入 `job_kind = 'STAGE2_SHORT_WINDOW'` 并经物理自洽与下游核心非空门禁检验；
- **共享测试库零污染红线（2026-12-25 拍板硬化）**：外置测试脚本严禁直接对共享 `stock_a_v2` 执行 `DELETE FROM stock.active_snapshot` 或遗留合成未来日期水印（如 `2090-*`）；含 PG 写入的集成测试必须采用独立可回滚事务或受控句柄恢复并异连接核验零残留。

---

## 6. DuckDB 只读 API 精确契约（19 个正式路由 + 1 预留后置）

- **跨组件一致性与提示七态**：所有响应带 `snapshot_seq` 与 `trade_date`；前端切换日期/视图使用 `AbortController` / 请求序号丢弃过期异步响应，同屏检测 `snapshot_seq` 变化即轻刷；区分空湖、非交易日、未完成、合法空、无权、未知、未到期七态。
- **逐路由关键补强**（原 §6.2 20 行中，`/api/v2/export/daily-brief` 依用户确认**后置至后续扩展期**，其余 19 路由全部闭合）：
  1. `/api/v2/catalog`：空湖可达初始化，返回历史可选日与各域覆盖（区分交易日与核心已完成日）；
  2. `/api/v2/status`：返回日级总态 + `wave_source_status` 逐源迟到/失权/合法零明细；查看历史日不返今日态；
  3. `/api/v2/stocks/resolve`：处理纯码歧义、历史别名、退市 `T` 码、`.BJ`、指数同名，展示 `T` 日有效名与旧码映射；
  4. `/api/v2/market/overview`：消费 `market_thermometer` + `sector_daily_metrics` + 变化事件投影 + `limit_events` + `limit_board_coverage_day` + `top_list_inst` + `forecast_express`；
  5. `/api/v2/stocks/screen`（POST）：按 `trade_date` 截断筛选；补全白名单（D0/D1/D2 条件、主力资金/两融、F-Score/SUE/Sloan、已注册通用因子）；排序默认 `priority_v1`，`enhanced_v2` 标候选实验列；同截面稳定并列排序与分页总数；`gn_code` 严限 `latest && observed_date == latest`；
  6. `/api/v2/stock/kline`：日周月 `sessions` 计量清晰，返回 `MA5/10/20/60` + `ATR20` + `prior_high20` + D1 支撑锚、`period_status` 与 `period_integrity`；
  7. `/api/v2/stock/profile`：联查/离线投影补齐最新日 GN（历史排除）、历史改名、制度原因、信号锚与各维度有效截至日；
  8. `/api/v2/stock/tab`：统一 `name=fund|finance|chips`，与主屏同一查看时刻严格防穿越，核限额/排序/分页；
  9. `/api/v2/limit-up/board`：除汇总外支持股票/事件下钻详情、历史观察、共性分解、ST 切换、失效原因与期限参数（1..30）；
  10. `/api/v2/sectors/board`：支持 L1/L2/L3 层级、轮动历史、冻结成员、进出对照与指定股 LOO 下钻；
  11. `/api/v2/watch-pool`：按 `watch_id` 精确定位（禁按股误删多策略），支持 `POST .../exit`、每日笔记写入/历史截断读取与 `DELETE ...?mode=undo`（按实际操作日限当日）；
  12. `/api/v2/diagnostics/lineage`：基于落盘质量证据投影（不直查 `raw/`），显示缺口、单位转换、资格与排除步骤；
  13. `/api/v2/assets/backup` & `/restore`：仅导用户不可再生资产，验 `watch_id` 重映射、冲突、回滚与排 Token；
  14. `/api/v2/backtest/run`：支持引用预计算合法因子（解决 AST 250 窗无法表达 1250/1320 问题），单次交互与批次优化分离，10s 超时中止并释放底层资源；
  15. `/api/v2/factors`：除列表外支持覆盖度、方向、缺因、试验历史（`factor_experiments`）、对比与确认晋级动作；
  16. `/api/v2/watchlist`：区分自选与观察池，换组/取消收藏不删跟踪；
  17. `/api/v2/initialize/status` & `/run`：首次完整/续传/只补缺/小样本复用，不让用户选内部表；
  18. `/api/v2/jobs/runs` & `/trigger`：自动识别已发布项、计划预览、重试、取消待重试、跨重启恢复与手动补缺；
  19. `/api/v2/diagnostics`：显示当前库名、数据截止、分域缺口、未成熟、可重试与可用空间，首屏不重扫全湖。
- **8 个原有查询动作在 V2 现有页面与路由中的归宿（合并展示，不增菜单或新服务）**：`formal-focus` → 持续观察页系统发现区；`source-observation-segments` → 持续观察时间轴；`formal-observations` & `formal-benchmarks-m5` → 系统事件详情与匹配对照区；`formal-structure-events` → 个股 K 线结构与事件联查；`formal-cohort` / `cohort-keys` / `fep-baseline` → 回测页旧事件统计与条件对照区（由 `/api/v2/watch-pool`、`/api/v2/stock/kline`、`/api/v2/backtest/run` 对应子接口或参数承接）。

---

## 7. 旧业务 39 阶段（+`BUSINESS_RESET`）与 31 旧源码单元逐项迁移裁决

### 7.1 `data_jobs_errors.py:551–592` 全部 40 项唯一覆盖总表（消除 38 vs 39 矛盾）

| 行 | 旧阶段 | 处置裁决 | V2 落点与通过条件 |
| :-: | :--- | :--- | :--- |
| 552 | `BUSINESS_RESET` | 退役旧入口 | 由空湖初始化、定向重算与可恢复个人资产替代，禁触老库 |
| 553 | `SOURCE_BAOSTOCK_PRICES` | 换源保语义 | RAW+静态HFQ，除权消除机械跳空（保留真实涨跌，如前日 RAW 10/因子 1、次日因子 2 时 RAW 5.25 得 +5%），错漏走区间重刷/重初始化 |
| 554 | `SOURCE_BAOSTOCK_UNIVERSE` | 换源补身份 | 按当日重建上市/暂停/退市/更名与换码，禁拿今日 L 池代历史 |
| 555 | `SOURCE_BAOSTOCK_MARKET_INDICES` | 换源保独立 | 8 指数独立时间轴与剪刀差，缺一不连坐单股 |
| 556 | `FUND_QUARTER` | 合并采集 | 保旧 6 表 26 列单季/累计/年度与公布日，核更正前后 |
| 557 | `FUND_CHANGE` | **保留变化事实** | 保留变化方向、可比期、原值变动与独立深研候选，F-Score 不可替代 |
| 558 | `FUND_VALUATION` | 合并估值 | 区分日频估值与财报披露、经营流与现金净增加额异号，5 年分位用中秩 |
| 559 | `SOURCE_SECTOR_MEMBERS` | 换源缩范围 | 申万 L1/L2/L3 PIT，TDX GN 仅当日展示，历史永久撤出 |
| 560 | `PRICE_LIMITS` | 替换输入 | 权威 `stk_limit`+制度日历，覆盖 44%/退整/2026-07-06 ST 10%，退役前逐例对账 |
| 561 | `LIMIT_UP_LADDER` | 保留 | 触/封/一字/炸板各谓词，左截尾仅标下界，缺日不可变精确 |
| 562 | `LIMIT_RESEARCH_EVENTS` | 保留事件 | 冻结出生、前置形态、制度、原日行业与资格；双 ST 口径对照 |
| 563 | `LIMIT_RESEARCH_DAY` | 保留日观察 | 一股多事件独立事件年龄，交易日历推进 1..30 逐日状态 |
| 564 | `LIMIT_RESEARCH_OUTCOME` | 保留独立期限 | 各期限独立成熟（第 2 日到期可看而第 3 日未到期），窄事件×期限或路径重建 |
| 565 | `LIMIT_COMMONALITY` | 保留并分层 | 行业×制度×ST 先算期望与覆盖再合并，保新增/延续/离开/迁移与重复触发，修名录外污染 |
| 566 | `CROSS_SECTION` | 保留 | 全池中秩 RPS5/20 及 1/3 日变化、相对市场；新 60/120 不替短窗 |
| 567 | `MARKET_BREADTH` | 保留 | `MKT-02` `t` 与 `t-3` 共同可评估池正收益差，新股不改共同池 |
| 568 | `CORE_PROFILE` | 保留并补字段 | 全池合法证券可读日周月位置/压缩/参与/损伤/原因，不只留入围股 |
| 569 | `MARKET_PARTICIPATION` | 保留 | 保留自身历史基线与覆盖，成交额分位不可替代 |
| 570 | `MARKET_INDICES_ENV` | 并入市场页 | 趋势/宽度/参与/压力四轴及 2 日滞后完整输出，与温度计旁列 |
| 571 | `D0_D1` | 拆有时序内核 | 先旧锚推进/新锚生成再事件应用；保四场景多命中、父峰、所有锚与三层资格 |
| 572 | `STATIC_RESEARCH` | 合并生产 | 保留全池原始/诊断/正式资格差异、未入选原因与演化前态 |
| 573 | `FOCUS_FORMAL` | 合并展示 | 每日系统自动发现独立于手工点选，复跑无新增不计二次首次 |
| 574 | `FOCUS_RESEARCH_CONTEXT` | 保留解释 | 入组详情挂原时点触发/前态/结构/风险，后续变动另列当前解释 |
| 575 | `SECTOR_PULSE` | 合并方法 | 对照源层脉冲与 R03 出生条件，等价共算，独有原因不丢 |
| 576 | `R03_SECTOR_NATIVE` | 保留 | 各指标独立有效池(≥5且≥80%)、Wilson、调整 Seed 宽度、浓度与三档资格 |
| 577 | `SECTOR_TRANSITION` | 合并变化投影 | 分类修订/成员变化/价格变化三分离，无可比前日不算新增 |
| 578 | `R03_SECTOR_ROTATION` | 保留有序状态 | 冻结两基准与三留存集合、10 步转移状态机，支持无损续算 |
| 579 | `R03_SECTOR_OVERLAP` | 退旧主题含义 | 互斥 L2 下取消旧 GN 主题聚簇，仅保成员冲突审计诊断 |
| 580 | `SECTOR_FOLLOWUP` | 保留效果 | 按出生冻结篮子跟踪后继表现，后期调入股不改旧事件结果 |
| 581 | `R03_SECTOR_LOO` | 保留改输入 | 逐股全相关日期剔除重算中位数/覆盖/排名/浓度/宽度，下沉日截面 |
| 582 | `D2_LIFECYCLE` | 保留 | 旧周期与新事件两遍推进，12 步行为测试全覆，修 CORE 死锁 |
| 583 | `FORWARD_PATH` | 保留与仿真分离 | 保留 T0 收盘基准绝对收益/MFE/MAE/收盘回撤，不拿 T+1 交易替代 |
| 584 | `COHORT_STATS` | 合并按需查询 | 只要正负组别/未知/成熟分母可还原，取消日更物化 |
| 585 | `FORMAL_FOCUS` | 保留正式变更 | 首次/持续/退出/重入/主选变化独立于用户观察，另存活跃周期不宣告全退 |
| 586 | `FORMAL_COHORT` | 保留规则身份 | 7 股+6 板共 13 条规则逐条重建 TRUE/FALSE/UNKNOWN，保未命中组供 M5 |
| 587 | `FORMAL_BENCHMARK_M5` | 保留对照内核 | 规则 FALSE 且安全门通过、同板/ST/主行业，比较目标与对照的 `|ΔRPS20| ≤ 10pp`、`|\Delta pos60| ≤ 0.20` 与金额比 `[0.5, 2]`（非对照自身 RPS≤10），距离排至多 5 只（`<3` 仅诊断），标行业换源 |
| 588 | `FORMAL_STRUCTURE_EVENTS` | 保留首事件 | 原锚下首次触及/确认/破坏，同日优先 `INVALIDATED > EXPIRED > EXITED` |
| 589 | `FEP_BASELINE` | **保留（工作项 30 按需）** | 保留 3 种入口（`ENTRY / DAILY_LANDMARK / REENTRY`）× 4 种条件（`ALL / B_FIXED_POSITIVE / B_FIXED_NON_POSITIVE / B_FIXED_UNKNOWN`）日期平权统计，按需计算不入日更 |
| 590 | `OBSERVATION_SEGMENTS` | 保留时间段 | 连续真/已证退出后真/未知间断/左截尾独立造例，不靠当前 ACTIVE 反推 |
| 591 | `RPS_PULSE_GROUPS` | **替代取消旧阶段** | 前端零消费且旧概念分组撤出；`daily_cross_section` 保留 RPS 变化与板块关系输入，由 `backtest_engine` 按需条件分组统计替代 |

### 7.2 自研核心数值、规则与 31 个旧源码单元归属索引
1. **D0 四条独立验收线**：`LAUNCH_CONFIRM`（超严格前 20 收盘高点/CLV≥0.60/金额比≥1.20/排冲高回落、冻结 PHC20）；`RECOVERY_TURN`（R5/R20 竞争，两真取 R20，R20 未知不降 R5）；`STRONG_PULLBACK`（旧父峰 3%–12% 回撤、R²≥0.40、缩量≤0.85、20/10 会话边界、保多父结论）；`TREND_CONTINUE`（依赖原始 LOO 确认，不读今日最终板块 D2）。多命中全保留，原始真假/正式准入/今日应用三层分记。
2. **D1 十类结构**：`IMPULSE_BODY`、`IMPULSE_LOW`（独立成锚）、`BREAKOUT_PLATFORM`、`PIVOT_LOW/HIGH`（右二确认、阻力不加分）、`RANGE_FLOOR/CEILING`、`GAP_ZONE`（回补与破线分判）、`DYNAMIC_MA5/MA20`（出生线与观察线分离）。创建当日可见、次日可测，0.25 触及/0.5 浅破/1.5 硬破，连续触及算一段。
3. **D2 P16 12 步行为与五维量价风险 R1–R11**：12 步覆盖前日校验、等号破线、CORE 恢复 vs FORMAL 禁复活（B 类）、全天停牌保有效、真缺暂停、新父未知不污染旧 FORMAL、资格上下界、Core 损伤限资格、升即时/降连二、第 10 无改善日退出（+3pp 归零）、按最远未成熟期限跟踪、先结旧再应用新。量价五维（P/E/I/W/A，A 含 3 严重+4 中度冲击）按 R1–R11 顺序枚举合并未知上下界，**与基本面五维排雷灯物理分离**。Priority/Radar（首页板块 ≤ 15、个股 ≤ 30）/Near-Miss（硬门通过、单软谓词失败保差值与容差）全部保原序。
4. **R03 与涨停共性 9 条硬边界**：有效池 ≥ 5 且 ≥ 80%；Wilson z=1.96 下界；逐股 LOO 全相关日期剔除；确认停牌 `quote_age <= 20` 估价出生标 `MARKED_ESTIMATE`（20/21 两侧验，真缺永不估）；冻结篮子两基准与三留存；10 步 Rotation（第 6 次首次接受仍失败、再加速不换篮子）；L2 互斥取消旧主题聚簇；分制度涨停期望 `Σ n(g,b)×K(b)/N(b)` 与剔 ST 重算；同家数不同成员的跨日新增/延续/离开追踪。
5. **13 条正式规则（7 股 6 板）最低回放凭据**：`STOCK_{SEED,WARM,CONFIRMED,D0_LAUNCH_CONFIRM,D0_RECOVERY_TURN,D0_STRONG_PULLBACK,D0_TREND_CONTINUE}` 与 `SECTOR_{PREWATCH,WARM,CONFIRMED_RAW}`、`ROTATION_{ACCEPTED,EXPANDING,REACCELERATING}` 逐条保留正负样本与配对反例，支撑 M5（≤5 对照、<3 仅诊断、ITT 与清洁子集分离）、Forward（T0 收盘基准）与 FEP（日期等权）。
6. **31 个旧源码单元逐项归属实施计划工作项**：
   - **07–08**：`core.py`、`profile.py`、`cross_section.py`、`sources/baostock/turnover.py`、`fundamental.py`（估值中秩归 07/21）；
   - **10–14**：`limit_up_ladder.py`(10)、`limit_research.py`(11)、`sector_native.py`(12/24)、`sector_rotation.py` & `sector_overlap.py`(13)、`limit_commonality.py`(14)；
   - **15–18**：`d0_launch_raw.py` / `d0_pb_continue.py` / `d0_price_facts.py` / `d0_prior_observation.py` / `d0_shape_comparison.py` / `admission.py`(15)、`breakout.py` / `structure.py` / `d1_impulse.py`(16)、`state.py`(17)、`risk.py` / `priority_radar.py`(18)；
   - **20–24**：`fundamental.py`(20–21)、`source_market_breadth.py` / `market_indices.py` / `domain/market_presentation.py`(24)；
   - **26 & 30**：`entry_history/history_timeline.py`(26/30)、`domain/formal_structure_events.py` / `domain/formal_cohort_registration.py` / `domain/formal_forward_benchmarks.py` / `source_fep_baseline.py`(30)。

---

## 8. 动态因子体系（202 项 + V4 全覆盖）、中性化修正与回测裁判

### 8.1 声明式因子注册表硬化（`pro_v2/factors/registry.py`）
1. **双正交分类**：来源 `category`（`PROPRIETARY / PUBLIC_486 / FUND_CHIP_2000 / V4_PROMOTED / AI_CANDIDATE`）与研究阶段 `stage`（`DRAFT / VERIFIED / SHADOW / PRODUCTION / RETIRED`）严格分列。
2. **完整窗口与可见性推导**：
   - 窗口类型覆盖 `TECH_ACTUAL_R1`、`CROSS_SESSION_R1`、`D0_SESSION_R2`、`FISCAL_QUARTER`、`CALENDAR_DAYS`、`EVENT_WINDOW`、`CROSS_SECTION`，拒绝环依赖并明示必需前置期；
   - **修正 `max(wave_rank)` 缺陷**：不用波段编号比大小（W4 21:00 可用而 W3 次晨 09:05 才可用），改为取**每项输入事实实际可见时刻 `available_at` 的最大值**，并保留依赖集合与观测覆盖；
   - **细化复权 PIT 标记**：不将所有复权因子一刀切标 `NON_PIT`，区分为「当时已冻结数值」「时间表假设重建」「后验修订」，允许何种回测由最弱证据决定；TDX GN 严禁入任何因子；
   - 变更传播：父公式或中性化变动沿依赖图自动失效至所有子因子与消费者；入观察池时同步冻结当时触发因子名称与入池理由。
3. **「行业/规模中性化」三处反例修正**（页面避免称完整商业风险模型）：
   - **稀疏零膨胀**：如 1,000 股中 998 个 0、1 个 1、1 个 2，MAD 与 1%/99% 分位均为 0；截尾后必须复查有效数、方差与秩，退化截面标 `DEGENERATE_SECTION`，稀疏事件优先做事件对照；
   - **行业小组与规模正交**：申万 L1 `n_ind < 5` 并入 `OTHER` 后若仍不足则停用该组或单列全市场参考；行业未知严禁混入任意行业；**同时控制行业与规模时，必须将因子与 `log(circ_mv)` 在同行业同权重下分别去均值再回归，或做一次联合加权回归**（先去行业再回归原规模会重引行业暴露）；
   - **权重核算**：明确 `sqrt(circ_mv)` 用于回归、标准化或二者；校验 WLS 矩阵接口是否对权重自动平方，验证行业残差加权和与规模加权内积趋零。

### 8.2 动态因子分期扩展与去重策略（用户拍板）
- **目录分母透明**：Tushare `doc_id=486` 页首标 301 项，公开正文可识别具名公式 **202 项**（Alpha101 31 / Growth 15 / Liquidity 35 / Momentum 20 / Quality 59 / Reversal 3 / Risk 25 / Size 3 / Value 11），缺公开公式明细的 **99 项**显式标注 `FORMULA_UNAVAILABLE` 单列缺口（绝不瞎猜公式补齐）；
- **M6 先交付框架与代表项，202 公开因子按需扩展**：M6 验收完成声明式因子框架、代表性核心因子、`AGY_V4` / `Astra V4` 适配与回测闭环上线；其余 202 公开因子作为后续按需扩展池分批补齐（不强绑进 M6 上线门槛）。建立语义去重映射表时须先验公式等价——**`yoy_roe`（相对增速）与 `delta_roe`（绝对差值）公式不同会改变排名，必须独立注册不去重**（ROA 同理），按组件白名单放行；
- **分批核验与按需物化**：按路径标签（`价`行情、`指`指数回归、`财`公告时点财务、`核`口径待核如 `alpha101_25/101` 齐次性、`fcf_to_market` 必须用 `n_cashflow_act - stot_out_inv_act`、`长`750–1320 日长窗需 1,321 价点）分批核验；仅持久化生效/在研因子，避免 15.65 GB 稠密膨胀。

### 8.3 回测裁判 15 项严格规格与自动研究闭环（`backtest_engine.py`）
1. **15 项裁判硬规则**：① 决策日 `T` 与可见时刻分离（周末补录禁回填周五 17:20）；② 事件分母守恒（原始/重复/合规/成交/未成交/未卖/成熟/终止）；③ `T+1` 开盘 RAW 限价拒买（不看盘中最低价，明示开盘价代理假设）；④ 基于此前可知成交额的容量与交易单位/零股/费后现金约束（禁拿买入日收盘额算开盘股数）；⑤ `H=1` 为 `T+1` 开买→`T+2` 收卖（`H=5` 为 `T+6`），与旧 Forward `T+5` 明确分列；⑥ 跌停/停牌顺延占用仓位资金，右端未到期单列；⑦ 公司行为：数量费用走 RAW、连续表现用同基 HFQ，逐笔派息不重复计复权，退市 0 残值为压力假设（缺行情/暂停不归零）；⑧ `2023-08-28` 按实际卖出日切印花税（`0.1% → 0.05%`）+ 佣金 5 元低消/滑点/双倍成本；⑨ 完整组合会计（初始现金/目标权重/最大持仓/开平顺序/净值=现金+持仓市值/**T+2 收盘卖款不可供 T+2 开盘买**）；⑩ 四类基准（同池等权/同板同市值/M5 旧控制组/宽指，披露价格指数股息差）；⑪ 按**实际结算或标签可知日**切分样本外（防连续跌停跨期泄漏）；⑫ 按决策日聚合 + 报告 `H-1` 与更长 HAC 带宽敏感性、日期分块重抽、非重叠相位（禁拿 `√240` 当实测膨胀倍）；⑬ 1,250 会话/240 周期仅约 5 个不重叠段，允许并输出「证据不足」；⑭ 交互单次（10s 超时中止释资源）与批量优化（队列任务）分离，不挤占日更；⑮ 必备逐日手算基准（零费零滑点会计例：1,000 现金买 100 股×10→次日收 11 权益 1,100；开启最低 5 元佣金与 100 股单位时，1,000 拒买、1,005 可买且买后现金 0、收 11 权益 1,100；卖出 100×11 扣卖佣 5 与 0.05% 印花税到账 1,094.45，买佣不重复扣；开涨停拒买；收跌停顺延到 9；卖前新信号不提前复用资金）。
2. **自动发现/验证/持续优化 7 步流程**：显式目标与预算 → 白名单算子与未来截断不变性校验 → 逐窗训练防泄漏与重叠事件分组隔离 → 验证期单次留出 + 多重检验校正 + `factor_experiments` 全记录 → 同裁判增量对比（原模型/加一/去一/基准/双倍成本）→ 通过后入影子观察、人工确认晋级 → 按新输入或标签成熟增量触发（无变更不重跑 5 年）。
3. **`AGY_V4 / Astra V4` 七项硬核验**：① 8 指数挂牌/共同会话/6 位纯码防冲突；② `pcfNcfTTM` 用 `n_incr_cash_cash_equ` 统一元单位，与经营净流/汇率影响三组对照；③ 除权日三前收盘（交易所参考/昨真收/昨连续）与总流通换手小数对照；④ 6 表 26 列逐列映射与 2018→2022 初最多 16 完整季的 21 季降级声明；⑤ `pub_offset_days` 映射到首个可交易决策点（测周五/长假/盘后更正）；⑥ `ma120/250` 与闭合/局部周月逐日先比缺值集再比误差；⑦ Astra 额外日历/复权/`CAP20` 行业代理标探索标签，严禁入严格组；先同源比策略，再同策略比换源。
