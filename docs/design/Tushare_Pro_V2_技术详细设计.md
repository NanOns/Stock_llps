# Stock A｜Tushare Pro 2000 积分全量升级与百倍提速重构 技术详细设计（FINAL V2.3）

> **文档状态**：FINAL V2.4（`READY_FOR_CODING`｜已完成独立红队审计与 2026-12-23 线上独立审计 01–12 项全量闭环修订｜独立新库 `stock_a_v2`，8 张原生无前缀表）  
> **适用范围**：`feat/tushare-pro-v2` 独立分支（独立新项目模式：独立新建 PG 库 `stock_a_v2` + 全新 Parquet 湖，100% 不碰 `dev` 与老库 `stock_a`）  
> **技术栈**：Python 3.12+、`tushare`、`polars`、`numba`、`duckdb 1.5.5`、`pyarrow 24.0.0`、PostgreSQL 16（轻量状态库）、原生 ES Module 前端 `web/product/`

---

## 1. 架构总览与代码目录瘦身设计

### 1.1 双引擎职责与物理隔离原则
- **Parquet 原始层（`G:/Stock_A_Data/lake/raw/`，ZSTD）**：仅由采集器写入、Polars 计算引擎只读（`fundamentals/` 与 `chips/` 按 `ts_code` 哈希拆 **16 分桶**消除 55 批写放大）；**HTTP API / DuckDB 严禁直读 `raw/`**，彻底杜绝 Windows 读写文件锁冲突。
- **Parquet 不可变派生快照层（`G:/Stock_A_Data/lake/derived/snapshots/v_<ts>_<seq6>_<rand6>/`）**：包含全部基础维表镜像 `dims/`、派生特征表与按年分区的 API 专用个股明细 `symbol_details/`（全部按 `(ts_code, ...)` 排序 + 小 RowGroup 随快照一同经 `safe_hardlink_or_copy` 硬链接或生成，规避 NTFS `WinError 1142` 1,023 硬链接上限）；日常稳态总磁盘占用 **~8.0–10.0 GB（含 `raw/`、`w1_core_freeze` 与按年分区后的同日宽限快照），全量重建峰值 ≤ 13 GB**。
- **配置路径铁律**：数据湖根路径从 `config/runtime.defaults.json` 的 `pro_v2.lake_root` 显式读取（默认 `G:/Stock_A_Data/lake`），严禁硬编码盘符；启动时强校验 `_staging` 与 `snapshots` 同盘。
- **Polars + Numba 计算引擎**：全市场向量化离线与增量计算（按年分批流式构建，峰值内存控在 **≤ 2.5 GB**；5 年滚动估值分位用 Numba 并行滑窗，单日增量用单点向量比较 **< 150 ms**）。
- **DuckDB 进程级全局唯一纯内存实例 + 游标池（防内存乘数 OOM，彻底取消 `.duckdb` 单文件数据库）**：严禁创建持久化 `.duckdb` 数据库文件；**HTTP API 进程内仅维护全局唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4`、显式 `SET memory_limit='6GB'` 与 `SET temp_directory='G:/codex_tmp/duckdb_spill/<pid>'`，不使用 DuckDB 1.5 已失效的 `enable_object_cache` 参数），并发请求统一通过 `main_con.cursor()` 派生只读游标共享同一 Buffer Pool（杜绝 8 独立连接 × 6 GB = 48 GB 击穿物理内存）**；启动与退出按 `<pid>` 清理本进程及超时（>24h 且 PID 不存在）的孤儿 spill 目录。单次 HTTP 请求锁定同一快照目录并向 **PG 读租约表 `pro_v2_snapshot_leases`** 登记/续约 TTL 60s（彻底消除独立 CLI 发布 GC 误删 HTTP 读者未打开文件的跨进程崩溃），外部工具只读查看遇回收冲突自动跳过下轮重试。
- **可视化查看与完整资产备份**：每次快照发布由 `schemas.py` 唯一位掩码字典动态生成并通过 `.tmp.<uuid> + os.replace` 原子更新 `G:/Stock_A_Data/lake/latest_views.sql`（自动创建指向当前活跃快照各表的临时 `VIEW` 及展开位图的中文/布尔可读语义视图 `v_cross_section_readable`），供 DataGrip/DBeaver 首次载入及快照换代后刷新浏览（同日最终成批快照宽限保留，防止查数中途报错）；完整备份覆盖 **`G:/Stock_A_Data/lake/raw/`（~1.3–2.0 GB）+ `G:/Stock_A_Data/lake/derived/w1_core_freeze/`（17:20 不可变核心决策断面）+ 独立新 PG 库 `stock_a_v2` 全部 8 张表（含自选股、观察池、复盘笔记、退出记录 `< 60 MB`）+ `config/`（含 `private/` 秘钥）+ 自定义因子源码 `factors/`**，`derived/snapshots/` 派生层可随时重建无需备份；另支持多机同步 `.json` 轻量资产包导出/导入。
- **PostgreSQL 独立新库（`127.0.0.1:5432/stock_a_v2`，100% 物理隔离老库 `stock_a`）**：仅存放 **7 张业务/观察池表 + 1 张跨进程读租约运行表 `pro_v2_snapshot_leases`（共 8 张 `< 60 MB`）** + `pg_advisory_lock` 全局发布串行锁，迁移独立从 `0001_pro_v2_init.sql` 起算，彻底摆脱老库 `stock_a` 的 `migration_ledger / identity.py / binding.py` 校验耦合，随时无损切回 `dev` 或生产 `28765`。
- **依赖许可边界**：`polars` 核心库采用宽松开源 **MIT 协议**（商业化仅限云端 Polars Cloud），底层持久化全部为开放标准 Parquet，无厂商锁定与后续收费风险。

### 1.2 新模块目录结构（遵循 `AGENTS.md` A04 单文件 ≤ 3,000 行，职责清晰，取消僵化总行数配额）

```text
src/stock_a/pro_v2/
├── config.py                  # 路径（强制同盘校验）、31接口白名单、波段计划与Token读取（~250行）
├── client/
│   ├── rate_limiter.py        # 令牌桶限流（180次/分）+ 指数退避重试 + 防截断强制分页（~280行）
│   ├── tushare_fetcher.py     # 31个2000积分接口统一拉取器 + 单位标准化 + 复合键去重（~950行）
│   └── backfill_runner.py     # 5年全量断点续传CLI + Wave 4 扩展回看+周末轮询兜底（~600行）
├── lake/
│   ├── schemas.py             # PyArrow/Polars 强类型Schema（Float64/Categorical/位图）（~650行）
│   ├── snapshot_manager.py    # pg_advisory_lock串行发布、safe_hardlink_or_copy复用、PG读租约+_trash安全GC、latest_views.sql（~560行）
│   └── duckdb_reader.py       # 进程唯一DuckDB(:memory:)+游标池、PG租约锁快照、动态T日QFQ缩放与周/月聚合（~780行）
├── compute/
│   ├── price_features.py      # 静态HFQ特征引擎（Core/Profile：bar_state/三管道特征/ATR[t-1]/RPS/ma120/250）（~620行）
│   ├── rolling_percentiles.py # Numba并行滑窗5年估值分位(防跨8年穿窗) + 单日单点向量增量（<150ms）（~260行）
│   ├── d0_d1_structure.py     # Stock A自研D0启动/回踩/延续 + D1十种支撑结构与中阳锚点向量化承接（~850行）
│   ├── d2_priority_core.py    # D2 P16纯Python多Episode两遍Reducer(修CORE死锁) + P17/P18风险上下界/Priority/Near-Miss（~950行）
│   ├── limit_commonality_engine.py # 权威stk_limit四态/3历史制度 + limit_research + limit_commonality(修名录外污染)（~780行）
│   ├── sector_r03_engine.py   # 申万PIT L2主战层 R03(Wilson/10步Rotation停牌兼容出生/Overlap/逐股真LOO)（~750行）
│   ├── money_and_chips.py     # 主力净流入/北向双轨(含休市停通)/两融 + 龙虎榜1D/3D/股东/质押/大宗五维排雷与催化（~640行）
│   ├── fundamentals_pit.py    # 严格PIT财报宽表(update_flag DESC) + Piotroski F-Score / SUE / Sloan应计（~720行）
│   ├── market_thermometer.py  # eod/full双轨温度计 + MKT-02宽度 + 四轴环境 + 按年流式日截面物化（~560行）
│   ├── watch_tracker.py       # 观察池持续跟踪监控（FEP/Focus：HFQ复权收益/最大回撤/正交双状态轴，<50ms）（~450行）
│   └── backtest_engine.py     # AST白名单解析 + Polars实时回测(T+1/退市0/分段印花税/M5_R1/Newey-West HAC)（~850行）
├── factors/
│   ├── registry.py            # 声明式因子注册表(DAG传递校验/spec_hash8/Barra防MAD=0/doc_id=486黑名单)（~650行）
│   └── v4_adapter.py          # AGY_V4与Astra V4只读数据集适配器(7项契约对齐，零TDX污染)（~620行）
├── scheduler/
│   ├── wave_orchestrator.py   # Wave 0双阶段–4调度器、Gap Detector、传播图增量合并与PG水印提交（~820行）
│   └── pg_state.py            # 轻量PG 8表DDL迁移与读写(含pro_v2_snapshot_leases)（~480行）
└── api/
    ├── router.py              # 精简HTTP路由(含DELETE撤销、观察池/回测/因子/血缘与TDX历史拦截)（~760行）
    └── serializers.py         # 严格双坐标、T日锚定与PIT状态JSON投影（~380行）
```
核心新代码总量 **~14,500 行**（24 个核心模块估算加总 14,760 行，控在 15,000 行上限内，单文件均 ≤ 1,000 行；**严守 `A17`：验收脚本 `verify_pro_v2.py` 置于外置目录 `G:/codex_tmp/test_temp/Stock A/`，严禁落入 `src/` 或入 Git**）。

### 1.3 全湖统一规范与合规前提（防三方格式撕裂与拦截）
1. **唯一规范代码键 `ts_code`**：全湖所有 Parquet 表统一使用后缀式 `ts_code`（`000001.SZ` / `600000.SH` / `430047.BJ`）。本地 TDX GN 解析器入湖（`raw/tdx_gn_members.parquet`）前强制将前缀式 `SZ.000001` 转为 `000001.SZ`；API 路由提供统一 `normalize_ts_code()` 兼容 `000001.SZ` / `SZ.000001` / 6 位纯码，响应同时返回 `ts_code` 与纯 6 位 `code`；前端 `web/product/core/format.js` 同步兼容前后缀并放行 `.BJ`。
2. **强类型日期（严禁日期字符串）**：全湖所有日期列（含 `trade_date`/`in_date`/`out_date`/`start_date`/`end_date`/`pit_ann_date`/`ex_date`）强制使用 **`pa.date32()`**（哨兵日 `datetime.date(9999, 12, 31)`），彻底消除 `YYYYMMDD` vs `YYYY-MM-DD` 字典序错乱；HTTP 入参/出参统一 ISO `YYYY-MM-DD`（路由兼容 `YYYYMMDD` 转 `date`）。
3. **百分比单位全湖统一为小数（`ratio`）**：Tushare 原生百分数字段（`pct_chg`、`turnover_rate_f`、`roe`、`pledge_ratio`、`change_ratio` 等）入湖清洗时**一律 `/ 100.0` 转为小数比例**（如 `10.02% → 0.1002`），与现役 `web/product/core/format.js:formatPercent()` 100% 对齐，杜绝前端放大 100 倍。
4. **零 `NaN`/`Inf` 铁律**：Polars 写出 Parquet 前与 `serializers.py` 输出前强制执行 `.fill_nan(None)` 并替换 `±Inf` 为 `None`，独立 `_send_v2_json()` 启用 `allow_nan=False`。
5. **同端口零侵入挂载、启动库校验与前端隔离**：在 `preview_http.py` 的 `do_GET` / `do_POST` / `do_DELETE` 入口，先复用本机 Host、来源、方法、内容类型与请求体大小校验，再按 `/api/v2/` 前缀直通分发至 `pro_v2.api.router`，走独立 `_send_v2_json()`（绕开现役 `_send_json()` 的 PG 装饰器与旧白名单），满足 `index.html` CSP `connect-src 'self'`。服务启动脚本强校验当前 PG 库名确为 `stock_a_v2`（严防连错老库），默认遵守 `A03`（DEV 固定 `28766`，停旧启新切换；并行对照须用户另行授权独立端口与工作树）；前端 `localStorage` 键一律加前缀 `stock_a_v2_*`（防与 `dev` 分支同源互串）。
6. **分支首提交合规同步**：`feat/tushare-pro-v2` 首个 Commit 同步提交：① 该分支 `AGENTS.md` R15 草案（授权独立新库 `stock_a_v2`、Tushare 2000 档 + 东财公开席位补充及 Parquet+DuckDB 双引擎）；② 独立新库初始化迁移 `migrations_v2/0001_pro_v2_init.sql`；③ 更新 `config/runtime.defaults.json` 的 `pro_v2` 独立库连接与湖路径配置，密钥仅存 `config/private/tushare.credentials.json`（不入 Git）。

### 1.4 独立新库从 0 构建与旧代码成建制退役清单
- **独立新项目物理隔离策略**：
  - **数据与 PG 库完全从 0 干净构建**：Parquet 湖由 Tushare 2000 档从 0 拉取（日线/复权/指数自 `2021-01-04` 起预热，财报三表与指标提前至 **`2018-01-01`** 起保障 `2022-01-04` 起 SUE 8 季同比满窗，首次全量断点拉取预计 **5.0–5.8 小时**）；PG 使用全新独立库 **`stock_a_v2`**（7 张业务表 + 1 张跨进程读租约运行表 = 8 张 `< 60 MB`），可按需从老库 `stock_a` 只读拷贝用户自选股与导入活跃 Focus（标 `LEGACY_IMPORTED`），并可选用现有 4 机 5 年 BS 缓存对 50 只代表股出具跨源口径差异对照报告；
  - **零碰 `dev` 与老库 `stock_a`**：老库与 `dev` 分支原封不动保留，随时无损回切，无需任何跨版本迁移兼容 hack。
- **代码清理基本原则（删工程泥潭、留自研灵魂）**：`dev` 分支完整保留全部现役代码（~29.7 万行）作为对照；`feat/tushare-pro-v2` 绝不新旧叠加污染，实行**「新底座验通即成建制删除已被替代的 22 万行工程泥潭，同时将 Stock A 核心自研算法纯核完整向量化迁入 `pro_v2/compute/`」**。
- **明确保留、前端 8 处真实对接断点与分批实施防死锁顺序**：
  - **Batch 0 前置授权与建库（防非超管权限死锁）**：非超管 `stock_a` 禁止 `CREATE DATABASE/SCHEMA`——开工第一步须由超管手工执行 `CREATE DATABASE stock_a_v2; \c stock_a_v2; CREATE SCHEMA stock AUTHORIZATION stock_a;`，随后再由 `stock_a` 执行 `migrations_v2/0001_pro_v2_init.sql`；同时 `preview_http.py` 适配 `stock_a_v2` 启动校验分支（绕开老库 `migration 127/133` 自检）。
  - **Batch 1 探针与空湖底座**：写最小 `config.py + rate_limiter.py` → 立即跑 **T1 账号 31 接口实测探针** → 确认 `top_inst/express` 后编码 `tushare_fetcher.py + schemas.py（含 0 行占位生成器）+ pg_state.py + snapshot_manager.py`。
  - **Batch 2 黄金闭环与 Parity**：核心计算核通过 **Parity Harness（400×400 + 20×1500）** 后启用 `wave_orchestrator` 产出 `w1_core_freeze` → 解锁 `/api/v2/stocks/screen (AS_OF_1720)`、观察池监控与 `backtest_engine`。
  - **Batch 3 前端 `web/product/` 必改 8 处断点与退场**：① `preview_http.py` 补 **`do_DELETE`** 且 `api.js:375` `requestWrite` 放开 HTTP method；② `api.js` 增 `snapshot_seq` 监听失效与非 `ALL_READY` `15_000 ms` TTL；③ **`price-chart.js:449` 修复 `Math.abs(active.pctChange) > 0.5` 启发式猜单位 Bug（V2 强传 `alreadyPercent: false`，防新股涨 85% 误显 `0.85%`！）**；④ `format.js:176-179` `displayStockCode` 扩展剥离 `.SH/.SZ/.BJ` 后缀；⑤ `chart-adapters.js:202-205` `adaptPeriodBars` 透传后端 DuckDB 周/月 `ma5/10/20/60`（不再写死 `null`）；⑥ `date-context.js` 与 `app.js` 切换消费 `/api/v2/catalog` 与 `/api/v2/status`（支持 `LAKE_UNINITIALIZED` 引导跳转 `#/initialize`）；⑦ `state.js:8` 与 `pages/limit-up/page.js:32` 的 `localStorage` 键加 `stock_a_v2_` 前缀；⑧ `index.html:50` `#/catalysts` 初期标建设中，全站 `/api/preview/*`（4 处）与 `/api/product/*` + `/api/source-symbol/*`（9 页）**全部替换并经 T6 1920×1080 浏览器验收后**再一次性注销退场旧路由与 22 万行旧泥潭。
- **明确成建制删除的旧工程泥潭（随阶段验收分批清除）**：
  1. **采集与除权换基旧链（~1.5 万行）**：`baostock_daily_*.py`、`baostock_local_qfq.py`、`baostock_exdiv_rebase.py`、`baostock_market_day.py`、`sources/local_cache_*.py`、`research/exdiv_rebase_classifier.py`、`research/price_limits.py`、`research/raw_periods.py`；
  2. **巨型协调器与任务恢复旧链（~3.2 万行）**：`data_jobs.py`（12.6k 行）及全部 `data_jobs_*.py`、`r04_formal_coordinator.py`、`d2_formal_lifecycle.py`、`d2_downstream_projections.py`、`trading_day_resolver.py`；
  3. **旧 PG 行存 60+ 表胶水与固定规则离线回测（~18 万行）**：`storage/postgres/` 下旧研究表 Writer/Reader、`pg_price_profiles.py`、`r03_formal_sector.py`、`formal_cohort.py`、`formal_benchmark_m5.py`、`source_*` 应用层 PG 编排文件（其内含的自研算法灵魂已在 `pro_v2/compute/{d0_d1_structure,d2_priority_core,limit_commonality_engine,sector_r03_engine}.py` 中向量化重实现）。

---

## 2. Tushare Pro 2000 积分 31 接口契约与防截断/去重策略

| # | 域 | 接口名 | 拉取维度 | 单次上限 | 防截断与日常增量策略 | 官方更新时间 | 单位/去重/清洗规则 |
| :-: | :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| 1 | 日历 | `trade_cal` | 按年 | 6,000 | 全量按年拉 | 静态/年初 | `exchange='SSE'`，`is_open=1` |
| 2 | 名录 | `stock_basic` | 按状态 | 6,000 | **`L`/`D`/`P` 三态分拉合并**（达 5,500 告警分页兜底） | 盘前 08:40 | 保留退市股；`is_bj = ts_code.endswith('.BJ')`；配套 `dims/security_alias_map` 维护吸并/重新上市/北交所 `920` 换码稳定 `canonical_security_id` |
| 3 | 更名/ST | `namechange` | 按年/全量 | 6,000 | 按年分片；日常盘前增量 | 盘前 08:40 | 按 `(ts_code, start_date DESC, ann_date DESC)` 裁剪同日重叠为严格左闭右开 `[start_date, next_start_date)`；空 `end_date` 填 `9999-12-31`；独立正则分离 `is_st`（`ST/*ST/SST/S*ST/G*ST/PT`）与 `is_delisting_period`（`退$/^退市`） |
| 4 | 财报日历 | `disclosure_date` | 按季度/日 | **6,000** | **Wave 4 驱动**：扫 `[T-7d, T]` `actual_date/pre_date/modify_date` 并集；逼近上限走 `offset/limit` 分页防截断 | 盘后滚动 | 配合周末低速 20% 轮询兜底捕获财报更正/重述 |
| 5 | 日线 | `daily` | 按 `trade_date` | 6,000 | 单日 ≤ 5,500，触及 ≥ 5,700 报错 | **15:30–16:30** | **`vol*100` 转股、`amount*1000` 转元**；停牌日缺行 |
| 6 | 复权 | `adj_factor` | 按 `trade_date` | 6,000 | 单日全市场 | **15:30–16:30** | 永久存原始因子，供静态 HFQ 与动态 `T` 日 QFQ |
| 7 | 估值 | `daily_basic` | 按 `trade_date` | 6,000 | 单日全市场 | **16:00–17:00** | `total_mv`/`circ_mv` 万元×10000 转元 |
| 8 | 指数 | `index_daily` | 按 `ts_code` | 6,000 | **8 大核心指数**自 `2021-01-04` 按年拉 | **16:00–18:00** | **`399317.SZ`（国证A指，兼容 `AGY_V4/Astra V4` 强校验）** / 沪深300 / 中证500 / 中证1000 / 上证 / 深证 / 创业板 / 科创50；逐指数核齐 |
| 9 | 涨跌停 | `stk_limit` | 按 `trade_date` | **5,800** | 单日全市场，**显式传 `fields` 含 `pre_close`** | **09:00 左右** | 区分真实 `NO_PRICE_LIMIT` 与漏行 `LIMIT_DATA_MISSING` |
| 10 | 停复牌 | `suspend_d` | 按 `trade_date` | **5,000** | `suspend_type IN ('S','R')` | **09:05 `W0_PREOPEN` + 17:15 `W0_EOD_VERIFY` 强制复核** | 去重键 `(ts_code, trade_date, suspend_type, suspend_timing)`；**强制 `daily` 存在性优先裁决**：有合法 `daily`（`vol>0`）且见 `suspend_d` 必判 `ACTUAL + is_intraday_suspend=True`，严禁覆盖成全天停牌 |
| 11 | 资金流 | `moneyflow` | 按 `trade_date` | 6,000 | 单日全市场 | **18:30–19:00** | **主力净流入 = `((buy_lg_amount+buy_elg_amount)-(sell_lg_amount+sell_elg_amount))*10000`**（元）；占比分母用 `GREATEST(daily.amount, mf_total)` 且 `vol==0` 置 `NULL`，防出现 `>100%` 畸形比例 |
| 12 | 北向 | `moneyflow_hsgt` | 按区间 | **300** | **每 180 天分片拉** | **18:30–19:00** | 区分 **港股休市停通日（`hsgt_channel_closed`，不入 250 日分母）** 与 **2024-08-19 政策停披日**（净买停更，成交总额单列不混换） |
| 13 | 两融总 | `margin` | 按 `trade_date` | 6,000 | T+1 09:05 后拉 T 日 | **次日 08:30–09:05** | 沪深两市两融汇总 |
| 14 | 两融明细 | `margin_detail` | 按 `trade_date` | 6,000 | T+1 09:05 后拉 T 日（含周五延迟重试） | **次日 08:30–09:05** | 个股融资余额/买入/偿还 |
| 15 | 龙虎榜 | `top_list` | 按 `trade_date` | 6,000 | 单日全市场 | **20:00 左右** | 上榜个股汇总、净买入与异动原因 |
| 16 | 龙虎机构 | `top_inst`（2000 档 100% 原生） | 按 `trade_date` | 6,000 | **T1 实测 100% 原生有权**，彻底取消 `akshare` 爬虫依赖 | **20:00 左右** | **显式区分 `board_span`（`1D` vs `3D`）**：当日净买仅算 `1D`（防双算），多日净买剔重叠 `3D`；同 `reason` 下多条 `'机构专用'` 附 `seq_no` 全保留严禁按名称去重 |
| 17 | 申万分类 | `index_classify` | 全量 | 2,000 | `src='SW2021'` L1/L2/L3 分拉 | 静态/季更 | 申万 2021 一/二/三级目录 |
| 18 | 申万成分 | `index_member_all` | 按 `l1_code` + `is_new` | **2,000** | **显式分拉 `is_new='Y'` 与 `is_new='N'` 合并**，触顶 2000 按 L2/L3 拆片 | 盘后滚动 | 完整保留历史退出成员；空 `out_date` 填 `9999-12-31` |
| 19–21 | 财务三表 | `income` / `balancesheet` / `cashflow` | **按 `ts_code`** | 2,000 | **首次统一提前至 `2018-01-01` 按股续传**（保 `2022-01-04` 起 SUE 8 季同比满窗）；日常 Wave 4 定向+周末兜底 | 盘后滚动 | `report_type='1'`；复合去重键 `(ts_code, end_date, pit_ann_date, update_flag)`；**PIT 取首行必排 `update_flag DESC`**；`cashflow` 强转保留 `n_incr_cash_cash_equ`（供 V4 `pcfNcfTTM`）与 `n_cashflow_act` |
| 22 | 财务指标 | `fina_indicator` | **按 `ts_code` + 时间窗** | **100** | 按 `[2018-01-01..today]` 拆双时间窗拉；任何接口触上限 `90%`（如 `>=90` 行）强制 `end_date` 二分拆窗防静默截断 | 盘后滚动 | 复合去重键 `(ts_code, end_date, ann_date)`（官方表不含 `f_ann_date/update_flag`）；仅对显式百分数列白名单 `/ 100.0` |
| 23 | 分红除权 | `dividend` | 按 `ts_code` / `ann_date` | 2,000 | 首次按股拉取自 **`2020-01-01`（或全量）**起保 2022 F-Score 第 7 项上年同期送转还原；日常按 `ann_date`/`ex_date` | 盘后滚动 | 区分预案/实施公告/除权；已实施须 `coalesce(imp_ann_date, ex_date) <= T` |
| 24–25 | 预告/快报 | `forecast` / `express` | `forecast` 按 `ann_date`（≤3500）；`express` 按 `ann_date` | **3,500** / 2,000 | T1 实测支持按公告日全市场查询 | 盘后滚动 | `forecast` 去重键 `(ts_code, end_date, pit_ann_date, type)`（官方无 `update_flag`，禁以固定零充当更正证据）；百分数 `/ 100.0`；`express` 基于 `n_income` 与上年 `yoy_net_profit` 重算增速（扭亏单列） |
| 26 | 股东户数 | `stk_holdernumber` | 按 `ann_date` | 3,000 | 按月分片/日常按日 | 盘后滚动 | `ann_date <= T` 后按 **`end_date DESC`** 排序 |
| 27 | 十大流通 | `top10_floatholders` | **按 `ts_code`** | 2,000 | 首次按股拉；日常同 Wave 4 定向+周末兜底 | 盘后滚动 | 复合去重键 `(ts_code, end_date, ann_date, holder_name)` |
| 28 | 增减持 | `stk_holdertrade` | 按 `ann_date` | 3,000 | 按月分片/日常按日 | 盘后滚动 | 明确增减方向（`DE - IN`）与同日已标准化流通股本 **`float_share`** 分母（不可证则标 `UNKNOWN`，禁误用总股本）；`change_ratio / 100.0` 转小数 |
| 29 | 股权质押 | `pledge_stat` | 首次按 `ts_code` / 日常按周快照 | **1,000** | 首次按股防 offset 截断；本周缺行除非有清零证据或全市场周快照证实已解押，否则标末次已知日期与本期未知 | 周更/盘后 | 仅有截止日 `end_date` 无公告日，历史回看标 **`NON_PIT_END_DATE`** |
| 30 | 回购 | `repurchase` | 按 `ann_date` | 2,000 | 按季分片/日常按日 | 盘后滚动 | 正向催化标签 |
| 31 | 大宗交易 | `block_trade` | 按 `trade_date` | **1,000** | 达上限按 `ts_code` 前缀拆片；**严禁 `anti_join`！按 `trade_date` 整日完整拉齐后锁内先删后插整日替换（保留 `row_seq` 防合法同笔误删或重跑翻倍）** | **21:00 左右** | 量=万股、额=万元；折价率 = `1.0 - (price / raw_daily.close)` |

---

## 3. Parquet 数据湖布局、RowGroup 优化与 Windows 零锁发布机制

### 3.1 目录拓扑与显式排序/RowGroup 契约（全部位于同盘 `G:/Stock_A_Data/lake/`）
```text
G:/Stock_A_Data/lake/
├── raw/                                       # 仅写入器与Polars可见，API严禁直连！写入用 .tmp.<uuid> + 退避 os.replace
│   ├── {trade_cal,stock_basic,namechange,sw_industry_classify,sw_industry_members,tdx_gn_members,disclosure_date,moneyflow_hsgt}.parquet
│   ├── {daily,adj_factor,daily_basic,index_daily,stk_limit,suspend_d,moneyflow,margin,margin_detail,top_list,top_inst,block_trade}/year=YYYY/part.parquet
│   ├── fundamentals/{income,balancesheet,cashflow,fina_indicator,dividend,forecast,express}/bucket=00..15/part.parquet   # 16哈希分桶消55批写放大
│   └── chips/{holdernumber,top10_floatholders,holdertrade,pledge_stat,repurchase}/bucket=00..15/part.parquet
└── derived/
    ├── snapshots/
    │   └── v_<YYYYMMDD_HHMMSS>_<seq6>_<rand6>/    # 唯一命名防同秒撞名；历史未脏年份走 safe_hardlink_or_copy（规避 NTFS WinError 1142 1,023上限）
    │       ├── dims/                                  # 基础维表镜像（<15MB），API/DuckDB 100% 物理绝缘 raw/
    │       │   └── {trade_cal,stock_basic,security_alias_map,namechange,sw_industry_classify,sw_industry_members}.parquet   # 彻底移除 TDX GN，防历史快照/回测误读穿帮
    │       ├── price_features_by_sym/year=YYYY/part.parquet   # Float64 RAW+HFQ+bar_state/missing_cumsum+三条管道特征(含d0_*与hfq_atr20_prev), sort(ts_code,trade_date), row_group=25_000 -> 单股5年 <15ms
    │       ├── daily_cross_section/year=YYYY/part.parquet     # sort(trade_date,ts_code), row_group=15_000; 含RPS5/20及1/3日变化、PS_TTM、限价、ma_bull、逐股真LOO、risk上/下界、improvement_age三态、双换手列 -> 单日筛选 <50ms
    │       ├── d2_episode_state/year=YYYY/part.parquet        # D2多Episode并行存活谱系(episode_id/parent/anchor/invalidation_line/age/reentry)，跨年不断链
    │       ├── r03_frozen_baskets/year=YYYY/part.parquet      # R03未结束事件真实冻结成员篮子与双基准，避免随成员变更重算历史
    │       ├── limit_events/year=YYYY/part.parquet            # 按年分区，含ST、NO_PRICE_LIMIT、LIMIT_DATA_MISSING、历史制度与前置形态/1-30日成熟结果(历史切日自动隐藏T后成熟值)
    │       ├── limit_board_coverage_day.parquet               # 每日各板别含ST与不含ST双口径N_r/K_r/st_limit_up_count/excluded_st/touched_not_closed汇总
    │       ├── sector_daily_metrics/year=YYYY/part.parquet    # 按年分区，申万PIT板块Native/Qual/Rotation/Overlap/涨停共性期望与Lift双口径/跨日演化/资金流；逐股真LOO存daily_cross_section
    │       ├── tdx_gn_today_only.parquet                      # 仅存最新交易日当日TDX GN参考（绑定observed_date，严禁历史日读取）
    │       ├── market_thermometer.parquet                     # 5年仅~1,200行，含eod/full双轨总分、MKT-02宽度、四轴复合环境与分项就绪态
    │       └── symbol_details/                                # API专用个股明细镜像，时序大表按 year=YYYY 分区消除 5-12s 单日增量重写放大！
    │           ├── {moneyflow_margin,top_list_inst,block_trade,top10}/year=YYYY/part.parquet
    │           └── {fundamentals_pit,dividend,forecast_express,holdernumber,holdertrade,pledge,repurchase}.parquet   # pledge 存全历史周快照(含消失已解押股显式0行)，查询按 end_date<=T 取最新并核10日有效期
    ├── w1_core_freeze/year=YYYY/trade_date=YYYY-MM-DD.parquet # W1 达 CORE_READY 永久冻结的 17:20 全市场完整截面（按日独立小文件零写放大；存在即禁覆写）
    ├── _trash/                                                # 延迟 GC 删除前先原子 rename 移入此区，杜绝原地半删污染并发读者
    ├── _inbox/                                                # 各波段并发拉取临时收件箱，由唯一写者在发布锁内原子合并进raw/
    └── _staging/                                              # 与snapshots强制同盘，启动/发布后自动GC孤儿目录
```

### 3.2 不可变快照、冷启动占位与 `dirty_years` 增量合并协议
1. **锁外拉取进 `_inbox` + 锁内唯一写者合并（杜绝并发覆盖 `raw/` 与 Lost Update）**：
   - 各波段先在锁外将 Tushare 拉取结果写入各自独立临时区 `lake/_inbox/<job_id>/`（绝不锁外直接覆写同一年度 `raw/`）；
   - 获取 PG **`pg_advisory_lock(PRO_V2_PUBLISH_LOCK)`** 后，唯一写者在锁内原子合并 `raw/`、读取最新 `active_snapshot_dir` 作父基线、按列所有权与依赖传播增量构建新快照，并在同一 PG 事务内切换 `active_snapshot`、更新水印与观察池记录；
2. **冷启动空态与 0 行强类型占位（杜绝 DuckDB `IO Error` 500）**：
   - 无有效 `active_snapshot_dir` 时返回明确空态 `200 { ok: true, initialized: false, state: "LAKE_UNINITIALIZED" }`；
   - 任何快照发布时，若某域尚未拉取，按 `schemas.py` 自动写入 0 行空 Parquet 占位文件（结构占位绝不替代 PG 水印中的真实业务就绪态）。
3. **按数据域依赖传播图精确推算受影响窗口（含预热倒推、跨年续接与前向成熟补写）**：
   - **数据清洗红线（`sanitize_df`）**：0 行输入直接返回目标 0 行强类型空表（严禁凭空造 1 行全 NULL）；非空输入强校验必选业务键存在、非 NULL 且日期列无非法解析失败；
   - **预热倒推与跨年不丢状态**：按实际依赖倒推预热（例如 MA60 + 250 日分位至少需要 309 个有效交易日，不足则显式标明）；按年流式分批时跨年交界必须携带必要滑窗尾段、`d2_episode_state` 存活谱系与 `r03_frozen_baskets` 冻结篮子，状态机须比较完整内部状态收敛后方可停止重放；
   - **前向结果反向成熟补写**：`D` 日新 K 线须反向补写 `D-1..D-30`（含跨年上年末）尚未成熟的 `limit_events` 前向结果，且“信号时点冻结”与“后续结果成熟”物理分离（历史页面截止 `T` 隐藏 `T` 后成熟结果）；
   - **更正起点与依赖累计**：价格/复权更正按实际依赖窗口累计传播（如 20 日指标再入 250 日分位可达 `+268` 日），单股普通除权不触发全市场历史重算；估值分位更正触发该股至 `min(今天, +1250 ACTUAL 日)`；财报漏采或更正从**该项首次改变计算结果的可用日**（结合输出下界与实际依赖）起重建，纠正旧 `max(D_ann, prev_materialized)` 漏算，且 12 月才公告的更正绝不倒灌进 9 月；
   - **五年历史 PIT 与实盘 17:20 冻结**：历史回测统一以 Tushare Pro 各接口现行稳定提供时间为准（`PRO_SCHEDULE_REPLAY`），实盘 W1 达 `CORE_READY` 永久冻结当日 17:20 完整决策断面（`STRICT_LIVE_FREEZE`，含 `observed_at/ma_bull/rps5/rps20/sw_l2_loo_confirmed_raw/trigger_reason/rule_version`）；未受影响年份经 `safe_hardlink_or_copy` 零拷贝复用，写者进程在每次替换前校验 PG 锁活性。
4. **跨进程 PG 读租约保护、同日宽限与 `_trash/` 安全延迟 GC**：
   - 彻底废除纯进程内 `RefCount`；HTTP API 与独立 CLI 读者统一向 PG **`pro_v2_snapshot_leases(snapshot_dir, holder_pid, host, expires_at)`** 登记/续约 TTL 60s 读租约；
   - 旧快照先从可见范围摘除，**至少保留 2 代历史快照 + 仅对最终成批节点或与前代间隔 > 30 分钟的同日快照宽限保留至次一交易日（或发布满 24 小时）**，且无未过期 PG 存活租约时，**先原子 `rename` 移入 `_trash/` 再递归删除**（杜绝原地半删污染读者）；遇外部只读查看器占用报 `PermissionError` 时记录跳过、下轮重试回收。

### 3.3 轻量 PG 状态与监控库（7 张业务表 + 1 张读租约运行表 = 8 张 `< 60 MB`，零触碰老表）
1. `stock.pro_v2_wave_watermark`：`(trade_date, wave_code)` 主键，`wave_code IN ('W0_PREOPEN','W0_EOD_VERIFY','W1','W2','W3','W4')`，记录精确逐日波段状态、行数、`w4_coverage_ratio`、耗时与完成时间（`/api/v2/status` 严格查本表，绝不以全局最新日冒充历史日状态）。
2. `stock.pro_v2_active_snapshot`：单行表，仅存 `active_snapshot_dir` 与单调递增 `snapshot_seq`。
3. `stock.pro_v2_backfill_checkpoint`：`(domain, batch_window_id, shard_key)` 主键（Wave 4 锚定固定业务批次 `batch_window_id`，杜绝跨午夜 `wave4_date` 漂移作废），另存单股已采指纹 `(ts_code, report_period, source_ann_or_modify_date, fetched_at)` 跳过 7 天并集重复拉取；**严格仅在锁内原子合并进 `raw/` 成功后提交 checkpoint（防进程被杀清理 `_inbox` 丢数）**。
4. `stock.pro_v2_job_runs`：任务审计日志。
5. `stock.pro_v2_user_watchlist`：用户自选股配置（首次启动可从旧表只读导入）。
6. `stock.pro_v2_watch_pool`：观察池持续监控主表（升级保留原 FEP/Focus 监控），**幂等唯一业务键 `(ts_code, strategy_track, entry_source, entry_date, COALESCE(episode_id, ''))`**（不同来源允许共存、同日重复运行幂等）。记录 `watch_id`、`ts_code`、`episode_id?`、`strategy_track`（`D2_SHORT_MID` / 预留 `LONG_ACCUM_S1_S4`）、`entry_date`、`entry_source`（`SYSTEM_SCREEN` / `FACTOR_SIGNAL` / `AGY_V4` / `ASTRA_V4` / `MANUAL` / `LEGACY_IMPORTED`）、`entry_raw_close`（冻结真实入池价防除权跳价）、`entry_hfq_close`、`entry_reason`、`user_note`（每日复盘心得笔记）、**正交双状态轴：`watch_status`（`ACTIVE / EXITED / UNDONE`，`MANUAL` 手工轨道永不自动退出）与 `alert_flags / d2_state`（只读同步全市场 D2 与当日排雷，绝不反写全市场 D2）**、`exit_date`、`exit_hfq_close`、`exit_reason`。
7. `stock.pro_v2_watch_daily_track`：观察池每日自动跟踪记录，主键 `(watch_id, trade_date)`，每日 Wave 1/2 后 < 50 ms 更新持有交易日数（**严格用 `trade_cal` 算 `[entry_date, trade_date]` 日差，绝不 `+= 1`**）、HFQ 精确复权累计收益、最大浮盈/最大回撤、相对沪深 300 超额、当日排雷警报与资金异动。
8. `stock.pro_v2_snapshot_leases`：跨进程快照读租约表（`snapshot_dir`, `holder_pid`, `host`, `expires_at`），HTTP 服务与独立 CLI 读者共用，杜绝 CLI 发布者 GC 误删常驻读者正在使用的快照。

---

## 4. Polars + Numba 向量化计算引擎（内存 ≤ 2.5 GB，全量 ≤ 30s，增量 ≤ 2s）

### 4.1 静态 HFQ + 真实 RAW 双坐标底座（全 `Float64` 高精度，含停牌骨架行）
- **精度铁律（杜绝高价股与复权缩放 ULP 击穿 `1e-4`）**：价格（`raw_open/high/low/close`、`hfq_open/high/low/close`）、`adj_factor`、均线/ATR/prior_high、成交量/成交额/市值/估值指标**统一使用 `Float64`**（5 年仅增 ~200 MB，全湖仍 ≤ 2.3 GB）；代码/状态列用 `Categorical`，`risk_flags` / `positive_flags` 用 `UInt8` 位图。
- **双坐标显式保存**：`price_features_by_sym` 显式同时保留真实 `raw_open/high/low/close/vol/amount`（供 `coord=RAW` 无损直读至分，RAW 模式不叠加前复权均线）与静态 `hfq_open/high/low/close` 及 `hfq_ma5/10/20/60`、`hfq_atr20`、`hfq_prior_high20`。
- **全官方日历骨架 + 四态 `bar_state` + 三条物理隔离窗口管道（根治停牌/缺 Bar 混用与漏算 `D0_SESSION_R2`）**：
  1. `price_features_by_sym` 强制保留完整官方交易日历骨架，显式标注 **`bar_state IN ('ACTUAL', 'CONFIRMED_SUSPENSION', 'DATA_MISSING', 'PRE_LISTING')`** 及前缀和 `missing_cumsum`；严禁简单 `.filter(~is_suspended)` 混跳过 `DATA_MISSING`；
  2. **管道 A（`TECH_ACTUAL_R1`）**：仅对 `ACTUAL` 编号 `actual_idx` 计算 `hfq_ma5/10/20/60`、`hfq_atr20`（同时物化前态 **`hfq_atr20_prev`** 供 D1/观察线使用）、`hfq_prior_high20`，**`TR` 严格取相邻 `ACTUAL` 的 `hfq_close`（严禁拿 `stk_limit.pre_close * adj_factor` 混算）**；若窗口内 `missing_cumsum` 有增量（跨过任意 `DATA_MISSING`）强制置 `NULL/UNKNOWN`；再 `left_join` 回骨架并仅对指标列向确认停牌行 `ffill`；
  3. **管道 B（`CROSS_SESSION_R1`）**：直接在全官方日历骨架按固定偏移 `.shift(N)` 算 `ret1/3/5/20`（端点均须 `ACTUAL` 且中间无 `DATA_MISSING`）及 `vol5/20`（要求连续 `N+1` 个 `ACTUAL`）；
  4. **管道 C（`D0_SESSION_R2`）**：直接在全官方日历骨架按连续 `.rolling_mean(5/10/20)` 等独立产出 **`d0_ma5/10/20`、`d0_phc20`、`d0_phh20`、`d0_ols20_slope/r2`、`d0_liq20_median`、`d0_amr20`**（遇到任意非 `ACTUAL` 即自然阻断置 `NULL`，绝不拿跳停牌均线喂给 D0/D1！）；
  5. **数值精度、防并列拆散与防除零铁律**：`RAW` 价限价判定走 `Int64` 整数分（`round(raw * 100)`）；HFQ 关键有理数等号边界（如 `CLV >= 0.7`、`C-O >= Aprev`）使用精确 `Decimal(18, 6)` 或 `eps`-guarded 对账口径；RPS 横截面中秩排名对 `ret` 先按 `1e-9` 舍入分桶再 `.rank(method='average')` 防 `adj_factor` 尾差拆散涨停并列组；`ATR20` 判零阈值改用相对比例 **`hfq_atr20 > 1e-6 * hfq_close`**（杜绝浮点残余放大 `10^7`）；
  6. **停牌骨架与动态 `T` 日 QFQ 缩放**：停牌骨架行 `adj_factor` 优先取当日 `raw/adj_factor`（处理停牌期除权），OHLC 置 `NULL`；日常 Wave 1 增量从父快照取每股最近 **250 根 `ACTUAL` 行 + 连续日历尾段**拼接当日新行。API 动态缩放统一写 **`1.0 / NULLIF(adj_factor_t, 0)`**，若缺失合法 `adj_factor(T)` 显式降级返回 `COORD_SCALE_UNAVAILABLE` 而非静默返 `NULL` 或 `Inf`。

### 4.2 全量与增量严格对齐的「5 年滚动估值分位」算法
- **统一口径（修正跨 8 年穿窗 Bug）**：仅基于**非停牌实际成交日（`bar_state == 'ACTUAL'`）**的 `daily_basic`（`pe_ttm / pb / dv_ttm`）在 **`Float64`** 精度下计算；**必须先取最近 `W = 1250` 根非停牌交易日切片，再在切片内过滤 `val > 0 & is_not_null()` 计数并求分位**（严禁先过滤非空再 `tail(1250)`，否则亏损 3 年股票会越过亏损期翻出 7–8 年前老正 PE 穿窗！）；停牌日仅继承前值不向分母灌入重复行；**切片内有效正样本 `< 250` 日分位强制置 `NULL`**（前端标「样本不足1年」）。
- **5 年全量重算（Numba 并行滑窗）**：按 `ts_code` 传给 `@njit(parallel=True)`，20 核维护定长滑窗（`W = 1250`），600 万行 × 3 列实测 **1.5–3 秒**、内存 **< 500 MB**。
- **单日增量（Wave 1 单点向量比较，口径 100% 同构）**：从父快照提取各股最近 **`1249` 根 `ACTUAL` 交易行**拼接当前 `T` 日，再在窗内过滤正值非空做单点向量比较 `(hist <= cur).sum() / count`（有效正样本 `< 250` 置 `NULL`），耗时 **< 150 ms**！

### 4.3 按年分批流式构建（控全量重算峰值内存 ≤ 2.5 GB）
- 5 年全量重算 `daily_cross_section`（含停牌全骨架 ~650 万行，显式物化 `sw_l1_code/sw_l2_code`、`turnover_rate`（总流通，兼容 `turnover_pct60`）与 `turnover_rate_f`（自由流通）、**逐股真 LOO 结果**（`sw_l2_loo_confirmed_raw` / `r03_support_sector_code` / `r03_support_level` / `r03_loo_qual_tier`）、**P17 R2 有限域上下界 `risk_lower_bound / risk_upper_bound` 与 `improvement_age_status / improvement_age_sessions` 三态**、`risk_flags / risk_valid_mask`、`positive_flags / positive_valid_mask`、`bar_state`、`is_research_universe`；历史日严禁挂入 `gn_codes`）严格采用 **Year-by-Year Streaming**：每次仅加载 `[year-1_warmup .. year]` 构造单年 ~130 万行并落盘释放内存，峰值内存稳定在 **1.8–2.5 GB**（远低于 8 GB 红线）。

### 4.4 核心金融数学与边界防呆公式（零歧义）
- **上市首日与除零保护**：首日 `prev_c IS NULL` 时强制 `tr = NULL`（`ATR20 = SMA(TR, 20)` 从第 21 根有效 K 线起输出）；`bias20_atr` / `ma_slope20_atr` 分母强制 `when(hfq_atr20 > 1e-6 * hfq_close)` 否则 `NULL`（相对比例判零防大价股与浮点残余除零）。
- **周 / 月 K 线实时聚合（含均线，严守 A04）**：DuckDB 对单股 `price_features_by_sym` 截断 `trade_date <= T` 现场聚合（< 5ms）并一并计算周/月 `MA5/10/20/60`（后端计算，严禁前端自算产生残缺周 MA60），关联快照 `dims/trade_cal.parquet` 标 `is_closed = (period_end <= T)`，周中照常显示局部 K 线标 `UNFINISHED`。
- **涨跌停四态精确公式（严分真实不限价与来源漏行，覆盖历史制度变更）**：
  - 优先依据板别与官方制度变更日判定（**2023-04-10 前主板新股首日为 44% 限制而非不限价；退市整理首日/恢复上市首日/注册制前 5 日为真实 `NO_PRICE_LIMIT`；2026-07-06 起主板 ST 为 10% 限价，创业板/科创板维持 20%**）；若当日属有涨跌幅限制制度但 `stk_limit` 缺失或 `pre_close` 异常，标 **`LIMIT_DATA_MISSING`**（绝不与 `NO_PRICE_LIMIT` 混同），并落盘 `limit_board_coverage_day.parquet`（含 ST 与不含 ST 双口径汇总，页面默认含 ST 并提供不含 ST 筛选对比）；
  - 在有效限价且非全天停牌行上基于精确分值（`round(x * 100)` 整数分）判定：`is_limit_up`、`is_limit_down`、`is_broken_limit_up`、`is_one_word_up`（越界先判数据异常）；
  - `namechange` 空 `end_date` 填 `date(9999, 12, 31)`；全市场涨停共性与温度计默认过滤 `~is_bj`（沪深三板）。
- **四态风险/催化位图、双视图时点与快报口径修正**：
  - 为 `risk_flags` 与 `positive_flags` 各自配套 **`risk_valid_mask` / `positive_valid_mask`（`UInt8` 有效位图）**，严格区分四态（`valid=1&flag=1` 命中 / `valid=1&flag=0` 已核未命中 / `valid=0` 未知或待更新 / 北交所不适用），绝不把缺数冒充无风险；
- **17:20 当时可见冻结与周更质押有效期**：W1 达 `CORE_READY` 时将全市场完整 17:20 截面镜像（含当时已有 `daily_basic`/5 年分位、截至 17:20 已生效的 `risk/positive` 位图、申万 PIT、Core/Profile/D0/D1/D2/Priority V1/R03 LOO，仅 W2/W3/W4 晚到列留空或标待齐）不可变写入 **`lake/derived/w1_core_freeze/year=YYYY/trade_date=YYYY-MM-DD.parquet`**（按日独立小文件零写放大；**写入前强制查重，已存在 `trade_date` 拒绝覆写除非显式传 `--force-rebuild-w1`**）；观察池 `pro_v2_watch_pool` 入池时冻结 `entry_raw_close / entry_hfq_close`、入池理由与 17:20 特征快照，21:00 大宗折价与次晨两融只作后续预警，永不倒改原入池记录；回测引擎严格按指定 `decision_at` 仅读取当时可见列；`pledge_stat` 周更数据在最新 `end_date` 距 `T` ≤ 10 个自然日内标 `valid=1`（显式附 `pledge_end_date`），超期降为未知；`akshare` 东财席位补齐失败或限流时仅将机构明细标 `SOURCE_TEMPORARILY_UNAVAILABLE`，严禁阻塞 W2 `SENTIMENT_READY`。
  - 财报 PIT：取 `pit_ann_date = coalesce(f_ann_date, ann_date) <= T` 后按 **`(end_date DESC, pit_ann_date DESC, update_flag DESC)`** 取首行（严防同日错报 `0` 与更正 `1` 乱序取错旧版）；现金流异常警示须同报告期、同报表口径且三表均齐（缺表标未知）；
  - 首页业绩高增长清单：`forecast`（`type IN ('预增','略增','扭亏','续盈')` 且小数标准化 `p_change_min >= 0.30`）或 `express`（显式取 `yoy_dedu_np >= 0.30` 并与净利重算交叉核验，负基数/扭亏单列）；
  - 分红区分预案/实施公告/除权；`stk_holdertrade` 明确流通股分母与增减方向；`pledge_stat` 历史标 `NON_PIT_END_DATE`；`block_trade` 折价率 `1.0 - price / raw_close`；`moneyflow_hsgt` 按 `2024-08-19` 切分双轨温度计权重。

### 4.5 架构根治机制、Stock A 自研核心算法承接与公开算法公式（2000 档 100% 核验）
1. **根治「1 天日更变十几天」的两大数学与数据隔离铁律**：
   - **静态 HFQ 比例不变性**：除权只改变未来 `adj_factor`，过去任意日 `t < T` 的 `hfq_price(t)` 永不变更；所有跨日指标、RPS 排名、D0/D1/D2 形态、回测与观察池复权收益全部在 HFQ 上计算（数学严格等价于 QFQ），彻底消灭除权引发的历史级联重算。
   - **申万 PIT 历史区间 + TDX GN 物理隔离**：申万 2021 一/二/三级（`in_date <= T < out_date`）是历史回看、R03 板块研究、行业中性化与回测的**唯一合法行业分类**；本地 TDX GN 概念**物理锁定仅用于最新交易日当日展示/手工筛选**，任何历史日（`T < latest`）、R03、因子与回测强制排除（返回 `NOT_APPLICABLE_HISTORICAL_NON_PIT`），彻底消灭快照不对齐引发的级联失效。
2. **Stock A 自研核心算法体系完整承接（主干，向量化提速 + 新数据赋能）**：
   - **Core / Profile / Cross-Section**：保留严格 `actual bars`、`ATR20[t-1]` 前态防抬高、RPS 横截面与有序表达质量门；
   - **D0 / D1（`d0_d1_structure.py`）**：完整保留 `STRONG_PULLBACK`、`TREND_CONTINUE`、父峰评估、首日价格损伤与十种支撑结构（`IMPULSE_BODY / IMPULSE_LOW` 等原锚不变、观察线与失效线分离），HFQ 下零重锚并叠加 `moneyflow` 主力资金确认；
   - **D2 逐 Episode 状态机（P16）+ Priority V1 / Radar / Near-Miss（P17/P18）**：保留 P16 纯 Reducer 与防反向反馈红线，驱动观察池监控（`watch_tracker.py`）；P17 保留五维量价风险与 Near-Miss 解释，叠加基本面/筹码五维硬雷与正向催化加分；
   - **涨停共性与 R03 板块体系（`limit_commonality_engine.py` + `sector_r03_engine.py`）**：保留自研 `limit_commonality` 制度分层与跨日原子演化核、以及 `R03` 的 **Wilson 下界宽度 + 三档资格 + 冻结篮子 10 步 Rotation 状态机 + LOO 留一法防自身泄露**，输入切换为权威 `stk_limit` + 申万 PIT 历史行业 + 板块主力资金流；
   - **多指数剪刀差与 FEP 观察池基线**：多指数主趋势与风格剪刀差融入市场温度计；FEP 保留为观察池持续监控基线。
3. **空白新增维度的成熟公开算法公式（补充工具箱，拒绝重复造轮子，100% 落在 2000 档 31 接口内）**：
   - **截面预处理与标准化（Barra CNE5，详见 §9.2）**：`MAD > 1e-12` 走 MAD 去极值、`MAD <= 1e-12` 自动切 1%/99% Winsorize → 申万 PIT 一级行业中性化（`n_ind < 5` 合并入 `OTHER` 池；纯行业去均值可用 `.over()` 向量化，开启 `SW_L1_SIZE_PIT_MAD_ZSCORE` 市值正交化则做截面回归/正交投影）→ **`sqrt(circ_mv)` 温和加权与等权双列 Z-Score**；来源：`daily_basic` + `index_member_all`（2000 档 ✅）。
   - **财务质量与盈利拐点（Piotroski F-Score + SUE + Sloan 应计质量，详见 §9.2）**：排除申万金融股（`NOT_APPLICABLE_FINANCIAL_SECTOR`）；`F-Score` 统一 TTM + 平均总资产 + 除权还原第 7 项总股本；`SUE`（2018 起点、`[t-8, t-1]` 不含当期 `t` 防前视、稳健下限防尖峰）；`Sloan_Accrual` 分母取平均总资产 `(TA_t + TA_{t-4})/2`；来源：`income/balancesheet/cashflow/fina_indicator/dividend/forecast/express`（2000 档 ✅）。
   - **市场温度计（双独立命名 + 250 日滚动分位合成 + 保留现役 `MKT-02` 与四轴环境，严禁混池）**：① `thermometer_eod`（18:00 指数到齐即出，不含两融；`< 2024-08-19` 5 维，`>= 2024-08-19` 剔除北向净买按 4 维归一化）；② `thermometer_full`（次晨 09:05 两融齐备生成；`< 2024-08-19` 6 维，`>= 2024-08-19` 5 维归一化）。**同时旁列保留现役 `mkt02_breadth_delta3`（`mean(I(ret1_t>0)-I(ret1_{t-3}>0))`）与 `market_env_label`（`DEFENSIVE/EXPANSIVE/IMPROVING/MIXED` 四轴复合状态与 2 日滞后转换）**；来源：`index_daily/daily/stk_limit/margin/moneyflow_hsgt`（2000 档 ✅）。
   - **动态因子注册表与 `AGY_V4 / Astra V4` 闭环（`pro_v2/factors/`，详见 §9）**：
     - 声明式 `registry.py`（DAG 传递校验 + `DOC_486_BLOCKLIST` + `hfq_vwap`）独立物化至 `derived/snapshots/.../factors/<factor_id>__<spec_hash8>/year=YYYY/part.parquet`（纯算 0.2–1s，含 5 年中性化与写盘 3–15s）；
     - `v4_adapter.py` 向 `AGY_V4` 与 `Astra V4` 暴露统一只读 Parquet 数据集（7 项契约对齐、补齐 `399317.SZ` 与 `pcfNcfTTM`、严排 TDX GN），双倍成本样本外验证通过的优胜因子一键晋级进注册表与观察池自动入池监控。

---

## 5. 五波段调度（Wave 0–4）与容错闭合

| 波段 | 触发时间 | 拉取与增量合并内容 | 就绪探针与真实耗时 |
| :--- | :--- | :--- | :--- |
| **Wave 0** | **双阶段**：`W0_PREOPEN` **09:05** + `W0_EOD_VERIFY` **17:15 W1 前强制复核** | `stk_limit`、`suspend_d`、`stock_basic`、`namechange`、`trade_cal`（17:15 强制复核盘中临时停牌与补充限价，杜绝 09:05 早置 `READY` 架空复核） | 按预期证券集合双向差核齐，`W0_EOD_VERIFY=READY` 方允许 `CORE_READY`（~5s） |
| **Wave 1** | 交易日 **17:15**（指数 18:00 复探） | `daily`、`adj_factor`、`daily_basic`、`index_daily` → 依赖传播增量算 `T` 日 → `pg_advisory_lock` 内切快照并按日独立文件写入 `w1_core_freeze` | 预期集合双向差核齐 → 置 **`CORE_READY`**（指数到齐即亮 `thermometer_eod`，未齐时暂标待齐不阻塞主复盘） |
| **Wave 2** | 交易日 **20:30**（21:05 复探大宗） | **前置强校验 `W0_EOD_VERIFY` 与 `W1` 已就绪**；`moneyflow`、`moneyflow_hsgt`、`top_list`、`top_inst`（或东财非阻塞补齐）、`block_trade`（整日替换）→ 锁内回填资金/龙虎/大宗与按年分区 `symbol_details` | 各接口独立就绪探针全部达标 → 置 **`SENTIMENT_READY`** |
| **Wave 4** | 交易日 **21:00** + **每周六 09:00 20% 游标轮询** | 按固定批次 `batch_window_id` + 单股已采指纹跳过 7 天并集重复拉取；长尾分片异步追赶并单列 `w4_coverage_ratio`，不永久卡死核心交易复盘 | 平日 ~30s，4 月末高峰异步分片不阻塞主复盘 → 置 `W4=READY` |
| **Wave 3** | **T+1 09:05**（含周五延迟重试） | **前置强校验 `W0_EOD_VERIFY` 与 `W1` 已就绪**；拉取 T 日 `margin`、`margin_detail` → 锁内回填 T 日两融与 `thermometer_full` | 仅当 W0/W1/W2/W3/W4 必需依赖全齐 → T 日升格 **`ALL_READY`** |

### 5.2 数据断档自动探测、多日断档连补与部分源延迟容错协议
1. **启动期缺口自动探测（Gap Detector）**：
   - 每次日更（手动或定时）启动时，以 `dims/trade_cal`（`is_open=1`）对照 PG `pro_v2_wave_watermark`，扫描 `[watermark_floor, target_date]` 区间内所有缺失或 `status != 'READY'` 的 `(trade_date, wave_code)`，生成按交易日升序排列的待补队列，彻底杜绝漏跑日永久滞留半成品。
2. **多日断档（连续 `K` 个交易日未更）升序连补**：
   - **Wave 0 / Wave 1**：按缺口交易日升序 `[T_gap_1 .. T]` 逐日拉取并幂等写入 `raw/`；随后将全部缺口日合并为 `dirty_years = sorted({d.year for d in gap_dates})`，**按时间升序一次性连算**（保证连板天数、均线、ATR 与估值滑窗完全不断链），最终获取 `pg_advisory_lock` 原子发布一次新快照并批量落盘逐日水印；
   - **大断档内存护栏与防自动睡眠**：`backfill_runner.py` 与大断档连补运行期间调用 Windows API `SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)` 阻止系统自动睡眠（结束时恢复）；逐股大表按 **每 100 只股批量原子刷盘进 `_inbox` 并提交 `pro_v2_backfill_checkpoint`**，杜绝单股写放大与中途断网白跑；当单次断档 `K > 30` 个交易日时，自动切换至 Year-by-Year 流式重算通道，峰值内存稳控 ≤ 2.5 GB；
   - **手动日更后低频补探（默认受控）**：用户在 `daily` 页触发日更后，若当日存在 `WAIT_SOURCE_READY` 接口（如 18:00 指数或 21:05 大宗），前端/后台支持用户显式开启「本会话低频补探」或点击顶栏一键「续补缺口波段」。
   - **Wave 2 / Wave 3**：同样按缺口日升序补拉 `raw/`，锁内一次性回填全部缺口日的资金流/龙虎榜/大宗/两融列与 `symbol_details` 并批量更新逐日水印；
   - **Wave 4（财报/筹码）**：回看窗口从默认 `[T-7d, T]` 自动扩展为 `[min(last_w4_success_date, T-7d), T]`，确保多日断档或长假期间公告的财报零遗漏，且沿用固定批次键 `(batch_window_id, ts_code)` 单股级断点续传与已采指纹跳过重复拉取。
3. **单日部分源延迟或单股真实缺数容错**：
   - **上游部分接口未出齐**（如 17:15 时 `daily` 齐但 `daily_basic < 98%`）：保留已落盘的 `raw/daily`，PG 水印置 `WAIT_SOURCE_READY` 且**绝不发布残缺快照**（API 继续由上一健康快照服务）；下次重试仅补未达标接口，不重复拉已成功接口；
   - **单股真实缺数、合法零行告警与限流熔断**：全市场必出表（`daily/adj_factor/daily_basic`）按历史 `T` 日有效上市区间（`stock_basic(L/D/P)` 还原，严禁用今日 `L` 验收历史）减去确认全天停牌做双向集合差核验；`sw_industry_members` 纳入 W1 日常刷新依赖；稀疏事件表（`top_list/block_trade/suspend_d`）严格区分未到/已核无事件/失败/截断；`rate_limiter.py` 按 **每接口每日 100,000 次上限** + 落盘持久化 + **60s 滑动窗硬上限（≤ 180 次/60s）** 防突发碰线，并区分无权熔断/分钟频控/日配额挂起三态；单股无 `suspend_d` 且缺 `daily` 显式标 `DATA_MISSING` 不误判停牌。

---

## 6. DuckDB 只读 API 精确契约与自动化验收门禁

### 6.1 统一响应信封、异常处理与前端缓存协同
- **成功信封**：`{ "ok": true, "initialized": true, "snapshot_seq": int, "trade_date": "YYYY-MM-DD", "resolved_trade_date": "YYYY-MM-DD", "wave_state": "CORE_READY|SENTIMENT_READY|ALL_READY|WAIT_SOURCE_READY", "data": ... }`
- **错误信封**：`{ "ok": false, "code": "INVALID_TRADE_DATE|SYMBOL_NOT_FOUND|BAD_FILTER", "message": "..." }`
- **非交易日语义**：默认返回 `400 INVALID_TRADE_DATE`；若传 `align=prev` 自动对齐至最近官方交易日并在 `resolved_trade_date` 显式标明。
- **边界标的语义**：退市股在退市日后检索标 `listing_status="DELISTED"`；北交所 `.BJ` 标 `research_scope="OUTSIDE_FORMAL_POOL"`，缺失维度标 `NOT_APPLICABLE_FOR_BJ`。
- **前端缓存失效**：`web/product/core/api.js` 监听 `/api/v2/status` 返回的 `snapshot_seq`，一旦递增立即 `invalidateCache({ all: true })`；未达 `ALL_READY` 的当日响应 TTL 强制 `15_000 ms`。

### 6.2 完整 Endpoint 列表（零直读 `raw/`，首屏与深度 Tab 懒加载分离）

| Endpoint | 方法 | 核心参数 | 底层查询路径 | 性能目标 |
| :--- | :--- | :--- | :--- | ---: |
| `/api/v2/catalog` | GET | 无 | PG `pro_v2_wave_watermark` + 快照 `dims/trade_cal`（接管 `date-context.js`） | ≤ 15 ms |
| `/api/v2/status` | GET | `trade_date` | PG `pro_v2_wave_watermark(trade_date)` + `active_snapshot` | ≤ 10 ms |
| `/api/v2/stocks/resolve` | GET | `q`, `trade_date?` | 快照 `dims/stock_basic` + `dims/security_alias_map`（旧码搜新码跳转）+ `dims/namechange`（接管顶栏搜索，兼容前后缀与 `.BJ`） | ≤ 15 ms |
| `/api/v2/market/overview` | GET | `trade_date` | `market_thermometer` + `limit_events` + `limit_board_coverage_day` + `symbol_details/top_list_inst` + `symbol_details/forecast_express` + `dims/sw_industry_classify` | ≤ 30 ms |
| `/api/v2/stocks/screen` | POST | `view_mode=REBUILD\|AS_OF_1720`（默认 `AS_OF_1720` 防 21:00 后默认变脸）, `trade_date`, 白名单过滤（`market_boards`, `exclude_st`, `exclude_suspended`, `include_bj=false`, `sw_l1_code`, `sw_l2_code`, `gn_code`（**仅限 `trade_date == latest && view_mode == REBUILD`，历史日或 `AS_OF_1720` 传入直接拦截报错**）, `pe_ttm_range`, `pe_pct5y_max`, `mv_range`, `ma_bull`, `risk_exclude_mask`, `positive_mask`）+ 白名单 `sort_by`（**显式区分 `priority_v1` 严禁混入 W2/W4 与 `enhanced_v2`**）+ `limit<=100` | `REBUILD` 查 `daily_cross_section`；`AS_OF_1720` 查不可变完整镜像 `w1_core_freeze`，响应透传 `baseline_mode` 与旁列 `late_warnings` | ≤ 100 ms |
| `/api/v2/stock/kline` | GET | `ts_code`, `trade_date`, `freq=D\|W\|M`, `coord=QFQ\|RAW`, `sessions=1250` | `price_features_by_sym`（Float64 RAW+HFQ，含停牌骨架行，`<=T` 动态 QFQ 缩放与 W/M 聚合）+ `dims/trade_cal` | ≤ 30 ms |
| `/api/v2/stock/profile` | GET | `ts_code`, `trade_date` | **仅查 `daily_cross_section` 1 行 + `dims/stock_basic` + `dims/sw_industry_classify`**（首屏估值分位+五维排雷+正向催化+制度+行业概念一步到位） | **≤ 20 ms** |
| `/api/v2/stock/tab` | GET | `ts_code`, `trade_date`, `name=fund\|finance\|chips` | **按 Tab 懒加载**对应 `symbol_details/{moneyflow_margin,top_list_inst,fundamentals_pit,dividend,forecast_express,holdernumber,top10,holdertrade,pledge,repurchase,block_trade}` | ≤ 40 ms |
| `/api/v2/limit-up/board` | GET | `trade_date`, `board_kind=SW\|GN` | `limit_events` + `limit_board_coverage_day` + `sector_daily_metrics` + `dims/sw_industry_classify`（`board_kind=GN` 仅限最新交易日直读 `tdx_gn_today_only`，历史日返回 `NOT_APPLICABLE_HISTORICAL_NON_PIT`） | ≤ 40 ms |
| `/api/v2/sectors/board` | GET | `trade_date`, `board_kind=SW\|GN`, `board_code?` | `sector_daily_metrics`（含申万 PIT R03 Wilson/Rotation 与资金流）+ `daily_cross_section`（逐股真 LOO）+ `dims/{sw_industry_*}`（历史日强制排除 TDX GN） | ≤ 40 ms |
| `/api/v2/watch-pool` | GET/POST/DELETE | `trade_date?`, `ts_code`, `strategy_track?`, `entry_source?`, `entry_reason?`, `user_note?`, `watch_status?`, `mode=undo` | PG `pro_v2_watch_pool` + `pro_v2_watch_daily_track`（按 `trade_date` 截断防穿越；拆开 `POST .../exit` 策略退出归档与 `DELETE ...?mode=undo` 当日误操作撤销；服务 `focus` 持续观察监控页与按股合并/展开周期切换） | ≤ 20 ms |
| `/api/v2/export/daily-brief` | GET | `trade_date` | 聚合当日双轨温度计、涨停主线与观察池异动纯 JSON 摘要（预留供本机 Ollama 盘后中文简报只读消费） | ≤ 30 ms |
| `/api/v2/diagnostics/lineage` | GET | `ts_code`, `trade_date` | 单股单日数据血缘透视（`raw` 存在性、波段水印、`is_suspended/is_bj/limit_status`、申万区间与各排雷/入选明细） | ≤ 30 ms |
| `/api/v2/assets/backup` & `/restore` | GET/POST | 个人资产 JSON 包 | 导出/导入 `user_watchlist + watch_pool + watch_daily_track`（< 1 MB，便于公司/家里多机同步） | ≤ 50 ms |
| `/api/v2/backtest/run` | POST | `decision_phase=AS_OF_1720\|W3_NEXT_OPEN`, `filter_spec` / `factor_expr`（**AST 纯白名单解析器，节点 `<=32`、滚窗 `<=250`、严禁 `eval`/SQL 拼接**）, `start_date`, `end_date`, `horizons=[1,5,20]`, `mode=SIGNAL_STATS\|PORTFOLIO_SIM` | `backtest_engine.py`（进程信号量 `Semaphore(2)` + 10s 超时熔断；强制 **`T+1` 开盘**成交、涨停拒买/跌停停牌顺延、退市 0 核销、分段印花税 `2023-08-28`、5 元低消与 `<=1%` 参与率开关、内置 `M5_R1` 匹配控制组、强制排 TDX GN；`120/240` 长周期截断未到期右截尾并做 Newey-West HAC 校正） | 1–3 s |
| `/api/v2/factors` | GET | `group?` | `factors/registry.py`（列出已注册自研/公开/V4 晋级因子与覆盖日期） | ≤ 15 ms |
| `/api/v2/watchlist` | GET/POST/DELETE | `ts_code`, `group?`, `note?` | PG `pro_v2_user_watchlist`（用户自选股管理） | ≤ 15 ms |
| `/api/v2/initialize/status` & `/run` | GET/POST | `domain?` | PG `pro_v2_backfill_checkpoint`（服务 `initialize` 初始化页，展示/触发 5 年断点回补） | ≤ 20 ms |
| `/api/v2/jobs/runs` & `/trigger` | GET/POST | `trade_date`, `wave_code` | PG `pro_v2_job_runs` + `wave_orchestrator`（服务 `daily` 盘后日更页手动触发与审计） | ≤ 20 ms |
| `/api/v2/diagnostics` | GET | 无 | PG `pro_v2_wave_watermark` + 快照完整性自检（服务 `diagnostics` 诊断页） | ≤ 30 ms |

### 6.3 自动化验收测试矩阵（外置测试脚本 `G:/codex_tmp/test_temp/Stock A/verify_pro_v2.py`）
1. **T1 账号逐项实测探针（开工第一步，3 分钟定生死）**：逐个实测 31 接口真实权限、字段（含 `express.yoy_dedu_np`、`stk_limit.pre_close`）、分页上限（`block_trade` 1000、`pledge_stat` 900、`index_member_all` `Y/N` 2000）与最早/最新可用日；`top_inst` 拒权时自动验证东财公开免费源单点补齐。
2. **T2 金融、双视图与 PIT 红队**：`T` 日动态 QFQ 与均线同尺；注入 21:00 大宗与次晨两融后验证 17:20 信号与观察池入池理由**零改写**；精确分价限价判定与 `LIMIT_DATA_MISSING` vs `NO_PRICE_LIMIT` 分离；四态 `valid_mask` 防缺数冒充无风险；盘中停复牌不丢日线、确认停牌 vs `DATA_MISSING` 窗口成对反例；旧内核与向量版同输入逐键对账。
3. **T3 性能、写放大与容量实测**：披露首次编译、预热纯算、含排序写出发布与端到端耗时、冷暖 10 并发 P95、峰值内存与 `duckdb_spill` 临时盘、以及含 2 代快照的真实磁盘量。
4. **T4 Windows 并发锁、跨年传播、断档连补与故障恢复**：高并发读 API 且外部 DataGrip 只读打开 Parquet 时并发发布，验证 0 撕裂、回收冲突可重试；验证 `2026-12-31` 更正按传播图自动重算至受影响后日（含 1250 估值分位/250 温度计/D2/R03 状态收敛）及连续断档 5 日升序连补；验证完整备份（`raw/` + `derived/w1_core_freeze/` + `stock_a_v2` 8 张表 + `config/private/` + `factors/`）完整恢复。
5. **T5 错峰、部分源延迟与 Wave 4 兜底**：W4 未完 W3 先到不误标 `ALL_READY`；指数/两融/大宗延迟时分项诚实提示且旧快照无损；Wave 4 扩展回看与断点续传正常。
6. **T6 1920×1080 前端真实交互验收**：走通黄金闭环（切日 → 看当时已齐数据 → 筛选候选 → 同尺 K 线与申万行业 → 入观察池 → 次晨看新增预警且入池理由不变）与全页面交互。

---

## 7. 现役 31 模块（38 阶段、60+ PG 表）完整合并归宿与新数据全链路接入

### 7.1 现役 31 模块 → V2 合并归宿对照（留自研灵魂、删工程泥潭）

| 现役业务板块（`data_jobs_errors.py` 真实 31 模块 / 38 阶段） | 现役核心痛点 | V2 合并去向与自研算法承接 | 归宿裁定 |
| :--- | :--- | :--- | :--- |
| **1. 来源采集层（4 模块）**<br>`BAOSTOCK_PRICES/UNIVERSE/INDICES` + `TDX_SECTOR` | 逐股慢、无权威涨跌停/停牌/ST、本地算 QFQ 除权雪崩 | 统一替换为 `lake/raw/`（Tushare 2000 档 31 接口按日直拉 + 精简只读当日 TDX GN） | **替换** |
| **2. 基础量价、横截面与估值（6 模块）**<br>`CORE_PROFILE` / `CROSS_SECTION` / `PRICE_LIMITS` / `LIMIT_UP_LADDER` / `FUND_*` / 周期K | 6 套 PG 表反复读写行情；5 年算 10+ 小时；手搓涨跌停 | **合并为 2 张年度分区表**：`price_features_by_sym`（RAW+静态HFQ+Core/Profile）+ `daily_cross_section`（RPS横截面+5年估值分位+PIT财报/F-Score/SUE+资金流+两融+五维排雷+正向催化）；周/月 K 改 DuckDB 实时聚合 | **大合并（留 Core/Profile/RPS 核）** |
| **3. 涨停专题层（4 阶段）**<br>`LIMIT_RESEARCH_EVENTS/DAY/OUTCOME` + `LIMIT_COMMONALITY` | 4 阶段串行写 4 表，依赖手搓涨跌停与 TDX 快照 | **合并为 `limit_events` + `sector_daily_metrics`**：权威 `stk_limit` 替手搓限价，**完整保留自研 `limit_commonality` 制度分层与跨日原子演化核**（5 年 < 2s） | **合并升级（留自研核）** |
| **4. 市场大盘环境层（3 模块）**<br>`MARKET_BREADTH` / `PARTICIPATION` / `INDICES_ENV` | 拆成 7 张 PG 表，缺两融与北向维度 | **合并升级为单表 `market_thermometer.parquet`**（~1,200 行）：保留自研多指数剪刀差 + 250 日滚动分位合成温度计（2024-08-19 双轨） | **合并升级（留剪刀差核）** |
| **5. 行业与板块轮动层（7 模块）**<br>`SECTOR_PULSE/TRANSITION/FOLLOWUP` + `R03_NATIVE/ROTATION/OVERLAP/LOO` | 7 模块 12 张 PG 表，TDX 无历史快照频发 `SNAPSHOT_INCOMPARABLE` 与级联回算 | **合并为 `sector_daily_metrics`（基于申万 2021 PIT 1/2/3 级）**：**完整保留自研 R03 Wilson 下界宽度、三档资格、冻结篮子 10 步 Rotation 状态机与 LOO 留一法**，叠加板块主力资金净流入与行业估值分位；TDX GN 仅做当日参考严禁进历史 R03 | **合并提速（留 R03 核、治好快照病）** |
| **6. 形态、准入、D2 与排序层（6 模块，含漏补第 39 阶段）**<br>`STATIC_RESEARCH(D0/Seed)` / `D0_D1` / `FOCUS_FORMAL` / `FOCUS_RESEARCH_CONTEXT`（ALG-40）/ `D2_LIFECYCLE(风险/Priority/Radar/NearMiss)` | 6 模块 20 张 PG 表，纯靠量价评风险与排序，维护复杂 | **向量化迁移至 `d0_d1_structure.py` + `d2_priority_core.py` 并物化进 `daily_cross_section`**：完整保留 D0 启动/回踩/延续、D1 十种支撑结构、D2 P16 纯状态机与 P17/P18 风险上下界/Priority/Near-Miss，并叠加资金流 + 五维硬雷 + 正向催化赋能；`FOCUS_RESEARCH_CONTEXT` 迁入 `backtest_engine.py` 按需回溯计算 | **合并赋能（留 D0/D1/D2/P17 核）** |
| **7. 持续观察监控层（原 FEP/Focus）**<br>`FORMAL_FOCUS` / `OBSERVATION_SEGMENTS` / `FEP_BASELINE` | 强绑旧 18 张 PG 巨表，只能跟固定旧规则 | **保留并升级为 `watch_tracker.py` + PG 2 张轻量监控表（`pro_v2_watch_pool/daily_track`）**：支持系统筛选/动态因子/`AGY_V4`/`Astra V4`/手工入池，盘后 < 50 ms 自动算 HFQ 复权收益、回撤、排雷预警与 D2 流转 | **保留升级** |
| **8. 固定规则离线回测层（原 Cohort/M5）**<br>`FORWARD_PATH` / `COHORT_STATS` / `FORMAL_COHORT` / `FORMAL_BENCHMARK_M5` / `FORMAL_STRUCTURE_EVENTS` / `RPS_PULSE_GROUPS` | 12 张 PG 离线表写死 13 条规则，算一次极慢、改参数全作废 | **移出日常日更链 → 重构为 `backtest_engine.py` 按需 Polars 实时回测（1–3s）+ `v4_adapter.py` 直连 `AGY_V4 / Astra V4`**（严排 TDX GN） | **移出日更→实时化** |

### 7.2 2000 积分 31 接口全链路决策接入与权限核验
所有扩展模块均 100% 落在 2000 积分 31 接口（+ 免费 BaoStock 观察池分钟线）内，坚持**「离线 Polars 向量化物化 + 在线 DuckDB 毫秒只读」**：
1. **大盘择时（首页）**：`index_daily + daily + stk_limit + margin + moneyflow_hsgt` → 市场温度计 + 多指数剪刀差；`top_inst + forecast + express` → 机构净买 Top 10 与业绩超预期清单。
2. **主线发现（板块 & 涨停专题）**：`index_classify + index_member_all`（申万 PIT）+ `moneyflow + daily_basic + stk_limit` → 申万 R03 轮动 × 资金净流入 × 涨停共性 × 行业估值分位。
3. **多维共振选股（筛选器）**：自研 D0/D1 形态 + 主力资金/两融 + 5 年估值分位 + Piotroski F-Score/SUE/Sloan 应计 + 股东户数连降/回购/机构龙虎榜 + 一键屏蔽五维硬雷。
4. **持续监控与策略证伪（观察池 & 实时回测 & V4）**：`watch_tracker.py` 每日盘后 50 ms 跟踪观察池全生命周期；`factors/registry.py` 动态接入新因子；`backtest_engine.py` 与 `v4_adapter.py` 1–3 秒完成 5 年全市场严格 PIT 回测与 `AGY_V4 / Astra V4` 交叉验收。

---

## 8. Stock A 自有算法迁移、改造、升级与等价兼容验证设计

### 8.1 旧算法三类处置策略（严禁把换源差异与算法改写混为一谈）
1. **A 类：数学冻结原样向量化（必须逐键等价对账通过后才准许退役旧实现）**
   - 涵盖现役 `src/stock_a/research/`、`domain/` 与 `sources/` 全部核心纯核：`core.py`、`profile.py`、`cross_section.py`、`d0_launch_raw.py`、`d0_pb_continue.py`、`d0_price_facts.py`、`d0_prior_observation.py`、`d0_shape_comparison.py`、`breakout.py`、`structure.py`、`d1_impulse.py`、`state.py`、`admission.py`、`risk.py`、`priority_radar.py`、`limit_research.py`（前置形态+1–30 日结果+板别覆盖对账）、`limit_commonality.py`、`limit_up_ladder.py`、`sector_native.py`、`sector_rotation.py`、`sector_overlap.py`、`source_market_breadth.py`（`MKT-02`）、`market_indices.py`、`domain/market_presentation.py`（四轴环境）、`domain/formal_structure_events.py`、`domain/formal_cohort_registration.py`、`domain/formal_forward_benchmarks.py`、`sources/baostock/turnover.py`（`turnover_pct60` 基于 `turnover_rate`）、`research/fundamental.py`、`entry_history/history_timeline.py`、`source_fep_baseline.py`。
   - **执行铁律**：原封保留 [算法合同与升级规则.md](docs/design/算法合同与升级规则.md) 定义的阈值、等号边界、三态传播与防反向反馈纪律，仅将“PG 逐行 Python 循环”改写为 `pro_v2/compute/` 下的 Polars 向量化执行；**对并发多 Episode + 两遍归约的 D2 P16 Reducer 与 R03 10 步 Rotation 状态机，采用按股/按板块分片的精简纯 Python 核（5,000 股单日 `< 200 ms`，严禁强塞定长 Numba `@njit` 截断多谱系语义）**。
2. **B 类：数据源升级与已知旧 Bug 定点修复（显式改造，绝不盲搬旧 Bug）**
   - **修复 2 项已证实的现役源码缺陷**（同步记入算法合同修订项并配独立反例单测）：① **`state.py` CORE Episode 僵尸死锁修复**：仅 `FORMAL`（有冻结失效线需连续验破线）适用 `prior_unknown_interrupted` 防非法复活；`CORE` 无冻结失效线，输入恢复后正常重新归约推进/退出，杜绝永久锁死 `PAUSED_UNKNOWN`；② **`limit_commonality.py` 名录外污染修复**：名录外非确认成员独立计入 `UNKNOWN` 桶告警，绝不连坐破坏名录内三板别的 `denominator_complete / E_g / excess_g / lift_g`。
   - **限价源替换**：用权威 `stk_limit` + `suspend_d` + `namechange` 替代手搓 `research/price_limits.py`，显式覆盖 2023-04-10 前主板 44%、退市整理/恢复上市首日不限价、2026-07-06 后 ST 10%，退役前逐例对照；
   - **行业源替换与申万大行业停牌兼容**：R03 明确 **L2 申万二级（~134 个）为主战层**（L1 宏观参考、L3 仅展示）；入湖 `sw_industry_members.parquet` 强制做同级唯一性清洗防区间重叠翻倍行数；**`sector_rotation.py:create_frozen_basket` 针对申万大行业（100–400 股）常态存在 1–3 只停牌导致 0 出生问题，对 `t0 / t0-1` 已证停牌成员允许以 `quote_age <= 20` 的 `MARKED_ESTIMATE` 出生并标 `HAS_SUSPENDED_BIRTH_MEMBER`**；**逐股真 LOO 结果下沉物化至 `daily_cross_section`**（绝不以行业汇总一行冒充 LOO）；
   - **新数据旁列赋能**：W2 主力资金确认、四态基本面硬雷（`risk_flags` + `risk_valid_mask`）与正向催化加分全部作为**旁列扩展列与 V2 增强视图**，不倒改 W1 17:20 冻结基线准入与 Priority V1 原序；同日 W1/W2 两次触发严格幂等，**绝不令 D2 状态机在同日走两天**。
3. **C 类：彻底淘汰的工程补丁模块**
   - `baostock_local_qfq.py`、`baostock_exdiv_rebase.py`、`data_jobs_exdiv.py`、`exdiv_rebase_classifier.py`（由静态 HFQ + 动态 `T` 日 QFQ 缩放根除）；`raw_periods.py`（由 DuckDB 截断 `<=T` 实时周/月聚合及 MA 取代）。

### 8.2 同输入等价对账协议（Parity Harness，两套互补集防盲区）
- **对账数据集拆分为两套互补集（严格拆开「同源纯核 vs 向量化等价验证」与「50 股 BaoStock vs Tushare 跨源偏差报告」）**：
  1. **全域密集集（400 只股 × 400 交易日）**：聚焦集中于 8–10 个完整申万 L2 行业（覆盖 `n >= 5` 资格、Rotation 出生、LOO 竞争排名），横跨 `2024-08-19` 北向断档日，显式嵌入长停牌、盘中停复牌、除权、涨跌停/炸板/一字、ST 更名、上市首 5 日、真实缺 bar `DATA_MISSING`、以及恰好落在 `CLV = 7/10` / 双股精确同涨幅等临界反例；
  2. **5 年长窗专项集（20 只股 × 1,500 日）**：专测 1,250 滚动滑窗、长期亏损股 `pe_ttm = NULL` 切片防穿窗与连续长停牌。
- **验收标准**：
  - **离散结论**（D0/D1 触发与锚点日、D2 状态流转、连板数、涨跌停四态、LOO 资格档位、Priority 全序、RPS 并列中秩、Near-Miss 落选原因）：**100% 精确一致**；
  - **连续数值**（MA/ATR[t-1]/prior_high/RPS/Wilson 下界）：**相对或绝对误差 `<= 1e-6`**；限价分值境界按整数分（`round(x * 100)`）100% 对齐；
- **放行门禁**：Parity Harness 未通过前，对应现役纯核严禁删除，且严禁将跨源差异（如 BaoStock vs Tushare `adj_factor` 舍入差、`turnover_rate` vs `turnover_rate_f`）与算法改写差异混为一谈。

### 8.3 自研算法在 HFQ + Parquet 下的关键边界守恒
1. **三类窗口严格守恒**：
   - `TECH_ACTUAL_R1`（MA/ATR/prior_high）：确认全天停牌可跳过，**未知缺口 `DATA_MISSING` 必须阻断依赖窗口**（成对反例验收：“19 根有效 + 停牌 + 新一根”放行 vs “同位置换 `DATA_MISSING`”阻断）；
   - `CROSS_SESSION_R1`（横截面端点与市场宽度）：按官方交易日历端点对齐；
   - `D0_SESSION_R2`（D0 连续回踩/启动窗口）：严格连续官方会话，不跳停牌。
2. **前态与防反馈守恒**：D1 中阳线锚点严格使用前态 `ATR20[t-1]`，绝不用当日 `ATR20` 抬高门槛；P16 D2 Reducer 绝不接收 P17 风险或 Priority 反馈。
3. **观察池持续监控（FEP / `watch_tracker.py`）身份守恒**：严格区分 `ENTRY` / `DAILY_LANDMARK` / `REENTRY`，支持退出后重入及多来源（系统/因子/`AGY_V4`/`Astra V4`/手工）同标的独立跟踪；手工入池无合格结构锚点时，D2 状态机显式标 `NOT_APPLICABLE` 而非强套假锚。

---

## 9. 动态因子体系（Factor Registry）、公开算法补全与 `AGY_V4 / Astra V4` 闭环设计

### 9.1 声明式因子注册表与插件化存储（`pro_v2/factors/registry.py`）
- **统一因子契约（`FactorSpec`）与递归 DAG 传递门控**：
  - `factor_id`（全局唯一）、`spec_hash8`（公式/参数变更哈希防新旧年份缝合混拼）、`category`（`PROPRIETARY` / `PUBLIC_486` / `FUND_CHIP_2000` / `V4_PROMOTED`）；
  - `required_inputs`、`depends_on`（上游因子列表）、`coord`（`HFQ` / `RAW` / `MIXED`）、`window_type`（`TECH_ACTUAL_R1` / `CROSS_SESSION_R1`）；
  - **DAG 传递闭包强制校验**：复合因子的 `pit_policy`（`STRICT_PIT` / `PRICE_QFQ_NON_PIT` / `NON_PIT_REF`）强制继承所有祖先最严等级（依赖复权因子自动标 `PRICE_QFQ_NON_PIT`，任一祖先含 `tdx_gn`/`pledge_stat` 自动降为 `NON_PIT_REF`）；`available_wave` 取所有祖先最晚波段 `max(wave_rank)`；**`AS_OF_1720` 筛选与回测硬拦截任何 `available_wave > W1` 的因子**；
  - `neutralize_mode`（`NONE` / `SW_L1_PIT_MAD_ZSCORE` / `SW_L1_SIZE_PIT_MAD_ZSCORE`）、`status`（`DRAFT` / `VERIFIED` / `PRODUCTION` / `RETIRED`）。
- **零侵入热插拔与按需持久化**：
  - **仅持久化已采用且有真实消费者的因子**（绝不把 301 个未筛因子全部稠密落盘造成 15 GB 膨胀）；
  - 每个已采纳因子独立落盘为带版本哈希的窄列分区 `derived/snapshots/.../factors/<factor_id>__<spec_hash8>/year=YYYY/part.parquet`（列仅 `(ts_code, trade_date, value Float64, valid_flag UInt8)`），改公式自动触发全 5 年重算，`RETIRED` 因子停止跨快照继承并从 `latest_views.sql` 摘除；`w1_core_freeze` 同步记录 `PRODUCTION` 级 W1 因子的 `w1_snapshot_seq` 支撑精确回放。单因子纯算 0.2–1s（含 5 年申万行业中性化与写盘诚实预估 **3–15s**，行业中性化用 Polars `.over(["trade_date", "sw_l1_code"])` 纯向量化去均值消除 OLS 矩阵求逆）。

### 9.2 空白新增维度的公开成熟算法详细规格（100% 落在 2000 档 31 接口内）
仅在现役系统因缺数据而空白的新增维度复用成熟公开算法，全部明文定义边界与 2000 档字段来源：
1. **Barra CNE5 截面预处理（`neutralize_mode=SW_L1_PIT_MAD_ZSCORE`）**：
   - 去极值：当 `MAD > 1e-12` 时用 `clip(x, med - 5 * 1.4826 * MAD, med + 5 * 1.4826 * MAD)`；**当 `MAD <= 1e-12`（如 `dv_ttm=0`、回购/减持等零膨胀稀疏因子）严禁用 `clip(med, med)` 归零，自动切换为 1%/99% 分位数 Winsorize（唯一值 `< 3` 时标 `DEGENERATE_SECTION` 跳过标准化）**；
   - 申万 PIT 一级行业中性化（`index_member_all` 合并 `is_new=Y/N`）：**行业内有效样本 `n_ind < 5` 合并入 `OTHER` 池（防单股行业残差恒归 `0`）**；可选 `SW_L1_SIZE_PIT_MAD_ZSCORE` 同步对 `log(circ_mv)` 正交化；
   - 标准化权重采用 **`sqrt(circ_mv)` 温和加权**与等权双列对照（防前 20 只银行/茅台权重过大偏斜）；来源：2000 档 ✅。
2. **Piotroski F-Score（0–9 分改造口径财务质量评分，界面明确标注改造口径）**：
   - **申万 `银行 / 非银金融` 显式标 `NOT_APPLICABLE_FINANCIAL_SECTOR`**（无流动比率/毛利率且存款影响 CFO）；
   - 严格 PIT 同报告期、同合并口径（`report_type='1'`），**9 项中任一必要分项缺失一律整项标 `UNKNOWN`（`valid_flag=0`，绝不自动计 0）**；盈利/周转率/ROA 统一采用 TTM 口径与平均总资产 `(TA_t + TA_{t-4})/2`；9 项布尔和：`ROA>0`、`CFO>0`、`ΔROA>0`、`CFO>归母净利`、`Δ资产负债率<0`、`Δ流动比率>0`、**第 7 项经 `dividend` 送转因子除权还原后 `调整后总股本 <= 上年同期 * 1.005`**、`Δ毛利率>0`、`Δ资产周转率>0`；来源：`income/balancesheet/cashflow/fina_indicator/dividend`（2000 档 ✅）。
3. **SUE（标准化未预期盈余）与 Sloan 应计质量**：
   - **财务全量拉取起点提前至 `2018-01-01`**（保障 2022 开局凑齐 `t-12` 至 `t-1` 构造过去 8 个同比差）；优先用扣非归母净利排除非经常脉冲；
   - 累计季报拆单季必核 `Q(n)` 与 `Q(n-1)` 同批公告口径，**缺失前置累计季严禁视作 `0`**；
   - 定义单季同比差 `ΔQ(t) = Q_NI(t) - Q_NI(t-4)`，**`SUE = ΔQ(t) / max(std(ΔQ[t-8..t-1], ddof=1), 0.05 * median(|ΔQ[t-8..t-1]|))`**（`std` 严格对单季同比差 `ΔQ` 的过去 8 季样本求 `ddof=1` 标准差、不含当期 `t` 防前视；零分母或不足 8 季置 `UNKNOWN/NULL`；再做截面 1%/99% 截尾）；
   - `Sloan_Accrual = (n_income_attr_p - n_cashflow_act) / ((TA_t + TA_{t-4})/2)`（**金融股标 `NOT_APPLICABLE_FINANCIAL_SECTOR`**，平均总资产 `<= 0` 或缺项置 `UNKNOWN/NULL`）；来源：`income/balancesheet/cashflow/fina_indicator`（2000 档 ✅）。
4. **本地 PIT 复现 Tushare `doc_id=486` 公开因子字典**：
   - 不购买 2,000 元/年的成品因子接口；在 `registry.py` 显式维护 **`DOC_486_BLOCKLIST`** 排除卖方一致预期/高频逐笔/缺值 `free_cashflow` 等 2000 档不可算项（标 `UNSUPPORTED_IN_2000_TIER`）；
   - Alpha101 统一使用已标准化的元/股单位算同坐标 **`hfq_vwap = (amount_yuan / NULLIF(vol_shares, 0)) * adj_factor`**（非正量或非法因子置 `UNKNOWN`，绝不再重复 `* 10.0`，严禁拿 `RAW_VWAP` 直接与 `HFQ` OHLC 相减！）。

### 9.3 `AGY_V4` / `Astra V4` 只读适配与晋级门禁（`pro_v2/factors/v4_adapter.py`）
- **实证逐列映射与 7 处契约对齐（对照 `AGY_V4/agy_v4/panels.py` 与 `ASTRA_Stock_A_V4_20261222.zip` 源码核实）**：
  1. **补齐 `399317.SZ`（国证 A 指）**：8 大核心指数全齐，防 `Astra V4` `raise ValueError("七指数收盘序列覆盖不足")`；
  2. **派生 `pcfNcfTTM`**：严格采用与 BaoStock 定义一致的 **`cashflow.n_incr_cash_cash_equ`（现金及现金等价物净增加额）构造 PIT TTM** 计算 `total_mv / n_incr_cash_cash_equ_ttm`（零/负值与缺季按旧消费者对账；`n_cashflow_act` 单独用于经营现金流质量与经营现金流估值，绝不混用）；
  3. **代码/日期/枚举转换**：`ts_code`→`source_symbol`（`sh.600000`/`sz.000001`、指数 6 位）、`trade_date`→无时区 `session_date`、`HFQ`→`QFQ` 并输出 `raw_preclose/qfq_preclose`、`turnover_rate`（总流通小数）映射 `raw_turn`、转换 `board / tradestatus / is_st` 枚举；物理剔除 TDX GN；
  4. **Tushare → BaoStock 6 表 26 列精确映射**：导出 `fund_{profit,growth,cashflow,balance,operation,dupont}` 26 字段（含股本转股、比率转小数及 21 标准季完整性检查）；
  5. **财报可用时点对齐开关**：暴露 `pub_offset_days`（默认对齐 `AGY_V4/Astra V4` 的 **`published_date + 1 自然日`**，防与 V2 盘后 `<=T` 错位 1 天）；
  6. **导出 `ma120/ma250` 与周/月表**：适配器补齐 `daily_ma`（含 `ma120/ma250`）及按 `Astra periods.py` 同口径（`closed_*/wtd_*/mtd_*`、`rtol=1e-9`）导出的 `weekly_bars_pit / monthly_bars_pit.parquet`；
  7. **`Astra V4` 独有依赖导出**：同步提供 `adjust_factors.parquet`、`cn_equity_sessions_*.json` 日历，并将 `sw_l1_code` 映射写入可选 `board_kind='INDUSTRY'`（仍标 `NON_PIT_EXPLORATORY`）供 `CAP20` 消费，避免强依赖外部 V3.1 目录。
- **双倍成本样本外晋级门禁与中长周期检验**：
  - 任何新因子、AI 挖掘因子或共振模板晋级为 `PRODUCTION` 前，必须在**同源、同窗、同独立裁判账本**下与冻结基准（`CORE_5 / OLD_STRICT_3`）及内置 **`M5_R1` 匹配控制组**跑通滚动样本外 + 分段印花税双倍交易成本 + 退市 0 核销 + 最大回撤与覆盖率验收（先把算法增量与换源增量拆开归因）；
  - 短期 T+1/T+5/T+20 回测仅作快速筛选；中长周期 `120/240` 会话验证**强制排除右截尾未到期样本（`t+H+1 <= last_session`）**、叠加 **Newey-West HAC 校正（`lags=H-1`）** 与不重叠相位展示（严防 240 日重叠自相关虚高 t-stat 15.5 倍）及观察池驻留跟踪验收。
