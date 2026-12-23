# Stock A × Tushare Pro V2.3 分阶段开发实施计划书

> **文档版本**：V1.4（`FINAL / READY_FOR_EXECUTION`｜基于 `PRD/TDD FINAL V2.4` + `T1 账号实测 39/39 PASS` + **2026-12-23 线上独立审计 01–12 项全量闭环修订**）  
> **编制日期**：2026-12-23  
> **目标分支**：`feat/tushare-pro-v2`（完全独立分支，100% 不碰 `dev` / `main` 与老库 `stock_a` 及生产端口 `28765`）  
> **目标数据库**：独立新库 `127.0.0.1:5432/stock_a_v2`（schema `stock`，属主 `stock_a`，已建库连通，8 张轻量表 `< 60 MB`，迁移独立从 `0001_pro_v2_init.sql` 起算）  
> **目标数据湖**：`G:/Stock_A_Data/lake/`（由 `config/runtime.defaults.json` `pro_v2.lake_root` 显式配置，稳态 `≤ 8–10 GB`，全量重建峰值 `≤ 13 GB`）  
> **代码规模原则**：遵循 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`），以**职责单一、模块划分清晰、功能完整健壮**为唯一准则，取消僵化的总行数与百行级单文件配额限制，严禁为凑行数精简功能；外置测试脚本严守 `A17` 置于 `G:\codex_tmp\test_temp\Stock A\`，不入 Git  
> **主路径**：`G:\codex work\Stock A 交付\过程资料\Stock_A_Tushare_Pro_V2_开发实施计划.md`  
> **同步镜像**：`G:\Google driver sync\Stock_a\Stock_A_Tushare_Pro_V2_开发实施计划.md`

---

## 0. 已锁定权威基准与 T1 实测一手定权结论

### 0.1 唯一权威文档与环境基准
1. **PRD 终稿（FINAL V2.3）**：`G:\codex work\Stock A\docs\requirements\Tushare_Pro_V2_产品需求.md`
2. **TDD 终稿（FINAL V2.3）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_技术详细设计.md`
3. **T1 实测档案（39/39 PASS）**：`G:\codex_tmp\test_temp\Stock A\t1_probe_result_20261223.json`
4. **凭据与运行环境**：
   - `config/private/tushare.credentials.json` 已填入真实 Token（严禁打印或入 Git，且同步登记进 `config/runtime.defaults.json` 与 `runtime_config.py` 白名单）；
   - PG 新库 `stock_a_v2` 连接凭据解析链：**优先环境变量 `STOCK_A_V2_PG_DSN`**，否则读取 `config/private/postgresql.credentials.json` 取 `username/password` 并**强制以 `runtime.defaults.json` 中 `pro_v2.postgresql.database`（`"stock_a_v2"`）覆写 `dbname`**，建连后立即执行 `SELECT current_database()` 强校验等于 `stock_a_v2`；
   - 本机已安装 `duckdb 1.5.5`、`pyarrow 24.0.0`、`requests 2.34.2`；开工 Phase 0 待安装 `polars`、`numba`、`tushare`（**不安装 `akshare`**）。

### 0.2 T1 实测一手实证（强制直接采纳，并显式覆盖 TDD 对应未定假设）
| 实测项 | T1 实测结果（2026-12-23） | 对开发实施的硬性约束 |
| :--- | :--- | :--- |
| **`top_inst` 龙虎榜机构明细** | **2000 积分原生完整有权**（`20261218` 返回 830 行，`20250430` 返回 940 行；单位元，`exalter/buy/sell/net_buy/side/reason` 齐全） | **彻底取消东财 `akshare` 爬虫依赖，100% 走 Tushare 原生**；仍严格执行 `1D`/`3D` 榜区分防双算、同 `reason` 多条 `'机构专用'` 附 `seq_no` 全保留 |
| **`express` 业绩快报** | **支持按 `ann_date` 全市场查询**（`20250228` 返回 564 行）；**无 `f_ann_date`/`update_flag`**；实锤 **`yoy_net_profit` 为上年同期净利金额（元）而非增速**，`yoy_dedu_np` 样本全为 `null` | 按 `ann_date` 拉取；`pit_ann_date = ann_date`，去重键 `(ts_code, end_date, ann_date)`；**覆盖 TDD §4.4 口径**：高增长清单以 `(n_income - yoy_net_profit)/abs(yoy_net_profit) >= 0.30`（`yoy_net_profit > 0`）或 **业绩扭亏（`n_income > 0 & yoy_net_profit < 0`）** 判定，负基数/扭亏单列，`yoy_dedu_np` 缺失标 `DEDU_UNAVAILABLE` |
| **`fina_indicator` 财务指标** | 实测返回 `fields` **不含 `f_ann_date` 与 `update_flag`**；且混合**百分数列**（`roe=24.995`、`debt_to_assets=11.9016`）与**比率/倍数列**（`debt_to_eqt=0.1351`、`current_ratio=7.1867`） | 去重键强制用 `(ts_code, end_date, ann_date)`，`pit_ann_date = ann_date`（宽表可补 `update_flag="0"` 占位）；**绝不可全列无脑 `/ 100.0`**，必须在 `schemas.py` 维护显式百分数缩放白名单 |
| **`moneyflow_hsgt` 北向资金** | `2024-08-19` 后 `north_money`/`south_money`/`hgt`/`sgt` **非空且为字符串类型**（实为总成交额/百万元） | 入湖强转 `Float64`（空串转 `None`）；严格按 `trade_date < 2024-08-19`（净买入）vs `>= 2024-08-19`（总成交额）双轨物理隔离 |
| **`margin` & `margin_detail`** | `margin` 返回 3 行**含 `exchange_id='BSE'`（北交所）**；`margin_detail` 4,494 行**含 ETF（如 `510050.SH`）** | `margin` 温度计聚合**强制过滤 `exchange_id IN ('SSE','SZSE')`**；`margin_detail` 入湖/明细**强制半连接 `stock_basic` 剔除 ETF/基金**，研究口径过滤 `~is_bj` |
| **`stock_basic` & `stk_limit`** | `stock_basic(L)` 已达 **5,584 行**（逼近 6,000 上限，含 `920097.BJ`），`stock_basic(D)` 默认仅 6 列且含 **`T600018.SH`**（7 位退市码）；`stk_limit` 单日 **5,660 行**（达 5,800 上限 97.6%） | `stock_basic` 显式传全量 `fields` 并按 `exchange IN ('SSE','SZSE','BSE')` 分拉合并；`normalize_ts_code()` 显式兼容 `^T\d{6}\.(SH\|SZ)$`；`stk_limit` 超 90% 阈值改按 `offset/limit` 或 `ts_code` 分批防截断 |
| **`stk_holdertrade` & `cashflow` & `trade_cal`** | `stk_holdertrade` 实测 `total_share/after_share/after_ratio/avg_price` 全 `null`；`cashflow.free_cashflow` 全 `null`；`trade_cal` 日期列名为 `cal_date` | 近 90 日净减持按方向（`DE - IN`）汇总 `change_ratio / 100.0`，缺失比例时须关联事件对应日期的已标准化流通股本 **`daily_basic.float_share`**（不可证则置 `UNKNOWN`，禁误用总股本）；`cashflow` 强转 `Float64` 显式保留 **`n_incr_cash_cash_equ`**（供 V4 `pcfNcfTTM`）与 `n_cashflow_act`；`trade_cal` 入湖重命名 `cal_date -> trade_date` |
| **`index_daily` / `index_member_all` / `disclosure_date` / `forecast`** | `399317.SZ`（国证 A 指）、`index_member_all`（`Y/N`）、`disclosure_date`（含 `modify_date`，官方上限 `6,000`，按 `end_date` 返回 5,508 行）实测通过；`forecast` 官方表不含 `update_flag` | 8 大指数常量与制度日历统一放 `config/contracts/`；`disclosure_date` 限额设为 `6,000` 并走 `offset/limit` 分页；`forecast` 去重键为 `(ts_code, end_date, pit_ann_date, type)`，不以固定 `"0"` 冒充更正证据；`rate_limiter` 按接口每日 `100,000` 次上限+落盘持久化+60s 滑动窗硬上限 |

---

## 1. 全局进度总控看板

### 1.1 阶段依赖 DAG 图

```mermaid
flowchart TD
    P0["Phase 0: 环境、守卫/runtime_config适配、R15首提交、8表迁移与Schema底座"] --> P1["Phase 1: 31接口采集、快照发布、DuckDB游标池与50股基底闭环"]
    P1 --> P2["Phase 2: Polars+Numba自研算法向量化与双集Parity对账"]
    P2 -->|"硬门禁G2: Parity 100% PASS"| P3["Phase 3: 基本面PIT/五维排雷/双轨温度计/五波段调度与5年全量初始化"]
    P3 -->|"硬门禁G3: 全量初始化+T3/T4/T5 PASS"| P4["Phase 4: 动态因子注册表/AST回测/V4适配与20个/api/v2路由(含V2启动模式)"]
    P4 --> P5["Phase 5: web/product 10+断点修复、全页切V2与T6浏览器验收"]
    P5 -->|"硬门禁G1: T6全页验收+0旧路由引用+独立审计PASS"| P6["Phase 6: 旧路由注销、保留清单剥离、22万行旧泥潭退役、灾备演练与终验"]
```

### 1.2 全局阶段状态总控看板（每次阶段收口必须原地更新）

> **状态枚举**：`TODO`（未开始）｜`IN_PROGRESS`（施工中）｜`SELF_TESTED`（线下自测通过，待独立子 Agent 审计）｜`LOCAL_AUDIT_PASS`（独立只读子 Agent 审计通过，自主放行下一阶段；ChatGPT 线上审计改为非阻塞随时抽查）｜`BLOCKED`（局部阻断）

| 阶段 | 核心目标 | 前置依赖 | 预计工时 | 状态 | 完成率 | 放行红线（Hard Gate） | 审计回执文件名 |
| :---: | :--- | :---: | :---: | :---: | :---: | :--- | :--- |
| **Phase 0** | 依赖安装、Git 守卫 & `runtime_config.py` 白名单适配、R15 合规首提交（含 `0001_pro_v2_init.sql`）、应用 8 表迁移、`config`/`rate_limiter`/`schemas`/`pg_state` 底座（1,660 行） | 无（T1 已 PASS） | 0.5 天 | `LOCAL_AUDIT_PASS` | 100% | `stock_a_git_guard.py` 与 `load_runtime_config()` 均 PASS；8 表（含 `lease_token UUID`）+中文注释落 `stock_a_v2` 读回零错；0 行占位 Parquet 可被 DuckDB 零错查询；老库 `stock_a` 零变化 | `RESULT_V2_P0.md` |
| **Phase 1** | 31 接口双模块采集器（100% Tushare 原生 + 单位白名单）、不可变快照与 PG 读租约 GC、进程唯一 DuckDB 游标池、50 股小样本+最小基底投影闭环（3,040 行） | Phase 0 | 1.5 天 | `LOCAL_AUDIT_PASS` | 100% | 50 股样本 31 接口拉齐进 `raw/`（16 分桶+年分区）；T1 全部字段/单位陷阱过关；三态限流解析（无权/分控/日控）验证通过；最小 50 股基底快照支持并发读+发布 0 冲突、单股 5 年 QFQ/周月 K `≤ 30ms` | `RESULT_V2_P1.md` |
| **Phase 2** | 6 大自研算法核心模块向量化 + 修复 2 项旧 Bug + **双集 Parity Harness 严格对账（A 类旧核 / B 类已批准变更 / 换源差异三类拆分，含 `V02/V07/V10`）** | Phase 1 | 2.5 天 | `TODO` | 0% | **【硬门禁 G2】** A 类同源同输入 `400×400` + `20×1500` 离散结论 **100% 一致**、连续误差 `≤ 1e-6`；B 类已批准变更（涨停含 ST 双口径、2026-07-06 主板 ST 10%、R03 停牌 ≤20 日出生、CORE 死锁与名录外污染修复）独立手算并单列差异；`V02/V07/V10` PASS | `RESULT_V2_P2.md` |
| **Phase 3** | 资金筹码五维排雷、PIT 财报（F-Score/SUE/Sloan）、双轨温度计+独立截面物化器、观察池跟踪、Wave 0–4 调度、**50 股跨源对照提前核验**与 **5 年全市场一次性初始化**（含 `V03/V04/V05/V08/V09`） | Phase 2 | 2.5 天（含 5.5–6.5h 初始化） | `TODO` | 0% | **【硬门禁 G3】** 50 股全波段演练 + 50 股跨源对照 PASS → 5,500+ 股 5 年全量初始化闭环；5 年重算 `≤ 30s`、增量 `≤ 2s`、流式峰值内存目标 `≤ 2.5 GB`（硬上界 `≤ 8 GB`）、稳态磁盘 `≤ 10 GB`；`T3/T4/T5` 与 `V03/V04/V05/V08/V09` PASS | `RESULT_V2_P3.md` |
| **Phase 4** | 动态因子注册表（DAG+Barra）、AST 白名单高速回测（含 `V12`）、`AGY_V4/Astra V4` 7 项契约适配、20 个 `/api/v2/*` 路由、`cli.py`/`preview_http.py` V2 独立启动模式挂载 | Phase 3 | 2.0 天 | `TODO` | 0% | `product-serve --pro-v2` 启动 **0 触碰老库 `stock_a`**；20 路由契约+边界反例与 `V12` 全 PASS（T+1 开盘涨停保守拒买、`H=1` T+1 开盘买→T+2 收盘卖、按标签成熟日切分样本外、`V4` `pcfNcfTTM` 用 `n_incr_cash_cash_equ`）；首屏 `≤ 20ms`、筛选 `≤ 100ms`、回测 `1–3s` | `RESULT_V2_P4.md` |
| **Phase 5** | `web/product/` 全部 10+ 处断点修复、8 主导航页切 V2 + `#/catalysts` 脱钩、**T6 1920×1080 真实浏览器验收（含 `V13` 与灾备演练前置）** | Phase 4 | 2.0 天 | `TODO` | 0% | **【硬门禁 G1】** 全部断点闭合；1920×1080 浏览器走通黄金闭环与 `V13`（历史无冻结提示、迟开机、多谱系同股、退出后回看、灾备备份恢复演练）；前端静态扫描 0 处遗留旧路由 | `RESULT_V2_P5.md` |
| **Phase 6** | 按「保留清单」剥离 `cli.py`/精简 `preview_http.py`、注销旧路由、22 万行旧泥潭成建制退役、灾备复核与终验推送 | Phase 5 (`LOCAL_AUDIT_PASS`) | 1.0 天 | `TODO` | 0% | 全部新源码满足 `AGENTS.md` A04（单文件 `≤ 3,000 行`）；全仓 AST 0 死链；`verify_pro_v2.py` T1–T6 + `V01–V13` 一键全 PASS；`ruff`/`prettier`/Git 守卫 0 错并推 `feat/tushare-pro-v2`（若正式改库名须同步改 `config.py`/`pg_state.py` 强校验） | `RESULT_V2_P6.md` |

---

## 2. 逐阶段超精细任务卡（最小可追踪单元）

---

### Phase 0：环境准备、守卫 & `runtime_config` 适配、R15 首提交、8 表迁移与底座（合计预算 1,660 行）

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与行数预算 |
| :--- | :--- | :---: | :--- |
| **`P0-01`** | Python 依赖安装与环境锁定 | 无 | `pyproject.toml`（增量声明 `polars`、`numba`、`tushare`，确认不装 `akshare`） |
| **`P0-02`** | **R15 合规首提交**：守卫 + `runtime_config` 适配 + 契约配置 + 8 表 DDL 起草 | `P0-01` | `AGENTS.md`（R15 草案）、`devtools/stock_a_git_guard.py`、`src/stock_a/application/runtime_config.py`（扩充白名单防旧工具 `CONFIG_INVALID` 瘫痪）、`config/runtime.defaults.json`、`config/contracts/market-reference-indices.json`、`config/contracts/pro-v2-regime-calendar.json`、`migrations_v2/0001_pro_v2_init.sql`（~260 行）、PRD/TDD 终稿 |
| **`P0-03`** | 新库凭据覆写校验与 8 表前向迁移应用 | `P0-02` | `src/stock_a/pro_v2/scheduler/pg_state.py`（≤ 460 行） |
| **`P0-04`** | V2 配置加载与三态差异化限流器 | `P0-02` | `src/stock_a/pro_v2/__init__.py`（20 行）、`src/stock_a/pro_v2/config.py`（≤ 240 行）、`src/stock_a/pro_v2/client/rate_limiter.py`（≤ 300 行） |
| **`P0-05`** | 全湖强类型 Schema、31 接口单位字典与 0 行占位器 | `P0-04` | `src/stock_a/pro_v2/lake/schemas.py`（≤ 640 行） |

#### 核心实现要点与必防坑清单（Phase 0）
- **`P0-01`**：执行 `pip install polars numba tushare`，实测 `import polars, numba, tushare, duckdb, pyarrow` 成功且不降级 `duckdb 1.5.5` / `pyarrow 24.0.0`。
- **`P0-02`（破解 Git 守卫 & `runtime_config.py` 双重死锁 + 严守首提交铁律）**：
  - **同步适配 `src/stock_a/application/runtime_config.py`**：扩充 `expected_private_files` 接纳 `private/tushare.credentials.json`、扩充 `public_files` 接纳 `contracts/pro-v2-regime-calendar.json`（`role="BUSINESS_PARAMETER_CONTRACT"`），并允许 `runtime.defaults.json` 含 `pro_v2` 配置节点，**确保改完配置后现役 `load_runtime_config()` 与 Parity 对照期间的老 CLI 不报 `CONFIG_INVALID`**；
  - **同步适配 `devtools/stock_a_git_guard.py`**（仅限 `feat/tushare-pro-v2`）：① `EXTENSIONS["migrations_v2"] = {".sql"}`，并在 `business_content_errors`（`L627`）与 `check_business_root`（`L897`）同步纳入 `"migrations_v2"`，使 SQL 与中文注释校验在 `index`/`pre-push`/`business-check` 实际生效；② `src/stock_a/pro_v2/` 下放行 `duckdb`/`pyarrow`/`polars`/`numba` 导入与 `.parquet` 文件 I/O（避开 `PERSISTENT_SIDE_CAR_SUFFIXES` 与 `DAILY_FILE/BUSINESS_FILE_HINT` 对 `assets/restore` 等路径字符串误杀）；③ `CONFIG_PATH_FIELDS` / `ALLOWED_SOURCE_PATHS` 登记 `pro_v2.lake_root`、`pro_v2.duckdb_spill_root`、`pro_v2.tdx_root`；④ `business_content_errors` 的 `date_exempt` 定向增加 `path == "config/contracts/pro-v2-regime-calendar.json"`（仅豁免该正式制度日历合同的固定日期，与 `market-reference-indices.json` 豁免 `FIXED_SYMBOL` 同理）；
  - **`.py` 源码零硬编码日期/代码/盘符**：8 大核心指数（含 `399317.SZ`、`000300.SH`）统一放 `config/contracts/market-reference-indices.json`；制度变更日历与初始化默认起点（`2018-01-01`/`2020-01-01`/`2021-01-04`/`2023-04-10`/`2023-08-28`/`2024-08-19`/`2026-07-06`）统一放 `config/contracts/pro-v2-regime-calendar.json`；路径全部读自 `runtime.defaults.json`；
  - **`migrations_v2/0001_pro_v2_init.sql`**（8 表全部含原生中文 `COMMENT ON TABLE / COLUMN`）：① `pro_v2_wave_watermark`；② `pro_v2_active_snapshot`；③ `pro_v2_backfill_checkpoint`；④ `pro_v2_job_runs`；⑤ `pro_v2_user_watchlist`；⑥ `pro_v2_watch_pool`（幂等唯一索引 + 正交双轴 `watch_status` vs `d2_state/alert_flags` + `entry_raw_close/hfq_close`）；⑦ `pro_v2_watch_daily_track`；⑧ **`pro_v2_snapshot_leases`（主键 `(snapshot_dir, lease_token)`，含 `lease_token UUID`、`holder_pid`、`host`、`expires_at` + `(expires_at)` 索引，根治 Windows PID 复用误删）**；
  - 完成上述全部文件后一次性通过 `stock_a_git_guard.py` 提交为 `feat/tushare-pro-v2` 首 Commit。
- **`P0-03`**：`pg_state.py` 凭据解析按 §0.1 执行（环境变量 `STOCK_A_V2_PG_DSN` 优先，否则读 `postgresql.credentials.json` 账号密码并强制覆写 `dbname="stock_a_v2"`），建连后立即 `SELECT current_database()` 强校验等于 `stock_a_v2`；封装 `pg_advisory_lock` + `assert_lock_alive()`，应用 `0001_pro_v2_init.sql` 并独立读回 8 表及中文注释。
- **`P0-04`**：
  - `config.py`：强校验 `_staging` 与 `snapshots` 同盘（`st_dev` 一致），加载合同 JSON，脱敏读 Token；
  - `rate_limiter.py`：令牌桶 180 次/分 + 日配额账本 `daily_quota_ledger`；**精准解析 Tushare 错误文本区分三态**：① **无积分/接口权限** → 立即熔断零重试；② **每分钟频控**（含 `每分钟最多访问` 等）→ 降速并休眠 `62s` 自动重试；③ **单日配额耗尽**（含 `每天最多访问` 等）→ 持久化当前 checkpoint 优雅挂起待次日续跑；差异化拆片策略（日期区间二分 / 单日逼近上限 `stk_limit`、`block_trade` 走 `offset/limit` 或 `ts_code` 分批 / `stock_basic` 按 `SSE/SZSE/BSE` 分片 / `index_member_all` 下钻 L2/L3）。
- **`P0-05`**：`schemas.py` 维护全湖强类型 Schema（`Float64` / `pa.date32()` 哨兵 `date(9999,12,31)` / `Categorical` / `UInt8`）、**31 接口逐列单位标准化字典**（`daily.vol*100, amount*1000`；`daily_basic.*_mv*10000`；`moneyflow.*_vol*100, *_amount*10000`；`forecast.*_profit*10000`；`block_trade.vol/amount*10000`；`pledge_stat.*_pledge/total_share*10000`；**`fina_indicator` 显式百分数列白名单 `/ 100.0`，比率/倍数列原值保留**）、唯一位掩码字典 `RISK_BIT_SPEC`/`POSITIVE_BIT_SPEC`、0 行占位器与 `sanitize_df()`。

#### 可量化自测与验收命令（Phase 0）
- 外置脚本：`G:\codex_tmp\test_temp\Stock A\test_p0_foundation.py`
- 验收命令：
  1. `python -m stock_a.pro_v2.scheduler.pg_state --apply-migration` → 核实 `stock_a_v2` 8 表与表列中文注释覆盖率 100%，老库 `stock_a` 零变化；
  2. `python "G:\codex_tmp\test_temp\Stock A\test_p0_foundation.py"` → 覆盖现役 `load_runtime_config()` 兼容通过、老库拦截、跨盘拦截、三态限流文本解析反例（无权熔断 vs 每分钟频控退避 vs 日配额优雅挂起）、全表 0 行占位 DuckDB 查询零错、单位映射白名单、PG 8 表 `ROLLBACK` 约束正反例；
  3. `ruff format --check src/stock_a/pro_v2 && ruff check src/stock_a/pro_v2 && python devtools/stock_a_git_guard.py`。

---

### Phase 1：31 接口采集器、不可变快照发布、DuckDB 游标池与 50 股基底闭环（合计预算 3,040 行）

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与行数预算 |
| :--- | :--- | :---: | :--- |
| **`P1-01a`** | 行情/指数/制度/名录/TDX 采集清洗器（接口 #1–#18） | `P0-04`, `P0-05` | `src/stock_a/pro_v2/client/tushare_market_fetcher.py`（≤ 620 行） |
| **`P1-01b`** | 财报/预告快报/筹码/大宗采集清洗器（接口 #19–#31） | `P0-04`, `P0-05` | `src/stock_a/pro_v2/client/tushare_fin_chip_fetcher.py`（≤ 580 行） |
| **`P1-02`** | 不可变快照发布器与跨进程读租约 GC | `P0-03`, `P0-05` | `src/stock_a/pro_v2/lake/snapshot_manager.py`（≤ 540 行） |
| **`P1-03`** | 5 年断点续传采集器与防休眠引擎 | `P1-01a`, `P1-01b`, `P1-02` | `src/stock_a/pro_v2/client/backfill_runner.py`（≤ 560 行） |
| **`P1-04`** | 进程唯一 DuckDB 游标池与动态 QFQ/周月聚合 | `P1-02` | `src/stock_a/pro_v2/lake/duckdb_reader.py`（≤ 740 行） |
| **`P1-05`** | 50 股样本 31 接口拉取 + 最小基底投影 + 并发读压测 | `P1-03`, `P1-04` | 外置脚本：`G:\codex_tmp\test_temp\Stock A\test_p1_lake_e2e.py` |

#### 核心实现要点与必防坑清单（Phase 1）
- **`P1-01a`**：100% Tushare 原生，零 `akshare`；`trade_cal` 重命名 `cal_date -> trade_date`；`stock_basic` 传统一 `fields` 按 `SSE/SZSE/BSE × L/D/P` 分拉合并，`normalize_ts_code()` 兼容 `^T\d{6}\.(SH|SZ)$`；`dims/security_alias_map` 基于 `namechange` + `stock_basic(D)` + 可选静态映射表诚实构建；`moneyflow_hsgt` 字符串强转 `Float64`；`margin` 留 `exchange_id`、`margin_detail` 半连接 `stock_basic` 剔除 ETF；`top_inst` 标 `board_span (1D/3D)` + 同 `reason/side` 多条 `'机构专用'` 附 `seq_no` 全保留；`index_member_all` 分拉 `Y/N` 合并+同级唯一性清洗；TDX GN 只读解析转后缀码写 `tdx_gn_today_only.parquet`，`D:/new_tdx` 缺失降级写 0 行空表不阻断。
- **`P1-01b`**：严格执行单位字典与 `fina_indicator` 百分数白名单；`cashflow.free_cashflow` 强转 `Float64`；去重键分治（三表/`forecast` 用 `(ts_code, end_date, pit_ann_date, update_flag)`；`fina_indicator`/`express` 用 `(ts_code, end_date, ann_date)`）；`express` 按 `ann_date` 拉取；`block_trade` 整日附 `row_seq` 替换；`pledge_stat` 已解押股补 `0.0` 行；`fundamentals`/`chips` 16 哈希分桶。
- **`P1-02`**：`v_<YYYYMMDD_HHMMSS>_<seq6>_<rand6>`；`safe_hardlink_or_copy` 防 `WinError 1142`；锁内 `assert_lock_alive()` → 合并 `_inbox` → `_staging`（缺域补 0 行占位）→ 原子 `rename` → 同事务更新 PG → 原子替换 `latest_views.sql`（含 `v_cross_section_readable`）；安全 GC 保留 ≥ 2 代 + 同日最终节点/间隔 > 30min 宽限至次交易日/24h + 跳过 PG 未过期 `lease_token` 租约 + 先 `rename` 到 `_trash/` 再删。
- **`P1-03`（消除 6,720 次全分桶写放大）**：
  - Windows `SetThreadExecutionState` 防休眠；
  - 按股接口采用**跨接口交错调度**（防单一财务接口连续万次触发单接口限频）；
  - **首次全量初始化两级刷盘协议**：每 100 股仅追加写出独立小分片 `_inbox/<domain>/part_<batch_id>.parquet` 并提交含 `_inbox` 路径的 checkpoint（恢复时优先认 `_inbox` 已落盘分片，绝不重拉）；**每 `1,000` 股或单域拉完时，才获取发布锁执行一次 16 分桶归并写入 `raw/` 并清理已归并 `_inbox` 分片**，消除 60 倍读写放大；日常小增量（Wave 4）继续走直接锁内合并后提交 checkpoint。
- **`P1-04`**：进程唯一 `main_con = duckdb.connect(':memory:')`（`PRAGMA threads=4; SET memory_limit='6GB'; SET temp_directory='G:/codex_tmp/duckdb_spill/<pid>'`，不使用 `enable_object_cache`）；提供 `close_all()` 供服务停机 `finally` 释放租约并清理 `<pid>` spill；`leased_cursor()` 以唯一 `lease_token UUID` 登记/续约 60s PG 租约；`get_kline()` 动态 `T` 日 QFQ（`1.0 / NULLIF(adj_factor_t, 0)`，缺因子标 `COORD_SCALE_UNAVAILABLE`）与 `<= T` 周/月 K 及周/月 `MA5/10/20/60`。
- **`P1-05`**：50 股拉完 31 接口后，由外置脚本投影最小基底 `price_features_by_sym`（50 股 × 5 年 RAW + HFQ + `adj_factor`）进测试快照，实测 8 并发读 + 3 次并发发布/GC 0 撕裂、单股 5 年 QFQ/周月 K `P95 ≤ 30ms`。

#### 可量化自测与验收命令（Phase 1）
- `python "G:\codex_tmp\test_temp\Stock A\test_p1_lake_e2e.py"`
- 通过标准：50 股 31 接口全落 `raw/`（校验全部单位、16 分桶、`margin_detail` 0 ETF、`fina_indicator` 百分数与比率分列无误、100 股 `_inbox` 断点恢复演练 PASS）；8 并发读+3 次并发发布 0 撕裂；`T+1` 除权零泄露反例 PASS；单股 5 年 QFQ/周月 K `P95 ≤ 30ms`。

---

### Phase 2：Polars + Numba 自研算法向量化引擎与双集 Parity Harness 严格对账（合计预算 4,000 行）

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与行数预算 |
| :--- | :--- | :---: | :--- |
| **`P2-01`** | 静态 HFQ 底座与三条物理隔离窗口管道 | `P1-02` | `src/stock_a/pro_v2/compute/price_features.py`（≤ 600 行） |
| **`P2-02`** | Numba 并行 5 年滚动估值分位与单日增量 | `P2-01` | `src/stock_a/pro_v2/compute/rolling_percentiles.py`（≤ 240 行） |
| **`P2-03`** | D0 启动/回踩/延续与 D1 十种支撑结构 | `P2-01` | `src/stock_a/pro_v2/compute/d0_d1_structure.py`（≤ 800 行） |
| **`P2-04`** | D2 P16 纯 Python 状态机与 P17/P18 风险排序 | `P2-03` | `src/stock_a/pro_v2/compute/d2_priority_core.py`（≤ 900 行） |
| **`P2-05`** | 权威涨跌停四态、3 历史制度与涨停共性核 | `P2-01` | `src/stock_a/pro_v2/compute/limit_commonality_engine.py`（≤ 740 行） |
| **`P2-06`** | 申万 PIT L2 R03 轮动与逐股真 LOO 引擎 | `P2-01` | `src/stock_a/pro_v2/compute/sector_r03_engine.py`（≤ 720 行） |
| **`P2-07`** | **【硬门禁 G2】Parity Harness 双集等价对账** | `P2-01`–`P2-06` | 外置脚本：`G:\codex_tmp\test_temp\Stock A\verify_parity_v2.py` |

#### 核心实现要点与必防坑清单（Phase 2）
- **`P2-01`**：全官方日历骨架 + 四态 `bar_state` + `missing_cumsum`；`daily(vol>0)` 优先裁决 `ACTUAL + is_intraday_suspend=True`；物理隔离三条管道：`TECH_ACTUAL_R1`（含 `hfq_atr20_prev`、`ma120/250`）、`CROSS_SESSION_R1`、`D0_SESSION_R2`（遇非 `ACTUAL` 自然阻断）；`ATR20 > 1e-6 * hfq_close` 相对判零；RPS `1e-9` 分桶中秩；`turnover_pct60` 基于总流通 `turnover_rate`；`sort(ts_code, trade_date)` + `row_group=25_000`。
- **`P2-02`**：仅 `ACTUAL` **先截最近 1,250 根再过滤 `val > 0 & is_not_null()`** 防跨 8 年穿窗，有效样本 `< 250` 置 `NULL`；Numba 5 年全量 `1.5–3s` + 单日增量 `< 150ms`，全量 vs 增量误差 `≤ 1e-12`。
- **`P2-03`**：完整承接 D0/D1 全部 8 个现役纯核；消费管道 C `d0_*` 与前态 `hfq_atr20_prev`；关键有理数等号边界加 `eps`-guarded 对账口径；十种支撑结构原锚不变、观察线/失效线分离。
- **`P2-04`**：D2 P16 并发多 Episode 两遍归约采用**按股分片精简纯 Python Reducer**（5,000 股单日 `< 200ms`，严禁强塞定长 Numba）；**【修复旧 Bug #1】`state.py` CORE 死锁**（仅 `FORMAL` 适用 `prior_unknown_interrupted`，`CORE` 输入恢复后正常推进/退出）；保留 P17/P18 `risk_lower_bound/risk_upper_bound`、`improvement_age` 三态、`priority_v1` 原序与 Near-Miss；同日幂等防 D2 走两天。
- **`P2-05`**：从 `config/contracts/pro-v2-regime-calendar.json` 读取 3 历史制度日（2023-04-10 主板 44%、退市整理/恢复上市/注册制前 5 日真实 `NO_PRICE_LIMIT`、2026-07-06 ST 10%）；精确分值 `round(x*100)` 判定；缺源标 `LIMIT_DATA_MISSING`；落盘 `limit_board_coverage_day.parquet`（含 ST 统计拆分）；**【修复旧 Bug #2】`limit_commonality.py` 名录外污染**（名录外非确认成员独立计 `UNKNOWN` 桶，绝不连坐破坏名录内分母）。
- **`P2-06`**：申万 L2 主战层（~134 个）；`create_frozen_basket` 对 `t0/t0-1` 已证停牌成员允许以 `quote_age <= 20` 的 `MARKED_ESTIMATE` 出生并标 `HAS_SUSPENDED_BIRTH_MEMBER`；Wilson/10 步 Rotation（纯 Python 分片）/Overlap；**逐股真 LOO 下沉 `daily_cross_section`**。
- **`P2-07`（硬门禁 G2 + A 类模块全覆盖归属）**：双集互补对账（`400×400` 密集集 + `20×1500` 长窗集），**独立预期严格由现役 `src/stock_a/research/` 纯核函数直接生成（禁调用 `pro_v2` 输出自比）**；25 个核心量价/D0/D1/D2/Priority/涨停/R03 纯核在本任务 100% 闭环，其余 6 个跨层模块归属 Phase 3/4 对应任务对账（`fundamental`→`P3-02`、`market_breadth/presentation`→`P3-03a`、`history_timeline/fep_baseline`→`P3-04`、`formal_*`→`P4-02`）。

#### 可量化自测与验收命令（Phase 2）
- `python "G:\codex_tmp\test_temp\Stock A\verify_parity_v2.py" --suite dense400 --suite long20`
- 通过标准：离散结论 100% 一致；连续误差 `≤ 1e-6`；停牌 vs `DATA_MISSING` 成对反例 PASS；2 项旧 Bug 修复反例 PASS；**未 100% PASS 硬阻断进入 Phase 3**。

---

### Phase 3：基本面 PIT、五维排雷、双轨温度计、五波段调度与 5 年全市场一次性初始化（合计预算 3,300 行）

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与行数预算 |
| :--- | :--- | :---: | :--- |
| **`P3-01`** | 主力资金/北向双轨/两融与五维排雷催化引擎 | `P2-01` | `src/stock_a/pro_v2/compute/money_and_chips.py`（≤ 600 行） |
| **`P3-02`** | 严格 PIT 财报宽表与 F-Score/SUE/Sloan | `P1-01b` | `src/stock_a/pro_v2/compute/fundamentals_pit.py`（≤ 680 行） |
| **`P3-03a`** | 双轨温度计、`MKT-02` 宽度与四轴环境引擎 | `P2-05`, `P3-01` | `src/stock_a/pro_v2/compute/market_thermometer.py`（≤ 380 行） |
| **`P3-03b`** | 按年流式日截面与 `symbol_details` 分区物化器 | `P2-02`–`P3-03a` | `src/stock_a/pro_v2/compute/section_materializer.py`（≤ 440 行） |
| **`P3-04`** | 观察池（FEP/Focus）盘后跟踪与老库只读导入器 | `P3-03b`, `P0-03` | `src/stock_a/pro_v2/compute/watch_tracker.py`（≤ 440 行） |
| **`P3-05`** | Wave 0–4 五波段调度器、Gap Detector 与传播图 | `P1-03`, `P3-03b`, `P3-04` | `src/stock_a/pro_v2/scheduler/wave_orchestrator.py`（≤ 760 行） |
| **`P3-06`** | **【硬门禁 G3】50 股全波段演练 → 5 年全市场一次性初始化与 T3/T4/T5 验收** | `P3-05` | 外置脚本：`G:\codex_tmp\test_temp\Stock A\test_p3_waves_and_init.py` |

#### 核心实现要点与必防坑清单（Phase 3）
- **`P3-01`**：主力净流入直接用入湖元单位算差（防 10,000 倍重复乘），占比分母 `GREATEST(daily.amount, mf_total)` 且 `vol==0` 置 `NULL`；北向双轨区分港股休市停通日与政策停披日；五维四态风险位图（质押 `>=30%` 且 `end_date` 距 `T ≤ 10` 自然日内 `valid=1` 历史标 `NON_PIT_END_DATE`；近 90 日净减持直接汇总 `change_ratio` 小数，缺失兜底 `daily_basic.total_share*10000`；当日 ST；近 30 日大宗折价 `>=10%`；同报告期三表齐现金流异常；`.BJ` 标 `NOT_APPLICABLE_FOR_BJ`）；三维正向催化（近 90 日回购按 `ann_date` 且排除 `停止实施/未通过/取消`；近 5 日龙虎 `1D` 机构净买；连续 2 期股东户数下降）。
- **`P3-02`**：PIT 首行排序分治（三表/`forecast` 含 `update_flag DESC`；`fina_indicator`/`express` 用 `(end_date DESC, ann_date DESC)`）；F-Score（金融股排除、TTM + 平均总资产、第 7 项 `dividend` 除权还原 `<= prev * 1.005`）、SUE（2018 起点、`std([t-8,t-1])` 不含 `t`、稳健下限+1%/99% 截尾）、Sloan 应计（金融股排除）；核对 `research/fundamental.py`；业绩高增长清单覆盖 `forecast`（`>=0.30`）与 `express`（重算增速 `>=0.30` 或扭亏单列）。
- **`P3-03a`**：仅统计沪深三板（`~is_bj`，`margin` 强过滤 `exchange_id IN ('SSE','SZSE')`）；6 维各先算 250 日滚动分位再对可用维等权平均（1.沪深 300/MA60+多指数剪刀差；2.成交额 20 日分位；3.涨跌家数比；4.封板率+最高连板高度；5.北向净买入 `<2024-08-19` 有效；6.两融余额日变动 `Δrzye` 仅 `thermometer_full` 纳入）；旁列 `mkt02_breadth_delta3` 与 `market_env_label`（核对现役 `source_market_breadth.py`/`market_presentation.py`）。
- **`P3-03b`**：独立承接 **Year-by-Year Streaming** 写出 `daily_cross_section`（`sort(trade_date, ts_code)`，`row_group=15_000`）与按年分区 `symbol_details` 大表，峰值内存 `≤ 2.5 GB`。
- **`P3-04`**：观察池 `< 50ms` 盘后跟踪（`trade_cal` 算持有日数、静态 HFQ 收益/回撤、正交双轴、`MANUAL` 不自动退、核对 `history_timeline.py`/`source_fep_baseline.py`）；内置**只读老库 `stock_a` 导入工具**（`READ ONLY` 连接拷贝自选股与活跃 Focus 并打标 `LEGACY_IMPORTED`）。
- **`P3-05`**：Wave 0 双阶段（`W0_PREOPEN`/`W0_EOD_VERIFY`）→ Wave 1（达 `CORE_READY` 按日写入不可变 `w1_core_freeze/year=YYYY/trade_date=YYYY-MM-DD.parquet`，已存在拒覆写）→ Wave 2（前置校验 `W0_EOD_VERIFY & W1`，21:05 复探大宗）→ Wave 4（固定 `batch_window_id` + 单股指纹 + 周六 09:00 20% 轮询）→ Wave 3（次晨 09:05，全齐升 `ALL_READY`）；Gap Detector 升序连补（`K > 30` 切流式）+ 精确依赖传播图。
- **`P3-06`（硬门禁 G3 分段执行）**：Step 1 跑 50 股全波段演练（含 5 日断档、`WAIT_SOURCE_READY`、`w1_core_freeze` 防覆写）；Step 2 获用户确认后跑全市场 5 年一次性初始化（预计 5.5–6.5h，利用 `P1-03` 两级刷盘与三态限流容错）并执行 T3/T4/T5 实测。

#### 可量化自测与验收命令（Phase 3）
- `python "G:\codex_tmp\test_temp\Stock A\test_p3_waves_and_init.py" --phase rehearsal`
- `python "G:\codex_tmp\test_temp\Stock A\test_p3_waves_and_init.py" --phase full_audit`
- 通过标准：5 年重算 `≤ 30s`；增量 `≤ 2s`；峰值内存 `≤ 2.5 GB`；稳态湖磁盘 `≤ 10 GB`、`stock_a_v2` `< 60 MB`；W4 未完 W3 先到不误标 `ALL_READY`；`w1_core_freeze` 二次覆写拦截 PASS。

---

### Phase 4：动态因子注册表、AST 白名单高速回测、`V4` 适配器与 `/api/v2/*` 全套接口（合计预算 2,980 行）

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与行数预算 |
| :--- | :--- | :---: | :--- |
| **`P4-01`** | 声明式动态因子注册表与 Barra CNE5 引擎 | `P3-03b` | `src/stock_a/pro_v2/factors/registry.py`（≤ 600 行） |
| **`P4-02`** | AST 白名单解析与高速向量化回测引擎 | `P4-01` | `src/stock_a/pro_v2/compute/backtest_engine.py`（≤ 800 行） |
| **`P4-03`** | `AGY_V4` / `Astra V4` 只读数据集适配器 | `P3-03b`, `P4-01` | `src/stock_a/pro_v2/factors/v4_adapter.py`（≤ 560 行） |
| **`P4-04`** | 20 个 `/api/v2/*` 路由、备份导入与零 NaN 投影器 | `P1-04`, `P3-04`, `P4-02` | `src/stock_a/pro_v2/api/router.py`（≤ 680 行）、`src/stock_a/pro_v2/api/serializers.py`（≤ 340 行） |
| **`P4-05`** | `cli.py` / `preview_http.py` V2 独立启动模式挂载与压测 | `P4-04` | `src/stock_a/application/cli.py`、`src/stock_a/service/preview_http.py`、`stock_a_dev_console.ps1`；外置脚本 `G:\codex_tmp\test_temp\Stock A\test_p4_api_and_v4.py` |

#### 核心实现要点与必防坑清单（Phase 4）
- **`P4-01`**：`FactorSpec` + `spec_hash8` + 递归 DAG 传递校验（`AS_OF_1720` 硬拦截 `available_wave > W1`）；Barra CNE5（`MAD <= 1e-12` 切 1%/99% Winsorize，唯一值 `< 3` 标 `DEGENERATE_SECTION`；申万 L1 `n_ind < 5` 并 `OTHER`；`sqrt(circ_mv)` 与等权双列 Z-Score）；`DOC_486_BLOCKLIST`；Alpha101 同坐标 `hfq_vwap`。
- **`P4-02`**：AST 白名单解析器（节点 `<= 32`、滚窗 `<= 250`，禁 `eval`/SQL 拼接）+ `Semaphore(2)`/10s 熔断；`SIGNAL_STATS`（`T+1` 开盘，一字/停牌标 `UNTRADABLE_ENTRY`）与 `PORTFOLIO_SIM`（涨停拒买、跌停/停牌顺延、**退市 0 残值核销**、分段印花税读 `pro-v2-regime-calendar.json`、5 元低消/`<=1%` 参与率、双倍成本）；内置同池等权 + `M5_R1` 匹配控制组（核对现役 `formal_*` 语义）；120/240 右截尾排除 + **Newey-West HAC（`lags=H-1`）**；严排 TDX GN。
- **`P4-03`**：严格对齐 `AGY_V4 / Astra V4` 7 项源码契约（8 大指数含 `399317.SZ`、PIT `pcfNcfTTM`、代码/日期/枚举转换零 TDX GN、6 表 26 列映射与 21 季核查、`pub_offset_days`、`ma120/250`+周月表、`adjust_factors`/日历/`INDUSTRY` 导出）。
- **`P4-04`**：完整实现 TDD §6.2 全部 **20 个 `/api/v2/*` 路由**（含 `/api/v2/watchlist`、`/api/v2/export/daily-brief`、`/api/v2/diagnostics/lineage`、`/api/v2/assets/backup|restore`）；`serializers.py` 将 `/api/v2/stock/kline` 响应坐标显式映射为前端 `chart-adapters.js` 所需的 `price_coordinate: "FORWARD_ADJUSTED" | "RAW_UNADJUSTED"`；零直读 `raw/`，`allow_nan=False`。
- **`P4-05`（根治启动写污染老库 P0 暗坑）**：
  - 在 `cli.py`（`product-serve`）与 `preview_http.py`（`run_preview_server` / `_PreviewState.__init__`）增加 `--pro-v2`（或读 `runtime.defaults.json` 的 `pro_v2.enabled`）独立模式：**启用 V2 模式时完全跳过 `load_price_profile_contract`、`DataJobCoordinator` 实例化、`recover_interrupted_jobs()`、`start_daily_scheduler()` 及旧 `_PreviewState.research_cutoff` 对 `trading_day_resolver` 的调用（杜绝启动瞬间向老库 `stock_a` 发起 `UPDATE`/查询或因新库无 `data_jobs` 表崩溃）**，改为仅初始化 `pro_v2` 的 `DuckDBReader` + `pg_state`，并在服务停机 `finally` 块调用 `duckdb_reader.close_all()` 主动释放 PG 租约与清理 `<pid>` spill；
  - 补 `do_DELETE`；定向放宽请求体上限：**`/api/v2/backtest/run` 与 `/api/v2/stocks/screen` 放宽至 `64 KB`，`/api/v2/assets/restore` 放宽至 `2 MB`（突破现役 `8192 B` 拦截）**；同步更新 `stock_a_dev_console.ps1` 支持以 V2 模式启动 `127.0.0.1:28766`；**严禁在此阶段删除旧 `/api/preview/*` 或 `/api/product/*` 路由**。

#### 可量化自测与验收命令（Phase 4）
- `python "G:\codex_tmp\test_temp\Stock A\test_p4_api_and_v4.py"`
- 通过标准：`product-serve --pro-v2` 启动验证老库 `stock_a` 0 连接/0 写入；20 路由正常例 + 边界反例（AST 注入、TDX 历史拦截、W2 因子 `AS_OF_1720` 拦截、Barra `MAD==0`、退市 0 核销、分段印花税、`>8KB` 回测/筛选与 `>8KB` 资产包 `/restore` 成功、跨日 `DELETE ?mode=undo` 拒删、`V4` 7 项契约）全 PASS；10 并发压测首屏 `P95 ≤ 20ms`、K 线 `≤ 30ms`、筛选 `≤ 100ms`、回测 `1–3s`。

---

### Phase 5：`web/product/` 前端 10+ 处断点全修复、全页切 V2 与 T6 真实浏览器验收

| 任务 ID | 任务名称 | 前置依赖 | 精确文件路径与改动范围 |
| :--- | :--- | :---: | :--- |
| **`P5-01`** | 前端核心层 10+ 处真实断点修复、`static_assets.py` 同步与 `#/catalysts` 脱钩 | `P4-05` | `web/product/core/{api.js,format.js,date-context.js,state.js,search.js,router.js}`、`web/product/charts/{price-chart.js,chart-adapters.js}`、`web/product/components/catalyst-evidence.js`、`web/product/app.js`、`web/product/index.html`、`web/product/pages/catalysts/page.js`、`src/stock_a/service/static_assets.py` |
| **`P5-02`** | 首页 `overview` 与个股工作台 `stocks`（含自选股管理）切 V2 | `P5-01` | `web/product/pages/overview/{data.js,page.js}`、`web/product/pages/stocks/{data.js,directory.js,detail.js,page.js}` |
| **`P5-03`** | 涨停专题 `limit-up`（含 `event-detail.js`）与板块 `sectors` 切 V2 | `P5-01` | `web/product/pages/limit-up/{page.js,commonality.js,event-detail.js}`、`web/product/pages/sectors/{data.js,page.js}` |
| **`P5-04`** | 持续观察 `focus` 与运维 `operations` 切 V2 | `P5-01` | `web/product/pages/focus/{data.js,page.js}`、`web/product/pages/operations/{data.js,daily.js,initialize.js,diagnostics.js,progress.js}` |
| **`P5-05`** | **【硬门禁 G1】T6 1920×1080 内置浏览器真实交互全页验收** | `P5-02`–`P5-04` | 内置浏览器真实交互操作（`127.0.0.1:28766`）+ 静态 0 旧路由扫描 |

#### 核心实现要点与必防坑清单（Phase 5）
- **`P5-01`（逐项核销 10+ 处真实断点，覆盖 Round 2 源码实查新增项）**：
  1. `core/api.js:375` `requestWrite` 放开 `DELETE`；
  2. `core/api.js` 监听 `snapshot_seq` 递增立即 `invalidateCache({ all: true })` + 非 `ALL_READY` 强制 `15_000 ms` TTL；
  3. **`charts/price-chart.js:449` 修复 `Math.abs(active.pctChange) > 0.5` 启发式猜单位 Bug（强传 `alreadyPercent: false`）**；
  4. `core/format.js:176-186` `displayStockCode` / `normalizeSourceSymbol` 与 `core/router.js:58-71` 兼容剥离/规范化 `.SH/.SZ/.BJ` 及 `^T\d{6}\.(SH|SZ)$`；
  5. `charts/chart-adapters.js:23-35, 146, 202-205` `adaptPeriodBars` 透传后端周/月 `ma5/10/20/60` 并对齐 `FORWARD_ADJUSTED/RAW_UNADJUSTED` 坐标校验；
  6. `core/date-context.js` & `app.js` 切 `/api/v2/catalog|status`（空湖跳 `#/initialize`、17:20 默认切当日、未齐波段筛选项灰显）；
  7. `core/state.js:8` & `pages/limit-up/page.js:37` `localStorage` 加 `stock_a_v2_` 前缀；
  8. `index.html:50` & `pages/catalysts/page.js` 切为建设中空态，**且同步剥离 `components/catalyst-evidence.js:67` 对 `/api/product/research-auto/status` 的调用**（防止 `limit-up` 与 `diagnostics` 残留旧路由）；
  9. `core/search.js` 个股切 `/api/v2/stocks/resolve`、**板块模式（`search.js:110`）同步切 `/api/v2/sectors/board`**；
  10. `src/stock_a/service/static_assets.py` 白名单 `_ASSET_TYPES` 同步登记任何新增前端静态文件防 404。
- **`P5-02`**：`overview` 展示双轨温度计+`MKT-02`+四轴环境+含 ST 拆分涨跌停/炸板+龙虎机构 Top10+业绩高增长；`stocks` 承接 5 年日/周/月双坐标 K 线（RAW 自动隐藏前复权均线并提示）、右侧估值 5 年分位+五维四态排雷+正向催化+3 深度懒加载 Tab、目录页默认 `AS_OF_1720`+`priority_v1/enhanced_v2`+接入 `/api/v2/watchlist` 自选股增删改。
- **`P5-03` & `P5-04`**：`limit-up`（含 **`event-detail.js:514` 替换 `/api/preview/stock-timeline` 为 `/api/v2/stock/kline`**）与 `sectors` 主切申万 PIT L1/L2/L3（历史日切 `GN` 明确灰显防前视提示）；`focus` 支持按股合并/展开周期、按 `trade_date` 截断防穿越、编辑 `user_note`、区分策略退出归档 vs 当日撤销；`operations` 接通 `daily`、`initialize`、`diagnostics`（单股血缘透视+个人资产 JSON 导入导出）。
- **`P5-05`（T6 硬门禁）**：在 1920×1080 内置浏览器走通黄金闭环与全 8 个正式主导航页（+ `#/catalysts` 建设中空态）真实点击交互，零 Console Error、零 500 响应。

#### 可量化自测与验收命令（Phase 5）
- 静态旧路由清零扫描：`rg "/api/(preview|product|source-symbol)/" web/product/` → **必须返回 0 命中**；
- `npx prettier --check <本轮修改的 web/product/ 文件>`；
- 内置浏览器 1920×1080 真实交互验收全项 PASS。

---

### Phase 6：保留清单剥离、旧路由注销、22 万行旧泥潭退役、灾备演练与终验交付

> **启动铁前提**：必须已取得 `Phase 2 Parity` + `Phase 3 全量初始化` + `Phase 5 T6 浏览器全页验收` 的 **`LOCAL_AUDIT_PASS`**（并获用户确认执行退役），此前严禁触碰任何旧路由或删除旧模块！

| 任务 ID | 任务名称 | 前置依赖 | 精确操作范围 |
| :--- | :--- | :---: | :--- |
| **`P6-01`** | 按保留清单剥离入口、注销旧路由与 22 万行旧泥潭退役 | Phase 5 (`LOCAL_AUDIT_PASS`) | 清理 TDD §1.4 3 大类旧泥潭（~22 万行），按显式保留清单重构精简 `cli.py` 与 `preview_http.py`（零旧模块 `import`） |
| **`P6-02`** | `verify_pro_v2.py` T1–T6 一键全回归与灾备恢复演练 | `P6-01` | 外置总验收脚本 `G:\codex_tmp\test_temp\Stock A\verify_pro_v2.py` + 完整备份/恢复演练 |
| **`P6-03`** | 50 股 BaoStock vs Tushare 跨源口径对照与老库 Focus 只读导入验真 | `P6-01` | 外置报告 `G:\codex work\Stock A 交付\过程资料\REPORT_V2_CrossSource_Diff_50.md` |
| **`P6-04`** | 终检、推送 `feat/tushare-pro-v2` 与更新待办清单 §3.5 | `P6-02`, `P6-03` | `ruff` / `prettier` / `stock_a_git_guard.py` / `git push origin feat/tushare-pro-v2` / 更新 `Stock_A_待办与问题追踪_20261206.md` §3.5 |

#### 核心实现要点与必防坑清单（Phase 6）
- **`P6-01`（显式退役保留清单，严防误删共享模块导致启动崩溃）**：
  - **必须保留并精简解耦的公共资产**：① `src/stock_a/{__init__.py, __main__.py}`；② `src/stock_a/application/{cli.py, runtime_config.py}`（**`cli.py` 仅保留 `product-serve/preview-serve` 及 V2 子命令，剥离顶部全部旧研究 `cli_commands.*` import 并让 `_parser()` 脱钩旧 `cli_commands/parser_registration/`**）；③ `src/stock_a/service/{static_assets.py, serialization.py}` 与重写精简后的 `preview_http.py`（仅保留 `/api/v2/*` 与 `web/product/` 静态服务）；④ `config/runtime.defaults.json` 与 `config/contracts/{market-reference-indices.json, pro-v2-regime-calendar.json}`；⑤ `devtools/stock_a_git_guard.py`（同步清理已删旧文件条目）；⑥ `stock_a_dev_console.ps1` 与 `启动Stock_A_DEV控制台.bat`；
  - 删除后立即执行全仓 AST 静态 import 扫描（0 `ModuleNotFoundError`、0 悬挂引用）+ `python -m stock_a product-serve --help` 验活，确认全部源码满足 `AGENTS.md` A04 单文件 **`≤ 3,000 行`** 且模块职责清晰。
- **`P6-02`**：将完整备份包（`lake/raw/` + `lake/derived/w1_core_freeze/` + `stock_a_v2` 8 表 `pg_dump` + `config/private/` + 自定义 `factors/`）恢复至 `G:/codex_tmp/restore_drill/`，重建 `derived/snapshots/` 验证 100% 一致后清理临时目录。
- **`P6-03`**：严格将换源口径差与算法实现分开归因；验证只读老库导入 Focus 打标 `LEGACY_IMPORTED` 且零写老库。
- **`P6-04`**：逐文件核查 `git diff --cached`，通过 `ruff format --check src/stock_a`、`ruff check --select E701,E702 src/stock_a`、`prettier --check`、`devtools/stock_a_git_guard.py`，中文提交并 `git push origin feat/tushare-pro-v2`（严禁碰 `main`/`dev`）。
- **Phase 6 收口扶正约定（用户已确认）**：Phase 0 已直接采用无 `pro_v2_` 前缀的 8 张原生表名（`wave_watermark / active_snapshot / backfill_checkpoint / job_runs / user_watchlist / watch_pool / watch_daily_track / snapshot_leases`）；待 Phase 6 旧代码退役完成后，将 `src/stock_a/pro_v2/*` 扁平扶正至 `src/stock_a/*`、`migrations_v2/` 归位 `migrations/`；正式切换主线改库名（`stock_a_v2 -> stock_a`）须同步解除 `config.py` / `pg_state.py` 中的 `stock_a_v2` 强校验并先完成完整灾备与回退验证，现阶段绝不改库名。

---

## 3. 关键硬门禁与不可逆操作防呆清单

| 门禁编号 | 硬门禁规则 | 触发/放行时机 | 违规后果与阻断动作 |
| :---: | :--- | :--- | :--- |
| **G1** | **禁止提前删旧路由与 22 万行旧代码** | **Phase 0 ～ Phase 5 全程严禁删除**旧 `/api/preview/*`、`/api/product/*` 路由及现役算法纯核；仅在 **Phase 5 前端全替换 + T6 浏览器验收获 `LOCAL_AUDIT_PASS`** 后，方可在 **Phase 6 (`P6-01`)** 一次性退场 | 提前删除将导致 Parity 无法对账、前端页面崩溃；发现违规立即 `git checkout` 恢复 |
| **G2** | **Parity Harness 双集对账门禁** | **Phase 2 (`P2-07`)** 运行 `400×400` 全域密集集 + `20×1500` 长窗专项集（独立预期由现役纯核直接生成，禁自比） | 离散结论有 1 例不符或连续误差 `> 1e-6`（已备案 2 项旧 Bug 除外），**硬阻断进入 Phase 3 与后续退场** |
| **G3** | **5.5–6.5h 全量初始化分段放行** | **Phase 3 (`P3-06`)**；必须先完成 **50 股全波段小样本演练 PASS**（`P1-05` + `P3-06 Step 1`）并经用户确认，再启动全市场 5,500+ 股一次性断点初始化 | 严禁跳过小样本直接盲跑；强开防休眠、三态限流解析与 100 股 `_inbox` 追加+1,000 股/单域合桶防写放大 |
| **G4** | **双库与双分支物理隔离铁律** | 全程所有 7 个阶段 | 代码仅操作 `feat/tushare-pro-v2`（禁碰 `dev`/`main`）；PG 仅连 `stock_a_v2`（`--pro-v2` 跳过老库 `DataJobCoordinator` 写入，建连强校验 `current_database()='stock_a_v2'`）；生产 `28765` 禁碰；`D:/new_tdx` 永久只读；Token 仅留 `config/private/` 禁打印入 Git |
| **G5** | **防前视与双坐标铁律** | Phase 1 ～ Phase 6 持续校验 | `w1_core_freeze` 按日冻结后拒覆写；TDX GN 历史日物理排除；`AS_OF_1720` 硬拦截 W2/W3/W4 因子；`RAW` 与 `QFQ/HFQ` 严禁混画混算 |

---

## 4. 每阶段独立只读子 Agent 审计与交付回执规范（`Gemini Helium (Medium)` 独立多轮版）

### 4.1 自主独立审计机制（非阻塞开发 + 独立视角与 Token 平衡）
> **策略定版（2026-12-23 用户拍板）**：暂不将 ChatGPT 线上审计作为阶段放行阻断门禁（用户可随时将双目录 `RESULT_V2_P{k}.md` 发给 ChatGPT 线下/线上抽查）；改为**每个小阶段与大阶段自测完成后，由主 Agent 自主发起独立只读子 Agent 外部审计**，全部轮次闭合签发 `LOCAL_AUDIT_PASS` 后直接推进下一阶段。

严格执行以下 **4 条独立审计规则**：
1. **指定模型与三级分层轮次**：所有独立只读审计子 Agent（`TypeName: "research"`）固定指定 **`Model: "Gemini Helium (Medium)"`**，**每轮均开启全新独立子 Agent**（零历史锚定偏见）。
   - **子步骤完成（如 `P1-01a`、`P2-03` 等）**：非强求，由主 Agent 自行判断；涉及核心算法、复杂场景、并发写入或关键状态机时，按需开启 **1–2 轮**独立审计；
   - **小阶段结束（如 Phase 0 / Phase 1 / Phase 4）**：执行 **3–4 轮**独立审计（按复杂度自主分配轮次，每轮聚焦不同切面）；
   - **大阶段结束（如 Phase 2 Parity / Phase 3 全量初始化 / Phase 5 浏览器全页 / Phase 6 退役终验）**：执行 **5–7 轮**独立审计（覆盖算法数学、数据/并发安全、契约一致性、边界反例与回归完整性）。
2. **真独立视角优先**：每轮审计均启动全新独立子 Agent，绝不拿同一会话充当多轮红队，确保每次都能带来陌生人视角；出现 `REWORK` 由主 Agent 修复并复测后再进入下一轮独立核验，直至全部轮次无遗留阻断项。
3. **透传精准索引但不限制自主读取范围**：主 Agent 发起每轮审计时，透传本阶段改动文件清单、关键变更摘要、门禁条款及测试输出作为**起步索引**；**严禁规定死子 Agent 的读取范围**，子 Agent 可根据审计疑点自由读取任意关联源码、合同、迁移或外置测试文件追查到底。
4. **代码行数与精炼裁定原则**：仅以 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`）、职责清晰与功能完整健壮为准绳，**不再考核细粒度百行级文件预算或 15,000 行总上限**；要求子 Agent 输出 `PASS / REWORK` + 按严重度排列的实证缺陷清单（`文件:行号 + 触发反例/依据`），全部轮次闭合后置阶段状态为 `LOCAL_AUDIT_PASS`。

### 4.2 固定文件命名与双目录同步规则（供用户随时抽查/留档）
每完成一个 Phase 的线下自测与独立子 Agent 审计（状态置为 `LOCAL_AUDIT_PASS`），生成唯一精炼交付回执并双目录同步：
- **主路径**：`G:\codex work\Stock A 交付\过程资料\RESULT_V2_P{0..6}.md`
- **同步镜像**：`G:\Google driver sync\Stock_a\RESULT_V2_P{0..6}.md`（校验字节数与 SHA-256 100% 一致；严禁入 Git）

### 4.3 每份回执必填硬证据清单（含独立子 Agent 审计结论）

| 必填章节 | 必须包含的硬证据内容 | 各阶段专属附加硬证据 |
| :--- | :--- | :--- |
| **1. 任务与基准锚点** | 阶段编号、任务 ID 清单、本阶段已推送 `feat/tushare-pro-v2` Commit SHA、工作树干净 | **可机器复验物理隔离命令输出**：`git diff --name-only dev..HEAD -- migrations/` 为空、老库 `stock_a` 与新库 `stock_a_v2` 表数/锚点行数前后对照 |
| **2. 改动文件与职责台账** | 逐文件列出新增/修改路径、职责说明与实际行数（确认符合 `AGENTS.md` A04 单文件 `≤ 3,000 行`） | **`P0` 必附** `stock_a_git_guard.py` 与 `runtime_config.py` 放行清单；**`P6` 必附** 退役统计与全仓 AST 0 死链扫描 |
| **3. 独立预期 vs 实测结果表** | 按测试 ID 逐项列出场景、合同独立预期、实测输出、状态（`PASS/FAIL/BLOCKED/NOT_RUN`）与复核命令 | **`P2` 必附** `400×400` & `20×1500` Parity 逐指标误差表（基准明确来自现役纯核禁自比）及 2 项旧 Bug 成对反例证据 |
| **4. PG 读回与 Parquet 校验** | 独立只读连接核验 `stock_a_v2` 行数/约束/水印/租约清零；Parquet Schema、`NaN/Inf=0`、分区/分桶核查 | **`P0` 必附** 8 表注释覆盖率 100%；**`P1/P3` 必附** `latest_views.sql` 与 `w1_core_freeze` 防覆写实测 |
| **5. 性能、内存与磁盘实测** | 披露首次编译、预热纯算、写盘发布、端到端耗时、峰值内存与实际磁盘占用 | **`P3` 必附** 5 年全量初始化分段耗时 + 重算 `≤30s`/增量 `≤2s`/内存 `≤2.5GB`/磁盘 `≤10GB` 实测；**`P4` 必附** 10 并发 P95 压测表 |
| **6. 边界反例与红队核销** | 逐条核销本阶段必防坑清单（T1 单位/字段、`margin` 过滤、停牌 vs `DATA_MISSING`、TDX 历史拦截、`MAD==0`、退市 0 核销、三态限流等） | **`P5` 必附** 10+ 处断点逐项修复对照 + 1920×1080 真实浏览器黄金闭环交互记录与 `rg` 0 旧路由证明 |
| **7. 已知限制与裁定状态** | 如实标明未实证边界与风险，线下标 `IMPLEMENTED_PENDING_REVIEW`，等待 ChatGPT 裁定 `PASS / REWORK` | **`P6` 必附** 灾备备份恢复一致性证明与 50 股跨源差异报告链接 |

---

## 5. 多会话连续执行与防失忆交接规范

### 5.1 每次新开开发会话的「开工 3 步固定协议」
1. **读看板定断点**：首轮并行读取本计划书 §1.2 全局状态看板 + 上一阶段审计回执 `RESULT_V2_P{k-1}.md` + 核对 `git status` / `git branch`（确认处于 `feat/tushare-pro-v2`）。
2. **核门禁防抢跑**：确认前置阶段状态为 `LOCAL_AUDIT_PASS`（若尚为 `SELF_TESTED` 或独立审计给出 `REWORK` 意见，优先完成修复并复审闭合后再进下一阶段，严禁跨阶段抢跑）。
3. **小步闭环施工**：按当前 Phase 任务 ID（如 `P1-01a → P1-01b → ...`）逐项编码、立即跑对应独立反例单测通过再进下一项，严禁一次性盲写数千行再排障。

### 5.2 每阶段结束的「收口 4 步回写协议」
1. **提交推送分支**：静态检查（`ruff` / `prettier` / `stock_a_git_guard.py`）全通过后，中文提交并 `git push origin feat/tushare-pro-v2`。
2. **产出双目录审计回执**：按 §4.2 写出 `RESULT_V2_P{k}.md` 至 `G:\codex work\Stock A 交付\过程资料\`，同步复制到 `G:\Google driver sync\Stock_a\` 并校验字节数与 SHA-256 一致。
3. **回写本计划书看板**：原地更新本计划书 §1.2 对应阶段状态（`SELF_TESTED` → 经独立只读子 Agent 审计通过后更新为 `LOCAL_AUDIT_PASS`）与完成率，并再次双目录同步本计划书。
4. **同步待办清单 §3.5**：在每个关键里程碑（Phase 0 / Phase 2 Parity / Phase 3 全量初始化 / Phase 5 浏览器验收 / Phase 6 终验）收口时，同步精简更新 `G:\Google driver sync\Stock_a\Stock_A_待办与问题追踪_20261206.md` §3.5 当前进展，确保全局唯一待办账本与实施计划书零脱节。
