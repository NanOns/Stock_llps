---
description: Stock A 正式架构边界、单一数据库 stock_a、受控 Parquet 数据湖与核心质量/防泄漏硬门禁
---

# Stock A 核心架构与硬门禁规则

本规则与根 `AGENTS.md` 同效，约束 Stock A 唯一主线（`dev` / `main`）的全部日常迭代、Bug 修复与演进开发。

## 1. 唯一数据库、数据湖与双引擎边界
- **唯一 PostgreSQL 状态库**：`127.0.0.1:5432/stock_a`（schema `stock`，非超管账号 `stock_a`）；凭据优先 `STOCK_A_PG_DSN`，否则读 `config/private/postgresql.credentials.json`，建连强校验 `SELECT current_database() = 'stock_a'`。严禁触碰无关数据库（如 `market_research`）。
- **前向增量迁移**：统一置于 `migrations/`（`0001_init.sql` 起），全部正式表、列与关键约束须附原生中文注释，禁倒改已应用迁移正文。
- **数据源边界**：100% 原生对接 Tushare Pro 2000 积分 31 个主盘后接口 + `hk_trade_cal` 辅助日历接口（合计 32 接口，零 `akshare` / 零 `baostock`），Token 仅存 `config/private/tushare.credentials.json`（不入 Git、禁打印）；本地 TDX `D:/new_tdx` 永久只读仅提供最新交易日当日 GN 概念参考（历史日回看、行业轮动、评分、因子与回测物理排除）。
- **双引擎与受控 Parquet 湖**：获准在 `src/stock_a/` 使用 `polars`、`numba`、`pyarrow`、进程唯一纯内存 `duckdb` 游标池与受控 Parquet 数据湖（`runtime.lake_root` 放纯正式数据、`runtime.work_root` 放同盘临时工作区，强校验同卷原子切换），仍严禁创建持久化 `.duckdb`、SQLite 或未登记每日旁路文件。

## 2. 核心口径与硬门禁（G2–G5）
- **物理契约与不可变快照**：当前数据湖/PG Schema 契约版本为 `'v3.0'`；必须支持断档日更、跨年连续更新与单源某交易日缺失自动补齐；直接以 `ts_code` 为主键；仅观察池入池记录（入池价、入池日、入池理由、`watch_notes`）严格不可覆写；跨物理 Schema 契约升级禁止硬链接复用旧契约历史分区。
- **G2（算法与数值验真）**：核心金融算法须经 A30 独立手算反例 + 单分支隔离变异 + 未来截断/极端值篡改零泄漏 + 增量全量逐列等价验收。
- **G3（全量历史采集门禁）**：超过 120 自然日的大池历史采集（Stage 3）须经 Stage 2 质量门禁落库通过并获用户显式授权（实施计划文档本身不构成采集自动放行授权）。
- **G4（共享库零污染）**：外置测试严禁裸删共享库 `active_snapshot` 或残留脏数据，PG 测试默认单事务 `ROLLBACK` 并异连接验零残留。
- **G5（时间与波段防泄漏）**：严守 `trade_date <= T`、`ann_date <= T` 与 `decision_at` 字段级波段白名单合同（`EOD_1720` 纯 W1 锁死、`EVENING_2110` 物理禁读 W3 字段、`NEXT_OPEN_0905` 统一结算终态）；涨停路径回看默认 `as_of_date = trade_date`；RAW 与 QFQ/HFQ 禁混用；TDX GN 历史与回测物理排除。
- 详细设计与阶段看板见 `docs/design/技术详细设计.md` 与 `docs/design/开发实施计划.md`。
