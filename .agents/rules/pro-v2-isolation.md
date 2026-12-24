---
description: Stock A × Tushare Pro V2 分支物理隔离、独立新库、数据湖与 G1-G5 硬门禁规则（仅 feat/tushare-pro-v2 生效）
---

# Pro V2 分支专属隔离与门禁规则（AGY 原生规则）

本规则从根 `AGENTS.md` 独立拆出以彻底消除 24 KB 单文件截断风险，与根 `AGENTS.md` 同效，仅在 `feat/tushare-pro-v2` 分支生效。

## 1. 独立分支与物理隔离
- 全程严禁触碰 `dev` / `main` 分支、老库 `stock_a`（`127.0.0.1:5432/stock_a`）与生产服务 `28765`；**不从老库导入任何数据**。
- Phase 0–5 期间严禁删除旧路由与现役算法纯核；进入 Phase 6（工作项 38）退场旧实现前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或线上终审 `CHATGPT_AUDIT_PASS`）。

## 2. 独立新库、数据湖与双引擎授权
- `src/stock_a/pro_v2/` 唯一连接 `127.0.0.1:5432/stock_a_v2`（schema `stock`，非超管账号 `stock_a`）；凭据优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 并强制覆写 `dbname="stock_a_v2"`，建连强校验 `SELECT current_database() = 'stock_a_v2'`。
- 独立前向迁移置于 `migrations_v2/`（从 `0001_pro_v2_init.sql` 起算），全部正式表与列须附原生中文注释。
- 获准使用 Tushare Pro 2000 积分 31 接口（100% 原生，彻底取消 `akshare`），Token 仅存 `config/private/tushare.credentials.json`（不入 Git、禁打印）；TDX `D:/new_tdx` 永久只读仅提供最新交易日当日 GN 参考（历史日/R03/回测物理排除）。
- 获准在 `src/stock_a/pro_v2/` 使用 `polars`、`numba`、`pyarrow`、进程唯一纯内存 `duckdb` 游标池与受控 Parquet 数据湖（`pro_v2.lake_root` 放纯正式数据、`pro_v2.work_root` 放临时工作区），仍严禁创建持久化 `.duckdb`、SQLite 或未登记旁路文件。

## 3. 2026-12-24 已拍板实用口径与五条硬门禁（G1–G5）
- **开发与审计分工**：Antigravity 负责主力开发、验证与本地独立复核；Codex 暂不进入开发写代码，仅用于只读代码审计或文档审计。
- **实用收敛边界**：必须支持断档日更、跨年连续更新与单源某交易日缺失自动补齐；直接以 `ts_code` 为主键；仅观察池入池记录（入池价、入池日、入池理由、`watch_notes`）严格不可覆写，行情/特征历史静默错值走区间重刷或重初始化（未处理存量时严禁写“历史已恢复”）。
- **G1–G5 硬门禁**：G1 禁提前删旧路由与纯核；G2 Parity 三类拆分（A 类离散 100%、连续 `≤ 1e-6`、估值中秩 `≤ 1e-12`，B 类逐条手算）；G3 全量初始化须 50 股小试 → 短窗全池测容量 → 用户确认放行；G4 双库物理隔离；G5 严守 `trade_date <= T` 与财报 `ann_date <= T`、RAW 与 QFQ/HFQ 禁混用。
- 详细阶段看板与 38 项工作项见 `docs/design/Tushare_Pro_V2_开发实施计划.md`；新会话开工先读该计划 §1.2 看板 + 上一阶段回执 + `git status/branch`。
