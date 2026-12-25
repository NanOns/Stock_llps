---
description: Stock A × Tushare Pro V2 分支物理隔离、独立新库、数据湖与 G1-G5 硬门禁规则（仅 feat/tushare-pro-v2 生效）
---

# Pro V2 分支专属隔离与门禁规则（AGY 原生规则｜V3.2 对齐）

本规则从根 `AGENTS.md` 独立拆出以彻底消除 24 KB 单文件截断风险，与根 `AGENTS.md` 同效，仅在 `feat/tushare-pro-v2` 分支生效。

## 1. 独立分支与物理隔离
- 全程严禁触碰 `dev` / `main` 分支、老库 `stock_a`（`127.0.0.1:5432/stock_a`）与生产服务 `28765`；**不从老库导入任何数据**。
- **G1 保护边界**：Phase 0–5 期间严禁删除**非 `pro_v2/` 的老 `dev` 源码与旧路由**（`src/stock_a/` 除 `pro_v2/` 外的现役算法纯核与 `service/preview_http.py`、`/api/preview/*`、`web/product/`）；进入 Phase 6（工作项 38）退场老 `dev` 实现前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或线上终审 `CHATGPT_AUDIT_PASS`）。**Pro V2 自身 `src/stock_a/pro_v2/` 内的 V3 架构替换与旧移植模块清退不受 G1 阻碍**。

## 2. 独立新库、数据湖与双引擎授权
- `src/stock_a/pro_v2/` 唯一连接 `127.0.0.1:5432/stock_a_v2`（schema `stock`，非超管账号 `stock_a`）；凭据优先 `STOCK_A_V2_PG_DSN`，否则读 `config/private/postgresql.credentials.json` 并强制覆写 `dbname="stock_a_v2"`，建连强校验 `SELECT current_database() = 'stock_a_v2'`。
- 独立前向迁移置于 `migrations_v2/`（从 `0001_pro_v2_init.sql` 起算），全部正式表、列与关键约束须附原生中文注释，禁倒改已应用迁移。
- 获准使用 Tushare Pro 2000 积分 31 个主盘后接口 + `hk_trade_cal` 辅助日历接口（合计 32 接口，100% 原生，彻底取消 `akshare`），Token 仅存 `config/private/tushare.credentials.json`（不入 Git、禁打印）；TDX `D:/new_tdx` 永久只读仅提供最新交易日当日 GN 参考（历史日/行业轮动/评分/因子/回测物理排除）。
- 获准在 `src/stock_a/pro_v2/` 使用 `polars`、`numba`、`pyarrow`、进程唯一纯内存 `duckdb` 游标池与受控 Parquet 数据湖（`pro_v2.lake_root` 放纯正式数据、`pro_v2.work_root` 放临时工作区），仍严禁创建持久化 `.duckdb`、SQLite 或未登记旁路文件。

## 3. 已拍板 V3.2 核心口径与五条硬门禁（G1–G5）
- **开发与审计分工**：Antigravity 负责主力开发、验证与本地独立复核；Codex 暂不进入开发写代码，仅用于只读代码审计或文档审计。
- **实用收敛与 V3.2 架构边界**：文档 `V3.2` 对应物理数据湖/PG Schema 契约版本 `'v3.0'`（基线旧版统一称 `'v2.7'`）；必须支持断档日更、跨年连续更新与单源某交易日缺失自动补齐（含滚动窗口传播；历史补缺不静默覆写已归档历史观察池，历史纠错走受控内部 Service/CLI 入口）；直接以 `ts_code` 为主键；仅观察池入池记录（入池价、入池日、入池理由、`watch_notes`）严格不可覆写；行情/特征历史静默错值走区间重刷或重初始化（未处理存量时严禁写“历史已恢复”）；跨物理 Schema 契约升级（`'v2.7'` → `'v3.0'`）禁止硬链接复用旧契约历史分区。
- **G1–G5 硬门禁（V3.2 现行口径）**：
  - **G1**：Phase 0–5 禁删非 `pro_v2/` 老 `dev` 源码与旧路由，Phase 6 退场需 `LOCAL_AUDIT_PASS` + 用户明确确认（或 `CHATGPT_AUDIT_PASS`）；
  - **G2**：保留成熟算法（A 类：离散 100%、连续 `≤ 1e-6`、估值中秩 `≤ 1e-12`，含 B 类缺陷修正确认）须经独立手算 + 关键旧核对照；V3 现代替代与新算法（M 类：申万 PIT L1/L2 同日相对收益自定义 RRG、双榜分离评分与未知隔离、量价五灯、按需 K 线注解、观察池透明退出、升级版 `amount_ratio20` 参与轴）与 M4 须经 A30 独立手算反例 + 单分支隔离变异 + 未来截断/极端值篡改零泄漏 + 增量全量逐列等价 + 5,500×1,500 满载达标；
  - **G3**：全量 5 年初始化须按「50 股小试 → 本轮 `'v3.0'` 契约且 6 项后置质量门禁通过后原子写 `SUCCESS` 的 Stage 2 短窗实测 + 5,500×1,500 满载压测 + `LOCAL_AUDIT_PASS` → 用户显式授权放行」推进（实施计划文档本身不构成清理实采或 Stage 3 自动放行授权，仍严守 `AGENTS.md` A07）；
  - **G4**：双库双分支物理隔离，外置测试严禁裸删共享库 `active_snapshot` 或残留脏数据；
  - **G5**：严守 `trade_date <= T`、`ann_date <= T` 与 Phase 4 `decision_at` 字段级波段白名单合同（`score_price_base` 纯 W1 17:20 锁死不依赖 18:00 指数复探，终态 `score_flow` 与 `FULL_4D` 综合主榜统一于次晨 W3 09:05 结算，`EVENING_2110` 物理禁读含 W3 字段）；涨停路径回看默认 `as_of_date = trade_date`；RAW 与 QFQ/HFQ 禁混用；TDX GN 历史与回测物理排除。
- 详细阶段看板、85 缺陷映射与工作项见 `docs/design/Tushare_Pro_V2_开发实施计划.md`；新会话开工先读该计划 §1.2 / §2.2 看板 + 上一阶段回执 + `git status/branch`。
