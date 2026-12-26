# Stock A（Tushare Pro V2 独立研究主线）

面向个人的 Windows 本地 A 股盘后研究软件（分支 `feat/tushare-pro-v2`）。本分支已完成 **Phase 0–6（工作项 01–38）** 与量化研究工作台升级（Batch Q1–Q5），并按 **G1 硬门禁**在获得用户明确确认后物理退场了非 `pro_v2/` 老 `dev` 代码、旧前端 `web/`、旧库迁移 `migrations/` 与无消费者旧配置（完整老版本仍独立保留于 `dev` 分支，随时可切回；老库 `stock_a` 与生产 `28765` 保持隔离未触碰）。

---

## 核心架构与隔离边界

- **独立数据源与三层数据湖**：100% 原生对接 Tushare Pro 2000 积分 31+1 个盘后接口（含 `hk_trade_cal`，零 `akshare` / 零 `baostock`），本地 TDX `D:/new_tdx` 永久只读且仅提供最新交易日当日 GN 概念参考（历史回看、评分、因子与回测物理排除）。数据湖落于 `config/runtime.defaults.json` 声明的 `pro_v2.lake_root`（Bronze `raw_source/` 零损耗原始归档 + Silver `raw/` 标准化层 + Gold `derived/snapshots/` 不可变 Parquet 快照），工作临时区物理分离于同盘 `pro_v2.work_root`。
- **独立轻量状态库（PostgreSQL）**：唯一连接 `127.0.0.1:5432/stock_a_v2`（schema `stock`，非超管账号 `stock_a`），前向增量迁移位于 `migrations_v2/`（当前 `0001–0010`），启动建连强制校验 `SELECT current_database() = 'stock_a_v2'`，绝不读写老库 `stock_a`。
- **双引擎与现代化前后端**：Polars + Numba 向量化离线计算引擎 + 进程唯一纯内存 DuckDB 游标池；后端采用原生 FastAPI + Uvicorn（`src/stock_a/pro_v2/api/`，共 52 个 `/api/v2/*` 正式端点，零 `/api/preview/*` 旧路由），前端采用 Vue 3 + Naive UI + ECharts + Vite（`frontend/`，全站 0 外部 HTTP(S) 链接）。

---

## 文档入口

| 阅读顺序 | 文件 | 职责 |
| :---: | :--- | :--- |
| 1 | [AGENTS.md](AGENTS.md) & [.agents/rules/pro-v2-isolation.md](.agents/rules/pro-v2-isolation.md) | 共同开发纪律、Git 白名单、双库双分支隔离与 G1–G5 硬门禁 |
| 2 | [Tushare_Pro_V2_产品需求.md](docs/requirements/Tushare_Pro_V2_产品需求.md) | Pro V2 产品需求终稿（FINAL V3.2） |
| 3 | [Tushare_Pro_V2_技术详细设计.md](docs/design/Tushare_Pro_V2_技术详细设计.md) | Pro V2 架构、Parquet 契约、算法、调度与 API 详细规格（FINAL V3.2） |
| 4 | [Tushare_Pro_V2_开发实施计划.md](docs/design/Tushare_Pro_V2_开发实施计划.md) | Phase 0–6 全局进度看板、工作项 01–38 追踪与 G1–G5 门禁 |
| 5 | [Tushare_Pro_V2_Phase4_因子与回测详细设计与实施计划.md](docs/design/Tushare_Pro_V2_Phase4_因子与回测详细设计与实施计划.md) | 原生因子插件体系、四日权责组合仿真与七步防泄漏研究流水线规格 |
| 6 | [Tushare_Pro_V2_Phase6_因子与策略回测升级设计.md](docs/design/Tushare_Pro_V2_Phase6_因子与策略回测升级设计.md) | 30 内置因子、安全 AST DSL、Alphalens 体检与五段式策略回测设计 |
| 7 | [Stock_A_开发与独立验收通用清单_含双端提示词.md](docs/design/Stock_A_开发与独立验收通用清单_含双端提示词.md) | A30 九项强制核验与长期质量验收规范 |
| 8 | [PROJECT_SPEC.md](PROJECT_SPEC.md) / [工程与存储规范.md](docs/design/工程与存储规范.md) / [算法合同与升级规则.md](docs/design/算法合同与升级规则.md) | 历史冻结金融公式、工程约束与参考规范 |

---

## 唯一配置与目录边界

唯一公共配置位于 `config/`（须在 `config/runtime.defaults.json` 的 `configuration_policy.public_files` 登记）：
- [runtime.defaults.json](config/runtime.defaults.json)：运行路径、DEV 服务绑定、数据湖与 `stock_a_v2` 配置；
- [market-reference-indices.json](config/contracts/market-reference-indices.json)：8 大核心市场参考指数与主轴/风格剪刀差合同；
- [pro-v2-regime-calendar.json](config/contracts/pro-v2-regime-calendar.json)：A 股制度变更日历、印花税切日与初始化起点。

私密凭据仅存放于 `config/private/`（`postgresql.credentials.json` 与 `tushare.credentials.json`，永不入 Git），亦支持环境变量 `STOCK_A_V2_PG_DSN` 与 `STOCK_A_TUSHARE_TOKEN` 覆盖。外置测试脚本、过程资料、交付回执与缓存目录均严禁进入源码根或 Git（唯一准入守卫为 `devtools/stock_a_git_guard.py`）。

| 用途 | 路径 |
| :--- | :--- |
| 唯一源码根 | `G:/codex work/Stock A` |
| 交付与过程资料 | `G:/codex work/Stock A 交付` |
| 临时与缓存根 | `G:/codex_tmp` |
| 外置自动化测试套件 | `G:/codex_tmp/test_temp/Stock A` |
| 受控 Parquet 数据湖 | `G:/Stock_A_Data/lake` |
| 受控临时工作区 | `G:/Stock_A_Data/work_tmp` |

---

## 唯一正式 CLI 与本地服务启动

安装包与源码共享唯一正式命令行入口 `stock-a` / `python -m stock_a`（实现于 `src/stock_a/pro_v2/cli.py`）：

```powershell
# 查看全部子命令中文帮助
python -m stock_a --help

# 结构诊断（零 PG 连接、零网络 I/O、不输出私密凭据）
python -m stock_a doctor

# 启动本机 DEV 研究终端服务（仅允许绑定 127.0.0.1:28766，拒绝 28765 或非本机地址）
python -m stock_a serve
python -m stock_a serve --reload

# 离线批跑因子计算、大样本回测与七步研究流水线
python -m stock_a factors
python -m stock_a backtest --help
python -m stock_a research --help
```

前端生产产物构建（同源由 `127.0.0.1:28766` 静态托管 `frontend/dist/`）：

```powershell
npm --prefix frontend run build
```

如需构建 Python 安装包（`flit_core==4.1.0`）：

```powershell
$env:TEMP = 'G:\codex_tmp'; $env:TMP = 'G:\codex_tmp'; $env:TMPDIR = 'G:\codex_tmp'
python -m pip wheel --no-deps --wheel-dir 'G:\codex_tmp\stock-a\wheel' 'G:\codex work\Stock A'
```
