# Stock A

面向个人的 Windows 本地 A 股盘后量化研究终端。采用「受控 Parquet 数据湖 + 轻量 PostgreSQL 状态库 + Polars/Numba 向量化计算 + 纯内存 DuckDB 游标池 + FastAPI + Vue 3」现代化单机架构，覆盖市场驾驶舱、申万行业 RRG 轮动、涨停梯队与路径回看、全市场个股筛选与 K 线结构注解、持续观察池/自选资产、以及原生因子实验室与五段式实战策略回测工作台。

---

## 核心架构

- **数据源与三层数据湖**：100% 原生对接 Tushare Pro 2000 积分 31+1 个盘后接口（含 `hk_trade_cal`），本地 TDX `D:/new_tdx` 永久只读且仅提供最新交易日当日 GN 概念参考（历史回看、评分、因子与回测物理排除）。数据湖落于 `config/runtime.defaults.json` 声明的 `runtime.lake_root`（Bronze `raw_source/` 零损耗原始归档 + Silver `raw/` 标准化层 + Gold `derived/snapshots/` 不可变 Parquet 快照），工作临时区物理分离于同盘 `runtime.work_root`。
- **轻量状态库（PostgreSQL）**：唯一连接 `127.0.0.1:5432/stock_a`（schema `stock`，非超管账号 `stock_a`），前向增量迁移位于 `migrations/`（`0001_init.sql` 起），启动建连强制校验 `SELECT current_database() = 'stock_a'`。
- **双引擎与现代前后端**：Polars + Numba 向量化离线计算引擎 + 进程唯一纯内存 DuckDB 游标池；后端采用 FastAPI + Uvicorn（`src/stock_a/api/`，统一路由前缀 `/api/*`），前端采用 Vue 3 + Naive UI + ECharts + Lightweight Charts + Vite（`frontend/`，全站 0 外部 HTTP(S) 链接）。

---

## 文档入口

| 阅读顺序 | 文件 | 职责 |
| :---: | :--- | :--- |
| 1 | [AGENTS.md](AGENTS.md) & [.agents/rules/stock-a-architecture.md](.agents/rules/stock-a-architecture.md) | 共同开发纪律、Git 白名单、核心存储架构与硬门禁 |
| 2 | [PROJECT_SPEC.md](PROJECT_SPEC.md) | Stock A 顶层产品与工程总规格 |
| 3 | [产品需求.md](docs/requirements/产品需求.md) | 产品功能需求终稿（FINAL V3.2） |
| 4 | [技术详细设计.md](docs/design/技术详细设计.md) | 数据湖契约、金融算法、波段调度与 API 详细规格（FINAL V3.2） |
| 5 | [因子与回测详细设计与实施计划.md](docs/design/因子与回测详细设计与实施计划.md) | 原生因子插件体系、四日权责组合仿真与七步防泄漏研究流水线规格 |
| 6 | [因子与策略回测升级设计.md](docs/design/因子与策略回测升级设计.md) | 30 内置因子、安全 AST DSL、Alphalens 体检与五段式策略回测设计 |
| 7 | [开发实施计划.md](docs/design/开发实施计划.md) | 阶段实施进度与验收追踪基准 |
| 8 | [Stock_A_开发与独立验收通用清单_含双端提示词.md](docs/design/Stock_A_开发与独立验收通用清单_含双端提示词.md) | A30 九项强制核验与长期质量验收规范 |

---

## 唯一配置与目录边界

唯一公共配置位于 `config/`（须在 `config/runtime.defaults.json` 的 `configuration_policy.public_files` 登记）：
- [runtime.defaults.json](config/runtime.defaults.json)：运行路径、DEV 服务绑定、数据湖与 `stock_a` 配置；
- [market-reference-indices.json](config/contracts/market-reference-indices.json)：8 大核心市场参考指数与主轴/风格剪刀差合同；
- [regime-calendar.json](config/contracts/regime-calendar.json)：A 股制度变更日历、印花税切日与初始化起点。

私密凭据仅存放于 `config/private/`（`postgresql.credentials.json` 与 `tushare.credentials.json`，永不入 Git），亦支持环境变量 `STOCK_A_PG_DSN` 与 `STOCK_A_TUSHARE_TOKEN` 覆盖。外置测试脚本、过程资料、交付回执与缓存目录均严禁进入源码根或 Git（唯一准入守卫为 `devtools/stock_a_git_guard.py`）。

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

安装包与源码共享唯一正式命令行入口 `stock-a` / `python -m stock_a`（实现于 `src/stock_a/cli.py`）：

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
