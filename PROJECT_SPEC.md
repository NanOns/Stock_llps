# Stock A PROJECT_SPEC.md：顶层产品与工程总规格

合同：`STOCK-A-PROJECT-SPEC/R16`。服务个人 Windows 本地 A 股盘后量化与结构研究，研究辅助不连接自动交易，不承诺上涨或收益。

## 1. 产品定位与核心研究闭环
- **全市场盘后研究**：覆盖市场温度计与四轴环境 → 申万 L1/L2/L3 行业 PIT 轮动与自定义 RRG → 涨停梯队、封板质量与 `T+1..T+30` 有界路径回看 → 全市场个股多维筛选、双榜分离评分（`FULL_4D / PRICE_BASE`）与按需 K 线结构注解 → 观察池持续生命线、自选股分组与日期化复盘笔记。
- **量化因子与策略工作台**：支持 30 内置原生因子、安全 AST 自定义公式因子、多因子合成、Barra 中性化、Alphalens 因子体检（IC/RankIC/分层收益/换手衰减）、五段式实战策略回测（四日权责分红送转、分段印花税、科创板 200+1 股申报、T+1 与涨跌停可成交约束、风控择时与逐笔 K 线买卖点复盘）及防过拟合七步研究流水线。

## 2. 技术栈与目录结构
- **后端核心 (`src/stock_a/`)**：
  - `config.py` / `cli.py`：运行配置强校验、制度日历/参考指数合同加载、唯一正式命令行入口（`stock-a` / `python -m stock_a`）。
  - `client/`：Tushare Pro 2000 积分 31+1 接口限流采集、质量契约门禁与断点回补。
  - `lake/`：Bronze/Silver/Gold Parquet 分区契约（`'v3.0'`）、不可变快照发布/租约 GC 与进程唯一纯内存 DuckDB 游标池。
  - `compute/`：Polars + Numba 向量化价格特征、限价与涨停共性、温度计、申万 RRG、双榜评分、量价/基本面十灯排雷、K 线结构注解与观察池状态机。
  - `factors/` & `backtest/`：因子协议/注册表/自定义 DSL/Alphalens 体检、四日权责组合仿真、五段式实战策略引擎、单机异步长任务与试验账本。
  - `scheduler/`：PG 状态管理、五波段（W0–W4）编排器、断档/单源缺口补齐与流式满载计算流水线。
  - `api/`：原生 FastAPI + Uvicorn 服务（`127.0.0.1:28766`，统一 `/api/*` 路由），同源托管 `frontend/dist/`。
- **前端终端 (`frontend/`)**：Vue 3 + Pinia + Vue Router + Naive UI + ECharts + Lightweight Charts + Vite，零外部 HTTP(S) 依赖。
- **数据库与配置 (`migrations/`, `config/`)**：PostgreSQL `127.0.0.1:5432/stock_a`（schema `stock`，账号 `stock_a`），前向迁移 `migrations/0001_init.sql` 起；公共配置登记于 `config/runtime.defaults.json`，私密凭据存于 `config/private/`（永不入 Git）。

## 3. 权威详细规范索引
- 产品需求详述：[docs/requirements/产品需求.md](docs/requirements/产品需求.md)
- 系统架构、数据湖契约、算法与 API 规格：[docs/design/技术详细设计.md](docs/design/技术详细设计.md)
- 因子与防泄漏研究流水线设计：[docs/design/因子与回测详细设计与实施计划.md](docs/design/因子与回测详细设计与实施计划.md)
- 因子实验室与实战策略回测设计：[docs/design/因子与策略回测升级设计.md](docs/design/因子与策略回测升级设计.md)
- 长期质量与独立验收清单：[docs/design/Stock_A_开发与独立验收通用清单_含双端提示词.md](docs/design/Stock_A_开发与独立验收通用清单_含双端提示词.md)
- 阶段实施计划与追踪：[docs/design/开发实施计划.md](docs/design/开发实施计划.md)
