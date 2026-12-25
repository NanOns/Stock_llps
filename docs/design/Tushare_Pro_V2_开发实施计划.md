# Stock A × Tushare Pro V2 分阶段开发实施计划书（V3.0）

> **文档版本**：V3.0（`REVISED_20261225_V3_SELECTIVE_UPGRADE`｜对齐 `PRD / TDD FINAL V3.0` + 2026-12-24 实用收敛 + 2026-12-25 零信任深审定案 + **2026-12-25 用户拍板战略升级**：暂停旧口径 Batch 5，放弃与旧 `dev` 重状态机 100% Parity 对齐，改按**「择优采用 + 现代升级」**重构 Batch 5–7 与 Phase 4 路线，前端新模块延后，优先打牢新算法、数据湖与 API 底座）  
> **编制日期**：2026-12-25  
> **目标分支**：`feat/tushare-pro-v2`（完全独立分支，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **目标数据库**：独立新库 `127.0.0.1:5432/stock_a_v2`（schema `stock`，属主 `stock_a`，原生无前缀表，前向迁移 `0001–0005...`）  
> **目标数据湖**：`G:/Stock_A_Data/lake/`（纯正式数据，`pro_v2.lake_root`；V3 瘦身后真实分配块稳态目标 `≤ 6–8 GB`，全量重建峰值 `≤ 11 GB`）；运行临时工作区 `G:/Stock_A_Data/work_tmp/`（`pro_v2.work_root`）  
> **代码规模原则**：遵循 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`）与 `GEMINI.md` §5/§6（路由与查询分离、阈值集中 `thresholds.py`、零旧入口兼容壳）；外置测试置于 `G:\codex_tmp\test_temp\Stock A\` 不入 Git

---

## 0. 已锁定权威基准与 V3.0 定案口径

### 0.1 唯一权威文档与环境基准
1. **PRD 终稿（FINAL V3.0）**：`G:\codex work\Stock A\docs\requirements\Tushare_Pro_V2_产品需求.md`
2. **TDD 终稿（FINAL V3.0）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_技术详细设计.md`
3. **T1 账号连通实测档案（39 探测 PASS）**：`G:\codex_tmp\test_temp\Stock A\t1_probe_result_20261223.json`（保留本账号实测证据，不推断永久权限，失权仅降级依赖项）。
4. **长期开发质量与独立验收规范**：`G:\codex work\Stock A\docs\design\Stock_A_开发与独立验收通用清单_含双端提示词.md`（同步 `AGENTS.md` A30 与 `GEMINI.md` §7，全程强制生效）。
5. **凭据与隔离**：`config/private/tushare.credentials.json` 不入 Git；PG 强校验 `SELECT current_database() = 'stock_a_v2'`；彻底取消 `akshare`。

### 0.2 已由用户拍板的核心口径（截至 2026-12-25 V3.0 战略定案）
1. **估值 5 年分位并列算法**：仅 `PE_TTM / PB / dv_ttm` 算 5 年中秩分位 `(小于数 + 0.5 × 等于数) / 总数`（先截 1,250 根 `ACTUAL` 再滤正值，有效 `< 250` 置空，负 PE/PB 不给低估分位，股息率零值单标）；`PS_TTM / 市值 / 换手` 仅展示原值。
2. **因子分期范围与去重**：M6 先完成声明式因子框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环上线；Tushare `doc_id=486` 其余 **202 项具名公开因子**作为后续按需扩展池分批补齐（`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式标 `FORMULA_UNAVAILABLE`）。
3. **温度计、财报与龙虎/北向冻结口径**：温度计 6 维冻结等权（切换前 EOD 5 / FULL 6，切换后 EOD 4 / FULL 5，缺维置 `UNKNOWN` 不重权），250 日中秩分位；`ALG-26` 趋势轴（`399317.SZ`）与压力轴保持冻结公式；成交额先算三板 20 日均额再取 250 日分位；北向仅展示净流入不展示占比并接 `hk_trade_cal`；预告正基数下限 `>= 30%` 命中高增长、快报优先、首页按 `(prev_open_date, T]` 涵盖周末；折价大宗 30 日与回购 90 日统一自然日（含当日）；龙虎榜 1D 机构净买按 **5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔 `side`）去重**。
4. **正常使用必保能力与务实边界**：完整支持断档日更、跨年连续更新与单源某交易日缺失自动补齐（含 W2/W4/W3 北京时间发布截止窗门禁与 8 域按股/周频/概念增量更新）；直接以 `ts_code` 为主键；**不从老库 `stock_a` 导入数据**；仅入观察池冻结入池价与理由；观察池停牌日视图沿用最近 `ACTUAL` 展示并标注；历史静默错误走区间重刷或重新初始化。
5. **零信任深审后门禁冻结与零污染铁律**：继续冻结 G3 Stage 3（5 年全量初始化）与 Phase 4（工作项 `30–35`），待 Batch 5–7 重构闭合、5,500×1,500 真实满载压测达标并重跑新 Stage 2 验收获 `LOCAL_AUDIT_PASS` 后，再请示用户放行 Stage 3 与 Phase 4；严禁外置测试裸删共享库 `active_snapshot` 或遗留脏水印。
6. **【2026-12-25 V3.0 战略升级拍板】放弃旧 `dev` 重状态机 Parity，全面择优采用 + 现代升级**：
   - **保留并精炼**：通用价格双管道（废除 `D0_SESSION_R2` 第三管道）与连续量价原子特征（`d0_amr20` 更名 `amount_ratio20` 供温度计与筛选通用）、`RPS5/20/60/120`、5 年估值中秩分位、权威 `stk_limit` 四态/3 制度/连板/申万分制度涨停共性与演化（`limit_events` 仅留极轻出生事实，T+1..30 后续路径改 DuckDB 按需实时联查与回测引擎，取消日更跨年回写）、`MKT-02` + `ALG-26` 四轴 + 双轨温度计、申万 PIT 行业基础指标、财报 PIT / `FUND_CHANGE` / F-Score / SUE / Sloan、资金/两融/龙虎榜/大宗、五灯三正向、以及五波段调度与观察池；
   - **正式裁撤与现代平替**：
     - 裁撤 `R03`（10 步 Rotation / `r03_birth_baskets` / `r03_basket_daily_state` / 逐股 LOO）→ 平替为 **申万 PIT L1/L2 行业 RRG 相对轮动 + 资金/涨停/宽度/防独狼主线综合评分**（`sector_rrg_engine.py`）；
     - 裁撤 `D0` 四场景硬编码、`Priority V1`（8 层字典序）、`Near-Miss`（`stock_near_miss`）、五维量价 `R1–R11` 外包络与 `stock_radar_events` 状态表 → 平替为 **五维轻量量价风控灯 + 四维透明连续综合评分（`score_price_base / composite_score` + 5 套风格预设）+ 首页高价值异动聚合**（`scoring_engine.py`）；
     - 裁撤 `D1` 全市场落盘状态机（`d1_structure_anchors`）→ 平替为 **单股 K 线按需纯函数结构注解器**（`kline_structure_annotator.py`，0 落盘、实时 QFQ 坐标、零未来泄露）；
     - 裁撤 `D2` 12 步状态机（`d2_episode_state`）→ 统一收口至 **PG `watch_pool` 观察池生命周期**（前向迁移 `0005`，双层 10 灯警报掩码 + 透明止损/回撤/MA20 退出规则）；
     - 裁撤旧工作项 30 的 `旧 13 规则 / M5 耦合壳 / FEP 耦合壳` → 将**日期平权聚合与同板同市值同行业对照基准**吸收进 Phase 4 统一的 `SIGNAL_STATS` + 4 套现代多维共振模板；
   - **前端策略**：首页/行业页/选股页的全新视觉模块后置（数据与算法底座打牢后按需快速迭代），Batch 6 仅完成 API V3 契约升级与既有页面兼容性接线/Bug 修复。

---

## 1. 全局进度总控看板（里程碑视图 + Phase 映射）

### 1.1 可见交付阶梯

| 可见交付里程碑 | 对应工作项 | 累计能做什么 | 仍不能宣称什么 |
| :--- | :---: | :--- | :--- |
| **M1 基础可靠** | `01–05` | 31 接口采集、分页、断点恢复、原子发布、双坐标价格与周月 K 线无丢数 | 全市场数据齐备 |
| **M2 首个页面闭环** | `06–09` | 空湖→初始化→一键补日→切日→K 线与基础画像→重启读回 | 全市场研究完成 |
| **M3 现代研究主干（V3）** | `10–19`（经 Batch 5 升级） | 权威涨停共性 + 申万 PIT RRG 轮动 + 五维量价风控灯 + 四维透明连续综合评分 + 按需 K 线结构注解，5,500×1,500 满载达标 | 全历史数据与回测闭环 |
| **M4 新数据可解释** | `20–24` | 财报 PIT/F-Score/SUE/Sloan/`FUND_CHANGE`、资金/龙虎/两融、五灯三正向、双轨温度计/`ALG-26` | 长期样本外收益验证 |
| **M5 可连续复盘** | `25–29` | 断档/跨年/单源补缺、8 域增量、观察池统一生命周期（解耦 D2）、Stage 3 无长锁断点与 5 年初始化 | 已验证交易净收益 |
| **M6 因子与回测闭环** | `30–35` | 通用信号统计（日期平权+匹配对照）+ 4 套共振模板 + 声明式因子框架 + 15 项裁判回测 + `AGY_V4/Astra V4` | 202 因子全量扩展（按需分批） |
| **M7 全页验收与可控退场** | `36–38` | 全站 19 路由与 8 主导航浏览器验收、轻量个人资产恢复；获 G1 批复后退场老 `dev` 代码 | 自动授权改库名或切生产 |

### 1.2 Phase 0–6 全局状态总控看板

> **状态枚举**：`TODO`｜`IN_PROGRESS`｜`PARTIAL`｜`REWORK_REQUIRED`｜`SELF_TESTED`｜`LOCAL_AUDIT_PASS`｜`BLOCKED`｜`SUPERSEDED_BY_V3_ARCH`（因 V3 架构升级正式由新引擎替代）

| 阶段 | 映射工作项 | 核心目标 | 当前状态 | 放行红线（Hard Gate） | 回执文件 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| **Phase 0** | `01` | 环境、守卫、配置、迁移 `0001–0004` 与底座 | `LOCAL_AUDIT_PASS` | Batch 1 已闭合底层硬化与共享库清理 | `RESULT_V2_REWORK_B1.md` |
| **Phase 1** | `01–05` | 31 接口采集、快照发布、DuckDB 游标池、断点续传、基础底座与 K 线 | **`PARTIAL`（B1 已 PASS；剩 B5/B7 性能与回归）** | Batch 5 闭合 `UPSERT_DATES` 跳过父快照重算 `sanitize_df`（`P1-06`）；Batch 7 闭合回归 | `RESULT_V2_REWORK_B1.md` |
| **Phase 1.5** | `06–09` | V2 独立启动、基础路由、价格双管道与原子特征、W0/W1 最小闭环 | **`REWORK_REQUIRED`（B1/B2/B4 已修大部分；待 B5 瘦身加速与 B6 API 接线）** | Batch 5 去除 `D0_SESSION_R2`、完成 5,500×1,500 满载加速与真增量；Batch 6 闭合 API/前端接线 | `RESULT_V2_REWORK_B4.md` |
| **Phase 2（V3 升级）** | `10–19` | 权威涨停共性（轻量化）+ **申万 PIT RRG 轮动 + 四维连续综合评分与量价风控灯 + 按需 K 线注解** + **【新 G2】** | **`IN_PROGRESS`（Batch 5 执行 V3 架构替换与满载压测）** | **【新 G2】** 清退旧移植代码与 6 表；三大新引擎独立手算/变异/防泄漏 PASS；5,500×1,500 全量 ≤ 30s、单日 ≤ 2s、峰值内存 ≤ 2.5 GB | 待 `RESULT_V2_REWORK_B5.md` |
| **Phase 3** | `20–29` | 财报 PIT、资金/两融/龙虎榜、五灯三正向、双轨温度计、**观察池统一生命周期（迁移 `0005`）**、五波段调度、Stage 2/3 **【G3】** | **`PARTIAL`（B3/B4 已 `LOCAL_AUDIT_PASS`；G3 Stage 3 冻结待 B5–B7 收口）** | **【G3 冻结】** Batch 5 闭合 M4 向量化增量与观察池迁出 D2（`0005`）；Batch 6/7 闭合 API/回归与新 Stage 2 实采体检 PASS 后请示放行 Stage 3 | `RESULT_V2_REWORK_B3.md` / `B4.md` |
| **Phase 4** | `30–35` | **通用条件统计与 4 套现代共振模板**、声明式因子注册表、15 项裁判回测、`AGY_V4 / Astra V4` 闭环 | **`BLOCKED`（冻结待 Batch 5–7 收口）** | 须先完成 Batch 5–7 并通过新 Stage 2 验收 | `RESULT_V2_P4.md` |
| **Phase 5** | `36–37` | 19 路由全方法与 8 主导航（含后续按需扩展的新 UI 模块）、轻量个人资产恢复、T6 1920×1080 浏览器验收 | `TODO` | 19 路由全通；V2 前端运行路径 0 旧路由引用；T6 浏览器与备份恢复演练 PASS | `RESULT_V2_P5.md` |
| **Phase 6** | `38` | 按保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由 | `TODO` | **【G1】** 须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）；AST 0 死链、守卫全绿 | `RESULT_V2_P6.md` |

---

## 2. 工作项 01–38 细粒度追踪（同步 V3.0 裁决）

> **说明**：下表记录 `01–38` 的现行目标与状态；当前唯一活跃施工队列以 **§2.2 重整后 Batch 1–7 作战表**为准。

| 项 | 前置依赖 | 当前状态 | V3.0 现行核心工作 | 独立通过条件与 V3 变更说明 |
| :-: | :---: | :---: | :--- | :--- |
| **01–05** | 已有 | `LOCAL_AUDIT_PASS`（B1 已闭合；余 `P1-06` 归 B5） | 配置解耦、前向迁移 `0001–0004`、31 接口采集清洗硬化、断点续传、原子发布与周/月 K 线 | Batch 1 全部反例与 Stage 2 申万下钻/周月 K 手算 PASS；Batch 5 补 `UPSERT_DATES` 免父快照重复 `sanitize_df` |
| **06** | `04, 05` | `PARTIAL`（待 B6 接线收口） | V2 独立启动、基础路由与前端顶栏/K 线/诊断框架 | Batch 6 闭合 `get_status/catalog/jobs`、`TopBar` 绿灯、残缺周月 K 禁绘蜡烛与分页/轮询修复 |
| **07–08** | `05` | `IN_PROGRESS`（B5 瘦身+加速） | **V3 精简**：废除 `D0_SESSION_R2` 第三管道与旧 Seed/D2 离散门；保留双管道原子特征（`amount_ratio20` 等）、Numba BIT 5 年估值中秩分位、`RPS5/20/60/120`、相对市场与落选原因 | 复用/精炼工作区 `_numba_price_core.py` 与 `rolling_percentiles.py` BIT 核；5,500×1,500 价格+横截面+分位满载达标 |
| **09** | `03, 06, 08` | `LOCAL_AUDIT_PASS`（B4 闭合调度；B5 补真增量） | W0/W1 顺序与 `suspend_d` 守卫、断档升序推进、`wave_source_status` 缺口补齐 | Batch 4 已闭合全部调度正确性；Batch 5 废除 2,300d 伪增量改受影响窗真增量 |
| **10–11** | `05, 07` | `IN_PROGRESS`（B2 修正；B5 轻量化+Numba） | 权威 `stk_limit` 四态/3 制度（2026-07-06 主板 ST 10%）/连板梯队 + **轻量化 `limit_events` 出生表（去跨年 T+1..30 回写，改 DuckDB 按需实时联查）** | 保留 Batch 2 修复的新股 `ordinal`/哨兵限价/`excluded_st`；Batch 5 接入 `_numba_limit_core.py` 加速并移除跨年刷新 |
| **12–13** | `08, 10` | **`IN_PROGRESS`（V3 升级为 RRG 轮动引擎）** | **替代旧 R03 Rotation/冻结篮子/逐股 LOO**：构建 `sector_rrg_engine.py`（申万 PIT L1/L2/L3 基础指标 + 等权净值 + JdK `rs_ratio/rs_momentum`/四象限/连续天数 + 防独狼 `sector_strength_score`） | 极简 3 行业×80 日手算反例 + 隔离变异 + 未来截断零泄漏 + 5,500×1,500 全历史 `< 0.2s` |
| **14** | `11–13` | `PARTIAL`（B2 修正；B5/B6 联调） | 申万行业分制度涨停共性（`commonality_lift`）与跨日演化（含/不含 ST 双口径），对接 `sector_daily_metrics` 与 `/api/v2/sectors/board` & `/limit-up/board` | 同家数不同成员演化、剔 ST 重算、按需 T+1..30 联查与行业 RRG 看板全链对账 PASS |
| **15–18** | `08, 12–14` | **`SUPERSEDED_BY_V3_ARCH`（B5 新引擎平替）** | **正式裁撤** `D0 / D1(落盘) / D2 / Priority V1 / R1–R11 / Near-Miss / stock_radar_events`；**平替落地**：① `scoring_engine.py`（五维轻量量价风控灯 + 四维透明连续综合评分 + 5 套预设）；② `kline_structure_annotator.py`（单股 K 线按需纯函数结构注解，0 落盘） | 物理删除 6 张旧表与旧移植源码；新评分与按需 K 线注解均通过 A30 手算反例 + 隔离变异 + 未来截断零泄漏 |
| **19** | `10–18` | **`IN_PROGRESS`（升级为新 G2 门禁）** | **【新硬门禁 G2】** 核心保留项对账 + V3 三大新引擎独立手算/变异/防泄漏 + 5,500×1,500 全市场满载实测验收 | 随 Batch 5 + Batch 7 收口完成并签发 `LOCAL_AUDIT_PASS` |
| **20–24** | `02, 05, 10` | `LOCAL_AUDIT_PASS`（B3 闭合；B5 补 M4 增量向量化） | 财报 PIT / `FUND_CHANGE` / F-Score / SUE / Sloan、资金/两融/龙虎榜 5 键去重/大宗、五灯三正向、双轨温度计/`ALG-26` | Batch 3 全部 6 项 P0 闭合；Batch 5 将 `thermometer` 切至 `amount_ratio20` 并完成 M4 向量化增量提速（`P0-24`） |
| **25** | `09, 19, 24` | `IN_PROGRESS`（B5 重构 5 步线性 DAG） | 5 步纯向量化线性计算 DAG（价格→涨停共性→行业 RRG→M4→多维综合评分）与真增量流式物化 | 5,500×1,500 全量 ≤ 30s、单日增量 ≤ 2s、断档/跨年与全量 100% 等价 |
| **26** | `23, 25` | `IN_PROGRESS`（B4 已闭合基础；B5 迁出 D2 + 批量写） | **观察池统一生命周期升级**：前向迁移 `0005` 解耦 D2、接入双层 10 灯预警掩码与透明止损/回撤/MA20 退出规则；仅更 `ACTIVE` 改批量 SQL（`P1-34b`） | 保留 B4 停牌沿用上日、入池即算日轨与防穿越成果；新止损/回撤/双层警报手算反例与批量 SQL 性能 PASS |
| **27** | `25, 26` | `LOCAL_AUDIT_PASS`（B4 已闭合；B5 切新 DAG） | 五波段调度、W2/W4/W3 发布截止窗、8 域增量、计划预览/取消/恢复与单源补缺定向重算（`P1-37a`） | Batch 4 全绿；Batch 5 闭合单源小缺口不触发全市场核心重算 |
| **28–29** | `27` + 用户确认 | **`PARTIAL`（Stage 3 冻结待 B5–B7 与新 Stage 2 体检）** | **【硬门禁 G3】** Batch 7 清理重跑新 Stage 2 全市场短窗实采（检验新 6 项质量门禁）→ 获 `LOCAL_AUDIT_PASS` 后请示用户放行 Stage 3（5 年全量无长锁断点初始化） | 新 Stage 2 0 物理违例、评分/RRG/资金/温度计全非空、PG 零污染 |
| **30** | `19, 25` | **`TODO`（V3 简化升级）** | **【替代旧 13 规则/M5/FEP】** 构建通用条件事件统计器（`SIGNAL_STATS` 前置引擎）与 **4 套现代多维共振基准模板**（吸收日期平权聚合 + 同板/同市值/同行业对照基准精华） | 任意筛选条件 T0 路径、日期平权（100 股+1% 与 1 股-10% 得 -4.5%）与匹配对照独立手算 PASS |
| **31–35** | `20, 30` | `BLOCKED`（待 B5–B7 收口解冻） | 声明式因子注册表（去 `D0_SESSION_R2`、行业/规模中性化 3 反例）、15 项裁判回测、自动研究 7 步循环、代表性核心因子与 `AGY_V4 / Astra V4` 适配器 7 项硬核验（202 公开因子其余按需扩展） | 15 项裁判手算会计、未来截断不变性、7 项 V4 硬证据与回测 10s 超时释资源全过 |
| **36–37** | `29, 35` | `TODO` | 19 路由全方法与 8 主导航收齐（含后续按需扩展的前端新视觉模块）、轻量个人资产备份恢复与 **T6 1920×1080 内置浏览器全页交互验收** | 19 路由对账 PASS、V2 运行路径 0 旧路由引用、0 Console Error / 0 500、断网冷启动与恢复演练 PASS |
| **38** | `37` + **G1 批准** | `TODO` | 按显式保留清单分批退场非 `pro_v2/` 老 `dev` 代码与旧路由，终验推送 `feat/tushare-pro-v2` | **需用户明确确认（或 `CHATGPT_AUDIT_PASS`）**；全仓 AST 0 死链、静态守卫全绿 |

### 2.1 202 项公开因子按需扩展轨道
保持原拍板口径不变：M6 先交付声明式因子框架、代表性核心因子、`AGY_V4 / Astra V4` 适配与回测闭环；Tushare `doc_id=486` 其余 202 项具名公开因子按需分批扩展（`yoy_roe` 与 `delta_roe` 独立注册；99 项缺公式标 `FORMULA_UNAVAILABLE`），仅按需物化在研/生产因子。

### 2.2 Phase 0–3 零信任返修与 V3.0 架构重构分批作战表（Batch 1–7｜当前唯一活跃执行看板）

> 对应零信任审计报告 `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md`（共 85 项缺陷：30 P0 / 36 净 P1 / 19 P2）。下表将全部 85 项精确映射至「已完成保留 / V3 架构升级核销（`SUPERSEDED_BY_V3_ARCH`）/ 重整后 Batch 5–7 必修」，零漏项。

| 批次 | 当前状态 | 缺陷映射与核销口径 | 核心改造范围（V3.0 定案） | 独立放行硬门禁 |
| :-: | :---: | :--- | :--- | :--- |
| **Batch 1** | **`LOCAL_AUDIT_PASS`**（100% 有效保留） | `P0-01, 02, 03, 04, 07a, 18a(随D1退役自动归零), 30a`；`P1-01..03, 05, 07, 28`；`P2-01..03, 15` | 数据底座、恢复探针、申万 `industry_code` 下钻、维表实体键、周/月 K、锁文件、迁移 `0004`、`stock_a_v2` 脏行清理、裁撤 `w1_core_freeze/top10_holders` | 已闭合（见 `RESULT_V2_REWORK_B1.md`；远期 `ex_date` 1 项 P1 修复归 Batch 7 收口轮终核） |
| **Batch 2** | **`LOCAL_AUDIT_PASS`**（精华保留，旧状态机随 B5 退场） | **永久保留**：`P0-08a, 10`；`P1-10, 15, 17`；`P2-07, 16`<br/>**随 B5 退役**：`P0-09, 12, 13, 14, 15, 17`；`P1-14, 16a, 21a, 22a, 23a, 24a, 25, 26`；`P2-08, 10, 11a` | 保留复牌/首日 `pct_chg`、新股 `ordinal` 与哨兵限价过滤、`T\d{5}` 退市码、`is_delisting_period` fail-closed、涨停 `excluded_st` 与共性演化修复；历史 commit 无需回滚，旧移植源码在 B5 直接替换清退 | 已闭合（见 `RESULT_V2_REWORK_B2.md`） |
| **Batch 3** | **`LOCAL_AUDIT_PASS`**（100% 黄金保留） | `P0-19, 20, 21, 22, 23, 29`；`P1-29, 30, 31a`；`P2-13, 14, 15(fund)` | 龙虎榜 1D 5 键剔 `side` + `MULTI_DAY`、分红/预告全历史 PIT、五灯真实全窗与减持 `begin_date/close_date`、回购演进流、`ALG-26` 冻结恢复 + `hk_trade_cal`、行业资金/估值回填与 8 张详情表撤回保护 | 已闭合（见 `RESULT_V2_REWORK_B3.md`） |
| **Batch 4** | **`LOCAL_AUDIT_PASS`**（100% 黄金保留） | `P0-06, 07b, 25, 26, 27, 28`；`P1-34a, 37b, 38, 39a`；`P2-04, 05b, 17, 18` | W0/W1 顺序与 `suspend_d` 守卫、W2/W4/W3 发布截止窗、8 域增量更新器、断档升序推进、Stage 3 无长锁断点、观察池双轨与停牌展示、Stage 2 门禁框架 | 已闭合（见 `RESULT_V2_REWORK_B4.md`） |
| **Batch 5** | **`NEXT`（V3 重构主战批）** | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P0-16`、`P0-11(R03/LOO)`、`P1-16b`、`P1-23b`<br/>**保留必修**：`P0-05, 11(涨停), 24`；`P1-06, 34b, 37a`；`P2-06` + **V3 架构升级全部核心项** | ① **物理清退旧移植**：移除 `d0/d1/d2/risk_priority/radar_near_miss/profile_gates/sector_r03` 旧状态机代码与 6 张旧湖表；瘦身 `price_features / daily_cross_section / sector_daily_metrics / limit_events` Schema 与注册表；<br/>② **落地三大 V3 现代引擎**：`sector_rrg_engine.py`（申万 PIT RRG + 防独狼主线评分）、`scoring_engine.py`（5 维量价风控灯 + 4 维连续综合评分 + 5 套预设）、`kline_structure_annotator.py`（单股 K 线按需纯函数注解，0 落盘）；<br/>③ **新旧资产配套升级**：`thermometer_engine.py` 切 `amount_ratio20`；前向迁移 `0005` + `watch_pool_engine.py` 解耦 D2、接入双层 10 灯警报与透明止损/回撤退出并改仅更 `ACTIVE` 批量 SQL；`pipeline_steps / wave_orchestrator / stage3_init_pipeline / pilot_drill` 切换 5 步线性 DAG 与新 6 项 Stage 2 门禁；<br/>④ **满载性能与真增量闭包**：精炼复用工作区 `_numba_price_core.py`（去 `D0_SESSION_R2`）、`rolling_percentiles.py` BIT 核与 `_numba_limit_core.py`（去 R03/LOO）；M4 改向量化增量物化；废 2,300d 伪增量改受影响窗真增量；`UPSERT_DATES` 跳过父快照重算 `sanitize_df`；单源远期缺口定向最小重算 | **本机 5,500 股 × 1,500 日真实满载实测硬门禁**：全量重算 ≤ 30s、常规单日增量 ≤ 2s、进程树峰值内存 ≤ 2.5 GB（硬顶 ≤ 8 GB）；三大新引擎与观察池新规均通过 A30 独立手算反例 + 隔离变异 + 未来截断零泄漏 + 双域/金融二审 `LOCAL_AUDIT_PASS` |
| **Batch 6** | **`TODO`（API V3 升级 + 前端兼容修复，新视觉模块后置）** | **核销（`SUPERSEDED_BY_V3_ARCH`）**：`P1-21b, 22b, 24b`；`P2-09(stock_loo), 12`<br/>**保留必修（V3 对齐）**：`P0-08b`；`P1-11, 12, 18, 19, 27, 31b, 32, 35, 36`；`P2-05a, 11b, 19` | 升级 `post_stocks_screen`（V3 全维白名单 + 四维综合分默认排序与 5 套预设）、`/market/overview`（RRG 异动 + 综合强榜 + 观察池预警）、`/sectors/board`（RRG 坐标/尾迹/主线得分）、`/limit-up/board`（按需实时 T+1..30 联查与剔 ST 修正）、`/stock/kline`（接入按需 QFQ 结构注解）、`/stock/profile`（行业中文名 + L2 RRG + 双层 10 灯 + `is_st` 三态保留）、`/stock/tab`（补齐 F-Score 9 分项/SUE/Sloan/`FUND_CHANGE`/融资净买/60 日龙虎榜明细）；修复 `TopBar / TradingKlineChart / StockFundamentalTabs / SectorsBoard / LimitUpBoard / WatchPoolView / OperationsCenter` 既有 Bug 与字段兼容，接入 `/watchlist` 与 `/jobs/{plan,cancel,recover}`，补齐 `get_diagnostics` 磁盘统计 | 全部受影响 API 路由字段/单位逐项对账 PASS；`vite build` 零错；既有前端全链兼容可用（全新首页/行业/选股展示模块后置不阻塞本批） |
| **Batch 7** | **`TODO`（真回归重构 + 新 Stage 2 实采收口）** | `P0-18b, 30b`；`P1-07b, 13b, 20, 33, 39b`（合并复核 B1 远期 `ex_date` 1 项 P1） | 废除全部“假穿刺”测试与裸删共享库 `active_snapshot` 代码；重建覆盖 V3 全栈（三大新引擎 + 保留核心 + M4 + 观察池 + 调度 + API + 5,500×1,500 规模）的真穿刺永久回归套件；清理并**重跑真实 Stage 2 全市场短窗实采与独立体检** | 永久回归 100% 绿；新 Stage 2 实采 0 物理违例、新 6 项质量门禁全绿、PG 异连接零污染；独立审计签发 `LOCAL_AUDIT_PASS` 后向用户汇报请示解冻 Stage 3 与 Phase 4 |

---

## 3. 全量请求下界与分段性能验收标准

> **起算日同步提醒**：`config/contracts/pro-v2-regime-calendar.json` 如调整起算日（如 `2020-01-02` 约 ~1,700 交易日），Stage 3 全量初始化前须按实际天数重校请求下界与磁盘预算。

### 3.1 全量请求可检验下界模型（Batch 4 已校准）
以 5,500 股 × 1,450 交易日作基准模型（经 Batch 4 修复 `index_daily` 区间单次拉取与 `dividend` 去双倍后校准）：按股域（三表×1 + `fina_indicator`×2 + 分红 + 十大流通 + 质押 ≈ 8×5,500 = 44,000 次）+ 逐日域（8 接口×1,450 ≈ 11,600 次）+ 维表/指数/预告快报 ≈ **56,300 次**；单共享限流器 180 次/分钟下理想纯请求下界约 **313 分钟（5.22 小时）**（未计退市股、翻页、重试、原始合并与读回）。

### 3.2 分段性能硬验收（以 5,500 股 × 1,500 日本机真实满载为准）
- **5 年全量重算（目标 ≤ 30s）**：分报 JIT 首次编译、预热纯算、价格双管道与 BIT 估值分位、涨停与共性、申万 RRG、M4 财报/资金/筹码/温度计、多维评分、物化与发布各段实测耗时；
- **常规单日增量（目标 ≤ 2s）**：分开网络与本地计算，分别测典型日、跨年首日、停牌除权、单源补缺与无变化早退；
- **查询（首屏 ≤ 20ms / K 线含按需结构注解 ≤ 30ms / Tab ≤ 40ms / 筛选 ≤ 100ms）**：10 并发冷暖实测 P50/P95/Max/失败数；
- **回测（1–3s）**：声明样本/模式/冷暖，10s HTTP 限时中止并释资源；
- **内存与磁盘**：进程树峰值内存目标 ≤ 2.5 GB、硬界 ≤ 8 GB；按真实分配磁盘块计量（V3 瘦身后稳态目标 ≤ 6–8 GB，全量重建峰值 ≤ 11 GB）。

---

## 4. 关键硬门禁（G1–G5）与独立审计交付规范

### 4.1 修订后五条硬门禁（V3.0 版）
| 门禁 | 修订后硬规则 | 触发/放行时机 |
| :---: | :--- | :--- |
| **G1** | **禁止提前删非 `pro_v2/` 老 `dev` 代码与旧路由**：Phase 0–5 全程推进以本地独立只读子 Agent（`Gemini Helium (Medium)`）签发 `LOCAL_AUDIT_PASS` 放行；**进入 Phase 6（工作项 38）执行非 `pro_v2/` 老 `dev` 代码与旧路由注销前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 `CHATGPT_AUDIT_PASS`）**（注：Pro V2 自身 `src/stock_a/pro_v2/` 内的架构替换不受 G1 阻碍） | Phase 6 前置 |
| **G2** | **【V3 升级】核心算法独立验算、防泄漏与满载性能硬门禁**：保留项（估值中秩、`ALG-26` 四轴、权威涨停/共性、RPS、`MKT-02`）须经独立手算 + 关键旧核对照；V3 新替代项（申万 RRG、四维综合评分与量价风控灯、按需 K 线注解、观察池透明退出）与 M4 须经极简独立手算反例 + 单分支隔离变异 + 未来截断/极端值篡改零泄漏 + 增量全量等价 + **5,500×1,500 真实满载实测达标** | Batch 5 / Batch 7 收口 |
| **G3** | **全量初始化分段放行（继续冻结 Stage 3）**：须闭合重整后 Batch 5–7、通过 5,500×1,500 满载压测与新 Stage 2 全池短窗 6 项质量门禁体检并获 `LOCAL_AUDIT_PASS` → 经用户再次确认后方可执行 Stage 3（5 年无长锁断点全量初始化） | Batch 7 → 用户放行 → `29` |
| **G4** | **双库双分支物理隔离**：全程 100% 不碰老库 `stock_a`（**不从老库导入数据**），启动强校验当前库确为 `stock_a_v2`，外置测试严禁污染共享库 | 全程 |
| **G5** | **无未来函数与双坐标边界**：历史回看、按需 K 线结构、涨停按需 T+1..30 路径与回测严守 `trade_date <= T` 与 `ann_date <= T`；入观察池冻结入池价与理由；TDX GN 历史物理排除；RAW 与 QFQ/HFQ 禁混用 | 全程 |

### 4.2 独立只读子 Agent 审计与诚实分母汇报纪律
1. **分域深挖与金融二审规则**：独立只读审计子 Agent（`TypeName: "research"`）固定指定 `Model: "Gemini Helium (Medium)"`，按风险域分轮深挖（达标即停不凑轮数）；**金融/数据域第 1 轮若检出 P0/P1，修复回归后必须单开第 2 轮金融专属只读全量复审；若第 2 轮仍检出 P0/P1，修复后合并进后续定点收口轮不再开第 3 轮**。
2. **诚实分母汇报**：每份双目录回执（`G:\codex work\Stock A 交付\过程资料\RESULT_*.md` 与 `G:\Google driver sync\Stock_a\RESULT_*.md`，校验字节与 SHA-256）分别按独立集合汇报——**40 项旧阶段 V3 裁决、31 来源接口、19 正式路由、31 旧源码单元、V3 三大现代核心引擎、85 项零信任缺陷核销、202 具名公开因子（按需）**，绝不跨集合拼凑虚假完成率。
3. **A30 九项强制核验基线**：全面执行 `Stock_A_开发与独立验收通用清单_含双端提示词.md`（外部规则权威核验、独立手算禁自生预期、边界反例、隔离变异、未来截断/极端值防泄漏、增量全量等价、全链逐层对账、永久自动回归、测试脚本运行前强制自检），交付开头附负责人五行摘要。
