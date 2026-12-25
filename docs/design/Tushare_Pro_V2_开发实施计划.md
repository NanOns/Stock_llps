# Stock A × Tushare Pro V2 分阶段开发实施计划书（V2.2）

> **文档版本**：V2.2（`REVISED_AFTER_20261225_ZERO_TRUST_AUDIT`｜对齐 `PRD / TDD FINAL V2.7` + 2026-12-24 实用收敛 + **2026-12-25 Phase 0–3 零信任六维深审后用户拍板定案**：冻结 G3 Stage 3 与 Phase 4，先按 Batch 1–7 彻底返修 01–29 全部 85 项缺陷并重跑 Stage 2 验收）  
> **编制日期**：2026-12-25  
> **目标分支**：`feat/tushare-pro-v2`（完全独立分支，100% 不碰 `dev` / `main`、老库 `stock_a` 与生产端口 `28765`）  
> **目标数据库**：独立新库 `127.0.0.1:5432/stock_a_v2`（schema `stock`，属主 `stock_a`，原生无前缀表，增量前向迁移 `0001` / `0002` ...）  
> **目标数据湖**：`G:/Stock_A_Data/lake/`（纯正式数据，由 `config/runtime.defaults.json` `pro_v2.lake_root` 显式配置，可直接整目录备份；真实分配块稳态目标 `≤ 8–10 GB`，全量重建峰值 `≤ 13 GB`）；运行临时工作区 `G:/Stock_A_Data/work_tmp/`（`pro_v2.work_root`，与 `lake/` 同盘平级存放 `_staging/_inbox/_trash`）  
> **代码规模原则**：遵循 `AGENTS.md` A04（单源码文件 `≤ 3,000 行`），以**职责单一、模块清晰、功能健壮**为准绳，取消僵化总行数与百行级单文件配额；外置测试脚本严守 `A17` 置于 `G:\codex_tmp\test_temp\Stock A\`，不入 Git

---

## 0. 已锁定权威基准与二轮审计后定案口径

### 0.1 唯一权威文档与环境基准
1. **PRD 终稿（FINAL V2.7）**：`G:\codex work\Stock A\docs\requirements\Tushare_Pro_V2_产品需求.md`
2. **TDD 终稿（FINAL V2.7）**：`G:\codex work\Stock A\docs\design\Tushare_Pro_V2_技术详细设计.md`
3. **T1 账号连通实测档案（39 探测 PASS）**：`G:\codex_tmp\test_temp\Stock A\t1_probe_result_20261223.json`（注：T1 为连通与样本探针，**不等于 31 接口全历史/全字段永久权限证明**；例如 `top_inst` 官方文档标 5000 分但本账号实测可用，保留实测证据且失权时仅降级依赖项）。
4. **长期开发质量与独立验收规范**：`G:\codex work\Stock A\docs\design\Stock_A_开发与独立验收通用清单_含双端提示词.md`（已纳入 Git 并同步 `AGENTS.md` A30 与 `GEMINI.md` §4.1，适用于 Pro V2 全部后续开发、算法、修复与重构；按业务风险选用，不改原有业务需求、金融算法与阶段划分）。
5. **凭据与隔离**：`config/private/tushare.credentials.json` 不入 Git、禁打印；PG 优先 `STOCK_A_V2_PG_DSN`，否则读 `postgresql.credentials.json` 覆写 `dbname="stock_a_v2"` 并强校验 `SELECT current_database() = 'stock_a_v2'`；彻底取消 `akshare`。

### 0.2 已由用户拍板的核心口径（含 2026-12-24 实用收敛与 2026-12-25 深审定案）
1. **估值 5 年分位并列算法**：采用与现役旧核 `research/fundamental.py:66` 100% 等价的**中秩公式 `(小于数 + 0.5 × 等于数) / 总数`**（全同 250 样本返回 `0.5`，归属 A 类等价），仅 `PE_TTM / PB / dv_ttm` 算 5 年分位（当前 `PE/PB <= 0` 不给低估分位，股息率为 0 单标），`PS_TTM / 总市值 / 流通市值 / 换手` 仅展示原值。
2. **因子分期范围与去重**：M6 先完成声明式因子框架、代表性核心因子、`AGY_V4` / `Astra V4` 适配与回测闭环上线；Tushare `doc_id=486` 其余 **202 项具名公开因子**作为后续按需扩展池分批补齐（**不强绑进 M6 上线门槛**；`yoy_roe` 与 `delta_roe` 独立注册不去重；99 项缺公式单列 `FORMULA_UNAVAILABLE`）。
3. **温度计、财报与龙虎/北向冻结口径**：温度计各有效维度等权（切换前 EOD 5 / FULL 6，切换后 EOD 4 / FULL 5，缺必要维置 `UNKNOWN` 不重权），250 日分位统一中秩公式 `100 × (较小数 + 0.5 × 同值数) / N`；**四轴环境趋势轴与压力轴严格恢复 ALG-26 冻结公式（与旧核 100% 一致）**；成交额先算三板 20 日均额再取 250 日分位；北向仅展示净流入不展示占比；预告正基数下限 `>= 30%` 命中高增长、同报告期快报优先、首页按 `(prev_open_date, T]` 涵盖周末公告；折价大宗 30 日与回购 90 日统一自然日（含当日）；**龙虎榜 1D 机构净买升级为 5 键 `(ts_code, trade_date, exalter, buy, sell)`（剔 `side`）去重汇总消除双榜双计**；正式排序维持 `priority_v1`。
4. **正常使用必保能力与务实边界**：**必须支持断档日更、跨年连续更新与单源某交易日缺失自动补齐**（行情、指数、龙虎榜、两融、大宗等，含 W2/W4 北京时间发布截止窗门禁防早触发焊死 `LEGALLY_EMPTY` 及按股财报/质押/十大股东/披露日/TDX GN 增量更新）；直接以 `ts_code` 为主键；**不从老库 `stock_a` 导入数据**；不做三套严格不可变分钟级实录与离线全湖灾备重建演练（仅入观察池冻结入池价与理由）；历史静默数据错误直接通过区间重刷或重新初始化处理。
5. **旧业务去留与门禁口径**：**`FEP_BASELINE` 保留**（工作项 30 按需统计，3 入口 × 4 条件日期平权）；`RPS_PULSE_GROUPS` 由 `daily_cross_section` + `backtest_engine` 替代；`/api/v2/export/daily-brief` 后置；保留 Phase 0–6 与 **01–38 工作项**，Phase 6 退役旧代码前须经用户确认或 `CHATGPT_AUDIT_PASS`。
6. **2026-12-25 Phase 0–3 零信任深审后用户拍板定案**：
   - **门禁冻结与修复优先**：**立即冻结 G3 Stage 3（5 年全量初始化）与 Phase 4（工作项 `30–35`）**，严格按 **Batch 1 → Batch 7** 根因修复作战图彻底修复 `01–29` 全部 30 P0 / 36 净 P1 / 19 P2（共 85 项缺陷），重跑新 Stage 2 真实全市场短窗验收并获独立复审 `LOCAL_AUDIT_PASS` 后再重新评估放行 Stage 3 与 Phase 4；
   - **R03 与观察池边界定案**：R03 停牌 `<= 20` 日估价出生篮子之 `U0/H0` 按有效交易成员（剔除停牌股）计算并保留估价出生标记（B 类登记）；观察池停牌日视图沿用最近 `ACTUAL` 交易日收盘价展示观察收益并标注「停牌沿用上日」（日轨明细仍如实记 `hfq_close=NULL`）；
   - **存储结构拆分与死定义裁撤**：将 `r03_frozen_baskets` 拆分为 `r03_birth_baskets`（出生冻结成员静态表，每事件仅落盘 1 次）+ `r03_basket_daily_state`（每日篮子状态摘要表）；**正式裁撤全仓 0 生产/0 消费的 `w1_core_freeze` 与 `top10_holders` 死定义**；
   - **性能实测门禁与测试库隔离底线**：Batch 1 首要清理本机 `stock_a_v2` 残留的 `2090-12-29` 合成脏水印并严禁外置测试直接 `DELETE FROM stock.active_snapshot`；Batch 5 以 **5,500 股 × 1,500 日真实满载基准实测**作为硬验收标准（不以小样本外推）。

---

## 1. 全局进度总控看板（里程碑视图 + Phase 映射）

### 1.1 可见交付阶梯（替代原“全部完工才首开页面”的串行风险）

| 可见交付里程碑 | 对应工作项 | 累计能做什么 | 仍不能宣称什么 |
| :--- | :---: | :--- | :--- |
| **M1 基础可靠** | `01–05` | 采集、分页、断点恢复、原子发布、历史价格与周月 K 线可验证无丢数 | 全部数据真实齐备 |
| **M2 可用小样本页面闭环** | `06–09` | 正式界面完成空湖→初始化→一键补日→切日→K 线与 Core/Profile 解释→重启读回 | 全市场研究完成 |
| **M3 原有研究主体** | `10–19` | 涨停、申万 R03/LOO、D0/D1/D2、Priority/Radar/Near-Miss 在双集 Parity 对账闭合 | 多源日更与全历史可替代 |
| **M4 新数据可解释** | `20–24` | 财报/F-Score/SUE/Sloan、资金/龙虎/两融、五灯三正向、双轨温度计均可追问原因 | 每个历史日皆具严格实录 |
| **M5 可连续复盘** | `25–29` | 断档日更、跨年连续更新、单源缺日自动补齐、观察池跟踪、五波段调度与全量初始化 | 已验证交易净收益 |
| **M6 研究验证与框架闭环** | `30–35` | 旧 13 规则/M5/FEP/Forward、回测 15 项裁判、因子框架 + 代表项 + `AGY_V4/Astra V4` 验证与晋级 | 未成熟长期效果、202 因子全量扩展（按需分批） |
| **M7 迁移与可控退场** | `36–38` | 全站 19 路由与 8 主导航浏览器验收、轻量个人资产备份恢复；获批后分批退场旧实现 | 自动授权改库名或切换生产 |

### 1.2 Phase 0–6 全局状态总控看板（原阶段目录保留，嵌入 01–38 工作项）

> **状态枚举**：`TODO`（未开始）｜`IN_PROGRESS`（进行中）｜`PARTIAL`（做了部分，见备注）｜`REWORK_REQUIRED`（审出阻断缺陷须返修）｜`SELF_TESTED`（代码已实现并做过局部自测，待补齐反例/独立审计）｜`LOCAL_AUDIT_PASS`（已通过独立只读子 Agent 复审并落双目录回执）｜`BLOCKED`（受外部或前置阻断）
> **更新纪律**：每完成任一工作项或阶段，**必须同步回写本看板及 §2 细项表的状态与遗漏/待验证/需配合备注**，严禁口头宣称完成而不落盘。

| 阶段 | 映射工作项 | 核心目标 | 当前状态 | 放行红线（Hard Gate） | 回执文件 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| **Phase 0** | `01`（局部补正） | 环境、守卫、`runtime_config`、R15 首提交、8 表迁移与底座 | `LOCAL_AUDIT_PASS` | 保留既有 P0 证据；01 中已同步修正矛盾原文、应用 `0002` 前向迁移并落盘 `schema_migrations` | `RESULT_V2_P0.md` |
| **Phase 1（含返修）** | **`01–05`** | 31 接口采集、快照发布、DuckDB 游标池、断点续传、基础底座与 K 线聚合 | **`REWORK_REQUIRED`**（2026-12-25 零信任六维深审检出 4 P0 / 6 净 P1 / 3 P2：`P0-01..04`，归入 Batch 1 / 5 / 7 返修） | 闭合恢复探针拼错、申万 `industry_code` 下钻、维表实体键、周/月 K `ATR20`/前高/停牌锚定与 `sanitize_df` 强校验 | `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md` |
| **Phase 1.5 / 首个页面闭环** | **`06–09`** | **前移交付**：V2 独立启动、基础路由、三管道与 Core/Profile/RPS、初始化与 W0/W1 最小日更闭环 | **`REWORK_REQUIRED`**（2026-12-25 深审检出 4 P0 / 4 净 P1 / 3 P2：`P0-05..08`，归入 Batch 1 / 2 / 4 / 5 / 6 返修） | 消除 5 年 18.2m / 日更 2300d 伪增量、断档跳日黑洞、缺失 `run_disclosure_date_backfill`、共享 spill 互删与复牌 `pct_chg=NULL` | `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md` |
| **Phase 2** | **`10–19`** | 涨停四态/1..30 成熟/共性、申万 L2 R03/LOO/Rotation、D0/D1/D2 12 步、风险/Priority/Radar/Near-Miss 与 **【硬门禁 G2】** | **`REWORK_REQUIRED`**（2026-12-25 深审检出 10 P0 / 13 净 P1 / 6 P2：`P0-09..18`，真实 Stage 2 活捉 `rankable=0 / risk_exact=0`，归入 Batch 2 / 5 / 6 / 7 返修） | **【G2】** 真实上游端到端全链与现役旧核 Parity 100% 闭合；5 年满预热与单日增量性能达标；拆 `r03_birth_baskets` + `r03_basket_daily_state` | `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md` |
| **Phase 3** | **`20–29`** | 财报 PIT/F-Score/SUE/Sloan/FUND_CHANGE、资金筹码五灯三正向、双轨温度计、观察池、五波段调度、50 股小试与 **【硬门禁 G3】** | **`REWORK_REQUIRED（G3 Stage 3 已冻结）`**（2026-12-25 深审检出 12 P0 / 13 净 P1 / 7 P2：`P0-19..30`，含龙虎榜双榜双计、分红预告压平、五灯 100% 假安全、ALG-26 反相、早触发焊死 `LEGALLY_EMPTY`、8 域永不停更、G3 死锁/8h 单锁与 `stock_a_v2` `2090-12-29` 脏污染，归入 Batch 1 / 3 / 4 / 5 / 6 / 7 返修） | **【G3 冻结】** 须先闭合 Batch 1–7、完成 5,500×1,500 真实满载压测与新 Stage 2 全量体检（0 物理违例、`rankable>0`、行业资金非空、PG 零污染），获独立审计 `LOCAL_AUDIT_PASS` 后再请用户放行 Stage 3 | `Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md` |
| **Phase 4** | **`30–35`**（202 因子按需扩展） | 13 规则/M5/Forward/**FEP_BASELINE**、因子注册表、回测 15 项裁判（信号+组合+自动研究）、**代表性核心因子 + `AGY_V4` + `Astra V4` 闭环** | **`BLOCKED`（冻结待 Batch 1–7 返修闭合）** | 须先完成 Phase 0–3 Batch 1–7 根因返修并重新通过 Stage 2 真实验收 | `RESULT_V2_P4.md` |
| **Phase 5** | **`36–37`** | 收齐 19 路由全方法与 8 主导航（10+ 前端断点）、个人资产备份恢复、**T6 1920×1080 浏览器验收**与断网冷启动 | `TODO` | 19 路由与 8 主导航全通；**V2 正式前端运行路径** `rg` 0 旧路由引用（旧实现留到 38 才删）；T6 与个人资产恢复演练 PASS | `RESULT_V2_P5.md` |
| **Phase 6** | **`38`** | 按保留清单分批退场旧来源/协调器/旧读写与旧路由（路径搬迁与改库名另行独立决策） | `TODO` | **【G1】** 须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且**经用户明确确认（或 ChatGPT 线上终审 `CHATGPT_AUDIT_PASS`）**；全仓 AST 0 死链、静态守卫全绿 | `RESULT_V2_P6.md` |

---

## 2. 余下工作 38 项细粒度任务、进度追踪与独立通过条件（工作项 01–38）

> **进度维护说明**：
> - **进度状态实时维护**：每次完成某项工作后必须同步更新下表「当前状态」与「遗漏 / 待验证 / 需配合备注」两列（状态枚举见 §1.2）。最近同步时间：**2026-12-25**。
> - **重要状态覆盖声明（2026-12-25）**：下表 `01–29` 历史 `LOCAL_AUDIT_PASS` 为阶段自审记录；经 2026-12-25 全量零信任六维深审（实锤 30 P0 / 36 净 P1 / 19 P2），**工作项 `01–29` 现统一回退为 `REWORK_REQUIRED`，G3 Stage 3 与 `30–35` 冻结**，当前唯一活跃返修基准以 **§1.2 全局看板与 §2.2 Batch 1–7 作战表** 为准（完成各批返修并重跑 Stage 2 验收后再逐项刷新下表）。

| 项 | 原阶段归属 | 前置依赖 | 当前状态 | 应完成的核心工作 | 独立通过条件 | 遗漏 / 待验证 / 需配合备注 |
| :-: | :--- | :---: | :---: | :--- | :--- | :--- |
| **01** | P0-01–05、P1-01 | 已有代码 | **`LOCAL_AUDIT_PASS`** | 对齐三文档实用口径，补齐增量迁移记录表 `schema_migrations`（已执行脚本不追改）、替换 `uq_watch_pool_biz` 纳入 `strategy_id` 及退出校验、`schemas.py` 补采 `cashflow.stot_out_inv_act`、明确直接以 `ts_code` 为主键、分离 `lake/` 与 `work_tmp/` | 配置、迁移与 TDD §2 一致；`pg_state` 重跑不重放已应用 SQL；`watch_pool` 同股多策略并行不撞键；`cashflow` 保留 `stot_out_inv_act` | `0001/0002/0003` 已落库（12 表 117 列 100% 中文注释），`0003` 补齐 `watch_pool` 双向退出一致性与禁空串 `episode_id`；`config.py` 禁 `work_root` 静默回退与包含 `lake_root`；`schemas.py` 补严格数值转换与 `update_flag`/股东交易键；通过 `test_pro_v2_01_05_audit_fixes.py`（见 `RESULT_V2_P1_FIX.md`） |
| **02** | P1-01a/b | `01` | **`LOCAL_AUDIT_PASS`** | 修复分页（01–02）、龙虎榜 `board_span`/原始键统一与 1D 常规去重（03）、申万坏日期与顺序冲突（04）、废除质押无证补零（05）、`update_flag` 缺失保未知（06）、`sanitize_df` 入口强校验（07） | 分页不丢数、输入逆序结果一致、坏日期与非法数值显式报错、合法重复保留 | 闭合 `clean_sw_industry_members` 非空必崩/双行业冲突/闭区间裁剪、`clean_top_inst` 精准正则与 `exalter=='机构专用'` 汇总、`clean_namechange` 保留历史修订公告+闭区间裁剪、分页键集合校验/免重查/`fetch_daily` 触顶恢复、质押无补零与 `689009.SH` 保留；通过定向反例实跑与复审（见 `RESULT_V2_P1_FIX.md`） |
| **03** | P1-03 | `02` | **`LOCAL_AUDIT_PASS`** | `backfill_runner` 窗口绑定实际股票与日期、分片缺失禁标 `MERGED`、单写者共享限流或入口互斥、三态限流与跨午夜恢复 | 换批大小/换池不盲跳；正行分片缺文件硬报错；中断恢复与无中断同键同值 | 窗口指纹绑定 `(domain, start_date, end_date, sorted(codes))`；0 行与正行缺物理文件/行数失配/损坏 Parquet 均硬报错；交错恢复补刷盘；`rate_limiter.py` 跨进程文件锁累加、北京时间重置、坏账本拒归零、编程异常零重试上抛、降速连续成功恢复；双进程压测 PASS（见 `RESULT_V2_P1_FIX.md`） |
| **04** | P1-02 | `02` | **`LOCAL_AUDIT_PASS`** | `snapshot_manager` 显式区分全分区/增量合并/显式清范围（保障断档补日与单源补缺不误删旧数据）、Parquet 原子重命名 + PG 同事务提交水印与活动目录、租约登记后二次复核 | 锁断旧读继续；新年 1 天不丢旧年，年中 1 天不丢旧日，单日/单源补缺不覆盖其他日期 | 废除隐式 `auto`、默认安全 `UPSERT_DATES`、建立 `TABLE_DATE_COL`/`TABLE_SYMBOL_DAY_KEYS` 禁静默退化、校 `dict[int,df]` 年份键、`commit` 丢失回查 PG 不删活动目录、`latest_views.sql` 容错、共享顾问锁+二次复核消 GC 竞态；全部反例 PASS（见 `RESULT_V2_P1_FIX.md`） |
| **05** | P1-04、P2-01 | `01, 04` | **`LOCAL_AUDIT_PASS`** | 日历末端覆盖、价格状态与停牌除权因子回退校验（除权消除机械跳空保留真实涨跌）；修日周月 K（闭合性 vs 完整性分离、空状态禁映 ACTUAL、补 `ATR20`/前高） | 周三/跨月/跨年/停牌除权/真缺/退市后全过；零未来价泄露 | `duckdb_reader.py` 禁缺 `T` 行盲回退、日 K 区分 `COMPLETE/INCOMPLETE/NON_TRADING`；周/月 K 按 `SSE` 在市日左连接防多交易所翻倍、保留整周缺占位、检出漏展开周五、`INCOMPLETE` 不缩 `period_end` 且置 `vol/amount=None`、单日 `raw_amount=NULL` 诚实置空、`UNFINISHED` 不入正式 MA5、分离 `CALENDAR_NOT_COVERED`；全部反例 PASS（见 `RESULT_V2_P1_FIX.md`） |
| **06** | P4-04/05、P5-01 | `04, 05` | **`LOCAL_AUDIT_PASS`** | **首个页面闭环前置**：V2 独立启动（跳过老库写）、`catalog`/`status`/`resolve`/`kline` 路由 + 前端核心断点接入顶栏（含 `AbortController` 防切日竞态）、空态与双坐标 K 线图 | 停旧启新走正式页面；空湖可达初始化，样本可切日，RAW 隐线并提示，重启零访问老库 | 独立复核闭合：`_get_catalog` 过滤 `<= latest_trade_date` 与 `ACTUAL>0` 防脏日、`_post_stocks_screen` 复用严格 PIT `namechange` CTE、`profile` 透出 `is_delisting_period` 且缺截面时 `is_research_universe=None`、`kline` 单租约默认 `750`/上限 `20000`、`TradingKlineChart` 严格 `isFiniteNum` 与周月 K 诚信徽标、`StocksWorkspace` 透传 `calendarWarning` 与清旧态、`OverviewDashboard` 认 `CORE_READY`、`vite build` PASS；**`G-05` API 逐字段单位对账已闭合**（前端 1920×1080 浏览器交互归 `37`，见 `RESULT_V2_P1_QA.md`） |
| **07** | P2-01/02 | `05` | **`LOCAL_AUDIT_PASS`** | 三类物理隔离窗口管道、四种分位（含**估值中秩**与旧核等价，误差 `≤ 1e-12`）、跨年尾段续接；落地首个真实计算投影 | 19+停牌+1 vs 缺口成对反例；**ATR20**（21 根有效 K 线算 20 个 TR）；60/250/1250 窗；并列中秩 0.5；跨年续算同全算 | 审计修复并实跑 PASS：管道 C 遇 `SUSPENDED` 物理隔离清零、`d0_ols20` 严格前窗 `t-20..t-1` 且 `SST<=1e-24` 时 `R²=NaN`、`d0_amr20` 改均值分母、脏 OHLC 严禁被 `suspend_d` 吞成停牌、增量补 `trade_cal_df` 断档校验与 `missing_cumsum_offsets` 优先级修复、RPS 大数防溢出、温度计支持 `strict_contiguous`；**`G-01/G-02/G-03/G-06` 已在 `test_pro_v2_g01_g07_qa.py` 闭合**（见 `RESULT_V2_P1_QA.md`） |
| **08** | P2-01、P3-03b | `07` | **`LOCAL_AUDIT_PASS`** | 完整 Core/Profile、RPS5/20 及 1/3 日变化、Seed、相对市场、总流通 `turnover_pct60`；接入个股 `profile` 展示落选原因 | 数值清单逐项通过；界面点普通落选股可解释原因（不只存入围股） | 审计修复并实跑 PASS：`clean_namechange` 禁止晚公告裁剪旧 `end_date` + `core_profile` 严格 `ann_date<=T` 零前视+退市整理期提取、`is_research_universe` 剔北交所/B股/ETF/退市整理期/未上市/已退市并保留 ST、`_rel_elig_{p}` 按官方交易日历对齐、申万双行业冲突硬拦、`is_seed` 叠流动性 `>=20M` 与 `bias20_atr<3` 初筛、`view_comments.py` 全量对齐小数比率与 6 态 `bar_state`；**`G-01/G-02/G-06` 已闭合**（见 `RESULT_V2_P1_QA.md`） |
| **09** | P3-05、P5-04 | `03, 06, 08` | **`LOCAL_AUDIT_PASS`** | 初始化最小路径、W0/W1 采集骨架（先取 `daily` 再 `W0_EOD_VERIFY`）、一键补日（含断档/单源补缺）、任务进度与 `wave_source_status` 落地 | 小范围经正常入口生成→持久化→重启→切日→缺源后补；单项未齐不虚标全系统 READY | 独立复核 `LOCAL_AUDIT_PASS`：修复 `TushareMarketFetcher(TushareProClient)` 构造与 `*, trade_date` 强制关键字调用、申万 `api_name` 去重、严格 `daily+adj_factor` 双 `READY` 推进 `latest_trade_date`、全空早退不发脏快照、禁子集覆写全市场、断档未推末日次轮不重拉已 `READY` 源、`warmup_start` 放宽至 `2300` 日、`OperationsCenter` 补 `disposed` 轮询竞态防护；**`G-03/G-05(API)/G-07` 已闭合**（见 `RESULT_V2_P1_QA.md`） |
| **10** | P2-05 | `05, 07` | **`LOCAL_AUDIT_PASS`** | 权威 `stk_limit` 四态、3 历史制度（44%/不限价/2026-07-06 主板 ST 10%）、停复牌、ST、连板下界、双 ST 覆盖表 | 四态与越界异常分离；旧/新制度、新股首日、左截尾、分价等号全过 | 已实现 `limit_commonality_engine.py` 并经双域审计+定点复核 `LOCAL_AUDIT_PASS`；**闭合 `G-04`（3 历史制度与 2026-07-06 主板 ST 10% 上交所/深交所公告生效边界）**；覆盖 `open_c` 越界、`is_st=None` 保留 UNKNOWN、退市整理期权威价优先（见 `RESULT_V2_P2_10_14.md`） |
| **11** | P2-05、P5-03 | `08, 10` | **`LOCAL_AUDIT_PASS`** | 涨停出生事件、前置形态（截止 T0 前一会话）、逐日观察 1..30、各期限独立成熟与跨年补写 | 第 2/7/29 日独立可读，历史切日隐藏 T 后结果，跨年成熟不变更出生事实 | 已实现出生事件、`T0-1` 前置形态（零前视）、1..30 逐日观察、6 期限位掩码独立成熟与 `refresh_limit_events_maturity` 跨年冻结补写；已接入 `run_daily_catchup` 自动刷新历史未成熟事件并通过未来极端值篡改防泄漏测试（见 `RESULT_V2_P2_10_14.md`） |
| **12** | P2-06、P5-03 | `05, 08` | **`LOCAL_AUDIT_PASS`** | 申万 PIT L1/L2/L3 区间、Native（≥5 且 ≥80%）、Wilson z=1.96、三档资格、逐股全相关日期真 LOO 下沉日截面 | 剔目标 5→4 失效与 6→5 合格；两行业名次反转；错码不连坐；GN 历史不可见 | 已实现 `sector_r03_engine.py`，Wilson z=1.96 与旧核误差 `<=1e-12`，实跑通过 5→4 失效、6→5 合格、两行业名次反转、双行业冲突隔离及空研究池不放行北交所反例（见 `RESULT_V2_P2_10_14.md`） |
| **13** | P2-06 | `12` | **`LOCAL_AUDIT_PASS`** | R03 完整冻结篮子（成员/权重/b/p/三留存）、10 步 Rotation（停牌 ≤20 日 `MARKED_ESTIMATE` 出生）、后继与变化；Overlap 退旧主题保冲突审计 | 两重收益、三留存、20/21 停牌分界、第 5/6 次接受、再加速不换篮子、重启续算一致 | 已实现冻结篮子、20/21 停牌分界与 `DATA_MISSING` 永不估价、10 步状态机、真实 `session_gap`、三态恢复与重启无损续算等价（`eval_age`/`market_age`/`out_neg_streak`/收益逐字段一致），Overlap 退旧主题保冲突审计（见 `RESULT_V2_P2_10_14.md`） |
| **14** | P2-05/06、P5-03 | `11–13` | **`LOCAL_AUDIT_PASS`** | 分制度涨停共性与演化（修名录外污染）、新增/延续/离开/成员迁移、行业页与涨停事件详情 | 同家数不同成员、剔 ST 重算期望、零期望、缺口与迁移相抵全过 | 已实现分制度共性/剔 ST 重算/演化迁移，接线 `wave_orchestrator.py`、`/api/v2/limit-up/board`（含 `as_of_date` 防穿越）与 `/api/v2/sectors/board`，落位前端 `SectorsBoard.vue` & `LimitUpBoard.vue` 并通过 `vite build` 与 PG+API E2E（1920×1080 浏览器交互归 `37`） |
| **15** | P2-03 | `08, 12` | **`LOCAL_AUDIT_PASS`** | D0 四场景（启动/恢复/强势回踩/趋势延续）、父峰竞争、原始/正式/今日应用三层资格 | 四路径真/假/未知、R5/R20 竞争、多父多命中、延续去自身 LOO 后失败 | 已实现 `d0_engine.py`（静态 HFQ + 精确 Fraction），覆盖四场景等号临界、R20 未知禁降 R5、多父竞争与三层资格分离（见 `RESULT_V2_P2.md`） |
| **16** | P2-03 | `07, 15` | **`LOCAL_AUDIT_PASS`** | D1 十类锚与窄事件表 `d1_structure_anchors`（创建/可测/触及/浅破/硬破/收复/接受/确认），接个股 K 线图 | 前态与当期 ATR 分离；右二确认；阻力不加分；动态线不改原失效锚 | 已实现 `d1_structure_engine.py` 与 `d1_structure_anchors` 键级合并（防同日误删），接入 `/api/v2/stock/kline`（历史回看零未来泄露）与 `TradingKlineChart.vue` |
| **17** | P2-04 | `10, 13, 15, 16` | **`LOCAL_AUDIT_PASS`** | D2 P16 两遍归约（纯 Python 按股分片，修 CORE 死锁）、完整可恢复前态持久化、旧周期推进→新事件应用→到期重入 | 第 03 册 12 步行为测试逐行通过；跨年/同日幂等/FORMAL 真缺 vs CORE 恢复无损续接 | 已实现 `d2_lifecycle_engine.py`，闭合 12 步行为、B 类 CORE 恢复 vs FORMAL 禁复活、Pass 2 `is_left_censored=False` 与完整前态持久化 |
| **18** | P2-04、P5-02 | `17` | **`LOCAL_AUDIT_PASS`** | 五维量价风险 R2（R1–R11 与 7 冲击，与基本面五灯分离）、Priority V1、Radar（板块 ≤15/个股 ≤30）、Near-Miss 与研究上下文 | 11 顺序与 7 冲击、未知枚举上下界、无主锚、未选差值容差、P17 不反馈 P16 | 已实现 `risk_priority_engine.py` 并接线 `wave_orchestrator.py`、`/api/v2/stock/profile` 与 `/api/v2/market/overview`（板块≤15、个股≤30、Near-Miss 按股去重） |
| **19** | P2-07 | `10–18` | **`LOCAL_AUDIT_PASS`** | **【硬门禁 G2】** 双集（400×400 + 20×1500）Parity 汇总对账，完成 10–19 实测与全目录登记（21/24/26/30 对应核验），拆 A 类 / B 类 / 换源差 | A 类同输入离散 100% 一致、连续 `≤ 1e-6`（估值专用 `≤ 1e-12`）；B 类逐条手算；未触发分支不算通过 | Phase 2 收口，双域审计+金融二审全量复审签发 `LOCAL_AUDIT_PASS`；**闭合 `G-01/G-02/G-06`（Phase 2 扩展）**，400 组 Risk/1600 步 D2/20×1500 估值中秩与旧核 100% 一致（见 `RESULT_V2_P2.md`） |
| **20** | P3-02 | `02, 05` | **`LOCAL_AUDIT_PASS`** | 三时点多期 PIT 财报面板、年内流量拆季与 TTM、预告/快报（重算增速、去 `yoy_dedu_np` 依赖）、分红分阶段可见 | 同日多条冲突告警、更正不改过去、缺中报不当三季、负基数/扭亏单列、预案不泄露 | 已实现 `financial_pit_engine.py`，闭合预告同日冲突、分红实施压旧预案与未来除权日脱敏；双域审计+金融二审 `LOCAL_AUDIT_PASS`（见 `RESULT_Pro_V2_20_24.md`） |
| **21** | P3-02、P5-02 | `20` | **`LOCAL_AUDIT_PASS`** | 改造 F-Score 九分项、SUE（统一单一利润口径、8 差与全零）、Sloan（TTM、负方向、金融排除）、`FUND_CHANGE` 变化发现与独立深研 | 逐项边界、金融例外、报告期变化方向/原值/异常原因在页面可查 | 已实现 F-Score 9 分项（含送转连乘还原、毛利率禁 TTM/YTD 混拼、金融排除、行业不明不默认工业）、SUE、Sloan 与 `FUND_CHANGE`，接入 `/api/v2/stock/tab?name=finance` 与前端；二审 `LOCAL_AUDIT_PASS` |
| **22** | P3-01 | `02, 05, 10` | **`LOCAL_AUDIT_PASS`** | 主力资金（元单位、区间总净额÷总成交额）、北向双轨、两融（净买=买-还）、龙虎榜 1D/3D 与大宗全链（含单项失权） | 原始层保留重复匿名席位（`(ts_code, trade_date, reason, side, seq_no)`），1D 汇总层仅取 `board_span='1D'` 且 `exalter=='机构专用'` 按 6 键常规去重；ETF/BJ 过滤、首页 Top 10 与单股 60 日明细精确对账 | 已实现 `fund_flow_engine.py`，接入 `/api/v2/market/overview`（Top 10）与 `/api/v2/stock/tab?name=fund`；二审 `LOCAL_AUDIT_PASS` |
| **23** | P3-01/02、P5-02 | `20–22` | **`LOCAL_AUDIT_PASS`** | 股东户数（3 不同截止期严格递减）、质押（10 日有效期+本周覆盖）、回购（同方案演进）、净减持（`DE-IN` + `float_share`）、五灯三正向与 3 个懒加载 Tab | 第 01 册全项四态与等号边界（10×价≤9×收等）PASS；晚到提示不改原排名 | 已实现 `chips_lights_engine.py`（闭合无 `plan_id` 回购终止防复活、金融现金流解码 `NOT_APPLICABLE`）、`/api/v2/stock/tab` 与 `StocksWorkspace.vue` 五灯三正向及 3 个懒加载 Tab；二审 `LOCAL_AUDIT_PASS`（1920×1080 浏览器实测归 `37`） |
| **24** | P3-03a、P5-02 | `08, 10, 22` | **`LOCAL_AUDIT_PASS`** | `MKT-02` 宽度、四轴环境、剪刀差、双轨温度计（6 维冻结、同制度缺维置 UNKNOWN 不重权）与日级输入摘要 | 6 项原值/分位/覆盖/制度期逐项核验；首页能解释昨日变化并下钻行业与个股 | M4 里程碑收口：已实现 `thermometer_engine.py`（对齐 `ASSESSABLE` 枚举、2024-08-19 5/6 vs 4/5 严禁缺维重权）、扩展 `market_thermometer` Schema 与中文注释并接入 `OverviewDashboard.vue`；二审 `LOCAL_AUDIT_PASS` |
| **25** | P3-03b/05 | `09, 19, 23, 24` | **`LOCAL_AUDIT_PASS`** | 全域流式物化与日常断档/跨年/补缺重算闭环 | 断档多日、跨年首日与单源补缺后全截面物化与连续日更一致 | 已实现 `scheduler/m4_materializer.py` 并接入 `pipeline_steps.py` 与 `wave_orchestrator.py`，覆盖全部 M4 派生表与 `daily_cross_section` 逐日 PIT 回填；通过跨年断档增量等价与未来折价大宗零泄漏验证及双域审计复核（见 `RESULT_V2_P3_25_29.md`） |
| **26** | P3-04、P5-04 | `17, 18, 23` | **`LOCAL_AUDIT_PASS`** | 观察池（`strategy_id`、日期化笔记 `watch_notes`、`alert_valid_mask`、退出一致性）、入池价与入池理由冻结、观察收益与交易收益分列（**不导入老库**） | 同股多策略并行、跨日撤销按实际操作日拒删、手工不自动退、历史隐藏未来笔记/退出 | 已实现 `compute/watch_pool_engine.py`、`api/queries/watch_pool_queries.py`、`api/routes/watch_pool.py` 与前端 `WatchPoolView.vue`（`/focus`），闭合手算收益/回撤/超额、多策略并行、历史截断（含退出日轨迹截断）、跨日 409 拒删、手工永不自动退、自选隔离与双域+金融二审复核（见 `RESULT_V2_P3_25_29.md`） |
| **27** | P3-05、P4-04 | `25, 26` | **`LOCAL_AUDIT_PASS`** | 五波段补齐、**断档日更/跨年更新/单源某交易日缺失自动补齐**（行情/指数/资金/龙虎榜/大宗/两融/公告）、重试/取消/跨重启恢复与计划预览 | 晚开机错盘前、连缺 3/5 日（含除权/停牌除权/跨年更新）、某日缺龙虎榜/两融后自动补拉且不重拉无缺源，W4 晚于 W3 不阻断温度计 | 已实现 `scheduler/w2_w3_w4_fetcher.py`（W1 指数 + W2/W3/W4 含 `dividend` 与全波段汇总水印）、`plan_daily_catchup` 干跑预览、`request_cancel`、`recover_interrupted_jobs` 与 `/api/v2/jobs/plan|cancel|recover`，闭合单源补缺不重拉无缺源与观察池同步异常隔离保护 A13（见 `RESULT_V2_P3_25_29.md`） |
| **28** | P3-06、P6-03 | `27` | **`LOCAL_AUDIT_PASS`** | 50 股真实全波段演练、Tushare 单源物理自洽校验（2026-12-24 用户拍板取消 BaoStock 跨源对照）、熔断与容量小试 | 1100 行单源 VWAP/涨跌幅/OHLC 自洽零违例；明确抽样不可代替全市场 RPS 对账 | 已清理旧湖并完成新代码下真实 50 股（主板/创业板/科创板/ST）× 22 交易日（`2026-11-25..2026-12-24`）全 5 波段 + 按股全历史财报初始化与 2 日日更综合闭环：0 FAILED、1100/1100 物理自洽、`fundamentals_pit` 1836 行、20+2 增量 vs 22 全量 0 mismatch、11 路由 200 OK（10 并发暖查 P50 32–44ms）、19.60 MB、峰值 RSS 413–696 MB；并修复实采暴露的 `forecast` 参数/D2 重复空壳/Polars `cs_patch_rows` 溢出与财报预热窗 4 项真 Bug（见 `RESULT_V2_P0_P3_CLOSURE_20261224.md`） |
| **29** | P3-06 | `28` + 用户确认 | **`PARTIAL`（Stage 2 全池短窗已 PASS；Stage 3 5年全量待用户放行）** | **【硬门禁 G3】** 全池短窗演练测速率/磁盘/内存 → 按检查点扩展至 5 年目标历史并独立读回 | 完整性、实测请求下界、真实磁盘块、跨年窗、读写并行、T3–T5 分项结论全出 | **Stage 2 全市场真实短窗已实测 PASS**：通过 `FullInitG3Controller.run_stage2_short_window` 实采全市场 **5,931 股 × 10 日（`2026-12-10..2026-12-23`）** `ok=True / status=SUCCESS / missing=0`（184s，峰值 RSS 1,164.81 MB），并完成 `+1 日（12-24）` 全市场增量日更（65,241 截面行、61,344 行物理自洽 0 违例、0 FAILED、总磁盘 61.1 MB、10 并发暖查 P50 39.5–54.1ms）；**Stage 3（5 年全量）仍严守 A07/G3 保持 `BLOCKED` 等待用户确认放行**（见 `RESULT_V2_STAGE2_AND_CONTRACT_CLOSURE_20261225.md`） |
| **30** | P4-02、P3-04 | `17–19, 25` | `TODO` | **旧条件统计按需闭合**：13 条正式规则正负样本、M5 控制组、结构首事件、Forward 路径与 **`FEP_BASELINE`（日期平权统计）** | 第 03 册 13 规则反例全过；FEP 日期平权（100 股+1% 与 1 股-10% 得 -4.5%）及四组汇总 PASS；M5 `<3` 仅诊断、ITT 与清洁子集分离 | — |
| **31** | P4-01 | `12, 20, 23, 25` | `TODO` | 声明式因子注册表、实际可见时刻最大值推导、行业/规模中性化 3 反例修复、窄列发布、`factor_experiments` 试验账本与退役 | 旧快照 GC/删插件后可复放；非法依赖拒绝；稀疏零膨胀、`OTHER` 不足、行业+规模联合回归反例 PASS | — |
| **32** | P4-02 | `30, 31` | `TODO` | 回测裁判（上）：信号统计、事件分母守恒、按结算/标签可知日切分样本外、开盘限价拒买、四类基准与 HAC 敏感性 | 旧 T0 Forward 与新 T+1 成交异号仍各自正确；未成交/未知守恒；开放筛选与单次试验 | — |
| **33** | P4-02 | `32` | `TODO` | 回测裁判（下）：组合账户会计、可执行顺序、2023-08-28 分段印花税、容量约束、退市压力假设、跌停顺延与 10s 超时释资源 | 逐日手算基准（零费例 1,000 买 100×10→收 11 权益 1,100；最低 5 元佣金时 1,000 拒买、1,005 可买，卖 100×11 扣卖佣 5 与 0.05% 税到账 1,094.45；跌停顺延到 9；收盘卖款不提前用于开盘）精确对账 | — |
| **34** | P4-01/02 | `31–33` | `TODO` | 四模板独立对照、自动候选生成、等价去重（`yoy_roe` 与 `delta_roe` 独立注册）、7 步滚动验证与多重检验校正、影子观察→人工确认晋级与观察池对接 | 未来截断不变性 PASS；重叠与双倍成本、证据不足拒晋级；代表路径全链闭环 | — |
| **35** | P4-03 | `20, 30–34` | `TODO` | **`AGY_V4` 与 `Astra V4` 适配器、代表性核心因子与七项硬核验**（202 公开因子其余条目按需后续扩展，不强绑 M6） | 8 指数、pcfNcfTTM、三前收、6 表 26 列、pub_offset_days、ma120/250 周月、CAP20 探索标记全过；先同源比策略再比换源 | M6 / Phase 4 收口；202 公开因子其余条目按需分批扩展 |
| **36** | P4-04/05、P5-01–04 | `27, 30–35` | `TODO` | 收齐 19 路由全部方法与 8 主导航（含 8 个原查询动作落点、前端 10+ 断点、个人资产备份恢复与诊断） | 逐路由通过；每个旧用户动作有新归宿或明确取消；**仅检查 V2 正式前端运行路径 `rg` 0 旧路由引用**（旧实现留到 38 才删） | — |
| **37** | P5-05、P6-02/03 | `29, 36` | `TODO` | **T6 1920×1080 真实浏览器全页验收**、轻量个人资产备份恢复与断网冷启动演练 | 旧实现仍在时证明替代可用；恢复后个人资产与日更核对无误；0 Console Error / 0 500 | Phase 5 收口，须内置浏览器全页交互实测；**同步闭合 `G-05` 前端显示单位与同源对账** |
| **38** | P6-01/04 | `37` + **G1 批准** | `TODO` | 按显式保留清单分批退场旧来源/协调器/旧读写与旧路由（搬迁路径与改库名单独可恢复决策），终验推送 | 每批查 AST 0 死链、启动/重启/读写/受影响页；仅统计实际删去无消费者代码；守卫全绿推 `feat/tushare-pro-v2` | **需用户明确确认（或线上终审 `CHATGPT_AUDIT_PASS`）方可执行**；M7 / Phase 6 收口 |

### 2.1 202 项公开因子按需扩展轨道（不强绑 M6 上线，后续按研究兴趣分批补齐）
M6 先完成因子注册框架、代表性核心因子、`AGY_V4` / `Astra V4` 适配与回测闭环上线；Tushare `doc_id=486` 其余具名公开因子（Alpha101 31 / Growth 15 / Liquidity 35 / Momentum 20 / Quality 59 / Reversal 3 / Risk 25 / Size 3 / Value 11，共 202 项；缺公式 99 项标 `FORMULA_UNAVAILABLE`）作为按需扩展池分批补齐：
- **去重与白名单**：建立语义去重映射表前须验证公式等价（`yoy_roe` 与 `delta_roe` 独立注册不去重），按组件白名单放行；
- **三批推进**：Batch A（打通代表项全链，归 M6）→ Batch B（参数化同族窗口矩阵，按需扩展）→ Batch C（财报衍生、回归与核定项如 `fcf_to_market = (n_cashflow_act - stot_out_inv_act)/mv`，按需扩展）；
- **透明台账**：按 `已确认 / 支持且已验算 / 可算待做 / 不适用或缺字段 / FORMULA_UNAVAILABLE(99)` 五栏记录，按需物化避免稠密膨胀。

### 2.2 Phase 0–3 零信任深审后分批根因返修作战表（Batch 1–7｜2026-12-25 用户拍板冻结 G3 与 Phase 4，优先闭合）

> 对应完整零信任审计报告：`Stock_A_Pro_V2_Phase0_3_ZeroTrust_Audit_Report_20261225.md`（实锤 **30 P0 / 36 净 P1 / 19 P2 = 85 项缺陷**）。本表作为当前唯一返修推进看板，每完成一批更新状态并落双目录回执。

| 批次 | 当前状态 | 目标缺陷编号 | 核心根因改造范围 | 独立放行硬门禁 |
| :-: | :---: | :--- | :--- | :--- |
| **Batch 1** | `LOCAL_AUDIT_PASS`（2026-12-25 闭合；金融 R2 远期 `ex_date` 1 项 P1 已修并补反例复跑全绿，合并入 Batch 7 收口轮最终复核） | `P0-01, 02, 03, 04, 07a, 18a, 30a`；`P1-01..03, 05, 07, 28`；`P2-01..03, 15` | 清理 `stock_a_v2` `2090-12-29` 脏行；修恢复探针 `self.config.postgresql` 与断连预缓存；申万下钻改 `industry_code`；统一 `namechange/sw/forecast/dividend/holdertrade` 键、`full_replace_tables` 与 D1 `entity_clear_scopes`；周/月 K `ATR20`/前高/停牌退市 QFQ 安全回退/`INCOMPLETE` OHLC 置空/实例级 spill 隔离；收紧 `sanitize_df`/锁文件 1B/迁移 `0004`/视图注释/配置解耦；裁撤 `w1_core_freeze` 与 `top10_holders` 死定义 | 无 `probe_dsn` 断连恢复实证 PASS；申万 L1→L2→L3 真实 Stage 2 100% 命中；周/月 K 手算对账 PASS；`stock_a_v2` 异连接零残留（均已 PASS，见 `RESULT_V2_REWORK_B1.md`） |
| **Batch 2** | `LOCAL_AUDIT_PASS`（2026-12-25 双域独立只读复审通过：金融 R2 全量 `0 P0/0 P1` + 工程 R3 终核 `0 P0/0 P1/0 P2`） | `P0-08, 09, 10, 12, 13, 14, 15, 17`；`P1-10, 13..17, 21..26`；`P2-07, 08, 10, 11, 16` | 补齐 `daily_states` 缺失 7 列与限价枚举；导出 `ma_slope20_atr`；`P` 恢复 `core.price_damage`、恢复 `extension` 冻结四档与 D0/D2 门；`is_delisting_period=None` fail-closed；修复牌/首日 `pct_chg`；修 `dq5` 3 会话差与共同成员交集；修新股 `ordinal` 与哨兵限价；R03 估价出生 `U0/H0` 按有效交易股算（B 类）；修 D1 回放 `hfq_atr20_prev`/`CORE_EARLY` 隔离/`RANGE` 斜率与停牌增量复算/`DYNAMIC_MA`；修 D0 缺行降级与 D2 `json` 编码 `preserved_episode_ids`/Pass 1-2 顺序/空壳清除；落盘全市场风险明细、板块 Radar、增量前态风险恢复、跨年异构分区 `_scan_parquet_relaxed` 与 API 新列消费接线 | 真实上游端到端全链：`rankable_rows=20`、`risk_exact=288`、`LC=17`、`TC=6`、`sec_radar=11`；旧核 `price_limits/sector_native/risk` 100% Parity；本地 Stage 2（5,931 股×11 日）只读复算 `pct_chg_null=5590→0`、`sentinel_1M=0`、`cov_st_eq=100%`；7 套回归全绿（见 `RESULT_V2_REWORK_B2.md`） |
| **Batch 3** | `LOCAL_AUDIT_PASS`（2026-12-25 双域独立只读复审通过：金融 R2 全量 `0 P0/0 P1/0 P2` + 工程 R2 终核 `0 P0/0 P1/0 P2`） | `P0-19, 20, 21, 22, 23, 29`；`P1-29, 30, 31`；`P2-13, 14, 15(fund)` | 1D 机构净买升级 5 键（剔 `side` + NaN/Inf 过滤）+ 保 `MULTI_DAY`；分红（5 键含 `ex_date`）/预告全历史修订落盘 + 查询端按 `as_of_date` 动态裁决 + 首页覆盖周末公告 + 实施行禁回退 `ann_date`；五灯覆盖按真实 90/30 日全窗核验（初始化日历前扩 365d）+ 周频质押 10 日有效期与非北交口径登记；`stk_holdertrade` 显传 `fields` 拉 `begin_date/close_date` + 量级校验宽区间去重；回购演进流/孤立终止/完成态分离；恢复 ALG-26 冻结趋势（`399317.SZ`）/压力轴（旧核 100% Parity）+ 独立 `raw/hk_trade_cal.parquet` + 60 日预热滞后透出；回填 `sector_daily_metrics` 资金流与估值分位 + 8 张全历史 M4 详情表撤回清零与子集保护 + `tab=fund` `raw_amount` 回退 | Stage 2 只读实证：`002086.SZ`(+1.461亿) 压过 `000573.SZ`(+1.3964亿) 恢复榜首、`MULTI_DAY=90` 条、`000833.SZ` 12-11 分红预案可读、11 日短窗五灯 0 假安全 `CLEAR`、减持去重生效、ALG-26 旧核 100% Parity、`sector_daily_metrics` 资金流由 0% 恢复 >4,500 行非空；全量 6 套外置回归全绿（见 `RESULT_V2_REWORK_B3.md`） |
| **Batch 4** | `LOCAL_AUDIT_PASS`（2026-12-25 R1 双域 + R2 金融全量/工程定点 + R3 合并定点收口复核通过） | `P0-06, 07b, 25, 26, 27, 28`；`P1-34a, 37b, 38, 39`；`P2-04, 05, 17, 18` | 重写 `w0_w1_fetcher` 先 `daily` 后 `W0_EOD_VERIFY`（`vol>0` 优先、取消年分区宽松推断、W1 含 `stk_limit`、`adj/limit` 独立全量在市池、`daily/daily_basic/W2 moneyflow` 均受 `suspend_d` 守卫保护并支持补齐后零重拉原地翻正）；W2/W4/W3 北京时间发布截止窗门禁（W3 缺日历保守不误判）与同日旧数据防误清；新建 `stock_domain_updater.py` 补齐 8 域日更增量（披露指纹去重、周六/7 日 20% 游标、非北交质押双口径同源登记与 TDX GN）；修断档 `[D1, D2]` 严格升序连续推进与维表 `W0_PREOPEN` 落库收敛；新建 `stage3_init_pipeline.py` 重构 Stage 3 无长锁分片断点（发布锁采集期持有率 0%、`index_daily` 区间 1 次、`dividend` 零双倍、防休眠、半截取消丢弃、前序单日失败分片无条件回标 `FAILED`、PG 统一核验 `STAGE2_SHORT_WINDOW`、封堵 HTTP 伪造受保护 `job_kind_override` 与大列表 `>100` 逃逸、删 `compare_cross_source_ohlc`、Stage 2 质量门禁自动降级 `FAILED`）；观察池双 Episode 隔离、入池即算日轨、无新日早退同步、停牌日视图沿用最近 `ACTUAL`（入池首日停牌四指标 `0.0` 对称）与停牌自动退出不丢价、历史回看零泄漏、防穿越防伪造 | `CE-11..CE-17` 与 M1–M4 真生产隔离变异全部翻绿；18:30 早触发保旧数据不焊死、20:40/21:10 分层补齐；Stage 3 采集期发布锁持有率 `0%`、5,500×1,450 校准请求下界 `~56,300` 次；7 套外置安全回归全绿 + 真 PG `stock_a_v2` 单事务 `ROLLBACK` 异连接 0 残留（见 `RESULT_V2_REWORK_B4.md`；前端消费 `alert_valid_mask`/`price_basis_date`/`price_status_note` 交接 Batch 6） |
| **Batch 5** | `NEXT` | `P0-05, 11, 16, 24`；`P1-06, 16b, 34b, 37a`；`P2-06` | `price_features/core_profile/limit/R03/LOO/D0-D2-Risk/M4` 全面 `@njit`/Polars 列式向量化与按股流式化；拆分 `r03_birth_baskets + r03_basket_daily_state`；及时修剪终态/破位旧锚；废除 2,300d 伪增量改父快照前态真增量，`UPSERT_DATES` 跳过父快照重算 `sanitize_df`；观察池仅更 `ACTIVE` 改批量 SQL | **本机 5,500 股 × 1,500 日真实满载实测硬门禁**：全量 ≤ 30s、单日增量 ≤ 2s、进程树峰值内存 ≤ 2.5 GB（硬顶 ≤ 8 GB） |
| **Batch 6** | `TODO` | `P0-08b`；`P1-11, 12, 18, 19, 21b, 22b, 24b, 27, 31b, 32, 35, 36`；`P2-05a, 09, 12, 19` | 补齐 `post_stocks_screen` 全维白名单与 `priority_v1` 默认排序；补齐财务 Tab F-Score 9 分项/SUE/Sloan/完整 `FUND_CHANGE` 与资金 Tab 融资净买/60 日龙虎榜明细；修 `StockFundamentalTabs` 百分比显示、`TopBar` 绿灯、`TradingKlineChart` 残缺周与 `upper_bound`、`SectorsBoard` 三态与坐标、`WatchPoolView` 预警/D2 与自选股 UI、`OperationsCenter` 计划预览/取消/恢复/完整初始化与无限轮询、`get_diagnostics` 磁盘与未成熟统计 | API 全路由字段/单位逐项对账 PASS；`vite build` 零错；前端 100% 消费闭环 |
| **Batch 7** | `TODO` | `P0-18b, 30b`；`P1-07b, 13b, 20, 33, 39b` | 废除“假穿刺”测试，重建真实上游串联 + 独立手算 + 全链旧核 Parity + 隔离测试（禁裸删共享库 `active_snapshot`）+ 5,500×1,500 规模回归；清理重跑真实 Stage 2 全市场短窗实采与体检 | 30 P0 + 36 P1 永久自动回归 100% 绿；新 Stage 2 实采 0 违例、`rankable>0`、行业资金非空、PG 零残留；独立审计签发 `LOCAL_AUDIT_PASS` |

---

## 3. 全量请求下界与分段性能验收标准

> **起算日同步提醒**：`config/contracts/pro-v2-regime-calendar.json` 已于工作树调整 `market_daily_start`/`formal_research_start` 为 `2020-01-02`（未提交，约 ~1,700 交易日且无 1 年前置行情预热窗）；后续全量初始化（28/29）前须同步校核 PRD/TDD 与 §3.1 的 1,450 日基准模型、请求下界与磁盘预算。

### 3.1 全量请求可检验下界模型
以 5,500 股 × 1,450 交易日作基准模型：按股域（三表×1 + `fina_indicator`×2 + 分红 + 十大流通 + 质押 ≈ 8×5,500 = 44,000 次）+ 逐日域（8 接口×1,450 ≈ 11,600 次）≈ **55,600 次**；在单共享限流器 180 次/分钟下理想纯请求下界约 **309 分钟（5.15 小时）**（尚未计退市股、翻页、补年、重试、原始合并、派生写出与独立读回）。原 5.0–6.5 小时仅保留为待实测目标，先跑短窗全池统计初查/拆片/重试/行数后再外推。

### 3.2 分段性能验收（不以小样本外推全市场）
- **5 年重算（目标 ≤ 30s）**：必须分报 JIT 首次编译、预热纯算、价格/截面、D0/D1、D2/R03、财务、排序、物化与发布耗时及真实活跃 Episode 数；
- **单日增量（目标 ≤ 2s）**：分开网络与本地计算，分别测典型日、跨年首日、停牌除权、历史修订与同日无变化（无变化不得重算一遍）；
- **查询（首屏 ≤ 20ms / K 线 ≤ 30ms / Tab ≤ 40ms / 单股全维与观察 ≤ 50ms / 筛选 ≤ 100ms，区分接口耗时与页面渲染总耗时）**：10 并发全量冷暖实测 P50/P95/Max/失败数，并在空结果、广覆盖、换日与并行发布下验证；
- **回测（1–3s）**：声明单策略/期限/样本/冷暖/是否预计算；10s HTTP 限时中止并释资源；
- **内存与磁盘**：进程树峰值内存目标 ≤ 2.5 GB、硬界 ≤ 8 GB；按真实分配磁盘块分项计年文件两代、同日宽限、临时/回收区与用户表。

---

## 4. 关键硬门禁（G1–G5）与独立审计交付规范

### 4.1 修订后五条硬门禁
| 门禁 | 修订后硬规则 | 触发/放行时机 |
| :---: | :--- | :--- |
| **G1** | **禁止提前删旧路由与现役纯核**：Phase 0–5 全程推进以本地独立只读子 Agent（`Gemini Helium (Medium)`）签发 `LOCAL_AUDIT_PASS` 放行；**进入 Phase 6（工作项 38）执行旧代码退役与旧路由注销前，必须已获 Phase 2/3/5 `LOCAL_AUDIT_PASS` 且经用户明确确认（或 ChatGPT 线上终审 `CHATGPT_AUDIT_PASS`）**，与 `AGENTS.md` A29 100% 对齐 | Phase 6 前置 |
| **G2** | **Parity 三类拆分门禁**：A 类冻结项（含估值中秩）同输入离散 100% 一致、连续 `≤ 1e-6`；B 类获准变更逐条独立手算并单列差异；换源差独立报告；保护 P3/P4 才有消费者的旧核直至结果验完 | 工作项 `19`（及 `21/24/26/30` 跨层核验） |
| **G3** | **全量初始化分段放行（2026-12-25 拍板冻结）**：50 股全波段 + 单源物理自洽（28）→ **须先闭合 Batch 1–7 返修并通过 5,500×1,500 真实满载压测与新 Stage 2 全池短窗体检** → 用户再次确认后按断点续传短锁方案扩至 5 年目标历史（29） | 工作项 `28 → Batch 1–7 → 29` |
| **G4** | **双库双分支物理隔离**：全程 100% 不碰老库 `stock_a`（**不从老库导入任何数据**），日常启动强校验当前库确为 `stock_a_v2`；未来正式改库名时保留显式目标库校验且老库同名时禁覆盖 | 全程 |
| **G5** | **无未来函数与双坐标边界**：历史日回看与回测严守 `trade_date <= T` 与财报 `ann_date <= T`；入观察池冻结入池价与理由；TDX GN 历史物理排除；RAW 与 QFQ/HFQ 禁混用 | 全程 |

### 4.2 独立只读子 Agent 审计与诚实分母汇报纪律
1. **模型与分域深挖停止机制**：独立只读审计子 Agent（`TypeName: "research"`）固定指定 `Model: "Gemini Helium (Medium)"`，每轮开启全新独立会话并**按清晰风险域切分专攻以保证深度**（单模块 1 轮；跨模块一组工作项拆 2 轮：金融规则/数学/边界/防泄漏域 + 存储/入口/增量/测试成色域；大阶段收口拆 3–4 个独立风险域分轮深挖），透传起步索引不限自主读取范围，输出 `PASS / REWORK` + `文件:行号 + 触发反例`。严格遵循《通用清单》证据停止条件：**每域达标即停、绝不对无问题域空转凑轮数**，仅对命中 P0/P1 的修复项合并开 1 轮全新会话定点复核。
2. **诚实分母汇报**：每份双目录回执（`G:\codex work\Stock A 交付\过程资料\RESULT_V2_P{k}.md` 与 `G:\Google driver sync\Stock_a\RESULT_V2_P{k}.md`，校验字节与 SHA-256 一致）分别按独立集合报告进度——**39 业务阶段、31 来源接口、13 正式规则、19 正式路由、31 旧源码单元、202 具名因子**，严禁跨集合相加制造虚假总完成率；分别标注`已实现 / 已独立验算 / 正式入口可用 / 未获输入 / 样本未成熟 / 明确取消`。
3. **测试编号映射**：T1 对应连通与字段探针；T2 时点与金融反例贯穿 `05–35`；T3/T4/T5 对应 `27–29`；T6 对应 `37`；历史编号 `V02–V13` 在对应阶段回执中逐一映射至具体输入、独立预期与实测输出，严禁按编号空口宣称通过。
4. **多会话防失忆交接**：新会话开工先读本计划书 §1.2 看板 + 上一阶段回执 + `git status/branch`；阶段收口先推 `feat/tushare-pro-v2` → 写双目录回执 → 回写看板 → 关键里程碑同步更新 `Stock_A_待办与问题追踪_20261206.md` §3.5。

### 4.3 通用开发质量与独立验收执行基线（融入通用清单）
全面执行 `docs/design/Stock_A_开发与独立验收通用清单_含双端提示词.md`（同步 `AGENTS.md` A30 与 `GEMINI.md` §4.1），按业务风险选用、不推翻既定阶段与算法：
1. **九项强制执行口径**：外部金融规则与字段权威依据核验；独立数学预期与参考计算（禁由被测代码自身或共用错误清洗生成预期）；边界反例与异常数据；关键计算隔离变异或等价错误识别验证（或修复前失败记录）；未来函数与数据泄漏检验（未来截断 + 未来极端值篡改）；增量/断档/跨年与全量计算等价性；正常生产→落盘→读取→API→正式消费端逐字段数值与单位对账；已发现重要 Bug 沉淀为永久自动回归；新增/修改测试脚本运行前强制完成通读、语法、导入、签名、字段、单位、日期、独立预期与清理范围自检。
2. **与 Pro V2 实用口径的 4 项衔接约定**：
   - 实录留痕分层：观察池入池记录（入池价、入池日、入池理由、日期化笔记）严格保留原实录不被后续覆写；行情/特征历史静默错值按 §0.2 #4 走区间重刷或重初始化，未处理存量时严禁写“历史已恢复”；
   - 时点粒度务实：历史回看/回测严守日级 `ann_date <= T` 与 `trade_date <= T`（无历史分钟级捕获时点处明标 `NON_PIT`/限用），当日盘后按波段截止隔离（如 W4 晚到不改写已定稿 W3 排序）；
   - 独立审计诚实声明：单工作区审计若已读代码，须如实说明独立程度并另起新合成数据或独立手算公式复验，禁假称盲审；
   - 轻量变异与反过度工程化：在隔离测试中临时改错单条关键规则分支即可（不引入重型变异工具、不建第二套正式生产链），交付 `RESULT` 开头用五行摘要交代能用什么、会错什么、答案依据、如何抓错与当前限制。
3. **对已实现 `01–09` 审查识别的 7 项高风险测试/对账缺口闭合台账（见 `RESULT_V2_P1_QA.md`）**：

| 缺口 ID | 对应清单项 | 闭合状态（2026-12-24 独立复核） | 实证依据与后续延伸落位 |
| :-: | :--- | :---: | :--- |
| **`G-01`** | 关键计算变异验证 | **已闭合（01–09）** | `test_pro_v2_g01_g07_qa.py` 完成 5/5 规则级隔离变异捕获（前 20 日高点含今日、研究总体错排 ST、初筛偏离度阈值失效、估值中秩偏移、晚公告裁剪旧 `end_date`）；工作项 `19` 扩至 Phase 2 算法 |
| **`G-02`** | 未来函数与数据泄漏 | **已闭合（01–09）** | 修复 `clean_namechange` 晚公告提前裁剪旧 `end_date` 的 PIT 漏洞；`test_pro_v2_g01_g07_qa.py` 实跑 `build_price_panel → price_features → daily_cross_section` 整链未来截断 + 极端值/晚公告篡改零泄漏；工作项 `19 / 34` 扩至 Phase 2/4 |
| **`G-03`** | 增量与全量等价 | **已闭合（01–09）** | 修复 `missing_cumsum_offsets` 优先级缺陷并放宽预热至 `2300` 日；实跑 `valuation_pct5y` 1300 日跨 1250 滚出全增等价（`<=1e-12`）及 `06_09_e2e`“25 日初算 + 2 日补日 vs 27 日全算”末日截面逐股逐列 100% 一致；工作项 `25 / 27` 扩至后续表 |
| **`G-04`** | 外部规则与字段权威依据 | **部分闭合-待后续阶段** | 已联网核实 `2026-07-06` 沪深主板 ST 涨跌幅 ±10% 方向正确、已全量修正 `view_comments.py` 单位与 `bar_state` 注释对齐 `schemas.py`；待 `10` 补交易所文号索引、`28 / 29` 同步 `2020-01-02` 起点与 §3.1 模型并抽核真实样本单位 |
| **`G-05`** | 生产到消费端对账 | **API 层已闭合 / 前端交互待 `37`** | `test_pro_v2_06_09_e2e.py` 完成原始输入→Parquet→DuckDB→`/api/v2/stock/profile` & `kline` JSON 逐字段数值与单位零漂移对账；前端单位换算静态核验 + `vite build` 通过；1920×1080 内置浏览器交互标 `NOT_RUN` 归 `37` |
| **`G-06`** | 独立数学预期 | **已闭合（01–09）** | `test_pro_v2_g01_g07_qa.py` 补齐不依赖旧核的纯手算常量基准（前 20 日不含今日、7 项核心指标、`valuation_pct5y_df`、A06 保留 ST 分母 `75.0`、初筛三项等号临界）；工作项 `19` 扩至 Phase 2 |
| **`G-07`** | 永久回归基线与护栏 | **已闭合（01–09）** | `test_pro_v2_06_09_e2e.py` 补齐空湖中止护栏、`duckdb_spill_root` 隔离、`snapshot_leases` 清理与异连接零残留验证；`test_pro_v2_07_08.py` 补 `sys.path`；5 套外置脚本固化为 `01–09` 永久回归基线 |
