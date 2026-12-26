"""Stock A（V3.2 现代架构）冻结金融业务阈值、窗口天数、评分权重与状态关键词单一真相配置表。

全部跨模块或单模块业务阈值、自然日/会话窗口、评分预设权重、未知扣分、RRG 参数、
K 线按需结构注解参数、观察池退出优先级与终止/撤回关键词统一收口于此，
业务引擎与查询层严禁在函数体内散落写死魔法数字或重复定义同一阈值。
"""

from __future__ import annotations

from fractions import Fraction

# Phase 4 因子截面阈值。
FACTOR_MIN_SECTION_SIZE = 30
FACTOR_SECTION_HARD_MIN = 2
FACTOR_MIN_INDUSTRY_SIZE = 5
FACTOR_STD_EPSILON = 1e-12
FACTOR_ORTHOGONALITY_TOLERANCE = 1e-10

# PORTFOLIO_SIM 项目撮合假设和统计阈值。
PORTFOLIO_COMMISSION_RATE = 0.0003
PORTFOLIO_MIN_COMMISSION_YUAN = 5.0
PORTFOLIO_SLIPPAGE_BPS = 0.0
PORTFOLIO_STANDARD_LOT = 100
PORTFOLIO_STAR_MIN_LOT = 200
PORTFOLIO_COST_MULTIPLIER = 1.0
PORTFOLIO_DOUBLE_COST_MULTIPLIER = 2.0
PORTFOLIO_PRIOR_AMOUNT_FRACTION = 0.01
PORTFOLIO_MIN_NONOVERLAPPING = 10
PORTFOLIO_BOOTSTRAP_DRAWS = 400
PORTFOLIO_HAC_BANDWIDTH_MULTIPLIERS = (1, 2)

# Phase 6 机构级绩效评估与单机异步研究队列阈值（支持显式参数覆盖）。
PERF_TRADING_DAYS_PER_YEAR: int = 252
PERF_DEFAULT_RISK_FREE_RATE: float = 0.02
PERF_SHORT_WINDOW_MIN_SESSIONS: int = 20
PERF_VARIANCE_EPSILON: float = 1e-12
ASYNC_RESEARCH_MAX_WORKERS: int = 1
ASYNC_RESEARCH_MAX_COMPARE_JOBS: int = 5
ASYNC_RESEARCH_MAX_PAGE_SIZE: int = 100

# ---------- 财报 / 预告快报 / F-Score / SUE ----------
HIGH_GROWTH_YOY_THRESHOLD: float = 0.30
F_SCORE_DILUTION_MAX_RATIO: float = 1.005
SUE_MEDIAN_FLOOR_RATIO: float = 0.05

DIV_CANCELLED_KEYWORDS: tuple[str, ...] = ("未通过", "取消", "终止", "撤回", "不分配")
FORECAST_UNCERTAIN_KEYWORDS: tuple[str, ...] = ("不确定", "撤回", "取消")

# ---------- 五维基本面排雷灯与三项正向催化 ----------
PLEDGE_RISK_RATIO_THRESHOLD: float = 0.30
PLEDGE_MAX_AGE_DAYS: int = 10

HEAVY_REDUCTION_RATIO_THRESHOLD: float = 0.01
HEAVY_REDUCTION_WINDOW_DAYS: int = 90  # 自然日（含当日，即 [T-89, T]）

BLOCK_DISCOUNT_WINDOW_DAYS: int = 30  # 自然日（含当日，即 [T-29, T]）
REPURCHASE_WINDOW_DAYS: int = 90  # 自然日（含当日，即 [T-89, T]）
INST_NET_BUY_LOOKBACK_SESSIONS: int = 5
HOLDER_NUM_MIN_PERIODS: int = 3

REPURCHASE_TERMINATED_KEYWORDS: tuple[str, ...] = (
    "停止",
    "终止",
    "未通过",
    "取消",
    "撤回",
    "失败",
)
REPURCHASE_COMPLETED_KEYWORDS: tuple[str, ...] = (
    "完成",
    "实施完毕",
    "已实施",
)

# ---------- 市场温度计与 ALG-26 四轴环境冻结阈值 ----------
THERMOMETER_PRESSURE_HIGH_NUM: int = 5
THERMOMETER_PRESSURE_HIGH_DEN: int = 100  # >= 0.05
THERMOMETER_PRESSURE_ELEVATED_NUM: int = 1
THERMOMETER_PRESSURE_ELEVATED_DEN: int = 100  # >= 0.01
THERMOMETER_PRESSURE_MIN_COVERAGE_NUM: int = 4
THERMOMETER_PRESSURE_MIN_COVERAGE_DEN: int = 5  # >= 0.80
THERMOMETER_PRESSURE_HIGH: float = 0.05
THERMOMETER_PRESSURE_ELEVATED: float = 0.01
THERMOMETER_BREADTH_STRONG: Fraction = Fraction(1, 20)  # >= 0.05
THERMOMETER_BREADTH_WEAK: Fraction = Fraction(-1, 20)  # <= -0.05
THERMOMETER_PARTICIPATION_EXPANDING: Fraction = Fraction(6, 5)  # >= 1.20
THERMOMETER_PARTICIPATION_THIN: Fraction = Fraction(4, 5)  # < 0.80

# ---------- Core 原子量价与相对市场阈值 ----------
CORE_REL_MARKET_MAX_MISSING_RATIO: float = 0.20
PRICE_BIAS20_ATR_MIN_RATIO: float = 1e-6
PRICE_POS60_MIN_RANGE_RATIO: float = 1e-9

# ---------- 涨跌停制度、新股保护与前置形态阈值 ----------
LIMIT_IPO_NO_LIMIT_SESSIONS: int = 5
LIMIT_IPO_LEFT_CENSOR_CALENDAR_DAYS: int = 20
LIMIT_ACTIVE_OBSERVATION_SESSIONS: int = 30
LIMIT_MAX_SUSPENSION_ESTIMATE_AGE: int = 20
LIMIT_PRIOR_HIGH_BREAKOUT_POS20: float = 0.80
LIMIT_PRIOR_LOW_REBOUND_POS20: float = 0.35
LIMIT_SENTINEL_PRICE_FLOOR: float = 99_999.0
LIMIT_SENTINEL_RATIO_CAP: float = 3.0
LIMIT_DELISTING_RATIO_UP_CAP: float = 1.50
LIMIT_DELISTING_RATIO_DOWN_FLOOR: float = 0.50

# ---------- 申万 PIT 行业覆盖门禁、自定义 RRG 与主线双轨得分阈值 ----------
SECTOR_MIN_MEMBER_COUNT: int = 5
SECTOR_MIN_COVERAGE_NUM: int = 4
SECTOR_MIN_COVERAGE_DEN: int = 5  # (active + suspended) / member >= 0.80
SECTOR_MIN_ACTIVE_NUM: int = 1
SECTOR_MIN_ACTIVE_DEN: int = 2  # active / member >= 0.50
SECTOR_MONEYFLOW_MIN_COVERAGE: float = 0.80

RRG_EMA_SHORT: int = 10
RRG_EMA_LONG: int = 60
RRG_MOM_LAG: int = 10
RRG_MOM_SMOOTH: int = 5
RRG_MIN_QUALIFIED_OBS_RAW: int = 60  # 第 60 个合格观察首出 rs_raw
RRG_MIN_QUALIFIED_OBS_MOM_LAG: int = 70  # 第 70 个合格观察首出 M_raw
RRG_MIN_QUALIFIED_OBS_FULL: int = 74  # 第 74 个合格观察首出平滑 rs_momentum_raw
RRG_MAX_GAP_SESSIONS: int = 5  # 连续超过 5 个官方交易日不合格则断段重置
RRG_MIN_SECTOR_POOL: int = 5  # 同层级当日有效行业池最小家数
RRG_MAD_SCALE: float = 1.4826
RRG_WINSOR_SIGMA: float = 3.5
RRG_Z_CLIP: float = 3.0
RRG_EPS: float = 1e-12
RRG_INIT_INDEX_VAL: float = 1000.0
RRG_INIT_RS_VAL: float = 100.0
RRG_CENTER_LINE: float = 100.0
RRG_SCALE_MULT: float = 10.0

SECTOR_PRICE_STRENGTH_WEIGHTS: tuple[float, float, float] = (0.40, 0.35, 0.25)
SECTOR_FULL_STRENGTH_WEIGHTS: tuple[float, float, float, float] = (
    0.40,
    0.25,
    0.20,
    0.15,
)
SECTOR_RRG_SUB_WEIGHTS: tuple[float, float] = (0.60, 0.40)  # rs_ratio / rs_momentum
SECTOR_BREADTH_SUB_WEIGHTS: tuple[float, float] = (0.50, 0.50)  # ma20_width / breadth
SECTOR_ZERO_LIMIT_UP_NEUTRAL_PCT: float = 50.0
SECTOR_TOP1_CONC_PENALTY_START: float = 0.50
SECTOR_TOP1_CONC_PENALTY_SLOPE: float = 40.0
SECTOR_TOP1_CONC_PENALTY_CAP: float = 20.0

# ---------- 五维轻量量价风控灯阈值 ----------
TECH_OVEREXTENDED_BIAS20_ATR: float = 3.0
TECH_MA20_BROKEN_RATIO: float = 0.97
TECH_SEVERE_DROP_PCT: float = -0.08
TECH_STALL_BIAS20_ATR: float = 2.0
TECH_STALL_AMOUNT_RATIO20: float = 2.0
TECH_STALL_CLV_MAX: float = 0.40
TECH_LOW_LIQUIDITY_AMOUNT_MA20: float = 20_000_000.0

# ---------- 双榜分离评分、未知风险扣分表与 5 套预设矩阵 ----------
SAFETY_BIAS20_EXCESS_START: float = 2.0
SAFETY_BIAS20_EXCESS_SLOPE: float = 12.5
SAFETY_BIAS20_EXCESS_CAP: float = 25.0
SAFETY_UNKNOWN_DISCOUNT: float = 0.50

# 量价五项未知/命中扣分（overextended 未知按 12.5 潜在扣分计）
SAFETY_TECH_UNKNOWN_PENALTIES: dict[str, float] = {
    "overextended": 12.5,
    "ma20_broken": 15.0,
    "severe_drop": 20.0,
    "high_vol_stall": 12.0,
    "low_liquidity": 15.0,
}
SAFETY_TECH_HIT_PENALTIES: dict[str, float] = {
    "ma20_broken": 15.0,
    "severe_drop": 20.0,
    "high_vol_stall": 12.0,
    "low_liquidity": 15.0,
}
# 基本面适用灯命中/未知扣分（金融业不适用 cashflow_anomaly）
SAFETY_FUND_PENALTIES: dict[str, float] = {
    "st_warning": 25.0,
    "high_pledge": 18.0,
    "heavy_reduction": 15.0,
    "block_discount": 10.0,
    "cashflow_anomaly": 15.0,
}

SCORE_MOMENTUM_WEIGHTS: dict[str, float] = {
    "rps20": 0.35,
    "rps60": 0.25,
    "ma20_slope_atr": 0.20,
    "sector": 0.20,
}
SCORE_MOMENTUM_MIN_VALID_ITEMS: int = 3

SCORE_FLOW_WEIGHTS: dict[str, float] = {
    "flow_5d_ratio": 0.40,
    "flow_20d_ratio": 0.25,
    "inst_net_buy_5d": 0.15,
    "margin_net_buy_ratio": 0.10,
    "chips_positive": 0.10,
}
SCORE_FLOW_5D_WINDOW: int = 5
SCORE_FLOW_5D_MIN_VALID_DAYS: int = 4
SCORE_FLOW_20D_WINDOW: int = 20
SCORE_FLOW_20D_MIN_VALID_DAYS: int = 16
SCORE_MARGIN_NON_ELIGIBLE_NEUTRAL: float = 50.0
SCORE_POSITIVE_HIT_SCORE: float = 100.0
SCORE_POSITIVE_MISS_SCORE: float = 50.0

SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS: dict[str, float] = {
    "f_score": 0.30,
    "sue": 0.25,
    "sloan": 0.15,
    "valuation": 0.20,
    "catalyst": 0.10,
}
SCORE_FUNDAMENTAL_FIN_WEIGHTS: dict[str, float] = {
    "sue": 0.45,
    "valuation": 0.36,
    "catalyst": 0.19,
}
SCORE_FUNDAMENTAL_MIN_VALID_ITEMS: int = 2
SCORE_FUNDAMENTAL_MIN_GROUP_SIZE: int = 5
SCORE_PERF_CATALYST_WINDOW_DAYS: int = 90  # 自然日 (T - 90, T]

SCORE_PRICE_BASE_WEIGHTS: tuple[float, float] = (
    0.65,
    0.35,
)  # momentum_w1 / safety_tech

# 5 套风格预设四维权重（momentum / safety / flow / fundamental）
SCORE_PRESET_WEIGHTS: dict[str, tuple[float, float, float, float]] = {
    "BALANCED": (0.35, 0.25, 0.25, 0.15),
    "MOMENTUM": (0.50, 0.20, 0.20, 0.10),
    "FLOW_TREND": (0.30, 0.20, 0.40, 0.10),
    "VALUE_QUALITY": (0.15, 0.25, 0.15, 0.45),
    "LOW_RISK": (0.20, 0.45, 0.15, 0.20),
}

# ---------- 单股 K 线按需结构注解参数 ----------
KLINE_ANNOT_MAX_BARS: int = 250
KLINE_SWING_HALF_WINDOW: int = 2
KLINE_SWING_MAX_EACH: int = 6
KLINE_BOX_WINDOWS: tuple[int, ...] = (20, 60)
KLINE_BOX_GUARD_ATR_MULT: float = 0.50
KLINE_BOX_TOUCH_ATR_MULT: float = 0.10
KLINE_GAP_LOOKBACK: int = 120
KLINE_GAP_MAX_ITEMS: int = 4
KLINE_GAP_REL_EPS: float = 1e-6
KLINE_GAP_TICK_HALF_YUAN: float = 0.005
KLINE_VOL_BAR_LOOKBACK: int = 60
KLINE_VOL_BAR_MAX_ITEMS: int = 3
KLINE_VOL_BAR_MIN_AMR20: float = 1.50
KLINE_VOL_BAR_MIN_CLV: float = 0.70
KLINE_VOL_BAR_MIN_PCT_CHG: float = 0.03

# ---------- 观察池双层 10 灯位偏移与自动退出优先级 ----------
WATCH_FUND_RISK_MASK_BITS: int = 0x1F  # bits 0-4
WATCH_TECH_RISK_BIT_OFFSET: int = 8  # bits 8-12
WATCH_TECH_RISK_MASK_BITS: int = 0x1F << 8
WATCH_EXIT_PRIORITY: tuple[str, ...] = (
    "STOP_LOSS",
    "MAX_DRAWDOWN",
    "MA20_BREAK",
    "MAX_HOLD",
)

# ---------- 首页总览与雷达合同上限 ----------
OVERVIEW_MAX_RADAR_SECTORS: int = 15
OVERVIEW_MAX_RADAR_STOCKS: int = 30
OVERVIEW_MAX_INST_TOP: int = 10
OVERVIEW_MAX_HIGH_GROWTH: int = 30
OVERVIEW_SECTOR_SURGE_MIN_LIFT: float = 2.0
OVERVIEW_SECTOR_SURGE_MIN_LU_COUNT: int = 2
OVERVIEW_SECTOR_MAINLINE_MIN_SCORE: float = 70.0
OVERVIEW_SECTOR_FALLBACK_MIN_RS20: float = 80.0
OVERVIEW_BREAKOUT_20D_MIN_DIST_HIGH20: float = -0.02
OVERVIEW_BREAKOUT_20D_MIN_AMR20: float = 1.50
OVERVIEW_FALLBACK_MIN_RPS20: float = 80.0

# ---------- Phase 4 SIGNAL_STATS 与 4 套现代多维共振基准模板冻结阈值 ----------
SIGNAL_STATS_DEFAULT_HORIZONS: tuple[int, ...] = (1, 3, 5, 10, 20, 30)
SIGNAL_STATS_MATCH_LOG_MV_TOL: float = 0.30
SIGNAL_STATS_MATCH_MIN_CONTROLS: int = 3
SIGNAL_STATS_MATCH_MAX_CONTROLS: int = 5
SIGNAL_STATS_MAX_SUSPENSION_ESTIMATE_AGE: int = LIMIT_MAX_SUSPENSION_ESTIMATE_AGE
SIGNAL_STATS_DEFAULT_TIMEOUT_SEC: float = 10.0

# 晚间无 W3 三维现场合成原始权重（对齐 BALANCED 的 momentum / safety / fundamental，合成时统一除以权重和防循环小数舍入漂移）
SIGNAL_STATS_EVENING_3D_WEIGHTS: tuple[float, float, float] = (
    SCORE_PRESET_WEIGHTS["BALANCED"][0],
    SCORE_PRESET_WEIGHTS["BALANCED"][1],
    SCORE_PRESET_WEIGHTS["BALANCED"][3],
)

# 模板 ①：RRG 领涨/改善 + 放量突破 + 主力资金（EVENING_2110）
TEMPLATE1_RRG_TARGET_QUADRANTS: tuple[str, ...] = ("LEADING", "IMPROVING")
TEMPLATE1_MIN_DIST_HIGH20: float = OVERVIEW_BREAKOUT_20D_MIN_DIST_HIGH20  # -0.02
TEMPLATE1_MIN_AMOUNT_RATIO20: float = OVERVIEW_BREAKOUT_20D_MIN_AMR20  # 1.50
TEMPLATE1_MIN_PCT_CHG: float = 0.0  # 严格 > 0.0（收涨确认，防放量暴跌误触发）
TEMPLATE1_MIN_FLOW_5D_RATIO: float = 0.0  # 严格 > 0.0
TEMPLATE1_MIN_MONEYFLOW_NET_RATIO: float = 0.0  # 严格 > 0.0

# 模板 ②：低估值 5 年分位 + F-Score / SUE 财报拐点（EVENING_2110）
TEMPLATE2_MAX_PE_TTM_PCT5Y: float = 30.0  # 百分制 [0, 100]，<= 30.0
TEMPLATE2_MAX_PB_PCT5Y: float = 30.0  # 百分制 [0, 100]，<= 30.0
TEMPLATE2_MIN_F_SCORE: int = 6  # >= 6（0..9）
TEMPLATE2_MIN_SUE: float = 0.0  # 严格 > 0.0

# 模板 ③：户数连降 + 回购 + 机构席位（EVENING_2110）
# 精确复用 schemas.POSITIVE_BIT_SPEC 的位偏移，不写死位图魔法数字

# 模板 ④：五灯全核无雷 + 综合评分主榜 Top N（NEXT_OPEN_0905）
TEMPLATE4_DEFAULT_TOP_N: int = OVERVIEW_MAX_RADAR_STOCKS  # 30
TEMPLATE4_FUND_MASK_FINANCIAL: int = (
    0x0F  # bits 0-3（金融不适用 cashflow_anomaly bit 4）
)
TEMPLATE4_FUND_MASK_NON_FINANCIAL: int = 0x1F  # bits 0-4（非金融全部五灯）
TEMPLATE4_FULL_COVERAGE_MASK: int = 0x0F  # score_coverage_mask == 0b1111

# 行业 RRG 象限切换默认事件配置（EVENING_2110）
SECTOR_RRG_DEFAULT_LEVEL: str = "L2"
SECTOR_RRG_ALLOWED_LEVELS: tuple[str, ...] = ("L1", "L2")
SECTOR_RRG_DEFAULT_FROM_QUADRANTS: tuple[str, ...] = ("WEAKENING", "LAGGING")
SECTOR_RRG_DEFAULT_TO_QUADRANTS: tuple[str, ...] = ("LEADING", "IMPROVING")
