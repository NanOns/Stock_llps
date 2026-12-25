"""Pro V2 冻结金融业务阈值、窗口天数、展示上限与状态关键词单一真相配置表。

全部跨模块或单模块业务阈值、自然日/会话窗口、终止/撤回关键词统一收口于此，
业务引擎与查询层严禁在函数体内散落写死魔法数字或重复定义同一阈值。
"""

from __future__ import annotations

from fractions import Fraction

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

# ---------- Core / Profile 基础初筛与价格损伤阈值 ----------
CORE_PRICE_DAMAGE_ATR_MULT: float = 0.5
CORE_SEED_MIN_RPS20: float = 70.0
CORE_SEED_MIN_LIQUIDITY_MEAN20_YUAN: float = 20_000_000.0
CORE_SEED_MAX_BIAS20_ATR: float = 3.0
CORE_REL_MARKET_MAX_MISSING_RATIO: float = 0.20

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

# ---------- 申万行业 Native / R03 Rotation 状态机阈值 ----------
SECTOR_MIN_MEMBER_COUNT: int = 5
SECTOR_MIN_COVERAGE_NUM: int = 4
SECTOR_MIN_COVERAGE_DEN: int = 5
SECTOR_WILSON_Z_STR: str = "1.96"
SECTOR_WILSON_THRESHOLD_STR: str = "0.05"
SECTOR_R03_MAX_SUSPENSION_QUOTE_AGE: int = 20
SECTOR_DQ5_LOOKBACK_SESSIONS: int = 3
SECTOR_PREWATCH_MIN_DQ5: float = 3.0
SECTOR_WARM_MIN_RS5_PCT: float = 60.0
SECTOR_WARM_MIN_RS20_PCT: float = 50.0
SECTOR_WARM_MIN_BREADTH: float = 0.50
SECTOR_WARM_MIN_MA20_WIDTH: float = 0.50
SECTOR_CONFIRMED_MIN_RS5_PCT: float = 70.0
SECTOR_CONFIRMED_MIN_RS20_PCT: float = 60.0
SECTOR_CONFIRMED_MIN_BREADTH: float = 0.55
SECTOR_CONFIRMED_MIN_MA20_WIDTH: float = 0.55
SECTOR_CONFIRMED_MAX_TOP1: float = 0.50
SECTOR_PULSE_MIN_DQ5: float = 10.0
SECTOR_PULSE_MIN_BD1: float = 0.05
SECTOR_STRONG_RPS20_THRESHOLD: float = 80.0
SECTOR_EARLY_FAIL_MAX_BD1: float = -0.05
SECTOR_ACCEPTED_MIN_BD1: float = -0.05
SECTOR_EARLY_MAX_TOP1: float = 1.0 / 3.0
SECTOR_DIFFUSION_MAX_TOP1: float = 0.50

# ---------- Core Profile（压缩/均线/延伸四档）冻结阈值 ----------
PROFILE_EXT_EXTREME_BIAS20_ATR: Fraction = Fraction(4, 1)
PROFILE_EXT_HIGH_BIAS20_ATR: Fraction = Fraction(3, 1)
PROFILE_EXT_MEDIUM_BIAS20_ATR: Fraction = Fraction(2, 1)
PROFILE_EXT_STALL_ATR_MULT: Fraction = Fraction(3, 1)
PROFILE_EXT_STALL_AMR20_MIN: Fraction = Fraction(2, 1)
PROFILE_COMP_EXPANDING_EXTREME_RATIO: Fraction = Fraction(3, 2)  # 1.5
PROFILE_COMP_EXPANDING_RATIO: Fraction = Fraction(11, 10)  # 1.1
PROFILE_COMP_STRONG_RANGE_MAX: Fraction = Fraction(7, 20)  # 0.35
PROFILE_COMP_STRONG_ATR_VOL_MAX: Fraction = Fraction(7, 10)  # 0.70
PROFILE_COMP_STRONG_AMR20_MAX: Fraction = Fraction(4, 5)  # 0.80
PROFILE_COMP_RANGE_MAX: Fraction = Fraction(3, 5)  # 0.60
PROFILE_COMP_ATR_VOL_MAX: Fraction = Fraction(9, 10)  # 0.90
PROFILE_SEED_MAX_BIAS20_ATR: Fraction = Fraction(3, 1)
PROFILE_SEED_S1_MIN_RPS5_D3: Fraction = Fraction(3, 1)
PROFILE_SEED_S2_MIN_RPS5_D3: Fraction = Fraction(10, 1)
PROFILE_ACTIVE_EMERGENCE_MIN_RPS5_D3: Fraction = Fraction(10, 1)

# ---------- D0 四场景与公共安全门冻结精确分数阈值 ----------
D0_LAUNCH_CLV_MIN: Fraction = Fraction(3, 5)  # 0.60
D0_LAUNCH_AMR_MIN: Fraction = Fraction(6, 5)  # 1.20
D0_RECOVERY_CLV_MIN: Fraction = Fraction(11, 20)  # 0.55
D0_RECOVERY_AMR_MIN: Fraction = Fraction(21, 20)  # 1.05
D0_RECOVERY_CLOSE_MA20_MIN: Fraction = Fraction(49, 50)  # 0.98
D0_DAMAGE_CLOSE_MA20_MAX: Fraction = Fraction(97, 100)  # < 0.97
D0_SEVERE_DROP_RET1_MAX: Fraction = Fraction(-2, 25)  # <= -0.08
D0_SEVERE_DROP_FLOOR_RET1: Fraction = Fraction(-1, 25)  # -0.04（floor=-ln(0.96)）
D0_LIQ20_THRESHOLD_CNY: Fraction = Fraction(20_000_000, 1)  # >= 20,000,000 元
D0_PB_DRAWDOWN_MIN: Fraction = Fraction(3, 100)  # 0.03
D0_PB_DRAWDOWN_MAX: Fraction = Fraction(12, 100)  # 0.12
D0_PB_MA20_CONTROL_MIN: Fraction = Fraction(97, 100)  # 0.97
D0_PB_OLS_R2_MIN: Fraction = Fraction(2, 5)  # 0.40
D0_PB_CONTRACTION_MAX: Fraction = Fraction(17, 20)  # 0.85
D0_PB_CLV_MIN: Fraction = Fraction(11, 20)  # 0.55
D0_PB_MA10_TOLERANCE: Fraction = Fraction(101, 100)  # 1.01
D0_CONT_RPS20_MIN: Fraction = Fraction(70, 1)  # 70
D0_CONT_AMR_MIN: Fraction = Fraction(4, 5)  # 0.80
D0_CONT_AMR_MAX: Fraction = Fraction(5, 2)  # 2.50
D0_CONT_CLV_MIN: Fraction = Fraction(11, 20)  # 0.55

# ---------- D1 十类结构锚冻结精确分数阈值 ----------
D1_BREAKOUT_CLV_MIN: Fraction = Fraction(7, 10)  # 0.70
D1_IMPULSE_CLV_MIN: Fraction = Fraction(7, 10)  # 0.70
D1_IMPULSE_AMR_MIN: Fraction = Fraction(6, 5)  # 1.20
D1_RANGE_SLOPE_MAX: Fraction = Fraction(1, 10)  # 0.10
D1_RECLAIM_CLV_MIN: Fraction = Fraction(1, 2)  # 0.50

# ---------- 首页总览与雷达合同上限 ----------
OVERVIEW_MAX_RADAR_SECTORS: int = 15
OVERVIEW_MAX_RADAR_STOCKS: int = 30
OVERVIEW_MAX_INST_TOP: int = 10
OVERVIEW_MAX_HIGH_GROWTH: int = 30
