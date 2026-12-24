"""Pro V2 冻结金融业务阈值、窗口天数、展示上限与状态关键词单一真相配置表。

全部跨模块或单模块业务阈值、自然日/会话窗口、终止/撤回关键词统一收口于此，
业务引擎与查询层严禁在函数体内散落写死魔法数字或重复定义同一阈值。
"""

from __future__ import annotations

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

# ---------- 市场温度计与四轴环境阈值 ----------
THERMOMETER_TREND_STRONG: float = 0.02
THERMOMETER_TREND_WEAK: float = -0.02
THERMOMETER_PRESSURE_HIGH: float = 0.05
THERMOMETER_PRESSURE_ELEVATED: float = 0.01
THERMOMETER_HEAVY_DROP_PCT: float = -0.07

# ---------- 首页总览与雷达合同上限 ----------
OVERVIEW_MAX_RADAR_SECTORS: int = 15
OVERVIEW_MAX_RADAR_STOCKS: int = 30
OVERVIEW_MAX_INST_TOP: int = 10
OVERVIEW_MAX_HIGH_GROWTH: int = 30
