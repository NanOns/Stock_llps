"""全湖强类型 PyArrow/Polars Schema、31 接口单位标准化字典、位掩码规范、0 行占位器与零 NaN/Inf 清洗器。"""

from __future__ import annotations

import hashlib
import os
import uuid
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from stock_a.pro_v2.config import get_default_regime_calendar

# 物理数据湖与 PG active_snapshot 契约版本常量（E06 升级分红四日期至 'v3.1'，上代 V3 为 'v3.0'，旧基线统一 'v2.7'）
CURRENT_SCHEMA_CONTRACT_VERSION: str = "v3.1"
PREVIOUS_V3_SCHEMA_CONTRACT_VERSION: str = "v3.0"
LEGACY_SCHEMA_CONTRACT_VERSION: str = "v2.7"
# 经审核支持严格四日分红权责账（record_date/ex_date/pay_date/div_listdate）的物理契约白名单
STRICT_DIVIDEND_CONTRACT_VERSIONS: frozenset[str] = frozenset({"v3.1"})
STRICT_DIVIDEND_REQUIRED_DATE_COLS: tuple[str, ...] = (
    "record_date",
    "ex_date",
    "pay_date",
    "div_listdate",
)

# ---------- 全仓唯一权威枚举常量表（严禁在计算引擎、门禁 SQL 与 API 中手写魔法字符串） ----------
STREAK_STATUS_EXACT: str = "EXACT"
STREAK_STATUS_LOWER_BOUND: str = "LOWER_BOUND_ONLY"
STREAK_STATUS_NA_RESET: str = "NA_RESET"
STREAK_STATUS_UNKNOWN: str = "UNKNOWN"
VALID_STREAK_STATUSES: frozenset[str] = frozenset(
    {
        STREAK_STATUS_EXACT,
        STREAK_STATUS_LOWER_BOUND,
        STREAK_STATUS_NA_RESET,
        STREAK_STATUS_UNKNOWN,
    }
)

SAFETY_EVAL_ALL_VERIFIED: str = "ALL_VERIFIED"
SAFETY_EVAL_PARTIAL_UNKNOWN: str = "PARTIAL_UNKNOWN"
SAFETY_EVAL_ALL_UNKNOWN: str = "ALL_UNKNOWN"
VALID_SAFETY_EVAL_STATUSES: frozenset[str] = frozenset(
    {
        SAFETY_EVAL_ALL_VERIFIED,
        SAFETY_EVAL_PARTIAL_UNKNOWN,
        SAFETY_EVAL_ALL_UNKNOWN,
    }
)

SCORE_TIER_FULL_4D: str = "FULL_4D"
SCORE_TIER_PARTIAL_COVERAGE: str = "PARTIAL_COVERAGE"
SCORE_TIER_BASE_ONLY: str = "BASE_ONLY"
VALID_SCORE_TIERS: frozenset[str] = frozenset(
    {
        SCORE_TIER_FULL_4D,
        SCORE_TIER_PARTIAL_COVERAGE,
        SCORE_TIER_BASE_ONLY,
    }
)

WARMUP_STATUS_FULL_WINDOW: str = "FULL_WINDOW"
WARMUP_STATUS_PARTIAL_WARMUP: str = "PARTIAL_WARMUP"
WARMUP_STATUS_NOT_READY: str = "NOT_READY"

ELIGIBILITY_QUALIFIED: str = "QUALIFIED_RESEARCH_UNIVERSE"

# ---------- Phase 4 决策时点、SIGNAL_STATS 与匹配对照统一枚举常量 ----------
DECISION_AT_EOD_1720: str = "EOD_1720"
DECISION_AT_EVENING_2110: str = "EVENING_2110"
DECISION_AT_NEXT_OPEN_0905: str = "NEXT_OPEN_0905"
VALID_DECISION_AT: frozenset[str] = frozenset(
    {
        DECISION_AT_EOD_1720,
        DECISION_AT_EVENING_2110,
        DECISION_AT_NEXT_OPEN_0905,
    }
)

ENTRY_TIMING_T1_OPEN: str = "T1_OPEN"
ENTRY_TIMING_T1_CLOSE: str = "T1_CLOSE"
ENTRY_TIMING_T2_OPEN: str = "T2_OPEN"
VALID_ENTRY_TIMINGS: frozenset[str] = frozenset(
    {
        ENTRY_TIMING_T1_OPEN,
        ENTRY_TIMING_T1_CLOSE,
        ENTRY_TIMING_T2_OPEN,
    }
)

RRG_QUADRANT_LEADING: str = "LEADING"
RRG_QUADRANT_WEAKENING: str = "WEAKENING"
RRG_QUADRANT_LAGGING: str = "LAGGING"
RRG_QUADRANT_IMPROVING: str = "IMPROVING"
RRG_QUADRANT_UNKNOWN: str = "UNKNOWN"
VALID_RRG_QUADRANTS: frozenset[str] = frozenset(
    {
        RRG_QUADRANT_LEADING,
        RRG_QUADRANT_WEAKENING,
        RRG_QUADRANT_LAGGING,
        RRG_QUADRANT_IMPROVING,
        RRG_QUADRANT_UNKNOWN,
    }
)

FUND_GROUP_FINANCIAL: str = "FINANCIAL"
FUND_GROUP_NON_FINANCIAL: str = "NON_FINANCIAL"
FUND_GROUP_UNKNOWN: str = "UNKNOWN"
VALID_FUNDAMENTAL_GROUPS: frozenset[str] = frozenset(
    {
        FUND_GROUP_FINANCIAL,
        FUND_GROUP_NON_FINANCIAL,
        FUND_GROUP_UNKNOWN,
    }
)

SIGNAL_EVENT_TYPE_STOCK: str = "STOCK_SIGNAL"
SIGNAL_EVENT_TYPE_SECTOR_INDEX: str = "SECTOR_INDEX_EVENT"
VALID_SIGNAL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        SIGNAL_EVENT_TYPE_STOCK,
        SIGNAL_EVENT_TYPE_SECTOR_INDEX,
    }
)

MATCH_TIER_L2_EXACT: str = "L2_EXACT"
MATCH_TIER_L1_FALLBACK: str = "L1_FALLBACK"
MATCH_TIER_INSUFFICIENT: str = "INSUFFICIENT_MATCH"
MATCH_TIER_NOT_APPLICABLE: str = "NOT_APPLICABLE"
VALID_MATCH_TIERS: frozenset[str] = frozenset(
    {
        MATCH_TIER_L2_EXACT,
        MATCH_TIER_L1_FALLBACK,
        MATCH_TIER_INSUFFICIENT,
        MATCH_TIER_NOT_APPLICABLE,
    }
)

TRADABILITY_TRADABLE: str = "TRADABLE"
TRADABILITY_BLOCKED_OPEN_LIMIT_UP: str = "BLOCKED_OPEN_LIMIT_UP"
TRADABILITY_BLOCKED_CLOSE_LIMIT_UP: str = "BLOCKED_CLOSE_LIMIT_UP"
TRADABILITY_BLOCKED_SUSPENDED: str = "BLOCKED_SUSPENDED"
TRADABILITY_UNKNOWN_LIMIT_STATUS: str = "UNKNOWN_LIMIT_STATUS"
TRADABILITY_UNKNOWN_MISSING_PRICE: str = "UNKNOWN_MISSING_PRICE"
TRADABILITY_NOT_DUE: str = "NOT_DUE"
TRADABILITY_NOT_APPLICABLE: str = "NOT_APPLICABLE"
VALID_TRADABILITY_STATUSES: frozenset[str] = frozenset(
    {
        TRADABILITY_TRADABLE,
        TRADABILITY_BLOCKED_OPEN_LIMIT_UP,
        TRADABILITY_BLOCKED_CLOSE_LIMIT_UP,
        TRADABILITY_BLOCKED_SUSPENDED,
        TRADABILITY_UNKNOWN_LIMIT_STATUS,
        TRADABILITY_UNKNOWN_MISSING_PRICE,
        TRADABILITY_NOT_DUE,
        TRADABILITY_NOT_APPLICABLE,
    }
)

HORIZON_STATE_ACTUAL: str = "ACTUAL"
HORIZON_STATE_SUSPENDED_ESTIMATED: str = "SUSPENDED_ESTIMATED"
HORIZON_STATE_SUSPENDED_OVER_AGE: str = "SUSPENDED_OVER_AGE"
HORIZON_STATE_DATA_MISSING: str = "DATA_MISSING"
HORIZON_STATE_NOT_DUE: str = "NOT_DUE"
VALID_HORIZON_STATES: frozenset[str] = frozenset(
    {
        HORIZON_STATE_ACTUAL,
        HORIZON_STATE_SUSPENDED_ESTIMATED,
        HORIZON_STATE_SUSPENDED_OVER_AGE,
        HORIZON_STATE_DATA_MISSING,
        HORIZON_STATE_NOT_DUE,
    }
)

PIT_WAVE_TAG_APPROX: str = "NON_PIT_WAVE_APPROX"
PIT_WAVE_TAG_STRICT: str = "STRICT_WAVE_PIT"
PIT_WAVE_TAG_UNVERIFIED: str = "UNVERIFIED_RESEARCH_PATH"

# 研究层值域。独立于下方 26 张 Parquet 表的物理契约。
FACTOR_CATEGORIES = frozenset(
    {
        "PROPRIETARY",
        "PUBLIC_486",
        "FUND_CHIP_2000",
        "V4_PROMOTED",
        "AI_CANDIDATE",
        "BUILTIN_LIBRARY",
        "CUSTOM_EXPRESSION",
        "CUSTOM_COMPOSITE",
    }
)
FACTOR_STAGES = frozenset({"DRAFT", "VERIFIED", "SHADOW", "PRODUCTION", "RETIRED"})
FACTOR_WINDOW_TYPES = frozenset(
    {
        "TECH_ACTUAL_R1",
        "CROSS_SESSION_R1",
        "FISCAL_QUARTER",
        "CALENDAR_DAYS",
        "EVENT_WINDOW",
        "CROSS_SECTION",
    }
)
FACTOR_SECTION_DEGENERATE = "DEGENERATE_SECTION"
FACTOR_NEUTRALIZE_MODES = frozenset({"WLS", "CONDITIONAL_RANK"})
SAMPLE_ORIGIN_REAL_LAKE = "REAL_LAKE"
SAMPLE_ORIGIN_SYNTHETIC_TEST = "SYNTHETIC_TEST"
FACTOR_SAMPLE_ORIGINS = frozenset(
    {SAMPLE_ORIGIN_REAL_LAKE, SAMPLE_ORIGIN_SYNTHETIC_TEST}
)
CORPORATE_ACTION_MODES = frozenset(
    {"STRICT_DIVIDEND_LEDGER", "SIMPLIFIED_EX_DATE_APPROX"}
)
FACTOR_ENGINE_MODES = frozenset({"SIGNAL_STATS", "PORTFOLIO_SIM"})

# Phase 6 量化研究工作台枚举常量（独立于 26 张 Parquet 数据湖表物理契约）
CUSTOM_FACTOR_DEF_EXPRESSION: str = "EXPRESSION"
CUSTOM_FACTOR_DEF_COMPOSITE: str = "COMPOSITE"
CUSTOM_FACTOR_DEF_KINDS: frozenset[str] = frozenset(
    {CUSTOM_FACTOR_DEF_EXPRESSION, CUSTOM_FACTOR_DEF_COMPOSITE}
)

RESEARCH_JOB_TYPE_FACTOR_ANALYSIS: str = "FACTOR_ANALYSIS"
RESEARCH_JOB_TYPE_STRATEGY_BACKTEST: str = "STRATEGY_BACKTEST"
RESEARCH_JOB_TYPE_FACTOR_CORRELATION: str = "FACTOR_CORRELATION"
RESEARCH_JOB_TYPE_PORTFOLIO_SIM: str = "PORTFOLIO_SIM"
RESEARCH_JOB_TYPE_SIGNAL_STATS: str = "SIGNAL_STATS"
RESEARCH_JOB_TYPES: frozenset[str] = frozenset(
    {
        RESEARCH_JOB_TYPE_FACTOR_ANALYSIS,
        RESEARCH_JOB_TYPE_STRATEGY_BACKTEST,
        RESEARCH_JOB_TYPE_FACTOR_CORRELATION,
        RESEARCH_JOB_TYPE_PORTFOLIO_SIM,
        RESEARCH_JOB_TYPE_SIGNAL_STATS,
    }
)

RESEARCH_JOB_STATUS_QUEUED: str = "QUEUED"
RESEARCH_JOB_STATUS_RUNNING: str = "RUNNING"
RESEARCH_JOB_STATUS_SUCCEEDED: str = "SUCCEEDED"
RESEARCH_JOB_STATUS_FAILED: str = "FAILED"
RESEARCH_JOB_STATUS_CANCELLED: str = "CANCELLED"
RESEARCH_JOB_STATUS_INTERRUPTED: str = "INTERRUPTED"
RESEARCH_JOB_STATUSES: frozenset[str] = frozenset(
    {
        RESEARCH_JOB_STATUS_QUEUED,
        RESEARCH_JOB_STATUS_RUNNING,
        RESEARCH_JOB_STATUS_SUCCEEDED,
        RESEARCH_JOB_STATUS_FAILED,
        RESEARCH_JOB_STATUS_CANCELLED,
        RESEARCH_JOB_STATUS_INTERRUPTED,
    }
)
RESEARCH_JOB_TERMINAL_STATUSES: frozenset[str] = frozenset(
    {
        RESEARCH_JOB_STATUS_SUCCEEDED,
        RESEARCH_JOB_STATUS_FAILED,
        RESEARCH_JOB_STATUS_CANCELLED,
        RESEARCH_JOB_STATUS_INTERRUPTED,
    }
)

STRATEGY_REBALANCE_FIXED_HOLD: str = "FIXED_HOLD"
STRATEGY_REBALANCE_PERIODIC: str = "PERIODIC_REBALANCE"
STRATEGY_REBALANCE_MODES: frozenset[str] = frozenset(
    {STRATEGY_REBALANCE_FIXED_HOLD, STRATEGY_REBALANCE_PERIODIC}
)

STRATEGY_EXIT_TIMING_NEXT_OPEN: str = "CLOSE_CONFIRM_NEXT_OPEN"
STRATEGY_EXIT_TIMING_SAME_CLOSE: str = "CLOSE_CONFIRM_CLOSE_EXIT"
STRATEGY_EXIT_TIMING_MODES: frozenset[str] = frozenset(
    {STRATEGY_EXIT_TIMING_NEXT_OPEN, STRATEGY_EXIT_TIMING_SAME_CLOSE}
)

STRATEGY_EXIT_REASONS: frozenset[str] = frozenset(
    {
        "FIXED_HOLD_DUE",
        "REBALANCE_OUT",
        "STOP_LOSS",
        "TAKE_PROFIT",
        "TRAILING_STOP",
        "MA_EXIT",
        "MARKET_TIMING",
        "MAX_HOLD",
        "FORCED_DELIST",
    }
)

SIGNAL_STATE_READY: str = "READY"
SIGNAL_STATE_LEGALLY_EMPTY: str = "LEGALLY_EMPTY"
SIGNAL_STATE_INSUFFICIENT_INPUT: str = "INSUFFICIENT_INPUT"
SIGNAL_STATE_WARMUP_NOT_READY: str = "WARMUP_NOT_READY"
VALID_SIGNAL_STATES: frozenset[str] = frozenset(
    {
        SIGNAL_STATE_READY,
        SIGNAL_STATE_LEGALLY_EMPTY,
        SIGNAL_STATE_INSUFFICIENT_INPUT,
        SIGNAL_STATE_WARMUP_NOT_READY,
    }
)

RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW: str = "RESONANCE_RRG_BREAKOUT_FLOW"
RESONANCE_TEMPLATE_VALUE_EARNINGS: str = "RESONANCE_VALUE_EARNINGS"
RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST: str = "RESONANCE_CHIPS_REPURCHASE_INST"
RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N: str = "RESONANCE_SAFETY_COMPOSITE_TOP_N"
VALID_RESONANCE_TEMPLATE_IDS: frozenset[str] = frozenset(
    {
        RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW,
        RESONANCE_TEMPLATE_VALUE_EARNINGS,
        RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST,
        RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N,
    }
)


def get_open_end_date_sentinel() -> date:
    """延迟读取制度日历中的开放结束日哨兵（严格禁止模块导入期读盘）。"""
    return get_default_regime_calendar().open_end_date


def __getattr__(name: str) -> object:
    """兼容旧按名读取 OPEN_END_DATE_SENTINEL（仅在属性访问时惰性加载，导入期零 I/O）。"""
    if name == "OPEN_END_DATE_SENTINEL":
        return get_open_end_date_sentinel()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_TYPE_MAP: dict[str, pa.DataType] = {
    "cat": pa.dictionary(pa.uint32(), pa.string()),
    "f64": pa.float64(),
    "date": pa.date32(),
    "str": pa.string(),
    "u8": pa.uint8(),
    "i32": pa.int32(),
    "i64": pa.int64(),
    "bool": pa.bool_(),
}


@dataclass(frozen=True)
class BitFlagSpec:
    """单一位掩码语义定义（供计算引擎与 latest_views.sql 唯一复用）。"""

    bit: int
    key: str
    label_cn: str
    description: str

    @property
    def mask(self) -> int:
        return 1 << self.bit


RISK_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(
        0,
        "high_pledge",
        "高比例质押",
        "股权质押比例 >= 30%（10 自然日有效期，历史标 NON_PIT_END_DATE）",
    ),
    BitFlagSpec(
        1,
        "heavy_reduction",
        "近90日大额减持",
        "近 90 自然日重要股东净减持比例达风险阈值",
    ),
    BitFlagSpec(
        2, "st_warning", "当日ST警示", "当日名称区间命中 ST/*ST/SST/S*ST/G*ST/PT"
    ),
    BitFlagSpec(
        3, "block_discount", "近30日大宗深折价", "近 30 自然日大宗交易折价率 >= 10%"
    ),
    BitFlagSpec(
        4,
        "cashflow_anomaly",
        "现金流质量异常",
        "同报告期三表齐备条件下经营现金流显著背离归母净利",
    ),
)

POSITIVE_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(
        0,
        "active_repurchase",
        "近90日有效回购",
        "近 90 日按 ann_date 披露有效回购（排除停止实施/未通过/取消）",
    ),
    BitFlagSpec(
        1,
        "inst_net_buy_5d",
        "近5日机构净买",
        "近 5 个交易日龙虎榜 1D 榜机构专用席位净买入为正",
    ),
    BitFlagSpec(
        2,
        "holder_num_decline_2q",
        "股东户数连降2期",
        "按 ann_date <= T、不同 end_date DESC 连续 3 期严格递减（2 次下降）",
    ),
)

TECH_RISK_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(
        0,
        "overextended",
        "高位过度延伸",
        "bias20_atr >= 3.0（高位偏离 MA20 达 3 倍 ATR20）",
    ),
    BitFlagSpec(
        1,
        "ma20_broken",
        "跌破MA20趋势线",
        "hfq_close < hfq_ma20 * 0.97",
    ),
    BitFlagSpec(
        2,
        "severe_drop",
        "单日暴跌或跌停",
        "pct_chg <= -8% 或 is_limit_down == True（严格 Kleene 三态 OR，NO_LIMIT 映为 False）",
    ),
    BitFlagSpec(
        3,
        "high_vol_stall",
        "高位放量滞涨",
        "bias20_atr >= 2.0 且 amount_ratio20 >= 2.0 且 clv < 0.40（严格 Kleene 三态 AND）",
    ),
    BitFlagSpec(
        4,
        "low_liquidity",
        "流动性枯竭",
        "不含今日前 20 日均成交额 amount_ma20 < 2,000 万元",
    ),
)

SCORE_COVERAGE_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(0, "momentum", "全维量价动量", "W2 就绪后的全维 score_momentum"),
    BitFlagSpec(1, "safety", "全维安全低拥挤", "含基本面适用灯的保守 score_safety"),
    BitFlagSpec(2, "flow", "全维资金筹码", "次晨 W3 两融就绪后的终态 score_flow"),
    BitFlagSpec(3, "fundamental", "全维财务估值", "同适用组校准后的 score_fundamental"),
)

SECTOR_SCORE_COVERAGE_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(0, "rrg_ready", "RRG满窗就绪", "L1/L2 已满 74 合格观察使用真 RRG"),
    BitFlagSpec(
        1,
        "rrg_fallback_rs20",
        "RRG预热代位",
        "L1/L2 基准齐备但预热未满 74 日，暂以 rs20_pct 代位",
    ),
    BitFlagSpec(2, "breadth", "宽度齐备", "行业上涨宽度与 MA20 宽度均有效"),
    BitFlagSpec(3, "limit_up", "涨停聚集齐备", "行业超额涨停聚集指标有效"),
    BitFlagSpec(
        4, "moneyflow", "行业资金齐备", "W2 行业资金流覆盖率 >= 80%（同有效成员分母）"
    ),
)


@dataclass(frozen=True)
class ApiUnitSpec:
    """单个 Tushare 2000 积分接口的单位缩放、列重命名、去重键与单次行数上限。"""

    api_name: str
    row_limit: int
    scale_factors: dict[str, float]
    rename_cols: dict[str, str]
    dedup_keys: tuple[str, ...]
    float_string_cols: tuple[str, ...] = ()
    force_float_cols: tuple[str, ...] = ()
    note: str = ""


def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


# 实机接口逐列核验：fina_indicator 显式百分数白名单（仅这些列 / 100.0，严禁误除比率/倍数/金额/天数列；
# 含双确认新增 14 列：注意 q_salescash_to_or 为百分数，而累计版 salescash_to_or 为比率）
FINA_INDICATOR_PERCENT_COLS: frozenset[str] = _words(
    "netprofit_margin grossprofit_margin cogs_of_sales expense_of_sales profit_to_gr saleexp_to_gr "
    "adminexp_of_gr finaexp_of_gr gc_of_gr op_of_gr ebit_of_gr roe roe_waa roe_dt roa npta roic "
    "roe_yearly roa2_yearly roe_avg opincome_of_ebt investincome_of_ebt n_op_profit_of_ebt "
    "tax_to_ebt dtprofit_to_profit op_to_ebt nop_to_ebt ocf_to_profit roic_yearly "
    "debt_to_assets ca_to_assets nca_to_assets tbassets_to_totalassets "
    "int_to_talcap eqt_to_talcapital currentdebt_to_debt longdeb_to_debt roa_yearly roa_dp "
    "profit_to_op q_netprofit_margin q_gsprofit_margin q_exp_to_sales q_profit_to_gr "
    "q_saleexp_to_gr q_adminexp_to_gr q_finaexp_to_gr q_impair_to_gr_ttm q_gc_to_gr q_op_to_gr "
    "q_opincome_to_ebt q_investincome_to_ebt q_dtprofit_to_profit q_salescash_to_or "
    "q_roe q_dt_roe q_npta q_ocf_to_sales q_ocf_to_or "
    "basic_eps_yoy dt_eps_yoy cfps_yoy op_yoy ebt_yoy netprofit_yoy "
    "dt_netprofit_yoy ocf_yoy roe_yoy bps_yoy assets_yoy eqt_yoy tr_yoy or_yoy "
    "q_gr_yoy q_gr_qoq q_sales_yoy q_sales_qoq q_op_yoy q_op_qoq q_profit_yoy q_profit_qoq "
    "q_netprofit_yoy q_netprofit_qoq equity_yoy"
)

# 显式登记原值保留的比率/倍数/金额/天数/每股列（与百分数白名单严格互斥，含双确认新增 27 列）
FINA_INDICATOR_KEEP_RAW_COLS: frozenset[str] = _words(
    "eps dt_eps total_revenue_ps revenue_ps capital_rese_ps surplus_rese_ps undist_profit_ps "
    "extra_item profit_dedt gross_margin current_ratio quick_ratio cash_ratio "
    "invturn_days arturn_days inv_turn ar_turn ca_turn fa_turn assets_turn total_fa_trun "
    "op_income valuechange_income interst_income daa ebit ebitda fcff fcfe "
    "current_exint noncurrent_exint interestdebt netdebt tangible_asset "
    "working_capital networking_capital invest_capital retained_earnings diluted2_eps "
    "bps ocfps retainedps cfps ebit_ps fcff_ps fcfe_ps "
    "salescash_to_or ocf_to_or ocf_to_opincome capitalized_to_da "
    "assets_to_eqt dp_assets_to_eqt ocf_to_shortdebt debt_to_eqt eqt_to_debt "
    "eqt_to_interestdebt tangibleasset_to_debt tangasset_to_intdebt tangibleasset_to_netdebt "
    "ocf_to_debt ocf_to_interestdebt ocf_to_netdebt ebit_to_interest "
    "longdebt_to_workingcapital ebitda_to_debt turn_days fixed_assets impai_ttm "
    "profit_prefin_exp non_op_profit cash_to_liqdebt cash_to_liqdebt_withinterest "
    "op_to_liqdebt op_to_debt q_opincome q_investincome q_dtprofit q_eps rd_exp"
)


def _scale_map(cols_spec: str, factor: float) -> dict[str, float]:
    return {col: factor for col in cols_spec.split()}


_MF_SCALES = {
    **_scale_map(
        "buy_sm_vol sell_sm_vol buy_md_vol sell_md_vol buy_lg_vol sell_lg_vol buy_elg_vol sell_elg_vol net_mf_vol",
        100.0,
    ),
    **_scale_map(
        "buy_sm_amount sell_sm_amount buy_md_amount sell_md_amount buy_lg_amount sell_lg_amount buy_elg_amount sell_elg_amount net_mf_amount",
        10000.0,
    ),
}
_DAILY_BASIC_SCALES = {
    **_scale_map("turnover_rate turnover_rate_f dv_ratio dv_ttm", 0.01),
    **_scale_map("total_share float_share free_share total_mv circ_mv", 10000.0),
}

TUSHARE_31_UNIT_SPECS: dict[str, ApiUnitSpec] = {
    "trade_cal": ApiUnitSpec(
        "trade_cal",
        6000,
        {},
        {"cal_date": "trade_date"},
        ("exchange", "trade_date"),
        note="cal_date->trade_date",
    ),
    "hk_tradecal": ApiUnitSpec(
        "hk_tradecal",
        2000,
        {},
        {"cal_date": "trade_date"},
        ("trade_date",),
        note="港股交易日历(独立接口,2000积分,上限2000行,cal_date->trade_date)",
    ),
    "stock_basic": ApiUnitSpec(
        "stock_basic",
        6000,
        {},
        {},
        ("ts_code",),
        note="SSE/SZSE/BSE 分拉合并，兼容 T 前缀 7 位退市代码",
    ),
    "namechange": ApiUnitSpec(
        "namechange",
        6000,
        {},
        {},
        ("ts_code", "start_date", "ann_date"),
        note="空 end_date 填哨兵",
    ),
    "disclosure_date": ApiUnitSpec(
        "disclosure_date",
        6000,
        {},
        {},
        ("ts_code", "end_date", "ann_date"),
        note="官方上限6000，含 modify_date",
    ),
    "daily": ApiUnitSpec(
        "daily",
        6000,
        {
            "vol": 100.0,
            "amount": 1000.0,
            "pct_chg": 0.01,
            "ah_vol": 100.0,
            "ah_amount": 1000.0,
        },
        {},
        ("ts_code", "trade_date"),
        force_float_cols=("open", "high", "low", "close", "pre_close", "change"),
        note="手->股,千元->元（含盘后 ah_vol/ah_amount）；OHLC/昨收纳入严格浮点校验防脏字符串",
    ),
    "adj_factor": ApiUnitSpec(
        "adj_factor",
        6000,
        {},
        {},
        ("ts_code", "trade_date"),
        force_float_cols=("adj_factor",),
        note="原始官方复权因子",
    ),
    "daily_basic": ApiUnitSpec(
        "daily_basic",
        6000,
        _DAILY_BASIC_SCALES,
        {},
        ("ts_code", "trade_date"),
        note="万股->股,万元->元,百分比->小数",
    ),
    "index_daily": ApiUnitSpec(
        "index_daily",
        6000,
        {"vol": 100.0, "amount": 1000.0, "pct_chg": 0.01},
        {},
        ("ts_code", "trade_date"),
        force_float_cols=("open", "high", "low", "close", "pre_close", "change"),
        note="8大核心指数",
    ),
    "stk_limit": ApiUnitSpec(
        "stk_limit", 5800, {}, {}, ("ts_code", "trade_date"), note="超90%上限拆片"
    ),
    "suspend_d": ApiUnitSpec(
        "suspend_d",
        5000,
        {},
        {},
        ("ts_code", "trade_date", "suspend_type", "suspend_timing"),
        note="服从 daily 优先裁决",
    ),
    "moneyflow": ApiUnitSpec(
        "moneyflow",
        6000,
        _MF_SCALES,
        {},
        ("ts_code", "trade_date"),
        note="手->股,万元->元",
    ),
    "moneyflow_hsgt": ApiUnitSpec(
        "moneyflow_hsgt",
        300,
        {},
        {},
        ("trade_date",),
        float_string_cols=(
            "ggt_ss",
            "ggt_sz",
            "hgt",
            "sgt",
            "north_money",
            "south_money",
        ),
        note="单位：百万元，字符串强转Float64",
    ),
    "margin": ApiUnitSpec(
        "margin",
        6000,
        {},
        {},
        ("trade_date", "exchange_id"),
        note="温度计强过滤 SSE/SZSE",
    ),
    "margin_detail": ApiUnitSpec(
        "margin_detail",
        6000,
        {},
        {},
        ("ts_code", "trade_date"),
        note="半连接 stock_basic 剔除 ETF",
    ),
    "top_list": ApiUnitSpec(
        "top_list",
        6000,
        _scale_map("pct_change turnover_rate net_rate amount_rate", 0.01),
        {},
        ("ts_code", "trade_date", "reason"),
        note="金额本为元",
    ),
    "top_inst": ApiUnitSpec(
        "top_inst",
        6000,
        {"buy_rate": 0.01, "sell_rate": 0.01},
        {},
        ("ts_code", "trade_date", "reason", "side", "seq_no"),
        note="2000档原生有权",
    ),
    "index_classify": ApiUnitSpec(
        "index_classify", 2000, {}, {}, ("index_code",), note="申万 SW2021 L1/L2/L3"
    ),
    "index_member_all": ApiUnitSpec(
        "index_member_all",
        2000,
        {},
        {},
        ("ts_code", "in_date"),
        note="Y/N 分拉合并，同级唯一",
    ),
    "income": ApiUnitSpec(
        "income",
        2000,
        {},
        {},
        (
            "ts_code",
            "end_date",
            "pit_ann_date",
            "ann_date",
            "f_ann_date",
            "update_flag",
        ),
        force_float_cols=(
            "basic_eps",
            "diluted_eps",
            "total_revenue",
            "revenue",
            "oper_cost",
            "n_income",
            "n_income_attr_p",
        ),
        note="report_type=1",
    ),
    "balancesheet": ApiUnitSpec(
        "balancesheet",
        2000,
        {},
        {},
        (
            "ts_code",
            "end_date",
            "pit_ann_date",
            "ann_date",
            "f_ann_date",
            "update_flag",
        ),
        force_float_cols=(
            "total_assets",
            "total_liab",
            "total_hldr_eqy_exc_min_int",
            "total_cur_assets",
            "total_cur_liab",
            "total_share",
        ),
        note="report_type=1",
    ),
    "cashflow": ApiUnitSpec(
        "cashflow",
        2000,
        {},
        {},
        (
            "ts_code",
            "end_date",
            "pit_ann_date",
            "ann_date",
            "f_ann_date",
            "update_flag",
        ),
        force_float_cols=(
            "free_cashflow",
            "n_cashflow_act",
            "n_cashflow_inv_act",
            "stot_out_inv_act",
            "n_cash_flows_fnc_act",
            "n_incr_cash_cash_equ",
            "c_cash_equ_end_period",
        ),
        note="保留n_incr_cash_cash_equ供V4 pcfNcfTTM，n_cashflow_act与stot_out_inv_act供现金流质量及fcf_to_market",
    ),
    "fina_indicator": ApiUnitSpec(
        "fina_indicator",
        100,
        {c: 0.01 for c in sorted(FINA_INDICATOR_PERCENT_COLS)},
        {},
        ("ts_code", "end_date", "ann_date", "update_flag"),
        force_float_cols=tuple(sorted(FINA_INDICATOR_KEEP_RAW_COLS)),
        note="仅白名单百分数列/100，保留原值数值列强转Float64防全Null拼接退化为String；去重键纳入update_flag防静默丢修订版",
    ),
    "dividend": ApiUnitSpec(
        "dividend",
        2000,
        {"base_share": 10000.0},
        {},
        ("ts_code", "end_date", "ann_date", "div_proc", "ex_date"),
        force_float_cols=(
            "stk_div",
            "stk_bo_rate",
            "stk_co_rate",
            "cash_div",
            "cash_div_tax",
            "base_share",
        ),
        note="每股送转/分红，base_share 万股->股（主键纳入ex_date保留同公告日多次独立实施）",
    ),
    "forecast": ApiUnitSpec(
        "forecast",
        3500,
        {
            "p_change_min": 0.01,
            "p_change_max": 0.01,
            "net_profit_min": 10000.0,
            "net_profit_max": 10000.0,
            "last_parent_net": 10000.0,
        },
        {},
        ("ts_code", "end_date", "pit_ann_date", "update_flag", "type"),
        force_float_cols=(
            "p_change_min",
            "p_change_max",
            "net_profit_min",
            "net_profit_max",
            "last_parent_net",
        ),
        note="万元->元；T1实测含 update_flag/first_ann_date，纳入去重键防同日修订误吞",
    ),
    "express": ApiUnitSpec(
        "express",
        2000,
        {},
        {},
        ("ts_code", "end_date", "ann_date", "update_flag"),
        force_float_cols=("yoy_dedu_np",),
        note="yoy_net_profit为上年金额元绝不/100；去重键纳入update_flag防静默丢修订版",
    ),
    "stk_holdernumber": ApiUnitSpec(
        "stk_holdernumber",
        3000,
        {},
        {},
        ("ts_code", "end_date", "ann_date"),
        note="ann_date<=T 按 end_date DESC",
    ),
    "top10_floatholders": ApiUnitSpec(
        "top10_floatholders",
        2000,
        {"hold_ratio": 0.01, "hold_float_ratio": 0.01},
        {},
        ("ts_code", "end_date", "ann_date", "holder_name"),
        note="比例->小数",
    ),
    "stk_holdertrade": ApiUnitSpec(
        "stk_holdertrade",
        3000,
        {"change_ratio": 0.01, "after_ratio": 0.01},
        {},
        (
            "ts_code",
            "ann_date",
            "holder_name",
            "in_de",
            "change_vol",
            "begin_date",
            "close_date",
            "avg_price",
        ),
        force_float_cols=("after_share", "after_ratio", "avg_price", "total_share"),
        note="缺失列强转Float64；去重键纳入起止日与均价防同人同日同向同量误吞两笔",
    ),
    "pledge_stat": ApiUnitSpec(
        "pledge_stat",
        1000,
        {
            "unrest_pledge": 10000.0,
            "rest_pledge": 10000.0,
            "total_share": 10000.0,
            "pledge_ratio": 0.01,
        },
        {},
        ("ts_code", "end_date"),
        note="万股->股,历史标NON_PIT",
    ),
    "repurchase": ApiUnitSpec(
        "repurchase",
        2000,
        {},
        {},
        ("ts_code", "ann_date", "proc", "end_date"),
        force_float_cols=("vol", "amount", "high_limit", "low_limit"),
        note="vol(股)/amount(元)",
    ),
    "block_trade": ApiUnitSpec(
        "block_trade",
        1000,
        {"vol": 10000.0, "amount": 10000.0},
        {},
        ("ts_code", "trade_date", "row_seq"),
        note="万股->股,万元->元,整日替换",
    ),
}


def _s(spec: str) -> pa.Schema:
    fields = []
    for item in spec.split():
        name, code = item.split(":", 1)
        fields.append(pa.field(name, _TYPE_MAP[code], nullable=True))
    return pa.schema(fields)


LAKE_TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "dims/trade_cal": _s("exchange:cat trade_date:date is_open:u8 pretrade_date:date"),
    "dims/index_daily": _s("ts_code:cat trade_date:date close:f64"),
    "dims/stock_basic": _s(
        "ts_code:cat symbol:str name:str area:str industry:str market:cat exchange:cat list_status:cat list_date:date delist_date:date is_bj:bool"
    ),
    "dims/security_alias_map": _s(
        "canonical_security_id:str ts_code:cat alias_code:str alias_name:str effective_start:date effective_end:date relation_kind:cat ann_date:date"
    ),
    "dims/namechange": _s(
        "ts_code:cat name:str start_date:date end_date:date ann_date:date change_reason:str is_st:bool is_delisting_period:bool"
    ),
    "dims/sw_industry_classify": _s(
        "index_code:cat industry_name:str level:cat industry_code:str is_pub:str parent_code:str src:cat"
    ),
    "dims/sw_industry_members": _s(
        "l1_code:cat l1_name:str l2_code:cat l2_name:str l3_code:cat l3_name:str ts_code:cat name:str in_date:date out_date:date is_new:cat"
    ),
    "price_features_by_sym": _s(
        "ts_code:cat trade_date:date bar_state:cat is_intraday_suspend:bool missing_cumsum:i32 adj_factor:f64 "
        "raw_open:f64 raw_high:f64 raw_low:f64 raw_close:f64 raw_pre_close:f64 raw_vol:f64 raw_amount:f64 "
        "hfq_open:f64 hfq_high:f64 hfq_low:f64 hfq_close:f64 hfq_ma5:f64 hfq_ma10:f64 hfq_ma20:f64 hfq_ma60:f64 "
        "hfq_ma120:f64 hfq_ma250:f64 hfq_atr20:f64 hfq_prior_high20:f64 hfq_prior_low20:f64 "
        "ret1:f64 ret3:f64 ret5:f64 ret20:f64 ret60:f64 "
        "amount_ma20:f64 amount_ratio20:f64 clv:f64 bias20_atr:f64 ma20_slope_atr:f64 "
        "pos60:f64 dist_to_high20:f64 volatility20:f64 range_ratio20:f64"
    ),
    "daily_cross_section": _s(
        "trade_date:date ts_code:cat bar_state:cat is_research_universe:bool is_bj:bool is_st:bool "
        "is_delisting_period:bool sw_l1_code:cat sw_l2_code:cat sw_l3_code:cat "
        "raw_close:f64 pct_chg:f64 raw_amount:f64 up_limit:f64 down_limit:f64 "
        "turnover_rate:f64 turnover_rate_f:f64 turnover_pct60:f64 total_mv:f64 circ_mv:f64 "
        "pe_ttm:f64 pb:f64 ps_ttm:f64 dv_ttm:f64 pe_ttm_pct5y:f64 pb_pct5y:f64 dv_ttm_pct5y:f64 "
        "rps5:f64 rps5_chg1:f64 rps5_chg3:f64 rps20:f64 rps20_chg1:f64 rps20_chg3:f64 rps60:f64 rps120:f64 "
        "ma_bull:bool bias20_atr:f64 ma20_slope_atr:f64 amount_ratio20:f64 clv:f64 pos60:f64 "
        "dist_to_high20:f64 volatility20:f64 "
        "flow_5d_ratio:f64 flow_20d_ratio:f64 margin_net_buy_ratio:f64 "
        "sw_l2_rs20_pct:f64 sw_l2_price_strength:f64 sw_l2_rrg_quadrant:cat "
        "sw_l2_rs_ratio:f64 sw_l2_rs_momentum:f64 sw_l2_strength_score:f64 "
        "tech_risk_flags:u8 tech_risk_valid_mask:u8 "
        "score_momentum_w1:f64 score_momentum:f64 score_safety_tech:f64 "
        "score_safety_known:f64 score_safety_min:f64 score_safety_max:f64 score_safety:f64 "
        "unknown_risk_count:u8 safety_eval_status:cat "
        "score_flow:f64 is_margin_eligible:bool "
        "score_fundamental:f64 fundamental_applicable_group:cat score_fundamental_group_pct:f64 "
        "score_price_base:f64 score_price_base_rank:i32 "
        "composite_score:f64 partial_composite_score:f64 score_tier:cat score_coverage_mask:u8 composite_rank:i32 "
        "risk_flags:u8 risk_valid_mask:u8 positive_flags:u8 positive_valid_mask:u8 "
        "f_score:u8 sue:f64 sloan_accrual:f64 moneyflow_net_yuan:f64 moneyflow_net_ratio:f64 exclusion_reason:str"
    ),
    "limit_events": _s(
        "trade_date:date ts_code:cat board_group:cat is_st:bool limit_regime_status:cat limit_reason:str "
        "up_limit:f64 down_limit:f64 raw_close:f64 is_limit_up:bool is_limit_down:bool "
        "is_broken_limit_up:bool is_one_word_up:bool streak_days:i32 streak_status:cat "
        "sw_l2_code:cat prior_pattern:cat pre_ret5:f64 pre_pos20:f64"
    ),
    "limit_daily_status": _s(
        "trade_date:date ts_code:cat limit_regime_status:cat "
        "is_limit_up:bool is_limit_down:bool is_broken_limit_up:bool"
    ),
    "limit_board_coverage_day": _s(
        "trade_date:date board_group:cat n_total:i32 k_limit_up:i32 n_total_ex_st:i32 k_limit_up_ex_st:i32 "
        "st_limit_up_count:i32 excluded_st:i32 touched_not_closed:i32 limit_data_missing:i32 unknown_outside_roster:i32"
    ),
    "sector_daily_metrics": _s(
        "trade_date:date sector_level:cat sector_code:cat sector_name:str "
        "member_count:i32 active_count:i32 suspended_count:i32 missing_count:i32 conflict_count:i32 coverage_ratio:f64 "
        "rs5_pct:f64 rs20_pct:f64 breadth:f64 ma20_width:f64 top1_amount_concentration:f64 "
        "sector_index_val:f64 rs_raw:f64 rs_momentum_raw:f64 rs_ratio:f64 rs_momentum:f64 "
        "rrg_quadrant:cat rrg_prev_quadrant:cat rrg_quadrant_streak:i32 "
        "sector_price_strength:f64 sector_strength_score:f64 sector_score_coverage_mask:u8 "
        "limit_up_count:i32 limit_up_count_ex_st:i32 expected_limit_up:f64 excess_limit_up:f64 "
        "expected_limit_up_ex_st:f64 excess_limit_up_ex_st:f64 "
        "commonality_lift:f64 commonality_lift_ex_st:f64 "
        "evolution_status:cat evolution_continued:i32 evolution_added:i32 evolution_left:i32 "
        "evolution_migrated_in:i32 evolution_migrated_out:i32 evolution_streak_days:i32 "
        "evolution_continued_ex_st:i32 evolution_added_ex_st:i32 evolution_left_ex_st:i32 "
        "evolution_migrated_in_ex_st:i32 evolution_migrated_out_ex_st:i32 evolution_streak_days_ex_st:i32 "
        "moneyflow_net_yuan:f64 moneyflow_covered_amount:f64 moneyflow_net_ratio:f64 median_pe_ttm_pct5y:f64"
    ),
    "tdx_gn_today_only": _s("observed_date:date gn_code:cat gn_name:str ts_code:cat"),
    "market_thermometer": _s(
        "trade_date:date regime_period:cat thermometer_eod:f64 thermometer_full:f64 "
        "eod_dim_coverage:str full_dim_coverage:str mkt02_breadth_delta3:f64 "
        "market_env_label:cat raw_env_label:cat env_display_status:cat "
        "trend_axis:cat breadth_axis:cat participation_axis:cat pressure_axis:cat "
        "hsgt_channel_closed:bool hsgt_status:cat eod_ready:bool full_ready:bool "
        "pct_sample_count:i32 warmup_status:cat "
        "raw_hs300_trend:f64 raw_style_scissor:f64 raw_amount_ma20_yuan:f64 "
        "raw_advance_ratio:f64 raw_seal_rate:f64 raw_max_streak:f64 "
        "max_streak_is_lower_bound:bool raw_hsgt_net_m:f64 raw_margin_delta_rzye:f64 "
        "pct_trend_scissor:f64 pct_amount_ma20:f64 pct_advance_ratio:f64 "
        "pct_limit_heat:f64 pct_hsgt_net:f64 pct_margin_delta:f64 change_summary:str"
    ),
    "symbol_details/moneyflow_margin": _s(
        "ts_code:cat trade_date:date moneyflow_net_yuan:f64 moneyflow_net_ratio:f64 rzye:f64 rzmre:f64 rzche:f64 rqye:f64 rzrqye:f64"
    ),
    "symbol_details/top_list_inst": _s(
        "ts_code:cat trade_date:date board_span:cat seq_no:i32 exalter:str side:cat buy:f64 sell:f64 net_buy:f64 reason:str"
    ),
    "symbol_details/block_trade": _s(
        "ts_code:cat trade_date:date row_seq:i32 price:f64 vol:f64 amount:f64 discount_ratio:f64 buyer:str seller:str"
    ),
    "symbol_details/top10": _s(
        "ts_code:cat end_date:date ann_date:date holder_name:str hold_amount:f64 hold_ratio:f64 hold_float_ratio:f64 hold_change:f64 holder_type:str"
    ),
    "symbol_details/fundamentals_pit": _s(
        "ts_code:cat end_date:date pit_ann_date:date update_flag:str revenue:f64 oper_cost:f64 "
        "n_income_attr_p:f64 n_cashflow_act:f64 total_assets:f64 total_liab:f64 "
        "total_cur_assets:f64 total_cur_liab:f64 total_share:f64 profit_dedt:f64 "
        "roe:f64 debt_to_assets:f64 current_ratio:f64 grossprofit_margin:f64 "
        "pit_conflict:bool f_score:u8 f_score_pass_mask:i32 f_score_valid_mask:i32 "
        "f_score_report_end_date:date f_score_status:cat sue:f64 sloan_accrual:f64"
    ),
    "symbol_details/dividend": _s(
        "ts_code:cat end_date:date ann_date:date imp_ann_date:date "
        "record_date:date ex_date:date pay_date:date div_listdate:date "
        "div_proc:str stk_div:f64 cash_div_tax:f64"
    ),
    "symbol_details/forecast_express": _s(
        "ts_code:cat source_kind:cat end_date:date pit_ann_date:date forecast_type:str p_change_min:f64 p_change_max:f64 "
        "revenue:f64 n_income:f64 prior_net_profit:f64 recomputed_yoy:f64 is_turnaround:bool "
        "is_high_growth:bool basis_status:cat is_preferred_for_summary:bool dedu_status:cat"
    ),
    "symbol_details/holdernumber": _s(
        "ts_code:cat end_date:date ann_date:date holder_num:i64"
    ),
    "symbol_details/holdertrade": _s(
        "ts_code:cat ann_date:date holder_name:str holder_type:str in_de:cat "
        "change_vol:f64 change_ratio:f64 after_share:f64 after_ratio:f64 "
        "avg_price:f64 total_share:f64 begin_date:date close_date:date"
    ),
    "symbol_details/pledge": _s(
        "ts_code:cat end_date:date pledge_count:i32 unrest_pledge:f64 rest_pledge:f64 total_share:f64 pledge_ratio:f64"
    ),
    "symbol_details/repurchase": _s(
        "ts_code:cat ann_date:date end_date:date exp_date:date proc:str vol:f64 amount:f64 high_limit:f64 low_limit:f64"
    ),
}


def get_table_schema(table_name: str) -> pa.Schema:
    """获取指定全湖表的 PyArrow 强类型 Schema。"""
    if table_name not in LAKE_TABLE_SCHEMAS:
        raise KeyError(f"未知全湖数据表 Schema：{table_name}")
    return LAKE_TABLE_SCHEMAS[table_name]


def _normalize_arrow_type_sig(dtype: pa.DataType) -> str:
    """将 PyArrow 类型规范为跨版本/读写稳定的逻辑类型签名（字典字符串与普通字符串按实型区分）。"""
    if pa.types.is_dictionary(dtype):
        return f"dict<{_normalize_arrow_type_sig(dtype.index_type)},{_normalize_arrow_type_sig(dtype.value_type)}>"
    if pa.types.is_large_string(dtype) or pa.types.is_string(dtype):
        return "string"
    return str(dtype)


def compute_arrow_schema_hash(schema: pa.Schema) -> str:
    """对任意 PyArrow Schema 按（列名, 规范类型）顺序计算确定性 SHA-256 哈希。"""
    parts = [f"{f.name}:{_normalize_arrow_type_sig(f.type)}" for f in schema]
    payload = "|".join(parts).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def compute_table_schema_hash(table_name: str) -> str:
    """计算指定正式全湖表当前契约 Schema 的确定性 SHA-256 哈希。"""
    return compute_arrow_schema_hash(get_table_schema(table_name))


def compute_all_table_schema_hashes() -> dict[str, str]:
    """返回全部正式全湖表的 Schema 哈希字典（供 snapshot manifest.json 写入与契约切换比对）。"""
    return {
        table_name: compute_table_schema_hash(table_name)
        for table_name in sorted(LAKE_TABLE_SCHEMAS)
    }


def _pa_to_pl_dtype(dtype: pa.DataType) -> pl.DataType:
    if pa.types.is_dictionary(dtype):
        return pl.Categorical()
    if pa.types.is_float64(dtype):
        return pl.Float64()
    if pa.types.is_date32(dtype):
        return pl.Date()
    if pa.types.is_uint8(dtype):
        return pl.UInt8()
    if pa.types.is_int32(dtype):
        return pl.Int32()
    if pa.types.is_int64(dtype):
        return pl.Int64()
    if pa.types.is_boolean(dtype):
        return pl.Boolean()
    return pl.String()


def create_empty_arrow_table(table_name: str) -> pa.Table:
    """构造 0 行强类型 PyArrow Table（用于冷启动与未就绪域占位）。"""
    schema = get_table_schema(table_name)
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema], schema=schema
    )


def create_empty_polars_df(table_name: str) -> pl.DataFrame:
    """构造 0 行强类型 Polars DataFrame。"""
    schema = get_table_schema(table_name)
    return pl.DataFrame(
        schema={field.name: _pa_to_pl_dtype(field.type) for field in schema}
    )


def write_empty_placeholder(table_name: str, output_path: Path) -> Path:
    """通过同目录临时文件 + os.replace 原子写出 0 行强类型 Parquet 占位文件（DuckDB 可零错查询）。"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_name(f".{output_path.name}.tmp.{uuid.uuid4().hex}")
    try:
        pq.write_table(
            create_empty_arrow_table(table_name), tmp_path, compression="zstd"
        )
        os.replace(tmp_path, output_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return output_path


def _strict_float64_expr(
    df: pl.DataFrame, col: str, api_name: str
) -> tuple[pl.Expr, int]:
    """构造严格 Float64 转换表达式并返回预期有效非空计数（防非法字符串被 strict=False 静默吞为 NULL）。"""
    src_dtype = df.schema[col]
    col_expr = pl.col(col)
    if isinstance(src_dtype, (pl.String, pl.Categorical)):
        cleaned = col_expr.cast(pl.String, strict=False).str.strip_chars()
        expected = int(
            df.select(
                (
                    cleaned.is_not_null()
                    & (cleaned != "")
                    & ~cleaned.str.to_lowercase().is_in(
                        ["nan", "inf", "+inf", "-inf", "infinity", "-infinity"]
                    )
                ).sum()
            ).item()
        )
        casted = (
            pl.when(cleaned.is_null() | (cleaned == ""))
            .then(None)
            .otherwise(cleaned)
            .cast(pl.Float64, strict=False)
        )
    else:
        expected = int(
            df.select(
                (
                    col_expr.is_not_null()
                    & ~col_expr.cast(pl.Float64, strict=False).is_nan()
                    & ~col_expr.cast(pl.Float64, strict=False).is_infinite()
                ).sum()
            ).item()
        )
        casted = col_expr.cast(pl.Float64, strict=False)
    safe = (
        pl.when(casted.is_nan() | casted.is_infinite())
        .then(None)
        .otherwise(casted)
        .alias(col)
    )
    return safe, expected


def apply_unit_standardization(df: pl.DataFrame, api_name: str) -> pl.DataFrame:
    """按 TUSHARE_31_UNIT_SPECS 对原始 Tushare DataFrame 执行重命名、严格数值强转与单位标准化。"""
    if api_name not in TUSHARE_31_UNIT_SPECS:
        raise KeyError(f"未知 Tushare 接口单位规范：{api_name}")
    spec = TUSHARE_31_UNIT_SPECS[api_name]
    result = df
    if spec.rename_cols:
        renames = {
            old: new for old, new in spec.rename_cols.items() if old in result.columns
        }
        if renames:
            result = result.rename(renames)
    target_float_cols: list[str] = []
    for col in (*spec.float_string_cols, *spec.force_float_cols, *spec.scale_factors):
        if col in result.columns and col not in target_float_cols:
            target_float_cols.append(col)
    if target_float_cols and not result.is_empty():
        exprs: list[pl.Expr] = []
        checks: list[tuple[str, int]] = []
        for col in target_float_cols:
            expr, expected = _strict_float64_expr(result, col, api_name)
            exprs.append(expr)
            checks.append((col, expected))
        result = result.with_columns(exprs)
        for col, expected in checks:
            actual = int(result.select(pl.col(col).is_not_null().sum()).item())
            if actual < expected:
                raise ValueError(
                    f"接口 {api_name} 数值列 {col} 含无法解析的非法数值"
                    f"（有效非空 {actual}/{expected}）"
                )
    elif target_float_cols:
        result = result.with_columns(
            [
                pl.col(col).cast(pl.Float64, strict=False).alias(col)
                for col in target_float_cols
            ]
        )
    scale_exprs = [
        (pl.col(col) * factor).alias(col)
        for col, factor in spec.scale_factors.items()
        if col in result.columns
    ]
    return result.with_columns(scale_exprs) if scale_exprs else result


# 每张全湖表的非空必选业务键（非空批次绝不允许缺失或转为 NULL）
TABLE_REQUIRED_KEYS: dict[str, tuple[str, ...]] = {
    "dims/trade_cal": ("exchange", "trade_date"),
    "dims/index_daily": ("ts_code", "trade_date"),
    "dims/stock_basic": ("ts_code",),
    "dims/security_alias_map": ("canonical_security_id", "ts_code"),
    "dims/namechange": ("ts_code", "start_date"),
    "dims/sw_industry_classify": ("index_code",),
    "dims/sw_industry_members": ("ts_code", "in_date"),
    "price_features_by_sym": ("ts_code", "trade_date"),
    "daily_cross_section": ("trade_date", "ts_code"),
    "limit_events": ("trade_date", "ts_code"),
    "limit_daily_status": ("ts_code", "trade_date"),
    "limit_board_coverage_day": ("trade_date", "board_group"),
    "sector_daily_metrics": ("trade_date", "sector_level", "sector_code"),
    "tdx_gn_today_only": ("observed_date", "gn_code", "ts_code"),
    "market_thermometer": ("trade_date",),
    "symbol_details/moneyflow_margin": ("ts_code", "trade_date"),
    "symbol_details/top_list_inst": (
        "ts_code",
        "trade_date",
        "reason",
        "side",
        "seq_no",
    ),
    "symbol_details/block_trade": ("ts_code", "trade_date", "row_seq"),
    "symbol_details/top10": ("ts_code", "end_date", "holder_name"),
    "symbol_details/fundamentals_pit": ("ts_code", "end_date", "pit_ann_date"),
    "symbol_details/dividend": ("ts_code", "end_date", "ann_date"),
    "symbol_details/forecast_express": (
        "ts_code",
        "source_kind",
        "end_date",
        "pit_ann_date",
    ),
    "symbol_details/holdernumber": ("ts_code", "end_date", "ann_date"),
    "symbol_details/holdertrade": ("ts_code", "ann_date", "holder_name", "in_de"),
    "symbol_details/pledge": ("ts_code", "end_date"),
    "symbol_details/repurchase": ("ts_code", "ann_date"),
}


# 明确具有唯一业务主键的全湖表（sanitize_df 校验非空批次不得含重复主键）
TABLE_UNIQUE_KEYS: dict[str, tuple[str, ...]] = {
    "dims/trade_cal": ("exchange", "trade_date"),
    "dims/index_daily": ("ts_code", "trade_date"),
    "dims/stock_basic": ("ts_code",),
    "dims/security_alias_map": (
        "canonical_security_id",
        "ts_code",
        "alias_code",
        "alias_name",
        "effective_start",
        "relation_kind",
    ),
    "dims/namechange": ("ts_code", "start_date", "ann_date"),
    "dims/sw_industry_classify": ("index_code",),
    "dims/sw_industry_members": ("ts_code", "in_date"),
    "price_features_by_sym": ("ts_code", "trade_date"),
    "daily_cross_section": ("trade_date", "ts_code"),
    "limit_events": ("trade_date", "ts_code"),
    "limit_daily_status": ("ts_code", "trade_date"),
    "limit_board_coverage_day": ("trade_date", "board_group"),
    "sector_daily_metrics": ("trade_date", "sector_level", "sector_code"),
    "tdx_gn_today_only": ("observed_date", "gn_code", "ts_code"),
    "market_thermometer": ("trade_date",),
    "symbol_details/moneyflow_margin": ("ts_code", "trade_date"),
    "symbol_details/top_list_inst": (
        "ts_code",
        "trade_date",
        "board_span",
        "reason",
        "side",
        "seq_no",
    ),
    "symbol_details/block_trade": ("ts_code", "trade_date", "row_seq"),
    "symbol_details/top10": ("ts_code", "end_date", "ann_date", "holder_name"),
    "symbol_details/fundamentals_pit": (
        "ts_code",
        "end_date",
        "pit_ann_date",
        "update_flag",
    ),
    "symbol_details/dividend": (
        "ts_code",
        "end_date",
        "ann_date",
        "div_proc",
        "ex_date",
    ),
    "symbol_details/forecast_express": (
        "ts_code",
        "source_kind",
        "end_date",
        "pit_ann_date",
    ),
    "symbol_details/holdernumber": ("ts_code", "end_date", "ann_date"),
    "symbol_details/holdertrade": (
        "ts_code",
        "ann_date",
        "holder_name",
        "in_de",
        "change_vol",
        "begin_date",
        "close_date",
        "avg_price",
    ),
    "symbol_details/pledge": ("ts_code", "end_date"),
    "symbol_details/repurchase": ("ts_code", "ann_date", "proc", "end_date"),
}


VALID_BAR_STATES: frozenset[str] = frozenset(
    {
        "ACTUAL",
        "SUSPENDED",
        "DATA_MISSING",
        "PRE_LISTING",
        "POST_DELISTING",
        "UNKNOWN",
    }
)


def sanitize_df(
    df: pl.DataFrame,
    table_name: str,
    *,
    strict_columns: bool = False,
    check_unique_keys: bool = True,
) -> pl.DataFrame:
    """按目标全湖 Schema 校验必选业务键、唯一键、日期、数值（防整数溢出与小数截断）与状态枚举。

    安全红线：
    - 0 行输入（即便不含目标列）直接返回目标 0 行强类型空表，绝不凭空生成 1 行全 NULL；
    - 非空输入缺少必选业务键列、必选业务键含 NULL、唯一键重复、日期或数值非法/溢出、
      bar_state 缺失或含 NULL/未知枚举一律抛 ValueError。
    """
    schema = get_table_schema(table_name)
    if df.height == 0:
        return create_empty_polars_df(table_name)

    schema_names = {field.name for field in schema}
    if strict_columns:
        unknown_cols = sorted(set(df.columns) - schema_names)
        if unknown_cols:
            raise ValueError(
                f"表 {table_name} 存在未登记列（防静默丢列）：{unknown_cols}"
            )

    required_keys = TABLE_REQUIRED_KEYS.get(table_name, ())
    missing_req = [k for k in required_keys if k not in df.columns]
    if missing_req:
        raise ValueError(f"表 {table_name} 非空批次缺少必选业务键列：{missing_req}")

    exprs: list[pl.Expr] = []
    date_checks: list[tuple[str, int]] = []
    numeric_str_checks: list[tuple[str, int]] = []
    int_overflow_checks: list[tuple[str, int, pl.DataType]] = []
    for field in schema:
        target = _pa_to_pl_dtype(field.type)
        if field.name not in df.columns:
            exprs.append(pl.lit(None).cast(target).alias(field.name))
            continue
        col_expr = pl.col(field.name)
        src_dtype = df.schema[field.name]
        if isinstance(target, pl.Float64):
            if isinstance(src_dtype, (pl.String, pl.Categorical)):
                cleaned = col_expr.cast(pl.String, strict=False).str.strip_chars()
                non_empty_valid = int(
                    df.select(
                        (
                            cleaned.is_not_null()
                            & (cleaned != "")
                            & ~cleaned.str.to_lowercase().is_in(
                                ["nan", "inf", "+inf", "-inf", "infinity", "-infinity"]
                            )
                        ).sum()
                    ).item()
                )
                numeric_str_checks.append((field.name, non_empty_valid))
                casted = (
                    pl.when(cleaned.is_null() | (cleaned == ""))
                    .then(None)
                    .otherwise(cleaned)
                    .cast(pl.Float64, strict=False)
                )
            else:
                casted = col_expr.cast(pl.Float64, strict=False)
            exprs.append(
                pl.when(casted.is_nan() | casted.is_infinite())
                .then(None)
                .otherwise(casted)
                .alias(field.name)
            )
        elif isinstance(target, (pl.Int32, pl.Int64, pl.UInt8)):
            if isinstance(src_dtype, (pl.String, pl.Categorical)):
                cleaned = col_expr.cast(pl.String, strict=False).str.strip_chars()
                non_empty_cnt = int(
                    df.select((cleaned.is_not_null() & (cleaned != "")).sum()).item()
                )
                numeric_str_checks.append((field.name, non_empty_cnt))
                exprs.append(
                    pl.when(cleaned.is_null() | (cleaned == ""))
                    .then(None)
                    .otherwise(cleaned)
                    .cast(target, strict=False)
                    .alias(field.name)
                )
            elif src_dtype in (pl.Float32, pl.Float64):
                non_null_cnt = int(df.select(col_expr.is_not_null().sum()).item())
                bad_float_cnt = int(
                    df.select(
                        (
                            col_expr.is_not_null()
                            & (
                                col_expr.is_nan()
                                | col_expr.is_infinite()
                                | (col_expr != col_expr.floor())
                            )
                        ).sum()
                    ).item()
                )
                if bad_float_cnt > 0:
                    raise ValueError(
                        f"表 {table_name} 整数列 {field.name} 含 {bad_float_cnt} 条 NaN/Inf 或非整数小数，拒绝静默截断"
                    )
                int_overflow_checks.append((field.name, non_null_cnt, target))
                exprs.append(col_expr.cast(target, strict=False).alias(field.name))
            elif src_dtype == target:
                # 已是目标精确整数类型，零溢出风险，直接免重扫直通
                exprs.append(col_expr.alias(field.name))
            else:
                non_null_cnt = int(df.select(col_expr.is_not_null().sum()).item())
                int_overflow_checks.append((field.name, non_null_cnt, target))
                exprs.append(col_expr.cast(target, strict=False).alias(field.name))
        elif isinstance(target, pl.Date):
            if src_dtype == pl.Date:
                exprs.append(col_expr.alias(field.name))
            elif isinstance(src_dtype, (pl.String, pl.Categorical)):
                cleaned_str = col_expr.cast(pl.String, strict=False).str.strip_chars()
                non_empty_cnt = int(
                    df.select(
                        (cleaned_str.is_not_null() & (cleaned_str != "")).sum()
                    ).item()
                )
                date_checks.append((field.name, non_empty_cnt))
                parsed_iso = cleaned_str.str.to_date("%Y-%m-%d", strict=False)
                parsed_compact = cleaned_str.str.to_date("%Y%m%d", strict=False)
                exprs.append(
                    pl.coalesce([parsed_iso, parsed_compact]).alias(field.name)
                )
            else:
                non_null_cnt = int(df.select(col_expr.is_not_null().sum()).item())
                date_checks.append((field.name, non_null_cnt))
                exprs.append(col_expr.cast(pl.Date, strict=False).alias(field.name))
        elif isinstance(target, pl.Categorical):
            if isinstance(src_dtype, pl.Categorical):
                exprs.append(col_expr.alias(field.name))
            else:
                exprs.append(
                    col_expr.cast(pl.String, strict=False)
                    .cast(pl.Categorical)
                    .alias(field.name)
                )
        elif isinstance(target, pl.Boolean) and src_dtype == pl.Boolean:
            exprs.append(col_expr.alias(field.name))
        else:
            exprs.append(col_expr.cast(target, strict=False).alias(field.name))

    result = df.select(exprs)
    for col_name, expected_non_null in date_checks:
        actual_non_null = int(
            result.select(pl.col(col_name).is_not_null().sum()).item()
        )
        if actual_non_null < expected_non_null:
            raise ValueError(
                f"表 {table_name} 日期列 {col_name} 含无法解析的非法日期值"
                f"（有效非空 {actual_non_null}/{expected_non_null}）"
            )
    for col_name, expected_non_null in numeric_str_checks:
        actual_non_null = int(
            result.select(pl.col(col_name).is_not_null().sum()).item()
        )
        if actual_non_null < expected_non_null:
            raise ValueError(
                f"表 {table_name} 数值列 {col_name} 含无法解析或越界的非法数值字符串"
                f"（有效非空 {actual_non_null}/{expected_non_null}）"
            )
    for col_name, expected_non_null, target_dtype in int_overflow_checks:
        actual_non_null = int(
            result.select(pl.col(col_name).is_not_null().sum()).item()
        )
        if actual_non_null < expected_non_null:
            raise ValueError(
                f"表 {table_name} 整数列 {col_name} 发生类型溢出，无法无损转为 {target_dtype}"
                f"（有效非空 {actual_non_null}/{expected_non_null}）"
            )
    for req_key in required_keys:
        null_cnt = int(result.select(pl.col(req_key).is_null().sum()).item())
        if null_cnt > 0:
            raise ValueError(
                f"表 {table_name} 必选业务键列 {req_key} 含 {null_cnt} 条 NULL 记录"
            )
    if "bar_state" in schema_names:
        null_bs = int(result.select(pl.col("bar_state").is_null().sum()).item())
        if null_bs > 0:
            raise ValueError(
                f"表 {table_name} bar_state 含 {null_bs} 条 NULL 记录（非空批次严禁缺失 bar_state）"
            )
        bad_states = (
            result.select(pl.col("bar_state").cast(pl.String))
            .filter(~pl.col("bar_state").is_in(list(VALID_BAR_STATES)))
            .to_series()
            .unique()
            .to_list()
        )
        if bad_states:
            raise ValueError(f"表 {table_name} 含非法 bar_state 枚举值：{bad_states}")
    # R3-P2-05：写前强校验核心状态枚举（允许 NULL；非 NULL 必须在权威集合内）
    for enum_col, valid_set in (
        ("streak_status", VALID_STREAK_STATUSES),
        ("safety_eval_status", VALID_SAFETY_EVAL_STATUSES),
        ("score_tier", VALID_SCORE_TIERS),
    ):
        if enum_col in schema_names:
            bad_vals = (
                result.select(pl.col(enum_col).cast(pl.String))
                .filter(
                    pl.col(enum_col).is_not_null()
                    & ~pl.col(enum_col).is_in(list(valid_set))
                )
                .to_series()
                .unique()
                .to_list()
            )
            if bad_vals:
                raise ValueError(
                    f"表 {table_name} 含非法 {enum_col} 枚举值：{bad_vals}"
                )
    if check_unique_keys:
        u_keys = TABLE_UNIQUE_KEYS.get(table_name)
        if u_keys and all(k in result.columns for k in u_keys):
            # 对大型 2 列有序表（如 825 万行 price_features / daily_cross_section）优先走 O(N) 严格单调充分检验，
            # 只要严格递增即数学保证零重复；否则回退精确哈希 is_duplicated()，零漏检风险
            fast_checked = False
            if len(u_keys) == 2 and result.height > 100_000:
                k0, k1 = u_keys[0], u_keys[1]
                e0 = (
                    pl.col(k0).cast(pl.String)
                    if isinstance(result.schema[k0], pl.Categorical)
                    else pl.col(k0)
                )
                e1 = (
                    pl.col(k1).cast(pl.String)
                    if isinstance(result.schema[k1], pl.Categorical)
                    else pl.col(k1)
                )
                is_mono = bool(
                    result.select(
                        (
                            (e0 > e0.shift(1))
                            | ((e0 == e0.shift(1)) & (e1 > e1.shift(1)))
                        )
                        .slice(1)
                        .all(ignore_nulls=False)
                    ).item()
                )
                if is_mono:
                    fast_checked = True
            if not fast_checked:
                dup_mask = result.select(list(u_keys)).is_duplicated()
                if bool(dup_mask.any()):
                    sample = (
                        result.filter(dup_mask).select(list(u_keys)).head(3).to_dicts()
                    )
                    raise ValueError(
                        f"表 {table_name} 存在重复唯一业务键 {u_keys}：{sample}"
                    )
    return result
