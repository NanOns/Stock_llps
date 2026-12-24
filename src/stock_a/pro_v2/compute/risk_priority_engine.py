"""Tushare Pro V2 工作项 18：五维量价风险 R2、Priority V1、Radar、Near-Miss 与 D0-D2 统一编排引擎。

严格对齐现役旧核（risk.py / priority_radar.py）数学合同：
- 五维量价风险 R2（P/E/I/W/A，含 3 重度 + 4 中度急性冲击、R1-R11 顺序枚举外包络归并），
  与基本面五灯（risk_flags 位掩码）物理分离；
- 6 项单列非加权暴露标签（区分 OBSERVED / PARTIAL_UNKNOWN / UNKNOWN）；
- Priority V1 8 维有序键（严禁 P17 反向影响 P16）；
- Radar 真实变化事件（9 级主展示优先序 + 4 项注记，看板上限板块 <= 15、个股 <= 30）；
- Near-Miss 近阈值解释（硬门全通 + 单软谓词失败且 distance <= tolerance）；
- run_d0_d1_d2_risk_priority_pipeline 统一串联工作项 15-18 并回填 daily_cross_section。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from fractions import Fraction
from itertools import product
from typing import Any, Mapping, Sequence

import polars as pl

from stock_a.pro_v2.compute.d0_engine import (
    D0_SCENARIOS,
    D0AdmittedEvent,
    D0BarRow,
    FormalParentContext,
    compute_d0_first_day_damage,
    compute_d0_liq20,
    compute_d0_severe_drop,
    evaluate_launch_confirm,
    evaluate_recovery_turn,
    evaluate_strong_pullback,
    evaluate_trend_continue,
    failure_line_breached,
    to_fraction,
    tri_and,
    tri_or,
)
from stock_a.pro_v2.compute.d1_structure_engine import (
    D1Anchor,
    D1SupportObservation,
    anchors_to_polars_df,
    generate_d1_anchor,
    observe_support_anchor,
    restore_anchors_from_polars_df,
)
from stock_a.pro_v2.compute.d2_lifecycle_engine import (
    BUCKET_MAP,
    DEFAULT_D2_RULES,
    D2DayInput,
    D2EpisodeState,
    D2Rules,
    advance_stock_d2_two_pass,
    d2_states_to_polars_df,
    restore_d2_states_from_polars_df,
    select_primary_episode,
)
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

RISK_CONTRACT = "PRO_V2_STOCK_RISK_R2"
PRIORITY_CONTRACT = "PRO_V2_PRIORITY_V1_R1"
RADAR_CONTRACT = "PRO_V2_RADAR_EVENTS_R1"
NEAR_MISS_CONTRACT = "PRO_V2_NEAR_MISS_R1"

RISK_LEVELS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "EXTREME")
RISK_RANKS: dict[str, int] = {lvl: idx for idx, lvl in enumerate(RISK_LEVELS)}
ACUTE_LEVELS: tuple[str, ...] = ("NONE", "MODERATE", "SEVERE")
ACUTE_REASON_ENUM: tuple[str, ...] = (
    "CLOSE_LIMIT_DOWN",
    "SEVERE_SINGLE_DAY_DROP",
    "ONE_WORD_OPEN_SEVERE_DROP",
    "ONE_WORD_OPEN_DIVERGENCE",
    "LIMIT_UP_FAIL_DUMP",
    "HIGH_VOLUME_BEAR_BAR",
    "BREAK_MA20_ON_VOLUME",
)
EXPOSURE_FLAG_ENUM: tuple[str, ...] = (
    "ST_WARNING",
    "PENNY_STOCK_BELOW_150",
    "LOW_LIQUIDITY_20D",
    "RESUMED_FROM_SUSPENSION",
    "IPO_NO_PRICE_LIMIT",
    "UNFILLED_GAP_DOWN",
)
EMERGENCE_RANKS: dict[str, int] = {"NONE": 0, "LOW": 1, "MEDIUM": 2, "HIGH": 3}
STRUCTURE_RANK_NAMES: dict[int, str] = {
    0: "NONE",
    1: "TENTATIVE",
    2: "RECLAIMED",
    3: "HELD_CONFIRMED",
    4: "ACCEPTED",
}
RADAR_PRIMARY_PRIORITY: tuple[str, ...] = (
    "INVALIDATED",
    "EXPIRED",
    "EXITED",
    "WEAKENED",
    "UPGRADED",
    "REENTERED",
    "FIRST_ENROLLED",
    "RISK_WORSENED",
    "RISK_IMPROVED",
)
NEAR_MISS_TOLERANCES: dict[str, Fraction] = {
    "clv": Fraction(5, 100),
    "amr_lower": Fraction(1, 10),
    "amr_upper": Fraction(1, 10),
    "rps_pp": Fraction(1, 1),
    "pb_drawdown_lower": Fraction(1, 100),
    "pb_drawdown_upper": Fraction(1, 100),
    "pb_contraction": Fraction(5, 100),
}
BREAKOUT_ATR_TOLERANCE_FACTOR = Fraction(1, 10)

# 急性冲击精确分数阈值
_MAIN_DROP_THR = Fraction(-7, 100)
_WIDE_DROP_THR = Fraction(-10, 100)
_OW_SEVERE_DROP_THR = Fraction(-3, 100)
_OW_AMP_THR = Fraction(10, 100)
_OW_CLV_THR = Fraction(30, 100)
_LIMIT_FAIL_CLV_THR = Fraction(25, 100)
_LIMIT_FAIL_PB_THR = Fraction(7, 100)
_HV_POS60_THR = Fraction(70, 100)
_HV_AR5_THR = Fraction(2, 1)
_HV_DROP_THR = Fraction(-4, 100)
_HV_CLV_THR = Fraction(25, 100)
_MA20_BREAK_DROP_THR = Fraction(-3, 100)
_MA20_BREAK_AR5_THR = Fraction(3, 2)
_MA20_BREAK_CLV_THR = Fraction(30, 100)
_GAP_DOWN_THR = Fraction(-4, 100)
_PENNY_PRICE_THR = Fraction(150, 100)
_LOW_LIQ_CNY_THR = Fraction(20_000_000, 1)


def _tri_bool_and(*vals: bool | None) -> bool | None:
    if any(v is False for v in vals):
        return False
    if all(v is True for v in vals):
        return True
    return None


def _tri_bool_or(*vals: bool | None) -> bool | None:
    if any(v is True for v in vals):
        return True
    if all(v is False for v in vals):
        return False
    return None


# ---------- 五维量价风险 R2 ----------


@dataclass(frozen=True)
class AcuteShockResult:
    quality: str  # OBSERVED / NOT_APPLICABLE / UNKNOWN_DATA
    value: str | None  # NONE / MODERATE / SEVERE / None
    possible_values: tuple[str, ...]
    confirmed_reasons: tuple[str, ...]
    possible_reasons: tuple[str, ...]
    reason_code: str | None = None


@dataclass(frozen=True)
class ExposureResult:
    confirmed_flags: tuple[str, ...]
    unknown_flags: tuple[str, ...]
    quality: str  # OBSERVED / PARTIAL_UNKNOWN / UNKNOWN


@dataclass(frozen=True)
class StockRiskResult:
    level: str | None  # LOW / MEDIUM / HIGH / EXTREME / None(UNKNOWN)
    quality: str  # OBSERVED / UNKNOWN_DATA
    possible_levels: tuple[str, ...]
    lower_bound: str
    upper_bound: str
    primary_reason: str | None
    primary_reason_candidates: tuple[str, ...]
    confirmed_reasons: tuple[str, ...]
    possible_reasons: tuple[str, ...]
    structure_na: bool
    support_na: bool
    acute_shock_na: bool
    known_inputs: int
    applicable_inputs: int
    acute_shock_confirmed_reasons: tuple[str, ...] = ()
    acute_shock_possible_reasons: tuple[str, ...] = ()
    contract: str = RISK_CONTRACT


def evaluate_acute_shock(
    *,
    bar_state: str,  # ACTUAL / SUSPENDED / DATA_MISSING / UNKNOWN
    raw_open: Fraction | None,
    raw_high: Fraction | None,
    raw_low: Fraction | None,
    raw_close: Fraction | None,
    raw_preclose: Fraction | None,
    limit_pct: Fraction | None,
    limit_status: str | None,  # ASSESSABLE / NA_NO_PRICE_LIMIT / NA_SUSPENDED / UNKNOWN
    limit_quality: str | None = "OBSERVED",
    close_limit_up: bool | None,
    close_limit_down: bool | None,
    touched_limit_up: bool | None,
    prev_session_exists: bool,
    prev_bar_state: str | None,
    prev_one_word_limit_up: bool | None,
    prev_streak_status: str | None,  # EXACT / LOWER_BOUND_ONLY / NA_RESET / UNKNOWN
    prev_streak_days: int | None,
    pos60: Fraction | None,
    amount_ratio5: Fraction | None,
    curr_hfq_close: Fraction | None,
    curr_hfq_ma20: Fraction | None,
    prev_hfq_close: Fraction | None,
    prev_hfq_ma20: Fraction | None,
    prev_raw_high: Fraction | None = None,
    prev_raw_low: Fraction | None = None,
    raw_volume: Fraction | None = None,
    raw_amount: Fraction | None = None,
) -> AcuteShockResult:
    """按 R2 合同计算 3 重度 + 4 中度当日急性量价冲击（纯函数、三态外包络）。"""
    if bar_state == "SUSPENDED" or limit_status == "NA_SUSPENDED":
        if bar_state == "ACTUAL" and limit_status == "NA_SUSPENDED":
            raise ValueError("当日交易状态正常却标 NA_SUSPENDED，来源事实矛盾")
        return AcuteShockResult(
            quality="NOT_APPLICABLE",
            value=None,
            possible_values=("NONE",),
            confirmed_reasons=(),
            possible_reasons=(),
            reason_code="CONFIRMED_SUSPENSION",
        )

    if (
        raw_high is not None
        and raw_low is not None
        and (
            raw_low > raw_high
            or (raw_open is not None and not (raw_low <= raw_open <= raw_high))
            or (raw_close is not None and not (raw_low <= raw_close <= raw_high))
        )
    ):
        raise ValueError("当日未复权 OHLC 违反 L<=min(O,C)<=max(O,C)<=H")

    ret1 = (
        (raw_close - raw_preclose) / raw_preclose
        if (raw_close and raw_preclose)
        else None
    )
    amp = (
        (raw_high - raw_low) / raw_preclose
        if (raw_high and raw_low and raw_preclose)
        else None
    )
    clv = (
        (raw_close - raw_low) / (raw_high - raw_low)
        if (raw_high and raw_low and raw_close and raw_high > raw_low)
        else None
    )
    pb_high = (Fraction(1) - raw_close / raw_high) if (raw_high and raw_close) else None

    ret1_lt_0 = (ret1 < 0) if ret1 is not None else None
    ret1_le_neg3 = (ret1 <= _OW_SEVERE_DROP_THR) if ret1 is not None else None
    ret1_le_neg4 = (ret1 <= _HV_DROP_THR) if ret1 is not None else None
    amp_ge_10 = (amp >= _OW_AMP_THR) if amp is not None else None
    clv_le_25 = (clv <= _LIMIT_FAIL_CLV_THR) if clv is not None else None
    clv_le_30 = (clv <= _OW_CLV_THR) if clv is not None else None
    pb_ge_7 = (pb_high >= _LIMIT_FAIL_PB_THR) if pb_high is not None else None

    no_limit = limit_status == "NA_NO_PRICE_LIMIT"
    limit_ok = limit_status == "ASSESSABLE" and limit_quality in {
        "VERIFIED_RAW_NON_PIT",
        "OBSERVED",
    }
    if no_limit:
        today_cld: bool | None = False
        today_not_lu: bool | None = False
        today_touch_lu: bool | None = False
    elif limit_ok:
        today_cld = close_limit_down
        today_not_lu = (not close_limit_up) if close_limit_up is not None else None
        today_touch_lu = touched_limit_up
    else:
        today_cld = None
        today_not_lu = None
        today_touch_lu = None

    # 昨日一字连板条件
    if not prev_session_exists:
        prev_ow_ge2: bool | None = None
    else:
        prev_ow = prev_one_word_limit_up
        if prev_ow is None:
            if prev_bar_state == "SUSPENDED":
                prev_ow = False
            elif prev_raw_high is not None and prev_raw_low is not None:
                if prev_raw_low > prev_raw_high:
                    raise ValueError("前一会话 OHLC 非法")
                if prev_raw_high > prev_raw_low:
                    prev_ow = False
        if prev_streak_status == "EXACT" and prev_streak_days is not None:
            prev_ge2: bool | None = prev_streak_days >= 2
        elif prev_streak_status == "LOWER_BOUND_ONLY" and prev_streak_days is not None:
            prev_ge2 = True if prev_streak_days >= 2 else None
        elif prev_streak_status == "NA_RESET":
            prev_ge2 = False
        else:
            prev_ge2 = None
        prev_ow_ge2 = _tri_bool_and(prev_ow, prev_ge2)

    # H1: 收盘跌停
    h_limit_down = today_cld

    # H2: 单日极端重挫
    if ret1 is None:
        h_drop: bool | None = None
    elif no_limit:
        h_drop = ret1 <= _WIDE_DROP_THR
    elif limit_pct is not None and limit_pct > 0:
        thr = _MAIN_DROP_THR if limit_pct <= Fraction(10, 100) else _WIDE_DROP_THR
        h_drop = ret1 <= thr
    elif ret1 <= _WIDE_DROP_THR:
        h_drop = True
    elif ret1 > _MAIN_DROP_THR:
        h_drop = False
    else:
        h_drop = None

    # H3: 连板后昨日一字涨停、今日开板大幅收阴
    h_ow_severe = _tri_bool_and(
        prev_ow_ge2,
        today_not_lu,
        _tri_bool_or(ret1_le_neg3, _tri_bool_and(ret1_lt_0, amp_ge_10)),
    )

    # M1: 连板后昨日一字涨停、今日开板大分歧
    m_ow_div = _tri_bool_and(
        prev_ow_ge2,
        today_not_lu,
        _tri_bool_or(ret1_lt_0, _tri_bool_and(clv_le_30, amp_ge_10)),
    )

    # M2: 炸板大幅回落
    m_limit_fail = _tri_bool_and(
        today_touch_lu,
        today_not_lu,
        _tri_bool_or(ret1_lt_0, _tri_bool_and(clv_le_25, pb_ge_7)),
    )

    # M3: 高位放巨量长阴
    pos60_ge_70 = (pos60 >= _HV_POS60_THR) if pos60 is not None else None
    ar5_ge_20 = (amount_ratio5 >= _HV_AR5_THR) if amount_ratio5 is not None else None
    ar5_ge_15 = (
        (amount_ratio5 >= _MA20_BREAK_AR5_THR) if amount_ratio5 is not None else None
    )
    m_hv_bear = _tri_bool_and(pos60_ge_70, ar5_ge_20, ret1_le_neg4, clv_le_25)

    # M4: 放量长阴首次跌破 MA20
    curr_lt_ma20 = (
        (curr_hfq_close < curr_hfq_ma20)
        if (curr_hfq_close is not None and curr_hfq_ma20 is not None)
        else None
    )
    if not prev_session_exists or prev_bar_state != "ACTUAL":
        prev_ge_ma20: bool | None = None
    else:
        prev_ge_ma20 = (
            (prev_hfq_close >= prev_hfq_ma20)
            if (prev_hfq_close is not None and prev_hfq_ma20 is not None)
            else None
        )
    m_break_ma20 = _tri_bool_and(
        prev_ge_ma20, curr_lt_ma20, ret1_le_neg3, ar5_ge_15, clv_le_30
    )

    subs = {
        "CLOSE_LIMIT_DOWN": h_limit_down,
        "SEVERE_SINGLE_DAY_DROP": h_drop,
        "ONE_WORD_OPEN_SEVERE_DROP": h_ow_severe,
        "ONE_WORD_OPEN_DIVERGENCE": m_ow_div,
        "LIMIT_UP_FAIL_DUMP": m_limit_fail,
        "HIGH_VOLUME_BEAR_BAR": m_hv_bear,
        "BREAK_MA20_ON_VOLUME": m_break_ma20,
    }
    h_st = _tri_bool_or(h_limit_down, h_drop, h_ow_severe)
    m_st = _tri_bool_or(m_ow_div, m_limit_fail, m_hv_bear, m_break_ma20)

    if h_st is True:
        trading_possible: tuple[str, ...] = ("SEVERE",)
    elif h_st is False and m_st is True:
        trading_possible = ("MODERATE",)
    elif h_st is False and m_st is False:
        trading_possible = ("NONE",)
    elif h_st is False and m_st is None:
        trading_possible = ("NONE", "MODERATE")
    elif h_st is None and m_st is True:
        trading_possible = ("MODERATE", "SEVERE")
    else:
        trading_possible = ACUTE_LEVELS

    if bar_state == "ACTUAL":
        trade_known = True
    else:
        has_act = (raw_volume is not None and raw_volume > 0) or (
            raw_amount is not None and raw_amount > 0
        )
        has_spread = (
            raw_high is not None
            and raw_low is not None
            and raw_high > raw_low
            and raw_volume != 0
            and raw_amount != 0
        )
        trade_known = limit_ok or no_limit or has_act or has_spread

    possible_reasons = tuple(r for r in ACUTE_REASON_ENUM if subs[r] in (True, None))
    if trade_known:
        possible = trading_possible
        confirmed = tuple(r for r in ACUTE_REASON_ENUM if subs[r] is True)
        if len(possible) == 1:
            return AcuteShockResult(
                "OBSERVED", possible[0], possible, confirmed, possible_reasons
            )
        return AcuteShockResult(
            "UNKNOWN_DATA",
            None,
            possible,
            confirmed,
            possible_reasons,
            "ACUTE_SHOCK_COMPLETION_AMBIGUOUS",
        )
    possible = tuple(x for x in ACUTE_LEVELS if x == "NONE" or x in trading_possible)
    if len(possible) == 1:
        return AcuteShockResult("OBSERVED", possible[0], possible, (), possible_reasons)
    return AcuteShockResult(
        "UNKNOWN_DATA",
        None,
        possible,
        (),
        possible_reasons,
        "ACUTE_SHOCK_TRADE_STATUS_UNKNOWN",
    )


def evaluate_exposure_flags(
    *,
    is_st: bool | None,
    bar_state: str,
    prev_session_exists: bool,
    prev_bar_state: str | None,
    raw_open: Fraction | None,
    raw_high: Fraction | None,
    raw_close: Fraction | None,
    raw_preclose: Fraction | None,
    prior20_amount_mean: Fraction | None,
    limit_status: str | None,
) -> ExposureResult:
    """评估 6 项单列非加权暴露标签（区分 OBSERVED / PARTIAL_UNKNOWN / UNKNOWN）。"""
    checks: dict[str, bool | None] = {
        "ST_WARNING": is_st,
        "PENNY_STOCK_BELOW_150": (raw_close < _PENNY_PRICE_THR)
        if raw_close is not None
        else None,
        "LOW_LIQUIDITY_20D": (prior20_amount_mean < _LOW_LIQ_CNY_THR)
        if prior20_amount_mean is not None
        else None,
    }
    if bar_state == "SUSPENDED":
        checks["RESUMED_FROM_SUSPENSION"] = False
    elif bar_state == "ACTUAL":
        if not prev_session_exists:
            checks["RESUMED_FROM_SUSPENSION"] = None
        elif prev_bar_state == "SUSPENDED":
            checks["RESUMED_FROM_SUSPENSION"] = True
        elif prev_bar_state == "ACTUAL":
            checks["RESUMED_FROM_SUSPENSION"] = False
        else:
            checks["RESUMED_FROM_SUSPENSION"] = None
    else:
        checks["RESUMED_FROM_SUSPENSION"] = None

    if limit_status == "NA_NO_PRICE_LIMIT":
        checks["IPO_NO_PRICE_LIMIT"] = True
    elif limit_status in {"ASSESSABLE", "NA_SUSPENDED"}:
        checks["IPO_NO_PRICE_LIMIT"] = False
    else:
        checks["IPO_NO_PRICE_LIMIT"] = None

    if bar_state == "SUSPENDED" or limit_status == "NA_SUSPENDED":
        checks["UNFILLED_GAP_DOWN"] = False
    else:
        gap_le = (
            ((raw_open - raw_preclose) / raw_preclose <= _GAP_DOWN_THR)
            if (raw_open is not None and raw_preclose is not None and raw_preclose > 0)
            else None
        )
        unfilled = (
            (raw_high < raw_preclose)
            if (raw_high is not None and raw_preclose is not None)
            else None
        )
        ret_le = (
            ((raw_close - raw_preclose) / raw_preclose <= _GAP_DOWN_THR)
            if (raw_close is not None and raw_preclose is not None and raw_preclose > 0)
            else None
        )
        checks["UNFILLED_GAP_DOWN"] = _tri_bool_and(gap_le, unfilled, ret_le)

    confirmed = tuple(k for k in EXPOSURE_FLAG_ENUM if checks[k] is True)
    unk = tuple(k for k in EXPOSURE_FLAG_ENUM if checks[k] is None)
    quality = (
        "OBSERVED"
        if not unk
        else "UNKNOWN"
        if len(unk) == len(EXPOSURE_FLAG_ENUM)
        else "PARTIAL_UNKNOWN"
    )
    return ExposureResult(confirmed_flags=confirmed, unknown_flags=unk, quality=quality)


def _r1_r11_rules(
    p: bool, e: str, i: bool, w: bool, a: str
) -> tuple[str, str, tuple[str, ...]]:
    """严格 R1-R11 顺序判定五维量价风险。"""
    mod_count = int(e == "MEDIUM") + int(bool(w)) + int(a == "MODERATE")
    checks = (
        (i, "EXTREME", "CURRENT_EPISODE_INVALIDATED"),  # R1
        (e == "EXTREME", "EXTREME", "EXTREME_EXTENSION"),  # R2
        (
            p and (e == "HIGH" or w or a == "SEVERE"),
            "EXTREME",
            "DAMAGE_WITH_SECOND_WARNING",
        ),  # R3
        (
            a == "SEVERE" and (e == "HIGH" or w),
            "EXTREME",
            "ACUTE_SHOCK_WITH_SECOND_WARNING",
        ),  # R4
        (e == "HIGH" and w, "EXTREME", "EXTENSION_WITH_SOFT_BREACH"),  # R5
        (p, "HIGH", "CORE_PRICE_DAMAGE"),  # R6
        (a == "SEVERE", "HIGH", "ACUTE_PRICE_SHOCK"),  # R7
        (e == "HIGH", "HIGH", "HIGH_EXTENSION"),  # R8
        (mod_count >= 2, "HIGH", "MULTIPLE_MODERATE_WARNINGS"),  # R9
        (mod_count >= 1, "MEDIUM", "SINGLE_MODERATE_WARNING"),  # R10
    )
    matched = tuple(reason for passed, _, reason in checks if passed)
    for passed, level, reason in checks:
        if passed:
            return level, reason, matched
    return "LOW", "NO_REGISTERED_WARNING", ("NO_REGISTERED_WARNING",)  # R11


def compose_stock_risk_r2(
    *,
    damage_state: str,  # TRUE / FALSE / UNKNOWN
    extension: str,  # LOW / MEDIUM / HIGH / EXTREME / UNKNOWN
    structure_applicability: str,  # ABSENT / LINKED / UNKNOWN
    support_applicability: str,  # ABSENT / LINKED / UNKNOWN
    invalidated_state: str,  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE
    shallow_breach_state: str,  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE
    acute_shock: AcuteShockResult,
) -> StockRiskResult:
    """按 R2 合同对五维 (P, E, I, W, A) 做有限域枚举外包络归并。"""
    if structure_applicability not in {"ABSENT", "LINKED", "UNKNOWN"}:
        raise ValueError(f"结构适用性非法: {structure_applicability!r}")
    if support_applicability not in {"ABSENT", "LINKED", "UNKNOWN"}:
        raise ValueError(f"关联 support 适用性非法: {support_applicability!r}")

    if structure_applicability == "LINKED":
        i_dom: tuple[bool, ...] = (
            (True,)
            if invalidated_state == "TRUE"
            else (False,)
            if invalidated_state == "FALSE"
            else (False, True)
        )
        if support_applicability == "ABSENT":
            w_dom: tuple[bool, ...] = (False,)
        elif support_applicability == "UNKNOWN":
            w_dom = (False, True)
        else:
            w_dom = (
                (True,)
                if shallow_breach_state == "TRUE"
                else (False,)
                if shallow_breach_state == "FALSE"
                else (False, True)
            )
    elif structure_applicability == "ABSENT":
        i_dom = (False,)
        w_dom = (False,)
    else:
        i_dom = (False, True)
        w_dom = (False, True)

    p_dom = (
        (True,)
        if damage_state == "TRUE"
        else (False,)
        if damage_state == "FALSE"
        else (False, True)
    )
    e_dom = (extension,) if extension in RISK_LEVELS else RISK_LEVELS
    a_dom = acute_shock.possible_values

    results = tuple(
        _r1_r11_rules(*row) for row in product(p_dom, e_dom, i_dom, w_dom, a_dom)
    )
    levels = tuple(x for x in RISK_LEVELS if any(r[0] == x for r in results))
    primaries = tuple(dict.fromkeys(r[1] for r in results))
    all_sets = [set(r[2]) for r in results]
    confirmed = tuple(sorted(set.intersection(*all_sets)))
    possible = tuple(sorted(set.union(*all_sets)))

    acute_na = acute_shock.quality == "NOT_APPLICABLE"
    base_app = (
        2
        if structure_applicability == "ABSENT"
        else 3
        if support_applicability == "ABSENT"
        else 4
    )
    applicable = base_app + (0 if acute_na else 1)
    known = (
        int(damage_state in {"TRUE", "FALSE"})
        + int(extension in RISK_LEVELS)
        + int(
            structure_applicability == "LINKED"
            and invalidated_state in {"TRUE", "FALSE"}
        )
        + int(
            support_applicability == "LINKED"
            and shallow_breach_state in {"TRUE", "FALSE"}
        )
        + int(acute_shock.quality == "OBSERVED")
    )
    if len(levels) == 1:
        lvl: str | None = levels[0]
        qual = "OBSERVED"
    else:
        lvl = None
        qual = "UNKNOWN_DATA"

    return StockRiskResult(
        level=lvl,
        quality=qual,
        possible_levels=levels,
        lower_bound=levels[0],
        upper_bound=levels[-1],
        primary_reason=primaries[0] if len(primaries) == 1 else None,
        primary_reason_candidates=primaries,
        confirmed_reasons=confirmed,
        possible_reasons=possible,
        structure_na=(structure_applicability == "ABSENT"),
        support_na=(support_applicability == "ABSENT"),
        acute_shock_na=acute_na,
        known_inputs=known,
        applicable_inputs=applicable,
        acute_shock_confirmed_reasons=acute_shock.confirmed_reasons,
        acute_shock_possible_reasons=acute_shock.possible_reasons,
    )


# ---------- Priority V1 / ImprovementAge / StructureRank ----------


@dataclass(frozen=True)
class ImprovementAge:
    status: str  # KNOWN_AGE / NO_PROVEN_IMPROVEMENT / UNKNOWN
    age_sessions: int | None = None
    reason: str | None = None

    @property
    def sort_key(self) -> tuple[int, int] | None:
        if self.status == "KNOWN_AGE" and self.age_sessions is not None:
            return (0, self.age_sessions)
        if self.status == "NO_PROVEN_IMPROVEMENT":
            return (1, 0)
        return None


@dataclass(frozen=True)
class PriorityResult:
    ts_code: str
    status: str  # RANKABLE / EXCLUDED / UNKNOWN
    bucket: int | None
    emergence_rank: int | None
    structure_rank: int | None  # 0..4 or None(UNKNOWN)
    structure_label: (
        str  # NONE / TENTATIVE / RECLAIMED / HELD_CONFIRMED / ACCEPTED / UNKNOWN
    )
    rps5_delta3_pp: Fraction | None
    rps20: Fraction | None
    risk_level: str | None
    risk_rank: int | None
    improvement_age: ImprovementAge
    prior20_amount_mean: Fraction | None
    sort_key: tuple[Any, ...] | None
    reasons: tuple[str, ...]


def classify_emergence(
    rps5_delta3_pp: Fraction | None,
) -> tuple[str | None, int | None]:
    if rps5_delta3_pp is None:
        return None, None
    if rps5_delta3_pp >= 10:
        return "HIGH", 3
    if rps5_delta3_pp >= 3:
        return "MEDIUM", 2
    if rps5_delta3_pp > 0:
        return "LOW", 1
    return "NONE", 0


def support_observation_to_structure_rank(obs: D1SupportObservation) -> int | None:
    """将 SUPPORT 锚观察态映射为 0..4；BROKEN 返回 -1（排除），UNKNOWN 返回 None。"""
    if obs.state == "BROKEN" or obs.acceptance == "BROKEN":
        return -1
    if obs.state == "UNKNOWN" or obs.acceptance == "UNKNOWN":
        return None
    if obs.acceptance == "ACCEPTED":
        return 4
    if obs.state == "HELD_CONFIRMED":
        return 3
    if obs.state == "RECLAIMED":
        return 2
    if obs.state in {"IDLE", "APPROACHING", "TESTING", "HELD_TENTATIVE", "RETESTING"}:
        return 1
    return 0


def resolve_structure_rank(
    observations: Sequence[D1SupportObservation], *, scope_complete: bool = True
) -> tuple[int | None, str]:
    """解析最高合法结构 rank（0..4）：4 支配未知；范围不全返回 UNKNOWN。"""
    known: list[int] = []
    has_unknown = False
    for obs in observations:
        rk = support_observation_to_structure_rank(obs)
        if rk == -1:
            continue
        if rk is None:
            has_unknown = True
        else:
            known.append(rk)
    max_k = max(known) if known else None
    if max_k == 4:
        return 4, STRUCTURE_RANK_NAMES[4]
    if not scope_complete or has_unknown:
        return None, "UNKNOWN"
    final_rk = max_k if max_k is not None else 0
    return final_rk, STRUCTURE_RANK_NAMES[final_rk]


def resolve_episode_improvement_age(
    *,
    current_ordinal: int,
    primary_quality: str,
    current_state: D2EpisodeState | None,
    prior_last_improve_ordinal: int | None,
    prior_history_complete: bool,
    existing_anchor_rank_improved: bool = False,
) -> ImprovementAge:
    if primary_quality == "NOT_APPLICABLE":
        return ImprovementAge("NO_PROVEN_IMPROVEMENT", None, "NO_APPLICABLE_EPISODE")
    if (
        primary_quality != "OBSERVED"
        or current_state is None
        or current_state.episode_id is None
    ):
        return ImprovementAge("UNKNOWN", None, "PRIMARY_EPISODE_UNKNOWN")
    has_d2_imp = any(
        tr in {"UPGRADED", "IMPROVEMENT_RESET"} for tr in current_state.transitions
    )
    if has_d2_imp or existing_anchor_rank_improved:
        return ImprovementAge("KNOWN_AGE", 0, None)
    if prior_last_improve_ordinal is not None:
        if not prior_history_complete:
            return ImprovementAge("UNKNOWN", None, "IMPROVEMENT_HISTORY_INCOMPLETE")
        return ImprovementAge(
            "KNOWN_AGE", max(0, current_ordinal - prior_last_improve_ordinal), None
        )
    if prior_history_complete or current_state.birth_ordinal == current_ordinal:
        return ImprovementAge(
            "NO_PROVEN_IMPROVEMENT", None, "NO_PROVEN_IMPROVEMENT_IN_EPISODE"
        )
    return ImprovementAge("UNKNOWN", None, "IMPROVEMENT_HISTORY_INCOMPLETE")


def evaluate_stock_priority(
    *,
    ts_code: str,
    eligibility_state: str,  # TRUE / FALSE / UNKNOWN
    effective_bucket: int | None,
    risk: StockRiskResult,
    rps5_delta3_pp: Fraction | None,
    rps20: Fraction | None,
    structure_rank: int | None,
    structure_label: str,
    improvement_age: ImprovementAge,
    prior20_amount_mean: Fraction | None,
) -> PriorityResult:
    """按 ALG-32 / Priority V1 计算排序状态与 8 维严格排序键。"""
    reasons: list[str] = []
    if eligibility_state == "FALSE":
        reasons.append("ELIGIBILITY_FALSE")
    elif eligibility_state != "TRUE":
        reasons.append("ELIGIBILITY_UNKNOWN")

    _, emerg_rank = classify_emergence(rps5_delta3_pp)
    if emerg_rank is None:
        reasons.append("RPS5_DELTA3_PP_UNKNOWN")
    if rps20 is None:
        reasons.append("RPS20_UNKNOWN")
    if structure_rank is None:
        reasons.append("STRUCTURE_RANK_UNKNOWN")
    risk_rank = (
        RISK_RANKS[risk.level]
        if (risk.quality == "OBSERVED" and risk.level is not None)
        else None
    )
    if risk_rank is None:
        reasons.append("RISK_LEVEL_UNKNOWN")
    if improvement_age.sort_key is None:
        reasons.append(improvement_age.reason or "IMPROVEMENT_AGE_UNKNOWN")
    if prior20_amount_mean is None:
        reasons.append("PRIOR20_AMOUNT_MEAN_UNKNOWN")

    other_ready = (
        effective_bucket is not None
        and emerg_rank is not None
        and rps20 is not None
        and structure_rank is not None
        and improvement_age.sort_key is not None
        and prior20_amount_mean is not None
    )
    if eligibility_state == "FALSE":
        status = "EXCLUDED"
    elif eligibility_state != "TRUE" or risk_rank is None or not other_ready:
        status = "UNKNOWN"
    else:
        status = "RANKABLE"

    sort_key: tuple[Any, ...] | None = None
    if status == "RANKABLE":
        assert (
            effective_bucket is not None
            and emerg_rank is not None
            and structure_rank is not None
            and rps5_delta3_pp is not None
            and risk_rank is not None
            and improvement_age.sort_key is not None
            and prior20_amount_mean is not None
        )
        sort_key = (
            effective_bucket,
            -emerg_rank,
            -structure_rank,
            -rps5_delta3_pp,
            risk_rank,
            improvement_age.sort_key,
            -prior20_amount_mean,
            ts_code,
        )
        if not reasons:
            reasons.append("ALL_PRIORITY_KEYS_READY")

    return PriorityResult(
        ts_code=ts_code,
        status=status,
        bucket=effective_bucket,
        emergence_rank=emerg_rank,
        structure_rank=structure_rank,
        structure_label=structure_label,
        rps5_delta3_pp=rps5_delta3_pp,
        rps20=rps20,
        risk_level=risk.level,
        risk_rank=risk_rank,
        improvement_age=improvement_age,
        prior20_amount_mean=prior20_amount_mean,
        sort_key=sort_key,
        reasons=tuple(dict.fromkeys(reasons)),
    )


# ---------- Radar 与 Near-Miss ----------


@dataclass(frozen=True)
class RadarEventRecord:
    trade_date: date
    entity_type: str  # STOCK / SECTOR
    entity_id: str
    event_type: str
    episode_id: str | None
    event_id: str | None
    scenario: str
    is_primary_event: bool
    priority_group: int  # 0=RANKABLE, 1=EXCLUDED, 2=UNKNOWN
    priority_rank: int | None
    why_now: str
    waiting_for: str
    invalid_if: str
    annotations: tuple[str, ...]
    risk_level: str | None
    risk_lower_bound: str | None
    risk_upper_bound: str | None
    risk_primary_reason: str | None
    exposure_flags: tuple[str, ...]
    exposure_quality: str
    priority_sort_key: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class SoftPredicateCheck:
    predicate_id: str
    soft_kind: str
    actual: Fraction | None
    threshold: Fraction | None
    operator: str  # ">=", ">", "<=", "<"
    atr_today: Fraction | None = None


@dataclass(frozen=True)
class NearMissPathInput:
    trade_date: date
    ts_code: str
    scenario: str
    path_id: str
    parent_episode_id: str | None
    peak_id: str | None
    common_safety_gates: tuple[str, ...]
    hard_gates: tuple[str, ...]
    raw_matched: str  # TRUE / FALSE / UNKNOWN
    soft_predicates: tuple[SoftPredicateCheck, ...]
    emergence_rank: int | None
    rps5_delta3_pp: Fraction | None


@dataclass(frozen=True)
class NearMissRecord:
    trade_date: date
    ts_code: str
    scenario: str
    path_id: str
    parent_episode_id: str | None
    peak_id: str | None
    failed_predicate_id: str
    soft_kind: str
    actual_value: Fraction
    threshold_value: Fraction
    operator: str
    distance: Fraction
    tolerance: Fraction
    normalized_distance: Fraction
    emergence_rank: int
    rps5_delta3_pp: Fraction | None
    sort_key: tuple[Any, ...]


def evaluate_near_miss_paths(
    paths: Sequence[NearMissPathInput],
) -> list[NearMissRecord]:
    """按 §11.7 评估具名场景路径 Near-Miss：硬门全通、恰 1 个软谓词失败且 distance <= tolerance。"""
    records: list[NearMissRecord] = []
    scen_order = {name: idx for idx, name in enumerate(D0_SCENARIOS)}
    for p in paths:
        if p.scenario not in scen_order or p.raw_matched != "FALSE":
            continue
        if any(g != "TRUE" for g in p.common_safety_gates) or any(
            g != "TRUE" for g in p.hard_gates
        ):
            continue
        deduped: list[SoftPredicateCheck] = []
        seen: set[str] = set()
        for sp in p.soft_predicates:
            if sp.predicate_id not in seen:
                seen.add(sp.predicate_id)
                deduped.append(sp)
        if not deduped:
            continue
        incomplete = False
        failed: list[
            tuple[SoftPredicateCheck, Fraction, Fraction, Fraction, Fraction]
        ] = []
        for sp in deduped:
            if sp.soft_kind in NEAR_MISS_TOLERANCES:
                tol: Fraction | None = NEAR_MISS_TOLERANCES[sp.soft_kind]
            elif sp.soft_kind == "breakout_price":
                tol = (
                    BREAKOUT_ATR_TOLERANCE_FACTOR * sp.atr_today
                    if (sp.atr_today is not None and sp.atr_today > 0)
                    else None
                )
            else:
                raise ValueError(f"未注册软谓词类型: {sp.soft_kind!r}")
            if tol is None or sp.actual is None or sp.threshold is None:
                incomplete = True
                break
            if sp.operator == ">=":
                ok = sp.actual >= sp.threshold
                dist = Fraction(0) if ok else sp.threshold - sp.actual
            elif sp.operator == ">":
                ok = sp.actual > sp.threshold
                dist = Fraction(0) if ok else sp.threshold - sp.actual
            elif sp.operator == "<=":
                ok = sp.actual <= sp.threshold
                dist = Fraction(0) if ok else sp.actual - sp.threshold
            elif sp.operator == "<":
                ok = sp.actual < sp.threshold
                dist = Fraction(0) if ok else sp.actual - sp.threshold
            else:
                raise ValueError(f"不支持比较运算符: {sp.operator!r}")
            if not ok:
                failed.append((sp, sp.actual, sp.threshold, dist, tol))
        if incomplete or len(failed) != 1:
            continue
        sp, act, thr, dist, tol = failed[0]
        if dist > tol:
            continue
        norm_dist = dist / tol
        e_rk = p.emergence_rank if p.emergence_rank is not None else -1
        d3 = p.rps5_delta3_pp if p.rps5_delta3_pp is not None else Fraction(-1000)
        s_key = (
            norm_dist,
            scen_order[p.scenario],
            -e_rk,
            -d3,
            p.ts_code,
            p.parent_episode_id or "",
            p.peak_id or "",
            p.path_id,
        )
        records.append(
            NearMissRecord(
                trade_date=p.trade_date,
                ts_code=p.ts_code,
                scenario=p.scenario,
                path_id=p.path_id,
                parent_episode_id=p.parent_episode_id,
                peak_id=p.peak_id,
                failed_predicate_id=sp.predicate_id,
                soft_kind=sp.soft_kind,
                actual_value=act,
                threshold_value=thr,
                operator=sp.operator,
                distance=dist,
                tolerance=tol,
                normalized_distance=norm_dist,
                emergence_rank=e_rk,
                rps5_delta3_pp=p.rps5_delta3_pp,
                sort_key=s_key,
            )
        )
    records.sort(key=lambda r: r.sort_key)
    return records


def _radar_texts(
    event_type: str,
    scenario: str,
    display_maturity: str,
    curr_risk: StockRiskResult | None,
    prior_risk: StockRiskResult | None,
) -> tuple[str, str, str]:
    if event_type == "INVALIDATED":
        return (
            f"当前episode({scenario})触发冻结失效线或关联支撑硬破坏。",
            "终态已失效，等待后续合法新事件重新入组。",
            "已触发硬失效终态。",
        )
    if event_type == "EXPIRED":
        return (
            f"当前episode({scenario})连续无已证改善达到到期上限。",
            "已到期退出，等待新上升沿或新正式事件重入。",
            "已触发到期退出终态。",
        )
    if event_type == "EXITED":
        return (
            f"当前episode({scenario})连续降级达到退出条件。",
            "已正常退出，等待后续新匹配重新入组。",
            "已触发正常退出终态。",
        )
    if event_type == "WEAKENED":
        return (
            f"当前episode({scenario})成熟度确认下调至{display_maturity}。",
            "等待价格重回均线/支撑或指标恢复改善。",
            "若跌破冻结失效线或继续降级至NONE则退出。",
        )
    if event_type == "UPGRADED":
        return (
            f"当前episode({scenario})成熟度升级至{display_maturity}。",
            "观察量价延续及关联支撑确认/接受。",
            "若跌破冻结失效线或关联支撑硬破坏则失效。",
        )
    if event_type == "REENTERED":
        return (
            f"已证退出后出现新合格信号({scenario})，建立带父谱系的新episode。",
            "等待后续会话量价与结构进一步确认。",
            "若跌破新冻结失效线或关联支撑硬破坏则失效。",
        )
    if event_type == "FIRST_ENROLLED":
        return (
            f"首次由无匹配转为合格({scenario})并建立episode。",
            "等待后续会话推进结构确认与改善验证。",
            "若跌破冻结失效线或持续无改善到期则退出。",
        )
    if event_type == "RISK_WORSENED":
        p_lvl = prior_risk.level if prior_risk else "UNKNOWN"
        c_lvl = curr_risk.level if curr_risk else "UNKNOWN"
        return (
            f"同规则可比条件下风险由{p_lvl}升至{c_lvl}。",
            "等待价格损伤修复或extension回落。",
            "若触发当前episode失效或关联支撑硬破坏则风险升至EXTREME。",
        )
    if event_type == "RISK_IMPROVED":
        p_lvl = prior_risk.level if prior_risk else "UNKNOWN"
        c_lvl = curr_risk.level if curr_risk else "UNKNOWN"
        return (
            f"同规则可比条件下风险由{p_lvl}降至{c_lvl}。",
            "维持当前结构与风险控制。",
            "若再出现价格损伤、高extension或支撑轻破则风险回升。",
        )
    return ("研究状态发生变化。", "继续按日历会话观察。", "若触发失效条件则终止。")


def generate_stock_radar_events_for_day(
    *,
    trade_date: date,
    ts_code: str,
    all_current_states: Sequence[D2EpisodeState],
    primary_state: D2EpisodeState | None,
    prior_primary_id: str | None,
    current_primary_id: str | None,
    current_risk: StockRiskResult,
    prior_risk: StockRiskResult | None,
    exposure: ExposureResult,
    priority_result: PriorityResult,
    priority_rank: int | None,
    is_first_observation: bool,
) -> list[RadarEventRecord]:
    annotations: list[str] = []
    if is_first_observation:
        annotations.append("FIRST_OBSERVED")
    if (
        not is_first_observation
        and prior_primary_id is not None
        and current_primary_id is not None
        and prior_primary_id != current_primary_id
    ):
        annotations.append("SELECTION_CHANGED")
    if (
        not is_first_observation
        and "SELECTION_CHANGED" not in annotations
        and prior_risk is not None
        and prior_risk.quality == "UNKNOWN_DATA"
        and current_risk.quality == "OBSERVED"
    ):
        annotations.append("BECAME_KNOWN")
    ann_tuple = tuple(dict.fromkeys(annotations))

    p_group = (
        0
        if priority_result.status == "RANKABLE"
        else 1
        if priority_result.status == "EXCLUDED"
        else 2
    )
    order_map = {name: idx for idx, name in enumerate(RADAR_PRIMARY_PRIORITY)}
    raw_events: list[RadarEventRecord] = []
    seen: set[tuple[str | None, str]] = set()

    for st in all_current_states:
        trs = list(st.transitions)
        if st.exit_date == trade_date and st.termination_reason in {
            "INVALIDATED",
            "EXPIRED",
            "EXITED",
        }:
            if st.termination_reason not in trs:
                trs.append(st.termination_reason)
        for tr in trs:
            if tr not in order_map:
                continue
            if (
                tr == "FIRST_ENROLLED"
                and is_first_observation
                and st.episode_class != "FORMAL"
            ):
                continue
            key = (st.episode_id, tr)
            if key in seen:
                continue
            seen.add(key)
            why, wait, inv = _radar_texts(
                tr, st.scenario, st.display_maturity, current_risk, prior_risk
            )
            raw_events.append(
                RadarEventRecord(
                    trade_date=trade_date,
                    entity_type="STOCK",
                    entity_id=ts_code,
                    event_type=tr,
                    episode_id=st.episode_id,
                    event_id=st.event_id,
                    scenario=st.scenario,
                    is_primary_event=False,
                    priority_group=p_group,
                    priority_rank=priority_rank,
                    why_now=why,
                    waiting_for=wait,
                    invalid_if=inv,
                    annotations=ann_tuple,
                    risk_level=current_risk.level,
                    risk_lower_bound=current_risk.lower_bound,
                    risk_upper_bound=current_risk.upper_bound,
                    risk_primary_reason=current_risk.primary_reason,
                    exposure_flags=exposure.confirmed_flags,
                    exposure_quality=exposure.quality,
                    priority_sort_key=priority_result.sort_key,
                )
            )

    risk_comp = (
        not is_first_observation
        and "SELECTION_CHANGED" not in ann_tuple
        and prior_risk is not None
        and prior_risk.contract == current_risk.contract
        and prior_risk.quality == "OBSERVED"
        and current_risk.quality == "OBSERVED"
        and prior_risk.level is not None
        and current_risk.level is not None
        and prior_risk.structure_na == current_risk.structure_na
        and prior_risk.support_na == current_risk.support_na
        and prior_risk.acute_shock_na == current_risk.acute_shock_na
    )
    if risk_comp:
        assert (
            prior_risk is not None
            and prior_risk.level is not None
            and current_risk.level is not None
        )
        pr_rk = RISK_RANKS[prior_risk.level]
        cr_rk = RISK_RANKS[current_risk.level]
        r_ev = (
            "RISK_WORSENED"
            if cr_rk > pr_rk
            else "RISK_IMPROVED"
            if cr_rk < pr_rk
            else None
        )
        if r_ev is not None and (current_primary_id, r_ev) not in seen:
            seen.add((current_primary_id, r_ev))
            scen = primary_state.scenario if primary_state else "NONE"
            disp = primary_state.display_maturity if primary_state else "NONE"
            why, wait, inv = _radar_texts(r_ev, scen, disp, current_risk, prior_risk)
            raw_events.append(
                RadarEventRecord(
                    trade_date=trade_date,
                    entity_type="STOCK",
                    entity_id=ts_code,
                    event_type=r_ev,
                    episode_id=current_primary_id,
                    event_id=primary_state.event_id if primary_state else None,
                    scenario=scen,
                    is_primary_event=False,
                    priority_group=p_group,
                    priority_rank=priority_rank,
                    why_now=why,
                    waiting_for=wait,
                    invalid_if=inv,
                    annotations=ann_tuple,
                    risk_level=current_risk.level,
                    risk_lower_bound=current_risk.lower_bound,
                    risk_upper_bound=current_risk.upper_bound,
                    risk_primary_reason=current_risk.primary_reason,
                    exposure_flags=exposure.confirmed_flags,
                    exposure_quality=exposure.quality,
                    priority_sort_key=priority_result.sort_key,
                )
            )

    raw_events.sort(
        key=lambda ev: (
            order_map.get(ev.event_type, len(RADAR_PRIMARY_PRIORITY)),
            ev.priority_group,
            ev.priority_sort_key if ev.priority_sort_key is not None else (),
            ev.entity_id,
            ev.episode_id or "",
            ev.event_id or "",
        )
    )
    return [
        replace(ev, is_primary_event=(idx == 0)) for idx, ev in enumerate(raw_events)
    ]


def cap_radar_board_events(
    events: Sequence[RadarEventRecord],
    *,
    max_sectors: int = 15,
    max_stocks: int = 30,
) -> tuple[list[RadarEventRecord], list[RadarEventRecord]]:
    """按首页/看板配额严格截断：独立板块 <= 15、独立个股 <= 30（保持主展示优先序）。"""
    order_map = {name: idx for idx, name in enumerate(RADAR_PRIMARY_PRIORITY)}
    sorted_all = sorted(
        events,
        key=lambda ev: (
            order_map.get(ev.event_type, len(RADAR_PRIMARY_PRIORITY)),
            ev.priority_group,
            ev.priority_rank if ev.priority_rank is not None else 10**9,
            ev.entity_id,
        ),
    )
    sec_out: list[RadarEventRecord] = []
    stk_out: list[RadarEventRecord] = []
    seen_sec: set[str] = set()
    seen_stk: set[str] = set()
    for ev in sorted_all:
        if ev.entity_type == "SECTOR":
            if ev.entity_id not in seen_sec and len(seen_sec) < max_sectors:
                seen_sec.add(ev.entity_id)
                sec_out.append(ev)
        else:
            if ev.entity_id not in seen_stk and len(seen_stk) < max_stocks:
                seen_stk.add(ev.entity_id)
                stk_out.append(ev)
    return sec_out, stk_out


def _classify_extension_from_bias(bias20_atr: float | None) -> str:
    """将 bias20_atr 映射为四档 extension（LOW / MEDIUM / HIGH / EXTREME / UNKNOWN）。"""
    if bias20_atr is None or not (bias20_atr == bias20_atr):
        return "UNKNOWN"
    if bias20_atr >= 3.0:
        return "EXTREME"
    if bias20_atr >= 2.0:
        return "HIGH"
    if bias20_atr >= 1.2:
        return "MEDIUM"
    return "LOW"


# ---------- 端到端 D0 -> D1 -> D2 -> Risk/Priority/Radar/Near-Miss 编排 ----------


def run_d0_d1_d2_risk_priority_pipeline(
    *,
    price_features_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    extended_cs_df: pl.DataFrame,
    daily_limit_states_df: pl.DataFrame | None,
    stock_loo_df: pl.DataFrame | None,
    trade_cal_df: pl.DataFrame,
    prior_d1_anchors_df: pl.DataFrame | None = None,
    prior_d2_states_df: pl.DataFrame | None = None,
    target_dates: Sequence[date] | None = None,
    rules: D2Rules = DEFAULT_D2_RULES,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """统一串联工作项 15-18，返回：
    (updated_cross_section_df, d1_structure_anchors_df, d2_episode_state_df, stock_radar_events_df, stock_near_miss_df)
    """
    if cross_section_df.is_empty() or price_features_df.is_empty():
        return (
            cross_section_df,
            create_empty_polars_df("d1_structure_anchors"),
            create_empty_polars_df("d2_episode_state"),
            create_empty_polars_df("stock_radar_events"),
            create_empty_polars_df("stock_near_miss"),
        )

    # 1. 官方交易日历序号映射
    cal = (
        trade_cal_df.filter(pl.col("is_open") == 1)
        .select(pl.col("trade_date").unique().sort())
        .to_series()
        .to_list()
    )
    date_to_ord = {d: idx for idx, d in enumerate(cal)}
    ord_to_date = {idx: d for idx, d in enumerate(cal)}

    # 2. 按股索引行情与扩展截面（P0-11：仅投影实际消费的少数列，彻底消除 39/59 键全宽字典 OOM）
    _PF_NEEDED_COLS = (
        "ts_code",
        "trade_date",
        "bar_state",
        "hfq_open",
        "hfq_high",
        "hfq_low",
        "hfq_close",
        "raw_amount",
        "adj_factor",
        "hfq_prior_high20",
        "hfq_atr20_prev",
        "hfq_atr20",
        "atr20",
        "d0_ols20_slope",
        "hfq_ma20",
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_close",
        "raw_pre_close",
        "raw_vol",
    )
    _PF_META_COLS = (
        "hfq_prior_high20",
        "hfq_atr20_prev",
        "hfq_atr20",
        "atr20",
        "d0_ols20_slope",
        "hfq_ma20",
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_close",
        "raw_pre_close",
        "raw_vol",
    )
    pf_present_cols = [c for c in _PF_NEEDED_COLS if c in price_features_df.columns]
    pf_meta_present = [c for c in _PF_META_COLS if c in price_features_df.columns]

    bars_by_sym: dict[str, list[D0BarRow]] = {}
    pf_meta: dict[tuple[str, date], dict[str, Any]] = {}
    pf_sorted = price_features_df.select(pf_present_cols).sort(
        ["ts_code", "trade_date"]
    )
    for row in pf_sorted.iter_rows(named=True):
        td = row["trade_date"]
        if td not in date_to_ord:
            continue
        code = str(row["ts_code"])
        bar = D0BarRow(
            trade_date=td,
            ordinal=date_to_ord[td],
            bar_state=str(row.get("bar_state") or "UNKNOWN"),
            hfq_open=to_fraction(row.get("hfq_open"), positive=True),
            hfq_high=to_fraction(row.get("hfq_high"), positive=True),
            hfq_low=to_fraction(row.get("hfq_low"), positive=True),
            hfq_close=to_fraction(row.get("hfq_close"), positive=True),
            raw_amount=to_fraction(row.get("raw_amount"), nonnegative=True),
            adj_factor=to_fraction(row.get("adj_factor"), positive=True),
        )
        bars_by_sym.setdefault(code, []).append(bar)
        pf_meta[(code, td)] = {k: row.get(k) for k in pf_meta_present}

    _EXT_NEEDED_COLS = (
        "ts_code",
        "trade_date",
        "is_research_universe",
        "is_bj",
        "is_st",
        "rps5_chg3",
        "rps20",
        "ma_slope20_atr",
        "amount_ratio5",
        "amount_ratio20",
        "rel_market_1",
        "pos60",
        "liquidity_mean20",
        "bias20_atr",
        "is_seed",
        "ma_bull",
    )
    ext_present_cols = [c for c in _EXT_NEEDED_COLS if c in extended_cs_df.columns]
    ext_meta: dict[tuple[str, date], dict[str, Any]] = {}
    ext_src = extended_cs_df.select(ext_present_cols)
    if target_dates is not None:
        ext_src = ext_src.filter(pl.col("trade_date").is_in(list(target_dates)))
    for row in ext_src.iter_rows(named=True):
        ext_meta[(str(row["ts_code"]), row["trade_date"])] = row

    lim_meta: dict[tuple[str, date], dict[str, Any]] = {}
    if daily_limit_states_df is not None and not daily_limit_states_df.is_empty():
        for row in daily_limit_states_df.iter_rows(named=True):
            lim_meta[(str(row["ts_code"]), row["trade_date"])] = row

    loo_meta: dict[tuple[str, date], dict[str, Any]] = {}
    if stock_loo_df is not None and not stock_loo_df.is_empty():
        for row in stock_loo_df.iter_rows(named=True):
            loo_meta[(str(row["ts_code"]), row["trade_date"])] = row

    # 确定待推进交易日列表（若给定 target_dates 则仅推进目标日，否则推进截面全部日）
    all_cs_dates = sorted(cross_section_df["trade_date"].unique().to_list())
    run_dates = (
        sorted([d for d in target_dates if d in date_to_ord])
        if target_dates is not None
        else [d for d in all_cs_dates if d in date_to_ord]
    )
    if not run_dates:
        return (
            cross_section_df,
            create_empty_polars_df("d1_structure_anchors"),
            create_empty_polars_df("d2_episode_state"),
            create_empty_polars_df("stock_radar_events"),
            create_empty_polars_df("stock_near_miss"),
        )

    first_run_dt = run_dates[0]
    first_run_ord = date_to_ord[first_run_dt]

    # 3. 恢复跨年/断档前态（P0-09：严格传入 as_of_before=first_run_dt，并对 prior_d2_states_df 显式截断 < first_run_dt）
    anchors_by_sym, obs_by_id = restore_anchors_from_polars_df(
        prior_d1_anchors_df, date_to_ord, as_of_before=first_run_dt
    )
    safe_prior_d2 = (
        prior_d2_states_df.filter(pl.col("trade_date") < first_run_dt)
        if (
            prior_d2_states_df is not None
            and not prior_d2_states_df.is_empty()
            and "trade_date" in prior_d2_states_df.columns
        )
        else prior_d2_states_df
    )
    d2_by_sym = restore_d2_states_from_polars_df(
        safe_prior_d2, date_to_ord, rules=rules
    )

    # 预构建每只股票的 bar 索引表（date -> idx）
    sym_date_idx: dict[str, dict[date, int]] = {
        code: {b.trade_date: idx for idx, b in enumerate(blist)}
        for code, blist in bars_by_sym.items()
    }
    sym_statuses: dict[str, dict[int, str]] = {
        code: {b.ordinal: b.bar_state for b in blist}
        for code, blist in bars_by_sym.items()
    }

    # P0-09 历史锚点无污染回放：对被未来日推进过（因此未直接恢复 obs_by_id）的历史 SUPPORT 锚点，
    # 利用已有 price_features_df 严格沿 [anchor.test_from_ordinal .. first_run_ord - 1] 逐日重放，
    # 重建与“截断到 first_run_dt - 1 从头算”逐字段一致的合法前态！
    for code, sym_ancs in anchors_by_sym.items():
        blist = bars_by_sym.get(code, [])
        if not blist:
            continue
        bar_by_ord = {b.ordinal: b for b in blist}
        for anc in sym_ancs:
            if anc.relation != "SUPPORT":
                continue
            if anc.anchor_id in obs_by_id:
                continue
            if anc.test_from_ordinal >= first_run_ord:
                continue
            cur_obs: D1SupportObservation | None = None
            for replay_ord in range(anc.test_from_ordinal, first_run_ord):
                r_bar = bar_by_ord.get(replay_ord)
                if r_bar is None:
                    # 缺 Bar 时必须推进/初始化为 STALE/UNKNOWN 占位，严禁 cur_obs 留 None 导致后续崩溃
                    r_td_fallback = ord_to_date.get(replay_ord, anc.created_date)
                    if cur_obs is None:
                        cur_obs = D1SupportObservation(
                            anchor_id=anc.anchor_id,
                            ordinal=replay_ord,
                            obs_date=r_td_fallback,
                            state="UNKNOWN",
                            acceptance="UNKNOWN",
                            freshness="STALE",
                            breach_streak=0,
                            acceptance_streak=0,
                            test_count=0,
                            separated_sessions=0,
                            retest_qualified=False,
                            reason="SUPPORT_OBS_SESSION_GAP",
                        )
                    elif cur_obs.state != "BROKEN":
                        cur_obs = replace(
                            cur_obs,
                            ordinal=replay_ord,
                            obs_date=r_td_fallback,
                            state="UNKNOWN",
                            acceptance="UNKNOWN",
                            freshness="STALE",
                            breach_streak=0,
                            acceptance_streak=0,
                            separated_sessions=0,
                            retest_qualified=False,
                            reason="SUPPORT_OBS_SESSION_GAP",
                        )
                    continue
                r_td = r_bar.trade_date
                r_pf_prev = pf_meta.get((code, ord_to_date.get(replay_ord - 1)))
                r_atr_prev = (
                    to_fraction(r_pf_prev.get("atr20"), positive=True)
                    if r_pf_prev is not None
                    else None
                )
                r_clv: Fraction | None = None
                if r_bar.is_valid_actual_ohlc and r_bar.hfq_high != r_bar.hfq_low:
                    assert (
                        r_bar.hfq_close is not None
                        and r_bar.hfq_low is not None
                        and r_bar.hfq_high is not None
                    )
                    r_clv = (r_bar.hfq_close - r_bar.hfq_low) / (
                        r_bar.hfq_high - r_bar.hfq_low
                    )
                if cur_obs is None and replay_ord == anc.test_from_ordinal:
                    cur_obs = observe_support_anchor(
                        anc,
                        today=r_bar,
                        prior=None,
                        atr_previous=r_atr_prev,
                        clv=r_clv,
                    )
                elif cur_obs is not None and cur_obs.ordinal == replay_ord - 1:
                    cur_obs = observe_support_anchor(
                        anc,
                        today=r_bar,
                        prior=cur_obs,
                        atr_previous=r_atr_prev,
                        clv=r_clv,
                    )
                elif (
                    cur_obs is not None
                    and cur_obs.ordinal < replay_ord - 1
                    and cur_obs.state != "BROKEN"
                ):
                    cur_obs = replace(
                        cur_obs,
                        ordinal=replay_ord,
                        obs_date=r_td,
                        state="UNKNOWN",
                        acceptance="UNKNOWN",
                        freshness="STALE",
                        breach_streak=0,
                        acceptance_streak=0,
                        separated_sessions=0,
                        retest_qualified=False,
                        reason="SUPPORT_OBS_SESSION_GAP",
                    )
            if cur_obs is not None:
                obs_by_id[anc.anchor_id] = cur_obs

    # 跨日追踪器（增量续算时从前态完整恢复，防止首日重复建 RANGE 锚或误标 FIRST_OBSERVED）
    prior_risk_by_sym: dict[str, StockRiskResult] = {}
    prior_primary_id_by_sym: dict[str, str | None] = {}
    prior_range_anchor_by_sym: dict[tuple[str, str], D1Anchor] = {}
    prior_range_qual_by_sym: dict[tuple[str, str], bool] = {}

    prior_anchor_last_obs_ord: dict[str, int] = {
        aid: obs.ordinal for aid, obs in obs_by_id.items()
    }
    for sym_k, a_list in anchors_by_sym.items():
        for a_item in sorted(a_list, key=lambda x: x.created_ordinal):
            if a_item.anchor_type in {"RANGE_FLOOR", "RANGE_CEILING"}:
                prior_range_anchor_by_sym[(sym_k, a_item.anchor_type)] = a_item
                # 前一会话确有创建或经 RANGE_DEDUP_REUSED 延续观测均置 True
                last_ord = prior_anchor_last_obs_ord.get(
                    a_item.anchor_id, a_item.created_ordinal
                )
                prior_range_qual_by_sym[(sym_k, a_item.anchor_type)] = (
                    a_item.created_ordinal == first_run_ord - 1
                    or last_ord == first_run_ord - 1
                )

    prior_primary_has_anchor_by_sym: dict[str, bool] = {}
    if safe_prior_d2 is not None and not safe_prior_d2.is_empty():
        latest_prior_d2 = safe_prior_d2.filter(
            pl.col("trade_date") == pl.col("trade_date").max().over("ts_code")
        )
        for d2_r in latest_prior_d2.iter_rows(named=True):
            if d2_r.get("is_primary"):
                p_sym = str(d2_r["ts_code"])
                prior_primary_id_by_sym[p_sym] = str(d2_r["episode_id"])
                prior_primary_has_anchor_by_sym[p_sym] = bool(
                    d2_r.get("linked_anchor_id")
                )

    prior_cs_slice = cross_section_df.filter(pl.col("trade_date") < first_run_dt)
    if not prior_cs_slice.is_empty():
        latest_prior_cs = prior_cs_slice.filter(
            pl.col("trade_date") == pl.col("trade_date").max().over("ts_code")
        )
        for pcs_r in latest_prior_cs.iter_rows(named=True):
            p_code = str(pcs_r["ts_code"])
            rlb = pcs_r.get("risk_lower_bound")
            rub = pcs_r.get("risk_upper_bound")
            if rlb is not None and rub is not None:
                lo_i = max(0, min(3, int(round(float(rlb)))))
                hi_i = max(0, min(3, int(round(float(rub)))))
                p_levels = tuple(RISK_LEVELS[idx] for idx in range(lo_i, hi_i + 1))
                p_lvl = p_levels[0] if len(p_levels) == 1 else None
                p_has_ep = p_code in prior_primary_id_by_sym
                p_has_anc = prior_primary_has_anchor_by_sym.get(p_code, False)
                prior_risk_by_sym[p_code] = StockRiskResult(
                    level=p_lvl,
                    quality="OBSERVED" if p_lvl is not None else "UNKNOWN_DATA",
                    possible_levels=p_levels,
                    lower_bound=p_levels[0],
                    upper_bound=p_levels[-1],
                    primary_reason=None,
                    primary_reason_candidates=(),
                    confirmed_reasons=(),
                    possible_reasons=(),
                    structure_na=not p_has_ep,
                    support_na=not p_has_anc,
                    acute_shock_na=(str(pcs_r.get("bar_state") or "") == "SUSPENDED"),
                    known_inputs=0,
                    applicable_inputs=0,
                )

    all_d2_output: list[D2EpisodeState] = []
    primary_ids_by_day_sym: dict[tuple[date, str], str | None] = {}
    all_radar_records: list[RadarEventRecord] = []
    all_near_miss_records: list[NearMissRecord] = []
    cs_patch_rows: list[dict[str, Any]] = []

    for td in run_dates:
        ord_t = date_to_ord[td]
        next_td = ord_to_date.get(ord_t + 1)
        prev_td = ord_to_date.get(ord_t - 1)

        day_symbols = sorted(
            {
                str(c)
                for c in cross_section_df.filter(pl.col("trade_date") == td)[
                    "ts_code"
                ].to_list()
            }
        )
        day_priority_results: dict[str, PriorityResult] = {}
        day_context: dict[str, dict[str, Any]] = {}

        for code in day_symbols:
            blist = bars_by_sym.get(code)
            if not blist or td not in sym_date_idx.get(code, {}):
                continue
            b_idx = sym_date_idx[code][td]
            bar = blist[b_idx]
            # 严格截至 td 的历史窗口（零未来泄露）
            win_bars = blist[max(0, b_idx - 30) : b_idx + 1]
            statuses = sym_statuses[code]

            pf_r = pf_meta.get((code, td), {})
            ext_r = ext_meta.get((code, td), {})
            lim_r = lim_meta.get((code, td), {})
            loo_r = loo_meta.get((code, td), {})

            is_univ = bool(ext_r.get("is_research_universe"))
            is_bj = bool(ext_r.get("is_bj"))
            is_st_raw = ext_r.get("is_st")
            is_st: bool | None = bool(is_st_raw) if is_st_raw is not None else None

            # --- Step A: 基础特征与公共安全门 ---
            dmg_st, _, _ = compute_d0_first_day_damage(win_bars, td)
            sev_st, _, _ = compute_d0_severe_drop(win_bars, td)
            liq_st, _, _ = compute_d0_liq20(win_bars, td)
            univ_gate = "TRUE" if (is_univ and not is_bj) else "FALSE"
            actual_gate = (
                "TRUE"
                if bar.bar_state == "ACTUAL"
                else "FALSE"
                if bar.bar_state == "SUSPENDED"
                else "UNKNOWN"
            )
            not_dmg_gate = (
                "TRUE"
                if dmg_st == "FALSE"
                else "FALSE"
                if dmg_st == "TRUE"
                else "UNKNOWN"
            )
            not_sev_gate = (
                "TRUE"
                if sev_st == "FALSE"
                else "FALSE"
                if sev_st == "TRUE"
                else "UNKNOWN"
            )
            common_gates = (univ_gate, actual_gate, not_dmg_gate, not_sev_gate, liq_st)

            rps5_d3 = to_fraction(ext_r.get("rps5_chg3"))
            rps20_val = to_fraction(ext_r.get("rps20"))
            ma_slope20_atr = to_fraction(ext_r.get("ma_slope20_atr"))
            core_ph20 = to_fraction(pf_r.get("hfq_prior_high20"), positive=True)
            atr_prev = to_fraction(pf_r.get("hfq_atr20_prev"), nonnegative=True)
            atr_today = to_fraction(pf_r.get("hfq_atr20"), nonnegative=True)
            amr5 = to_fraction(ext_r.get("amount_ratio5"), nonnegative=True)
            amr20 = to_fraction(ext_r.get("amount_ratio20"), nonnegative=True)
            rel_mkt1 = to_fraction(ext_r.get("rel_market_1"))
            pos60_val = to_fraction(ext_r.get("pos60"))
            liq_mean20 = to_fraction(ext_r.get("liquidity_mean20"), nonnegative=True)
            bias20_atr = ext_r.get("bias20_atr")
            extension = _classify_extension_from_bias(
                float(bias20_atr) if bias20_atr is not None else None
            )

            clv_today: Fraction | None = None
            if bar.is_valid_actual_ohlc and bar.hfq_high != bar.hfq_low:
                assert (
                    bar.hfq_close is not None
                    and bar.hfq_low is not None
                    and bar.hfq_high is not None
                )
                clv_today = (bar.hfq_close - bar.hfq_low) / (bar.hfq_high - bar.hfq_low)

            # 1. 更新既有 SUPPORT 锚点的当日观察态（P15 先旧锚推进）
            sym_anchors = anchors_by_sym.setdefault(code, [])
            prior_obs_snapshot: list[D1SupportObservation] = []
            curr_obs_snapshot: list[D1SupportObservation] = []
            for anc in sym_anchors:
                if anc.relation != "SUPPORT":
                    continue
                p_obs = obs_by_id.get(anc.anchor_id)
                if p_obs is not None:
                    prior_obs_snapshot.append(p_obs)
                if p_obs is not None and p_obs.ordinal == ord_t - 1:
                    new_obs = observe_support_anchor(
                        anc,
                        today=bar,
                        prior=p_obs,
                        atr_previous=atr_prev,
                        clv=clv_today,
                    )
                    obs_by_id[anc.anchor_id] = new_obs
                    curr_obs_snapshot.append(new_obs)
                elif (
                    p_obs is not None
                    and p_obs.ordinal < ord_t - 1
                    and p_obs.state != "BROKEN"
                ):
                    # 发生会话断档：显式推进为 STALE/UNKNOWN，绝不静默冻结旧态
                    stale_obs = replace(
                        p_obs,
                        ordinal=ord_t,
                        obs_date=td,
                        state="UNKNOWN",
                        acceptance="UNKNOWN",
                        freshness="STALE",
                        breach_streak=0,
                        acceptance_streak=0,
                        separated_sessions=0,
                        retest_qualified=False,
                        reason="SUPPORT_OBS_SESSION_GAP",
                    )
                    obs_by_id[anc.anchor_id] = stale_obs
                    curr_obs_snapshot.append(stale_obs)
                elif p_obs is None and ord_t == anc.test_from_ordinal:
                    new_obs = observe_support_anchor(
                        anc, today=bar, prior=None, atr_previous=atr_prev, clv=clv_today
                    )
                    obs_by_id[anc.anchor_id] = new_obs
                    curr_obs_snapshot.append(new_obs)

            # 2. 构造 t-1 合法 FORMAL 父上下文（供 STRONG_PULLBACK 与 TREND_CONTINUE）
            prior_eps = d2_by_sym.get(code, [])
            formal_parents: list[FormalParentContext] = []
            has_unknown_formal_parent = any(
                bool(pep.episode_id)
                and pep.episode_class == "FORMAL"
                and pep.exit_ordinal is None
                and pep.validity != "VALID"
                for pep in prior_eps
            )
            for pep in prior_eps:
                if (
                    pep.episode_id
                    and pep.episode_class == "FORMAL"
                    and pep.exit_ordinal is None
                    and pep.validity == "VALID"
                ):
                    sup_id = pep.linked_anchor_id
                    sup_lower: Fraction | None = None
                    sup_valid = "NOT_APPLICABLE"
                    if sup_id:
                        matched_anc = next(
                            (a for a in sym_anchors if a.anchor_id == sup_id), None
                        )
                        matched_obs = obs_by_id.get(sup_id)
                        if matched_obs is not None and matched_obs.state == "BROKEN":
                            sup_valid = "FALSE"
                        elif (
                            matched_anc is None
                            or matched_obs is None
                            or matched_obs.state == "UNKNOWN"
                        ):
                            sup_valid = "UNKNOWN"
                        else:
                            sup_lower = matched_anc.lower_bound
                            sup_valid = "TRUE"
                    formal_parents.append(
                        FormalParentContext(
                            episode_id=pep.episode_id,
                            ts_code=code,
                            scenario=pep.scenario,
                            birth_ordinal=pep.birth_ordinal or 0,
                            prior_peak=pep.peak,
                            support_anchor_id=sup_id,
                            support_lower=sup_lower,
                            support_valid_state=sup_valid,
                        )
                    )

            # 原始 LOO 确认三态（严禁读当日板块 D2）
            loo_conf_num = loo_r.get("sw_l2_loo_confirmed_raw")
            if loo_conf_num is None:
                loo_states: list[str] | None = None
            else:
                loo_states = ["TRUE" if float(loo_conf_num) >= 1.0 else "FALSE"]

            # --- Step B: D0 四场景评估 ---
            lc_res = evaluate_launch_confirm(
                ts_code=code, target_date=td, bars=win_bars, common_gates=common_gates
            )
            rt_res = evaluate_recovery_turn(
                ts_code=code,
                target_date=td,
                bars=win_bars,
                rps5_delta3=rps5_d3,
                common_gates=common_gates,
            )
            pb_res = evaluate_strong_pullback(
                ts_code=code,
                target_date=td,
                bars=win_bars,
                parents=formal_parents,
                prior_lineage_unknown=has_unknown_formal_parent,
                common_gates=common_gates,
            )
            tc_res = evaluate_trend_continue(
                ts_code=code,
                target_date=td,
                bars=win_bars,
                parents=formal_parents,
                prior_lineage_unknown=has_unknown_formal_parent,
                common_gates=common_gates,
                core_ma_slope20_atr=ma_slope20_atr,
                core_prior_high20=core_ph20,
                rps20=rps20_val,
                loo_confirmed_raw_states=loo_states,
            )
            all_admitted: list[D0AdmittedEvent] = [
                *lc_res.admitted_events,
                *rt_res.admitted_events,
                *pb_res.admitted_events,
                *tc_res.admitted_events,
            ]
            hit_scenarios = [
                res.scenario
                for res in (lc_res, rt_res, pb_res, tc_res)
                if res.raw_state == "TRUE"
            ]
            d0_signal_str = "|".join(hit_scenarios) if hit_scenarios else None

            # --- Step C: D1 十类结构锚生成 ---
            # P0-12：倒序有界回溯最多取 20 根前态 ACTUAL 与 5 根含当日 ACTUAL，彻底消除 O(N×T²) 前缀全扫
            prior20_rev: list[D0BarRow] = []
            for k in range(b_idx - 1, -1, -1):
                bk = blist[k]
                if bk.bar_state == "ACTUAL":
                    prior20_rev.append(bk)
                    if len(prior20_rev) == 20:
                        break
            prior20_act = tuple(reversed(prior20_rev)) if len(prior20_rev) == 20 else ()
            prev_act = prior20_rev[0] if prior20_rev else None
            pivot5_rev: list[D0BarRow] = []
            for k in range(b_idx, -1, -1):
                bk = blist[k]
                if bk.bar_state == "ACTUAL":
                    pivot5_rev.append(bk)
                    if len(pivot5_rev) == 5:
                        break
            pivot5_act = tuple(reversed(pivot5_rev)) if len(pivot5_rev) == 5 else ()
            prev_pf_r = pf_meta.get((code, prev_td), {}) if prev_td is not None else {}
            slope_prev = to_fraction(prev_pf_r.get("d0_ols20_slope"))

            new_anchors_today: list[D1Anchor] = []
            for a_type in (
                "IMPULSE_BODY",
                "IMPULSE_LOW",
                "BREAKOUT_PLATFORM",
                "PIVOT_LOW",
                "PIVOT_HIGH",
                "GAP_ZONE",
            ):
                anc, st_rc = generate_d1_anchor(
                    a_type,
                    ts_code=code,
                    today=bar,
                    next_session_date=next_td,
                    statuses_by_ordinal=statuses,
                    atr_previous=atr_prev,
                    atr_today=atr_today,
                    clv=clv_today,
                    amount_ratio20=amr20,
                    rel_market_1=rel_mkt1,
                    prior_high20=core_ph20,
                    pivot5_actual_bars=pivot5_act,
                    prev_actual_bar=prev_act,
                )
                if anc is not None and st_rc == "CREATED":
                    new_anchors_today.append(anc)

            for r_type in ("RANGE_FLOOR", "RANGE_CEILING"):
                anc, st_rc = generate_d1_anchor(
                    r_type,
                    ts_code=code,
                    today=bar,
                    next_session_date=next_td,
                    statuses_by_ordinal=statuses,
                    atr_previous=atr_prev,
                    slope_previous=slope_prev,
                    prior20_actual_bars=prior20_act,
                    previous_range_anchor=prior_range_anchor_by_sym.get((code, r_type)),
                    prior_range_qualified=prior_range_qual_by_sym.get(
                        (code, r_type), False
                    ),
                )
                prior_range_qual_by_sym[(code, r_type)] = anc is not None
                if anc is not None:
                    prior_range_anchor_by_sym[(code, r_type)] = anc
                    if st_rc == "CREATED":
                        new_anchors_today.append(anc)

            # DYNAMIC_MA5 / DYNAMIC_MA20 仅由已准入事件生成
            for ev in all_admitted:
                if ev.failure_line.source_ref == "T0_MA5":
                    anc, st_rc = generate_d1_anchor(
                        "DYNAMIC_MA5",
                        ts_code=code,
                        today=bar,
                        next_session_date=next_td,
                        statuses_by_ordinal=statuses,
                        ma5=ev.failure_line.value,
                        source_event=ev,
                    )
                    if anc is not None and st_rc == "CREATED":
                        new_anchors_today.append(anc)
                elif ev.failure_line.source_ref in {"T0_MA20", "T0_MA20_FALLBACK"}:
                    anc, st_rc = generate_d1_anchor(
                        "DYNAMIC_MA20",
                        ts_code=code,
                        today=bar,
                        next_session_date=next_td,
                        statuses_by_ordinal=statuses,
                        ma20=ev.failure_line.value,
                        source_event=ev,
                    )
                    if anc is not None and st_rc == "CREATED":
                        new_anchors_today.append(anc)

            existing_anc_ids = {a.anchor_id for a in sym_anchors}
            for anc in new_anchors_today:
                if anc.anchor_id not in existing_anc_ids:
                    sym_anchors.append(anc)
                    existing_anc_ids.add(anc.anchor_id)
                    if anc.relation == "SUPPORT":
                        init_obs = observe_support_anchor(
                            anc,
                            today=bar,
                            prior=None,
                            atr_previous=atr_prev,
                            clv=clv_today,
                        )
                        obs_by_id[anc.anchor_id] = init_obs
                        curr_obs_snapshot.append(init_obs)

            # --- Step D: D2 P16 两遍归约（严禁读 P17 风险） ---
            is_seed_flag = ext_r.get("is_seed")
            ma_bull_flag = ext_r.get("ma_bull")
            seed_q = (
                "TRUE"
                if is_seed_flag is True
                else "FALSE"
                if is_seed_flag is False
                else "UNKNOWN"
            )
            prewatch_q = (
                "TRUE"
                if (seed_q == "TRUE" and rps20_val is not None and rps20_val >= 75)
                else "FALSE"
                if (seed_q == "FALSE" or (rps20_val is not None and rps20_val < 75))
                else "UNKNOWN"
            )
            warm_q = (
                "TRUE"
                if (
                    prewatch_q == "TRUE"
                    and ma_bull_flag is True
                    and rps5_d3 is not None
                    and rps5_d3 > 0
                )
                else "FALSE"
                if (
                    prewatch_q == "FALSE"
                    or ma_bull_flag is False
                    or (rps5_d3 is not None and rps5_d3 <= 0)
                )
                else "UNKNOWN"
            )
            confirmed_q = "TRUE" if all_admitted else "FALSE"

            line_breached_map: dict[str, str] = {}
            anchor_broken_map: dict[str, str] = {}
            for pep in prior_eps:
                if not pep.episode_id or pep.exit_ordinal is not None:
                    continue
                if pep.episode_class == "FORMAL":
                    if pep.birth_ordinal is None:
                        line_breached_map[pep.episode_id] = "UNKNOWN"
                    else:
                        eff_ord = pep.birth_ordinal + 1
                        line_breached_map[pep.episode_id] = failure_line_breached(
                            close=bar.hfq_close if bar.is_valid_actual_close else None,
                            line_value=pep.invalidation_line,
                            ordinal=ord_t,
                            effective_ordinal=eff_ord,
                        )
                    if pep.linked_anchor_id:
                        l_obs = obs_by_id.get(pep.linked_anchor_id)
                        if l_obs is None:
                            anchor_broken_map[pep.episode_id] = "UNKNOWN"
                        elif l_obs.state == "BROKEN":
                            anchor_broken_map[pep.episode_id] = "TRUE"
                        elif l_obs.state == "UNKNOWN":
                            anchor_broken_map[pep.episode_id] = "UNKNOWN"
                        else:
                            anchor_broken_map[pep.episode_id] = "FALSE"

            base_d2_day = D2DayInput(
                ts_code=code,
                entity_type="STOCK",
                trade_date=td,
                ordinal=ord_t,
                qualifications={
                    "SEED": seed_q,
                    "PREWATCH": prewatch_q,
                    "WARM": warm_q,
                    "CONFIRMED": confirmed_q,
                },
                actual_state=actual_gate,
                damage_state=dmg_st,
                extension=extension,
                metric=rps5_d3,
                frozen_failure_state="NOT_APPLICABLE",
                linked_hard_breach_state="NOT_APPLICABLE",
                followup_complete_state="FALSE",
                input_ref=f"{code}:{td.isoformat()}",
            )
            curr_d2_states, _ = advance_stock_d2_two_pass(
                prior_states=prior_eps,
                base_day=base_d2_day,
                bar=bar,
                admitted_events=all_admitted,
                line_breached_by_ep=line_breached_map,
                anchor_broken_by_ep=anchor_broken_map,
                rules=rules,
            )
            d2_by_sym[code] = curr_d2_states
            all_d2_output.extend(curr_d2_states)

            prim_id, prim_qual, _ = select_primary_episode(curr_d2_states)
            primary_ids_by_day_sym[(td, code)] = prim_id
            prim_st = (
                next((s for s in curr_d2_states if s.episode_id == prim_id), None)
                if prim_id
                else None
            )

            # --- Step E: P17 五维量价风险 R2（独立于基本面五灯，绝不反馈 P16） ---
            prev_bar = blist[b_idx - 1] if b_idx >= 1 else None
            prev_lim_r = (
                lim_meta.get((code, prev_td), {}) if prev_td is not None else {}
            )
            prev_pf_ma20 = to_fraction(prev_pf_r.get("hfq_ma20"), positive=True)
            curr_pf_ma20 = to_fraction(pf_r.get("hfq_ma20"), positive=True)

            acute = evaluate_acute_shock(
                bar_state=bar.bar_state,
                raw_open=to_fraction(pf_r.get("raw_open"), positive=True),
                raw_high=to_fraction(pf_r.get("raw_high"), positive=True),
                raw_low=to_fraction(pf_r.get("raw_low"), positive=True),
                raw_close=to_fraction(pf_r.get("raw_close"), positive=True),
                raw_preclose=to_fraction(pf_r.get("raw_pre_close"), positive=True),
                limit_pct=to_fraction(lim_r.get("limit_pct"), positive=True),
                limit_status=lim_r.get("limit_regime_status"),
                limit_quality="OBSERVED"
                if lim_r.get("limit_regime_status") == "ASSESSABLE"
                else None,
                close_limit_up=lim_r.get("is_limit_up"),
                close_limit_down=lim_r.get("is_limit_down"),
                touched_limit_up=_tri_bool_or(
                    lim_r.get("is_broken_limit_up"), lim_r.get("is_limit_up")
                ),
                prev_session_exists=(prev_bar is not None),
                prev_bar_state=prev_bar.bar_state if prev_bar else None,
                prev_one_word_limit_up=prev_lim_r.get("is_one_word_up"),
                prev_streak_status=prev_lim_r.get("streak_status"),
                prev_streak_days=prev_lim_r.get("streak_days"),
                pos60=pos60_val,
                amount_ratio5=amr5,
                curr_hfq_close=bar.hfq_close,
                curr_hfq_ma20=curr_pf_ma20,
                prev_hfq_close=prev_bar.hfq_close if prev_bar else None,
                prev_hfq_ma20=prev_pf_ma20,
                prev_raw_high=to_fraction(prev_pf_r.get("raw_high"), positive=True),
                prev_raw_low=to_fraction(prev_pf_r.get("raw_low"), positive=True),
                raw_volume=to_fraction(pf_r.get("raw_vol"), nonnegative=True),
                raw_amount=bar.raw_amount,
            )
            exposure = evaluate_exposure_flags(
                is_st=is_st,
                bar_state=bar.bar_state,
                prev_session_exists=(prev_bar is not None),
                prev_bar_state=prev_bar.bar_state if prev_bar else None,
                raw_open=to_fraction(pf_r.get("raw_open"), positive=True),
                raw_high=to_fraction(pf_r.get("raw_high"), positive=True),
                raw_close=to_fraction(pf_r.get("raw_close"), positive=True),
                raw_preclose=to_fraction(pf_r.get("raw_pre_close"), positive=True),
                prior20_amount_mean=liq_mean20,
                limit_status=lim_r.get("limit_regime_status"),
            )

            # 若当日无活跃主 episode，但存在当日触发硬失效（INVALIDATED）的 episode，
            # 必须作为 LINKED + invalidated_state="TRUE" 传入 R1 触发 EXTREME！
            inv_today_st = next(
                (
                    s
                    for s in curr_d2_states
                    if s.episode_id is not None
                    and s.exit_ordinal == ord_t
                    and s.validity == "INVALIDATED"
                ),
                None,
            )
            risk_ep_st = (
                prim_st
                if (prim_st is not None and prim_st.episode_id is not None)
                else inv_today_st
            )
            if risk_ep_st is not None and risk_ep_st.episode_id is not None:
                struct_app = "LINKED"
                inv_st = (
                    "TRUE"
                    if risk_ep_st.validity == "INVALIDATED"
                    else "FALSE"
                    if risk_ep_st.validity == "VALID"
                    else "UNKNOWN"
                )
                if risk_ep_st.linked_anchor_id:
                    sup_app = "LINKED"
                    l_obs = obs_by_id.get(risk_ep_st.linked_anchor_id)
                    sh_st = (
                        "UNKNOWN"
                        if l_obs is None or l_obs.state == "UNKNOWN"
                        else "TRUE"
                        if l_obs.state == "BREACHED_SHALLOW"
                        else "FALSE"
                    )
                else:
                    sup_app = "ABSENT"
                    sh_st = "NOT_APPLICABLE"
            elif prim_qual == "UNKNOWN_DATA":
                struct_app = "UNKNOWN"
                sup_app = "UNKNOWN"
                inv_st = "UNKNOWN"
                sh_st = "UNKNOWN"
            else:
                struct_app = "ABSENT"
                sup_app = "ABSENT"
                inv_st = "NOT_APPLICABLE"
                sh_st = "NOT_APPLICABLE"

            risk_res = compose_stock_risk_r2(
                damage_state=dmg_st,
                extension=extension,
                structure_applicability=struct_app,
                support_applicability=sup_app,
                invalidated_state=inv_st,
                shallow_breach_state=sh_st,
                acute_shock=acute,
            )

            # --- Step F: Priority V1 + ImprovementAge + Near-Miss ---
            support_anchors = [a for a in sym_anchors if a.relation == "SUPPORT"]
            active_support_obs = [
                obs_by_id[a.anchor_id]
                for a in support_anchors
                if a.anchor_id in obs_by_id
            ]
            support_scope_complete = len(active_support_obs) == len(support_anchors)
            struct_rk, struct_lbl = resolve_structure_rank(
                active_support_obs, scope_complete=support_scope_complete
            )

            # 检测已存在锚 rank 上升
            prior_obs_map = {o.anchor_id: o for o in prior_obs_snapshot}
            anc_improved = False
            for co in curr_obs_snapshot:
                po = prior_obs_map.get(co.anchor_id)
                if po is None:
                    continue
                pr_r = support_observation_to_structure_rank(po)
                cr_r = support_observation_to_structure_rank(co)
                if pr_r is not None and cr_r is not None and pr_r >= 0 and cr_r > pr_r:
                    anc_improved = True
                    break

            prior_imp_ord = (
                date_to_ord.get(prim_st.last_improve_date)
                if (prim_st is not None and prim_st.last_improve_date is not None)
                else None
            )
            imp_age = resolve_episode_improvement_age(
                current_ordinal=ord_t,
                primary_quality=prim_qual,
                current_state=prim_st,
                prior_last_improve_ordinal=prior_imp_ord,
                prior_history_complete=not (
                    prim_st.is_left_censored if prim_st else False
                ),
                existing_anchor_rank_improved=anc_improved,
            )

            elig_for_prio = (
                prim_st.effective_eligibility if prim_st is not None else "FALSE"
            )
            bkt_for_prio = prim_st.effective_bucket if prim_st is not None else None
            prio_res = evaluate_stock_priority(
                ts_code=code,
                eligibility_state=elig_for_prio,
                effective_bucket=bkt_for_prio,
                risk=risk_res,
                rps5_delta3_pp=rps5_d3,
                rps20=rps20_val,
                structure_rank=struct_rk,
                structure_label=struct_lbl,
                improvement_age=imp_age,
                prior20_amount_mean=liq_mean20,
            )
            day_priority_results[code] = prio_res

            # Near-Miss 路径（覆盖四场景：LAUNCH_CONFIRM / RECOVERY_TURN / STRONG_PULLBACK / TREND_CONTINUE）
            nm_paths: list[NearMissPathInput] = []
            for sc_res in (lc_res, rt_res):
                if sc_res.raw_state != "FALSE":
                    continue
                hard_g = tuple(
                    p.state for p in sc_res.predicates.values() if p.soft_kind is None
                )
                soft_p = tuple(
                    SoftPredicateCheck(
                        predicate_id=k,
                        soft_kind=p.soft_kind,
                        actual=p.value,
                        threshold=p.threshold,
                        operator=p.operator or ">=",
                        atr_today=atr_today,
                    )
                    for k, p in sc_res.predicates.items()
                    if p.soft_kind is not None
                )
                nm_paths.append(
                    NearMissPathInput(
                        trade_date=td,
                        ts_code=code,
                        scenario=sc_res.scenario,
                        path_id=f"{sc_res.scenario}:DEFAULT",
                        parent_episode_id=None,
                        peak_id=None,
                        common_safety_gates=common_gates,
                        hard_gates=hard_g,
                        raw_matched=sc_res.raw_state,
                        soft_predicates=soft_p,
                        emergence_rank=prio_res.emergence_rank,
                        rps5_delta3_pp=rps5_d3,
                    )
                )
            for sc_res in (pb_res, tc_res):
                for p_det in sc_res.parent_details:
                    if p_det.get("raw_state") != "FALSE":
                        continue
                    p_preds = p_det.get("predicates") or {}
                    hard_g = tuple(
                        p.state for p in p_preds.values() if p.soft_kind is None
                    )
                    soft_p = tuple(
                        SoftPredicateCheck(
                            predicate_id=k,
                            soft_kind=p.soft_kind,
                            actual=p.value,
                            threshold=p.threshold,
                            operator=p.operator or ">=",
                            atr_today=atr_today,
                        )
                        for k, p in p_preds.items()
                        if p.soft_kind is not None
                    )
                    if not soft_p:
                        continue
                    pe_id = p_det.get("parent_episode_id")
                    pk_id = p_det.get("peak_event_id")
                    path_suffix = (
                        f"{pe_id}:{pk_id}" if pk_id else str(pe_id or "DEFAULT")
                    )
                    nm_paths.append(
                        NearMissPathInput(
                            trade_date=td,
                            ts_code=code,
                            scenario=sc_res.scenario,
                            path_id=f"{sc_res.scenario}:{path_suffix}",
                            parent_episode_id=str(pe_id) if pe_id is not None else None,
                            peak_id=str(pk_id) if pk_id is not None else None,
                            common_safety_gates=common_gates,
                            hard_gates=hard_g,
                            raw_matched="FALSE",
                            soft_predicates=soft_p,
                            emergence_rank=prio_res.emergence_rank,
                            rps5_delta3_pp=rps5_d3,
                        )
                    )
            if nm_paths:
                all_near_miss_records.extend(evaluate_near_miss_paths(nm_paths))

            active_cnt = sum(
                1
                for s in curr_d2_states
                if s.episode_id
                and s.exit_ordinal is None
                and s.tracking in {"ACTIVE", "PAUSED"}
            )
            day_context[code] = {
                "d0_signal": d0_signal_str,
                "d1_structure": struct_lbl,
                "d2_state": prim_st.display_maturity if prim_st else "NONE",
                "active_d2_episode_count": active_cnt,
                "risk": risk_res,
                "exposure": exposure,
                "imp_age": imp_age,
                "curr_d2_states": curr_d2_states,
                "prim_st": prim_st,
                "prim_id": prim_id,
                "is_first_obs": (code not in prior_risk_by_sym and not prior_eps),
            }

        # --- Step G: 当日全市场 Priority V1 排名（1..N）与 Radar 事件生成 ---
        rankable_codes = [
            c
            for c, p in day_priority_results.items()
            if p.status == "RANKABLE" and p.sort_key is not None
        ]
        rankable_codes.sort(key=lambda c: day_priority_results[c].sort_key)  # type: ignore[arg-type, return-value]
        rank_map = {code: idx + 1 for idx, code in enumerate(rankable_codes)}

        for code, ctx in day_context.items():
            risk_r: StockRiskResult = ctx["risk"]
            imp_a: ImprovementAge = ctx["imp_age"]
            p_rank = rank_map.get(code)
            cs_patch_rows.append(
                {
                    "trade_date": td,
                    "ts_code": code,
                    "_d0_signal": ctx["d0_signal"],
                    "_d1_structure": ctx["d1_structure"],
                    "_d2_state": ctx["d2_state"],
                    "_active_d2_episode_count": ctx["active_d2_episode_count"],
                    "_risk_lower_bound": float(RISK_RANKS[risk_r.lower_bound]),
                    "_risk_upper_bound": float(RISK_RANKS[risk_r.upper_bound]),
                    "_improvement_age_status": imp_a.status,
                    "_improvement_age_sessions": imp_a.age_sessions,
                    "_priority_v1_rank": p_rank,
                }
            )
            radar_evs = generate_stock_radar_events_for_day(
                trade_date=td,
                ts_code=code,
                all_current_states=ctx["curr_d2_states"],
                primary_state=ctx["prim_st"],
                prior_primary_id=prior_primary_id_by_sym.get(code),
                current_primary_id=ctx["prim_id"],
                current_risk=risk_r,
                prior_risk=prior_risk_by_sym.get(code),
                exposure=ctx["exposure"],
                priority_result=day_priority_results[code],
                priority_rank=p_rank,
                is_first_observation=ctx["is_first_obs"],
            )
            all_radar_records.extend(radar_evs)
            prior_risk_by_sym[code] = risk_r
            prior_primary_id_by_sym[code] = ctx["prim_id"]

    # 4. 组装四张派生表并回填 daily_cross_section
    all_anchors_flat = [a for alist in anchors_by_sym.values() for a in alist]
    d1_df = anchors_to_polars_df(all_anchors_flat, obs_by_id)
    d2_df = d2_states_to_polars_df(all_d2_output, primary_ids_by_day_sym)

    if all_radar_records:
        radar_df = sanitize_df(
            pl.DataFrame(
                [
                    {
                        "trade_date": r.trade_date,
                        "entity_type": r.entity_type,
                        "entity_id": r.entity_id,
                        "event_type": r.event_type,
                        "episode_id": r.episode_id or "",
                        "event_id": r.event_id,
                        "scenario": r.scenario,
                        "is_primary_event": r.is_primary_event,
                        "priority_group": r.priority_group,
                        "priority_rank": r.priority_rank,
                        "why_now": r.why_now,
                        "waiting_for": r.waiting_for,
                        "invalid_if": r.invalid_if,
                        "annotations": ",".join(r.annotations),
                        "risk_level": r.risk_level,
                        "risk_lower_bound": r.risk_lower_bound,
                        "risk_upper_bound": r.risk_upper_bound,
                        "risk_primary_reason": r.risk_primary_reason,
                        "exposure_flags": ",".join(r.exposure_flags),
                        "exposure_quality": r.exposure_quality,
                    }
                    for r in all_radar_records
                ],
                infer_schema_length=None,
            ),
            "stock_radar_events",
        )
    else:
        radar_df = create_empty_polars_df("stock_radar_events")

    if all_near_miss_records:
        nm_df = sanitize_df(
            pl.DataFrame(
                [
                    {
                        "trade_date": n.trade_date,
                        "ts_code": n.ts_code,
                        "scenario": n.scenario,
                        "path_id": n.path_id,
                        "parent_episode_id": n.parent_episode_id,
                        "peak_id": n.peak_id,
                        "failed_predicate_id": n.failed_predicate_id,
                        "soft_kind": n.soft_kind,
                        "actual_value": float(n.actual_value),
                        "threshold_value": float(n.threshold_value),
                        "operator": n.operator,
                        "distance": float(n.distance),
                        "tolerance": float(n.tolerance),
                        "normalized_distance": float(n.normalized_distance),
                        "emergence_rank": n.emergence_rank,
                        "rps5_delta3_pp": float(n.rps5_delta3_pp)
                        if n.rps5_delta3_pp is not None
                        else None,
                    }
                    for n in all_near_miss_records
                ],
                infer_schema_length=None,
            ),
            "stock_near_miss",
        )
    else:
        nm_df = create_empty_polars_df("stock_near_miss")

    updated_cs = sanitize_df(cross_section_df, "daily_cross_section")
    if cs_patch_rows:
        patch_df = pl.DataFrame(
            cs_patch_rows,
            schema_overrides={
                "trade_date": pl.Date,
                "ts_code": pl.String,
                "_d0_signal": pl.String,
                "_d1_structure": pl.String,
                "_d2_state": pl.String,
                "_active_d2_episode_count": pl.Int32,
                "_risk_lower_bound": pl.Float64,
                "_risk_upper_bound": pl.Float64,
                "_improvement_age_status": pl.String,
                "_improvement_age_sessions": pl.Int32,
                "_priority_v1_rank": pl.Int32,
            },
        ).with_columns(
            [
                pl.col("ts_code").cast(pl.String),
                pl.lit(True).alias("_cs_patched"),
            ]
        )
        updated_cs = (
            updated_cs.with_columns(pl.col("ts_code").cast(pl.String))
            .join(patch_df, on=["trade_date", "ts_code"], how="left")
            .with_columns(
                [
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_d0_signal").cast(pl.String))
                    .otherwise(pl.col("d0_signal").cast(pl.String))
                    .alias("d0_signal"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_d1_structure").cast(pl.String))
                    .otherwise(pl.col("d1_structure").cast(pl.String))
                    .alias("d1_structure"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_d2_state").cast(pl.String))
                    .otherwise(pl.col("d2_state").cast(pl.String))
                    .alias("d2_state"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_active_d2_episode_count"))
                    .otherwise(pl.col("active_d2_episode_count"))
                    .alias("active_d2_episode_count"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_risk_lower_bound"))
                    .otherwise(pl.col("risk_lower_bound"))
                    .alias("risk_lower_bound"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_risk_upper_bound"))
                    .otherwise(pl.col("risk_upper_bound"))
                    .alias("risk_upper_bound"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_improvement_age_status").cast(pl.String))
                    .otherwise(pl.col("improvement_age_status").cast(pl.String))
                    .alias("improvement_age_status"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_improvement_age_sessions"))
                    .otherwise(pl.col("improvement_age_sessions"))
                    .alias("improvement_age_sessions"),
                    pl.when(pl.col("_cs_patched").fill_null(False))
                    .then(pl.col("_priority_v1_rank"))
                    .otherwise(pl.col("priority_v1_rank"))
                    .alias("priority_v1_rank"),
                ]
            )
            .drop(
                [
                    "_cs_patched",
                    "_d0_signal",
                    "_d1_structure",
                    "_d2_state",
                    "_active_d2_episode_count",
                    "_risk_lower_bound",
                    "_risk_upper_bound",
                    "_improvement_age_status",
                    "_improvement_age_sessions",
                    "_priority_v1_rank",
                ]
            )
        )
        updated_cs = sanitize_df(updated_cs, "daily_cross_section")

    return updated_cs, d1_df, d2_df, radar_df, nm_df


__all__ = [
    "ACUTE_LEVELS",
    "ACUTE_REASON_ENUM",
    "EXPOSURE_FLAG_ENUM",
    "NEAR_MISS_CONTRACT",
    "NEAR_MISS_TOLERANCES",
    "PRIORITY_CONTRACT",
    "RADAR_CONTRACT",
    "RADAR_PRIMARY_PRIORITY",
    "RISK_CONTRACT",
    "RISK_LEVELS",
    "RISK_RANKS",
    "AcuteShockResult",
    "ExposureResult",
    "ImprovementAge",
    "NearMissPathInput",
    "NearMissRecord",
    "PriorityResult",
    "RadarEventRecord",
    "SoftPredicateCheck",
    "StockRiskResult",
    "cap_radar_board_events",
    "classify_emergence",
    "compose_stock_risk_r2",
    "evaluate_acute_shock",
    "evaluate_exposure_flags",
    "evaluate_near_miss_paths",
    "evaluate_stock_priority",
    "generate_stock_radar_events_for_day",
    "resolve_episode_improvement_age",
    "resolve_structure_rank",
    "run_d0_d1_d2_risk_priority_pipeline",
    "support_observation_to_structure_rank",
]
