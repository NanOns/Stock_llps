"""Tushare Pro V2 工作项 16：D1 十类结构锚与窄事件表引擎（无 I/O）。

严格对齐现役旧核（breakout / structure / d1_impulse）合同：
- 十类锚：IMPULSE_BODY、IMPULSE_LOW、BREAKOUT_PLATFORM、PIVOT_LOW、PIVOT_HIGH、
  RANGE_FLOOR、RANGE_CEILING、GAP_ZONE、DYNAMIC_MA5、DYNAMIC_MA20；
- 前态 ATR20[t-1]（IMPULSE_*/RANGE_*/支撑观察）与当期 ATR20[t]（BREAKOUT_PLATFORM）物理分离；
- PIVOT_LOW/HIGH 严格右二确认（5 根 ACTUAL 严格极值，右侧第 2 根可见日创建）；
- 阻力锚（PIVOT_HIGH/RANGE_CEILING）绝不参与支撑观察或加分；
- 动态线观察不修改原失效锚；GAP_ZONE 单独追踪 UNTOUCHED/PARTIAL/FILLED；
- 支持 d1_structure_anchors 窄事件表序列化与跨年/重启前态无损恢复。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from fractions import Fraction
import json
from typing import Any, Mapping, Sequence

import polars as pl

from stock_a.pro_v2.compute.d0_engine import D0AdmittedEvent, D0BarRow, to_fraction
from stock_a.pro_v2.compute.thresholds import (
    D1_BREAKOUT_CLV_MIN,
    D1_IMPULSE_AMR_MIN,
    D1_IMPULSE_CLV_MIN,
    D1_RANGE_SLOPE_MAX,
    D1_RECLAIM_CLV_MIN,
)
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

D1_STRUCTURE_CONTRACT = "PRO_V2_D1_STRUCTURE_R1"

D1_ANCHOR_RELATIONS: dict[str, str] = {
    "IMPULSE_BODY": "SUPPORT",
    "IMPULSE_LOW": "SUPPORT",
    "BREAKOUT_PLATFORM": "SUPPORT",
    "PIVOT_LOW": "SUPPORT",
    "PIVOT_HIGH": "RESISTANCE",
    "RANGE_FLOOR": "SUPPORT",
    "RANGE_CEILING": "RESISTANCE",
    "GAP_ZONE": "SUPPORT",
    "DYNAMIC_MA5": "SUPPORT",
    "DYNAMIC_MA20": "SUPPORT",
}

_BREAKOUT_CLV_MIN = D1_BREAKOUT_CLV_MIN
_IMPULSE_CLV_MIN = D1_IMPULSE_CLV_MIN
_IMPULSE_AMR_MIN = D1_IMPULSE_AMR_MIN
_RANGE_SLOPE_MAX = D1_RANGE_SLOPE_MAX
_RECLAIM_CLV_MIN = D1_RECLAIM_CLV_MIN


def _frac_to_str(val: Fraction | None) -> str | None:
    if val is None:
        return None
    return f"{val.numerator}/{val.denominator}"


def _str_to_frac(raw: Any, *, positive: bool = False) -> Fraction | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        out = Fraction(raw.strip())
    except (ValueError, ZeroDivisionError):
        return None
    if positive and out <= 0:
        return None
    return out


def breakout_price_passes(
    close: Fraction, prior_high20: Fraction, atr_today: Fraction
) -> bool:
    """ALG-29 严格价格突破：C > prior_high20 + 0.1 * ATR20[t]。"""
    return close > prior_high20 + atr_today / 10


def breakout_clv_passes(clv: Fraction) -> bool:
    """ALG-29 非严格 CLV 边界：CLV >= 0.70。"""
    return clv >= _BREAKOUT_CLV_MIN


@dataclass(frozen=True)
class D1Anchor:
    """D1 十类结构锚不变出生契约（静态 HFQ 坐标）。"""

    anchor_id: str
    ts_code: str
    anchor_type: str
    relation: str  # SUPPORT / RESISTANCE
    created_date: date
    created_ordinal: int
    testable_date: date | None
    test_from_ordinal: int
    lower_bound: Fraction
    upper_bound: Fraction
    invalidation_line: Fraction | None
    source_event_id: str
    coordinate_id: str = "STATIC_HFQ"


@dataclass(frozen=True)
class D1SupportObservation:
    """单个 SUPPORT 锚截至某交易日的完整可恢复观察前态（含过程态轨迹与中阳留存）。"""

    anchor_id: str
    ordinal: int
    obs_date: date
    state: str  # IDLE / APPROACHING / TESTING / RETESTING / HELD_TENTATIVE / RECLAIMED / HELD_CONFIRMED / BREACHED_SHALLOW / BROKEN / UNKNOWN
    acceptance: str  # PENDING / NOT_ACCEPTED / ACCEPTED / BROKEN / UNKNOWN
    freshness: str  # FRESH / STALE
    breach_streak: int
    acceptance_streak: int
    test_count: int
    separated_sessions: int
    retest_qualified: bool
    gap_fill_state: str | None = None  # UNTOUCHED / PARTIAL / FILLED (仅 GAP_ZONE)
    accepted_date: date | None = None
    confirmed_date: date | None = None
    invalidated_date: date | None = None
    reason: str | None = None
    impulse_ret_1d: Fraction | None = None
    impulse_ret_3d: Fraction | None = None
    ever_accepted: bool = False
    state_history: tuple[tuple[str, str, str], ...] = ()


def _validate_actual_window(
    bars: Sequence[D0BarRow],
    statuses_by_ordinal: Mapping[int, str],
    count: int,
    endpoint_ordinal: int,
) -> tuple[D0BarRow, ...] | None:
    """严格校验窗口内全部为 ACTUAL 或已证 SUSPENDED，且 ACTUAL 集合恰好等于给定 bars。"""
    rows = tuple(bars)
    if len(rows) != count or rows[-1].ordinal > endpoint_ordinal:
        return None
    ordinals = [b.ordinal for b in rows]
    if ordinals != sorted(set(ordinals)):
        raise ValueError("结构窗口存在重复或逆序")
    for ord_i in range(ordinals[0], endpoint_ordinal + 1):
        st = statuses_by_ordinal.get(ord_i)
        if st not in {"ACTUAL", "SUSPENDED"}:
            return None
    actual_ords = [
        ord_i
        for ord_i in range(ordinals[0], endpoint_ordinal + 1)
        if statuses_by_ordinal.get(ord_i) == "ACTUAL"
    ]
    if actual_ords != ordinals:
        return None
    if not all(b.is_valid_actual_ohlc for b in rows):
        return None
    return rows


def generate_d1_anchor(
    anchor_type: str,
    *,
    ts_code: str,
    today: D0BarRow,
    next_session_date: date | None,
    statuses_by_ordinal: Mapping[int, str],
    atr_previous: Fraction | None = None,
    atr_today: Fraction | None = None,
    clv: Fraction | None = None,
    amount_ratio20: Fraction | None = None,
    rel_market_1: Fraction | None = None,
    prior_high20: Fraction | None = None,
    slope_previous: Fraction | None = None,
    ma5: Fraction | None = None,
    ma20: Fraction | None = None,
    prior20_actual_bars: Sequence[D0BarRow] = (),
    pivot5_actual_bars: Sequence[D0BarRow] = (),
    prev_actual_bar: D0BarRow | None = None,
    source_event: D0AdmittedEvent | None = None,
    previous_range_anchor: D1Anchor | None = None,
    prior_range_qualified: bool | None = None,
    window_ref: str = "",
    coordinate_id: str = "STATIC_HFQ",
) -> tuple[D1Anchor | None, str]:
    """P15 十类结构唯一生成入口，返回 (D1Anchor | None, status_reason)。"""
    if anchor_type not in D1_ANCHOR_RELATIONS:
        raise ValueError(f"未注册的 D1 结构类型: {anchor_type!r}")
    if today.bar_state == "SUSPENDED":
        return None, "NO_ACTUAL_BAR"
    if today.bar_state != "ACTUAL" or not today.is_valid_actual_ohlc:
        return None, f"PRICE_UNKNOWN_{today.bar_state}"

    assert (
        today.hfq_open is not None
        and today.hfq_high is not None
        and today.hfq_low is not None
        and today.hfq_close is not None
    )
    o, h, l, c = today.hfq_open, today.hfq_high, today.hfq_low, today.hfq_close
    ordinal = today.ordinal
    bounds: tuple[Fraction, Fraction] | None = None
    invalidation_line: Fraction | None = None

    if anchor_type in {"IMPULSE_BODY", "IMPULSE_LOW"}:
        if atr_previous is not None and atr_previous < 0:
            raise ValueError("atr_previous 不能为负")
        if atr_previous == 0:
            return None, "ZERO_ATR"
        if any(v is None for v in (atr_previous, clv, amount_ratio20, rel_market_1)):
            return None, "STRUCTURE_INPUT_UNKNOWN"
        assert (
            atr_previous is not None
            and clv is not None
            and amount_ratio20 is not None
            and rel_market_1 is not None
        )
        if (
            c - o >= atr_previous
            and h - l >= atr_previous
            and clv >= _IMPULSE_CLV_MIN
            and amount_ratio20 >= _IMPULSE_AMR_MIN
            and rel_market_1 > 0
        ):
            bounds = (o, (o + c) / 2) if anchor_type == "IMPULSE_BODY" else (l, l)
        else:
            return None, "STRUCTURE_PREDICATE_FALSE"

    elif anchor_type == "BREAKOUT_PLATFORM":
        if atr_today is not None and atr_today < 0:
            raise ValueError("atr_today 不能为负")
        if atr_today == 0:
            return None, "ZERO_ATR"
        if (
            prior_high20 is None
            or prior_high20 <= 0
            or atr_today is None
            or clv is None
        ):
            return None, "STRUCTURE_INPUT_UNKNOWN"
        if breakout_price_passes(c, prior_high20, atr_today) and breakout_clv_passes(
            clv
        ):
            bounds = (prior_high20, prior_high20)
        else:
            return None, "STRUCTURE_PREDICATE_FALSE"

    elif anchor_type in {"PIVOT_LOW", "PIVOT_HIGH"}:
        rows = _validate_actual_window(
            pivot5_actual_bars, statuses_by_ordinal, 5, ordinal
        )
        if rows is None or rows[-1].ordinal != ordinal:
            return None, "PIVOT_RIGHT_CONFIRMATION_OR_WINDOW_UNKNOWN"
        if anchor_type == "PIVOT_LOW":
            center = rows[2].hfq_low
            others = [rows[idx].hfq_low for idx in (0, 1, 3, 4)]
            assert center is not None and all(v is not None for v in others)
            if center < min(v for v in others if v is not None):
                bounds = (center, center)
            else:
                return None, "STRUCTURE_PREDICATE_FALSE"
        else:
            center = rows[2].hfq_high
            others = [rows[idx].hfq_high for idx in (0, 1, 3, 4)]
            assert center is not None and all(v is not None for v in others)
            if center > max(v for v in others if v is not None):
                bounds = (center, center)
            else:
                return None, "STRUCTURE_PREDICATE_FALSE"

    elif anchor_type in {"RANGE_FLOOR", "RANGE_CEILING"}:
        if atr_previous is not None and atr_previous < 0:
            raise ValueError("atr_previous 不能为负")
        if atr_previous == 0:
            return None, "ZERO_ATR"
        if atr_previous is None or slope_previous is None:
            return None, "STRUCTURE_INPUT_UNKNOWN"
        rows = _validate_actual_window(
            prior20_actual_bars, statuses_by_ordinal, 20, ordinal - 1
        )
        if rows is None:
            return None, "RANGE_PRIOR_WINDOW_UNKNOWN"
        r_low = min(b.hfq_low for b in rows if b.hfq_low is not None)
        r_high = max(b.hfq_high for b in rows if b.hfq_high is not None)
        if (
            r_high - r_low <= 4 * atr_previous
            and abs(slope_previous) <= _RANGE_SLOPE_MAX
        ):
            lvl = r_low if anchor_type == "RANGE_FLOOR" else r_high
            bounds = (lvl, lvl)
            if (
                previous_range_anchor is not None
                and prior_range_qualified is True
                and (
                    previous_range_anchor.lower_bound,
                    previous_range_anchor.upper_bound,
                )
                == bounds
            ):
                return previous_range_anchor, "RANGE_DEDUP_REUSED"
        else:
            return None, "STRUCTURE_PREDICATE_FALSE"

    elif anchor_type == "GAP_ZONE":
        if prev_actual_bar is None:
            return None, "GAP_STATUS_OR_ENDPOINT_UNKNOWN"
        rows = _validate_actual_window(
            (prev_actual_bar, today), statuses_by_ordinal, 2, ordinal
        )
        if rows is None:
            return None, "GAP_STATUS_OR_ENDPOINT_UNKNOWN"
        prev_high = rows[0].hfq_high
        assert prev_high is not None
        if l > prev_high:
            bounds = (prev_high, l)
        else:
            return None, "STRUCTURE_PREDICATE_FALSE"

    else:
        # DYNAMIC_MA5 / DYNAMIC_MA20
        allowed_refs = {
            "DYNAMIC_MA5": {"T0_MA5"},
            "DYNAMIC_MA20": {"T0_MA20", "T0_MA20_FALLBACK"},
        }
        ma_val = ma5 if anchor_type == "DYNAMIC_MA5" else ma20
        if ma_val is None or ma_val <= 0:
            return None, "STRUCTURE_INPUT_UNKNOWN"
        if source_event is None:
            return None, "NO_REGISTERED_MA_SOURCE_EVENT"
        if (
            source_event.ts_code != ts_code
            or source_event.session_ordinal != ordinal
            or source_event.failure_line.source_ref not in allowed_refs[anchor_type]
            or source_event.failure_line.coordinate_id != coordinate_id
        ):
            raise ValueError("动态 MA 来源事件实体/会话/来源或坐标引用不匹配")
        if ma_val != source_event.failure_line.value:
            raise ValueError("动态 MA 出生值与来源事件冻结线不符")
        bounds = (ma_val, ma_val)
        invalidation_line = source_event.failure_line.value

    assert bounds is not None
    w_ref = window_ref or f"{today.trade_date.isoformat()}:{anchor_type}"
    event_id = (
        source_event.event_id
        if source_event is not None
        else repr((D1_STRUCTURE_CONTRACT, anchor_type, ts_code, ordinal, w_ref, bounds))
    )
    anchor_id = repr(
        (D1_STRUCTURE_CONTRACT, anchor_type, ts_code, event_id, coordinate_id, bounds)
    )
    if invalidation_line is None and D1_ANCHOR_RELATIONS[anchor_type] == "SUPPORT":
        invalidation_line = bounds[0]

    anchor = D1Anchor(
        anchor_id=anchor_id,
        ts_code=ts_code,
        anchor_type=anchor_type,
        relation=D1_ANCHOR_RELATIONS[anchor_type],
        created_date=today.trade_date,
        created_ordinal=ordinal,
        testable_date=next_session_date,
        test_from_ordinal=ordinal + 1,
        lower_bound=bounds[0],
        upper_bound=bounds[1],
        invalidation_line=invalidation_line,
        source_event_id=event_id,
        coordinate_id=coordinate_id,
    )
    return anchor, "CREATED"


def evaluate_gap_fill(
    prior_fill: str, *, low: Fraction | None, lower: Fraction, upper: Fraction
) -> str:
    """日线缺口回补状态机（UNTOUCHED / PARTIAL / FILLED），填补不自动等于收盘硬破。"""
    if prior_fill not in {"UNTOUCHED", "PARTIAL", "FILLED"}:
        raise ValueError(f"缺口前态非法: {prior_fill!r}")
    if not (0 < lower < upper):
        raise ValueError("缺口区间非法")
    if prior_fill == "FILLED":
        return "FILLED"
    if low is None or low <= 0:
        return prior_fill
    if low <= lower:
        return "FILLED"
    if low < upper or prior_fill == "PARTIAL":
        return "PARTIAL"
    return "UNTOUCHED"


def _append_state_history(
    prior_hist: tuple[tuple[str, str, str], ...],
    *,
    obs_date: date,
    state: str,
    acceptance: str,
) -> tuple[tuple[str, str, str], ...]:
    """仅在首次记录或 (state, acceptance) 跃迁时追加过程态轨迹点，兼顾过程回看与紧凑存储。"""
    if prior_hist and prior_hist[-1][1] == state and prior_hist[-1][2] == acceptance:
        return prior_hist
    return (*prior_hist, (obs_date.isoformat(), state, acceptance))


def observe_support_anchor(
    anchor: D1Anchor,
    *,
    today: D0BarRow,
    prior: D1SupportObservation | None,
    atr_previous: Fraction | None,
    clv: Fraction | None,
    dynamic_lower: Fraction | None = None,
    dynamic_upper: Fraction | None = None,
    impulse_close_t0: Fraction | None = None,
) -> D1SupportObservation:
    """逐日推进 SUPPORT 锚点观察状态（阻力锚禁入；动态线观察不改变原锚失效线；自动接通中阳留存）。"""
    if anchor.relation != "SUPPORT":
        raise ValueError("阻力锚不能冒充支撑或股票结构风险")
    t = today.ordinal
    if prior is not None and (
        prior.anchor_id != anchor.anchor_id or prior.ordinal != t - 1
    ):
        raise ValueError("锚观察必须从同锚上一会话重评")
    if prior is None and t > anchor.test_from_ordinal:
        raise ValueError("较旧锚缺少观察前态，不能重置历史计数")

    prior_hist = prior.state_history if prior is not None else ()
    prior_ever_acc = bool(
        (
            prior.ever_accepted
            or prior.acceptance == "ACCEPTED"
            or prior.accepted_date is not None
        )
        if prior is not None
        else False
    )
    imp_r1 = prior.impulse_ret_1d if prior is not None else None
    imp_r3 = prior.impulse_ret_3d if prior is not None else None
    if (
        anchor.anchor_type in {"IMPULSE_BODY", "IMPULSE_LOW"}
        and impulse_close_t0 is not None
        and today.is_valid_actual_close
    ):
        k_off = t - anchor.created_ordinal
        if k_off == 1 and imp_r1 is None:
            r_val, _ = impulse_retention(
                impulse_close_t0, anchor.lower_bound, today.hfq_close
            )
            imp_r1 = r_val
        elif k_off == 3 and imp_r3 is None:
            r_val, _ = impulse_retention(
                impulse_close_t0, anchor.lower_bound, today.hfq_close
            )
            imp_r3 = r_val

    gap_state = (
        prior.gap_fill_state
        if prior is not None
        else ("UNTOUCHED" if anchor.anchor_type == "GAP_ZONE" else None)
    )
    if (
        anchor.anchor_type == "GAP_ZONE"
        and gap_state is not None
        and today.is_valid_actual_ohlc
        and t >= anchor.test_from_ordinal
    ):
        gap_state = evaluate_gap_fill(
            gap_state,
            low=today.hfq_low,
            lower=anchor.lower_bound,
            upper=anchor.upper_bound,
        )

    if prior is not None and prior.state == "BROKEN":
        return replace(
            prior,
            ordinal=t,
            obs_date=today.trade_date,
            freshness="FRESH",
            breach_streak=0,
            acceptance_streak=0,
            separated_sessions=0,
            retest_qualified=False,
            gap_fill_state=gap_state,
            impulse_ret_1d=imp_r1,
            impulse_ret_3d=imp_r3,
            ever_accepted=prior_ever_acc,
            state_history=_append_state_history(
                prior_hist,
                obs_date=today.trade_date,
                state="BROKEN",
                acceptance="BROKEN",
            ),
        )

    tests = prior.test_count if prior is not None else 0
    acc_date = prior.accepted_date if prior is not None else None
    conf_date = prior.confirmed_date if prior is not None else None
    inv_date = prior.invalidated_date if prior is not None else None

    if t < anchor.test_from_ordinal:
        return D1SupportObservation(
            anchor_id=anchor.anchor_id,
            ordinal=t,
            obs_date=today.trade_date,
            state="IDLE",
            acceptance="PENDING",
            freshness="FRESH",
            breach_streak=0,
            acceptance_streak=0,
            test_count=tests,
            separated_sessions=0,
            retest_qualified=False,
            gap_fill_state=gap_state,
            accepted_date=acc_date,
            confirmed_date=conf_date,
            invalidated_date=inv_date,
            impulse_ret_1d=imp_r1,
            impulse_ret_3d=imp_r3,
            ever_accepted=prior_ever_acc,
            state_history=_append_state_history(
                prior_hist,
                obs_date=today.trade_date,
                state="IDLE",
                acceptance="PENDING",
            ),
        )

    if atr_previous is not None and atr_previous < 0:
        raise ValueError("atr_previous 不能为负")
    zero_atr = atr_previous == 0

    lo = dynamic_lower if dynamic_lower is not None else anchor.lower_bound
    hi = dynamic_upper if dynamic_upper is not None else anchor.upper_bound

    if (
        not today.is_valid_actual_ohlc
        or zero_atr
        or atr_previous is None
        or lo is None
        or hi is None
        or lo <= 0
        or hi <= 0
        or lo > hi
        or clv is None
    ):
        return D1SupportObservation(
            anchor_id=anchor.anchor_id,
            ordinal=t,
            obs_date=today.trade_date,
            state="UNKNOWN",
            acceptance="UNKNOWN",
            freshness="STALE",
            breach_streak=0,
            acceptance_streak=0,
            test_count=tests,
            separated_sessions=0,
            retest_qualified=False,
            gap_fill_state=gap_state,
            accepted_date=acc_date,
            confirmed_date=conf_date,
            invalidated_date=inv_date,
            reason="ZERO_ATR" if zero_atr else "SUPPORT_INPUT_UNKNOWN",
            impulse_ret_1d=imp_r1,
            impulse_ret_3d=imp_r3,
            ever_accepted=prior_ever_acc,
            state_history=_append_state_history(
                prior_hist,
                obs_date=today.trade_date,
                state="UNKNOWN",
                acceptance="UNKNOWN",
            ),
        )

    if not (0 <= clv <= 1):
        raise ValueError("CLV 非法")

    assert (
        today.hfq_high is not None
        and today.hfq_low is not None
        and today.hfq_close is not None
    )
    h, l, c = today.hfq_high, today.hfq_low, today.hfq_close
    a = atr_previous

    touch = (h >= lo - a / 4) and (l <= hi + a / 4)
    breach = c < lo - a / 2
    deep = c < lo - Fraction(3, 2) * a

    old_fresh = prior is not None and prior.freshness == "FRESH"
    breach_count = (
        ((prior.breach_streak + 1) if (old_fresh and prior is not None) else 1)
        if breach
        else 0
    )
    acceptance_count = (
        ((prior.acceptance_streak + 1) if (old_fresh and prior is not None) else 1)
        if c >= hi
        else 0
    )
    reclaim = touch and (c >= hi) and (clv >= _RECLAIM_CLV_MIN)
    separated = prior.separated_sessions if (old_fresh and prior is not None) else 0
    qualified = (
        old_fresh and prior is not None and (separated > 0 or prior.retest_qualified)
    )
    if touch and (tests == 0 or separated > 0):
        tests += 1

    old_state = prior.state if prior is not None else "IDLE"
    if deep or breach_count >= 2:
        state = "BROKEN"
    elif breach:
        state = "BREACHED_SHALLOW"
    elif qualified and reclaim:
        state = "HELD_CONFIRMED"
    elif reclaim and old_state in {
        "IDLE",
        "APPROACHING",
        "TESTING",
        "BREACHED_SHALLOW",
        "UNKNOWN",
    }:
        state = "RECLAIMED"
    elif old_state == "RECLAIMED" and c >= hi:
        state = "HELD_TENTATIVE"
    elif (
        touch
        and not reclaim
        and old_state in {"HELD_TENTATIVE", "HELD_CONFIRMED", "RETESTING"}
    ):
        state = "RETESTING"
    elif touch:
        state = "TESTING"
    elif min(abs(c - lo), abs(c - hi)) <= a:
        state = "APPROACHING"
    else:
        state = old_state if old_state != "UNKNOWN" else "IDLE"

    acceptance = (
        "BROKEN"
        if state == "BROKEN"
        else "ACCEPTED"
        if acceptance_count >= 2
        else "PENDING"
        if t < anchor.test_from_ordinal + 1
        else "NOT_ACCEPTED"
    )

    if touch:
        next_separated = 0
        next_qualified = qualified and (not reclaim) and (not breach)
    else:
        next_separated = (separated + 1) if tests > 0 else 0
        next_qualified = False

    if acceptance == "ACCEPTED" and acc_date is None:
        acc_date = today.trade_date
    if state == "HELD_CONFIRMED" and conf_date is None:
        conf_date = today.trade_date
    if state == "BROKEN" and inv_date is None:
        inv_date = today.trade_date

    next_ever_acc = (
        prior_ever_acc or (acceptance == "ACCEPTED") or (acc_date is not None)
    )
    return D1SupportObservation(
        anchor_id=anchor.anchor_id,
        ordinal=t,
        obs_date=today.trade_date,
        state=state,
        acceptance=acceptance,
        freshness="FRESH",
        breach_streak=breach_count,
        acceptance_streak=acceptance_count,
        test_count=tests,
        separated_sessions=next_separated,
        retest_qualified=next_qualified,
        gap_fill_state=gap_state,
        accepted_date=acc_date,
        confirmed_date=conf_date,
        invalidated_date=inv_date,
        reason=None,
        impulse_ret_1d=imp_r1,
        impulse_ret_3d=imp_r3,
        ever_accepted=next_ever_acc,
        state_history=_append_state_history(
            prior_hist,
            obs_date=today.trade_date,
            state=state,
            acceptance=acceptance,
        ),
    )


def impulse_retention(
    close_t0: Fraction | None, base_level: Fraction | None, close_tk: Fraction | None
) -> tuple[Fraction | None, str]:
    """中阳线留存率：(C[t0+k] - base) / (C[t0] - base)，不截断 0..1。"""
    if close_t0 is None or base_level is None or close_tk is None:
        return None, "IMPULSE_RETENTION_INPUT_UNKNOWN"
    if close_t0 <= 0 or base_level <= 0 or close_tk <= 0:
        raise ValueError("价格/基准必须大于 0")
    denom = close_t0 - base_level
    if denom <= 0:
        return None, "NONPOSITIVE_RETENTION_DENOMINATOR"
    return (close_tk - base_level) / denom, "OBSERVED"


def anchors_to_polars_df(
    anchors: Sequence[D1Anchor],
    observations: Mapping[str, D1SupportObservation],
) -> pl.DataFrame:
    """将 D1 锚点与最新观察态序列化为 d1_structure_anchors 窄事件表（含精确有理数边界与过程轨迹）。"""
    if not anchors:
        return create_empty_polars_df("d1_structure_anchors")
    rows: list[dict[str, Any]] = []
    for a in anchors:
        obs = observations.get(a.anchor_id)
        exact_bounds = json.dumps(
            {
                "lo": _frac_to_str(a.lower_bound),
                "hi": _frac_to_str(a.upper_bound),
                "inv": _frac_to_str(a.invalidation_line),
            },
            separators=(",", ":"),
        )
        hist_json = (
            json.dumps(
                [
                    {"d": d_s, "s": st_s, "a": acc_s}
                    for d_s, st_s, acc_s in obs.state_history
                ],
                separators=(",", ":"),
            )
            if (obs is not None and obs.state_history)
            else None
        )
        rows.append(
            {
                "anchor_id": a.anchor_id,
                "ts_code": a.ts_code,
                "anchor_type": a.anchor_type,
                "relation": a.relation,
                "source_event_id": a.source_event_id,
                "created_date": a.created_date,
                "testable_date": a.testable_date,
                "upper_bound": float(a.upper_bound),
                "lower_bound": float(a.lower_bound),
                "invalidation_line": float(a.invalidation_line)
                if a.invalidation_line is not None
                else None,
                "exact_bounds_json": exact_bounds,
                "obs_state": obs.state
                if obs is not None
                else ("RESISTANCE_ONLY" if a.relation == "RESISTANCE" else "IDLE"),
                "obs_acceptance": obs.acceptance
                if obs is not None
                else ("NOT_APPLICABLE" if a.relation == "RESISTANCE" else "PENDING"),
                "obs_freshness": obs.freshness if obs is not None else "FRESH",
                "test_segment_count": obs.test_count if obs is not None else 0,
                "breach_streak": obs.breach_streak if obs is not None else 0,
                "acceptance_streak": obs.acceptance_streak if obs is not None else 0,
                "separated_sessions": obs.separated_sessions if obs is not None else 0,
                "retest_qualified": bool(obs.retest_qualified)
                if obs is not None
                else False,
                "gap_fill_state": obs.gap_fill_state if obs is not None else None,
                "impulse_ret_1d": float(obs.impulse_ret_1d)
                if (obs is not None and obs.impulse_ret_1d is not None)
                else None,
                "impulse_ret_3d": float(obs.impulse_ret_3d)
                if (obs is not None and obs.impulse_ret_3d is not None)
                else None,
                "ever_accepted": bool(obs.ever_accepted) if obs is not None else False,
                "state_history_json": hist_json,
                "last_obs_date": obs.obs_date if obs is not None else a.created_date,
                "accepted_date": obs.accepted_date if obs is not None else None,
                "confirmed_date": obs.confirmed_date if obs is not None else None,
                "invalidated_date": obs.invalidated_date if obs is not None else None,
                "reason": obs.reason if obs is not None else None,
            }
        )
    return sanitize_df(
        pl.DataFrame(rows, infer_schema_length=None), "d1_structure_anchors"
    )


def restore_anchors_from_polars_df(
    df: pl.DataFrame | None,
    date_to_ordinal: Mapping[date, int],
    *,
    as_of_before: date | None = None,
) -> tuple[dict[str, list[D1Anchor]], dict[str, D1SupportObservation]]:
    """从 d1_structure_anchors 窄事件表无损恢复各股锚点与观察前态（优先从 exact_bounds_json 还原精确 Fraction）。

    P0-09 防未来态泄漏：若提供 as_of_before（即 earliest_dirty），
    仅当 last_obs_date < as_of_before 时才恢复观察前态；
    若 last_obs_date >= as_of_before（说明快照已被未来日推进过），绝不恢复该未来态，
    仅保留锚点出生结构交由调用方从合法前置日回放至 as_of_before - 1。
    """
    anchors_by_sym: dict[str, list[D1Anchor]] = {}
    obs_by_id: dict[str, D1SupportObservation] = {}
    if df is None or df.is_empty():
        return anchors_by_sym, obs_by_id
    for row in df.iter_rows(named=True):
        c_date = row.get("created_date")
        if c_date is None or c_date not in date_to_ordinal:
            continue
        if as_of_before is not None and c_date >= as_of_before:
            continue
        c_ord = date_to_ordinal[c_date]
        eb_raw = row.get("exact_bounds_json")
        eb_map: dict[str, Any] = {}
        if isinstance(eb_raw, str) and eb_raw.strip():
            try:
                parsed_eb = json.loads(eb_raw)
                if isinstance(parsed_eb, dict):
                    eb_map = parsed_eb
            except json.JSONDecodeError:
                eb_map = {}
        lo = _str_to_frac(eb_map.get("lo"), positive=True) or to_fraction(
            row.get("lower_bound"), positive=True
        )
        hi = _str_to_frac(eb_map.get("hi"), positive=True) or to_fraction(
            row.get("upper_bound"), positive=True
        )
        if lo is None or hi is None:
            continue
        inv = _str_to_frac(eb_map.get("inv"), positive=True) or to_fraction(
            row.get("invalidation_line"), positive=True
        )
        ts_code = str(row["ts_code"])
        anchor = D1Anchor(
            anchor_id=str(row["anchor_id"]),
            ts_code=ts_code,
            anchor_type=str(row["anchor_type"]),
            relation=str(
                row.get("relation")
                or D1_ANCHOR_RELATIONS.get(str(row["anchor_type"]), "SUPPORT")
            ),
            created_date=c_date,
            created_ordinal=c_ord,
            testable_date=row.get("testable_date"),
            test_from_ordinal=c_ord + 1,
            lower_bound=lo,
            upper_bound=hi,
            invalidation_line=inv,
            source_event_id=str(row.get("source_event_id") or ""),
        )
        anchors_by_sym.setdefault(ts_code, []).append(anchor)
        l_date = row.get("last_obs_date")
        if (
            anchor.relation == "SUPPORT"
            and l_date is not None
            and l_date in date_to_ordinal
            and (as_of_before is None or l_date < as_of_before)
        ):
            hist_raw = row.get("state_history_json")
            hist_items: list[tuple[str, str, str]] = []
            if isinstance(hist_raw, str) and hist_raw.strip():
                try:
                    parsed_h = json.loads(hist_raw)
                    if isinstance(parsed_h, list):
                        for h_it in parsed_h:
                            if isinstance(h_it, dict) and {"d", "s", "a"} <= set(h_it):
                                hist_items.append(
                                    (str(h_it["d"]), str(h_it["s"]), str(h_it["a"]))
                                )
                except json.JSONDecodeError:
                    hist_items = []
            obs_acc = str(row.get("obs_acceptance") or "PENDING")
            acc_dt = row.get("accepted_date")
            obs_by_id[anchor.anchor_id] = D1SupportObservation(
                anchor_id=anchor.anchor_id,
                ordinal=date_to_ordinal[l_date],
                obs_date=l_date,
                state=str(row.get("obs_state") or "IDLE"),
                acceptance=obs_acc,
                freshness=str(row.get("obs_freshness") or "FRESH"),
                breach_streak=int(row.get("breach_streak") or 0),
                acceptance_streak=int(row.get("acceptance_streak") or 0),
                test_count=int(row.get("test_segment_count") or 0),
                separated_sessions=int(row.get("separated_sessions") or 0),
                retest_qualified=bool(row.get("retest_qualified") or False),
                gap_fill_state=row.get("gap_fill_state"),
                accepted_date=acc_dt,
                confirmed_date=row.get("confirmed_date"),
                invalidated_date=row.get("invalidated_date"),
                reason=row.get("reason"),
                impulse_ret_1d=to_fraction(row.get("impulse_ret_1d")),
                impulse_ret_3d=to_fraction(row.get("impulse_ret_3d")),
                ever_accepted=bool(
                    row.get("ever_accepted")
                    or obs_acc == "ACCEPTED"
                    or acc_dt is not None
                ),
                state_history=tuple(hist_items),
            )
    return anchors_by_sym, obs_by_id


__all__ = [
    "D1_ANCHOR_RELATIONS",
    "D1_STRUCTURE_CONTRACT",
    "D1Anchor",
    "D1SupportObservation",
    "anchors_to_polars_df",
    "breakout_clv_passes",
    "breakout_price_passes",
    "evaluate_gap_fill",
    "generate_d1_anchor",
    "impulse_retention",
    "observe_support_anchor",
    "restore_anchors_from_polars_df",
]
