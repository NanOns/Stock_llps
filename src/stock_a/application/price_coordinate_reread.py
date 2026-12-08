"""绝对价格消费者同坐标核验与供应方新坐标有界重读辅助（TASK_EXDIV_R2 E06/E07）。

设计边界：
1. 绝不改写 PG 冻结历史出生锚、历史观察、冻结峰或冻结篮子表；
2. 绝不自研复权比例，仅从供应方（BaoStock adjustflag=2）当前已落库的连续 QFQ 行按原公式有界重读；
3. 不能证明同坐标且无法按原公式无歧义重读时，一律返回不可比/局部 UNKNOWN，严禁旧坐标 17 与新坐标 12 混比；
4. 单股图表补算仅限单股有界窗口（<=60 actual bars），绝不将全市场计算搬入 HTTP GET。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace as _dc_replace
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

from stock_a.research.d0_price_facts import (
    qfq_pair_economically_comparable,
    qfq_series_comparable_without_rebase,
    qfq_series_economically_comparable,
    trade_status_state_from_pg_row,
)


def _positive_qfq_fraction(
    row: Mapping[str, Any] | None, field: str, q_field: str
) -> Fraction | None:
    if not isinstance(row, Mapping):
        return None
    if row.get("qfq_bar_status") != "TARGET_PRESENT":
        return None
    if row.get(q_field) != "OBSERVED" and row.get("qfq_price_quality") != "OBSERVED":
        return None
    raw = row.get(field)
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = Fraction(Decimal(str(raw)))
    except Exception:
        return None
    return val if val > 0 else None


def _reread_formula_window_value(
    row_map: Mapping[date, Mapping[str, Any]],
    sessions: Sequence[date],
    created_ordinal: int,
    source_ref: str,
) -> Fraction | None:
    """按原公式从供应方当前一致 QFQ 行重读动态 MA / PHC20 锚值。"""
    ref = str(source_ref or "")
    if "PHC20" in ref:
        if created_ordinal < 20:
            return None
        win_days = sessions[created_ordinal - 20 : created_ordinal]
        mode = "MAX"
    elif "MA20" in ref:
        if created_ordinal < 19:
            return None
        win_days = sessions[created_ordinal - 19 : created_ordinal + 1]
        mode = "MEAN"
    elif "MA5" in ref:
        if created_ordinal < 4:
            return None
        win_days = sessions[created_ordinal - 4 : created_ordinal + 1]
        mode = "MEAN"
    else:
        return None

    closes: list[Fraction] = []
    for d in win_days:
        w_row = row_map.get(d)
        if not isinstance(w_row, Mapping):
            return None
        w_state, _ = trade_status_state_from_pg_row(
            w_row, price_coordinate="FORWARD_ADJUSTED"
        )
        if w_state != "ACTUAL":
            return None
        c_val = _positive_qfq_fraction(w_row, "qfq_close", "qfq_close_quality")
        if c_val is None:
            return None
        closes.append(c_val)
    if len(closes) != len(win_days) or not closes:
        return None
    return max(closes) if mode == "MAX" else (sum(closes, Fraction(0)) / len(closes))


def resolve_d1_anchor_evaluation_bounds(
    *,
    anchor: Any,
    target_ordinal: int,
    sessions: Sequence[date],
    row_map: Mapping[date, Mapping[str, Any]],
    today_coord: str | None,
    prev_obs: Any | None,
) -> tuple[bool, Any, Any, str]:
    """核验 D1 活跃支撑锚与今日价格是否经济同坐标，并在已证供应方换基时按原公式重读边界。

    返回 (comparable, eval_lower, eval_upper, reason_code)。
    """
    created_ord = int(anchor.created_ordinal)
    if (
        created_ord < 0
        or target_ordinal < 0
        or created_ord >= len(sessions)
        or target_ordinal >= len(sessions)
        or target_ordinal <= created_ord
    ):
        return False, None, None, "NOT_COMPARABLE_PRICE_COORDINATE"

    created_day = sessions[created_ord]
    target_day = sessions[target_ordinal]

    # 1) 首先独立验证 [created_day, target_day] 在供应方行上是否真正经济连续可比
    #    （即使 coordinate_id 字符串碰巧相同，若存在未换基除权断口也一律阻断！）
    if not qfq_series_economically_comparable(
        row_map,
        created_day,
        target_day,
        official_sessions=sessions,
    ):
        return False, None, None, "NOT_COMPARABLE_PRICE_COORDINATE"

    # 2) 未发生除权换基（含同捕获无除权及合法多捕获无除权）：直接沿用原冻结边界
    without_rebase = qfq_series_comparable_without_rebase(
        row_map,
        created_day,
        target_day,
        official_sessions=sessions,
    )
    if without_rebase:
        return True, anchor.lower, anchor.upper, "COMPARABLE"

    # 3) 同捕获统一前复权（捕获本身已在供应方侧一致复权，且前序实际日坐标一致）
    if anchor.coordinate_id == today_coord and (
        prev_obs is None
        or prev_obs.state != "ACTUAL"
        or prev_obs.coordinate_id == anchor.coordinate_id
    ):
        return True, anchor.lower, anchor.upper, "COMPARABLE"

    # 4) 确认发生供应方换基：尝试按原公式从当前一致坐标重读边界（不改写冻结锚点表）
    src_ref = str(getattr(anchor, "source_ref", "") or "")
    rebased_single = _reread_formula_window_value(
        row_map, sessions, created_ord, src_ref
    )
    if rebased_single is not None:
        return True, rebased_single, rebased_single, "SUPPLIER_REBASED_REREAD"

    # 5) 无法按原公式从供应方新坐标无歧义重读（例如固定区间旧锚）：诚实输出局部 UNKNOWN，绝不混比
    return False, None, None, "REBASED_ANCHOR_BOUNDS_UNAVAILABLE"


def evaluate_d1_support_anchor_observation(
    *,
    anchor: Any,
    target_ordinal: int,
    sessions: Sequence[date],
    row_map: Mapping[date, Mapping[str, Any]],
    today_coord: str | None,
    prev_obs: Any | None,
    today: Any,
    prior_obs: Any | None,
    atr_previous: Any,
    clv: Any,
    actual: Any,
) -> tuple[bool, Any, Any]:
    """核验同坐标并生成 D1 支撑锚点当日观察结果，返回 (coordinate_comparable, eval_lower, observation)。"""
    from stock_a.domain import FieldValue
    from stock_a.research.structure import SupportObservation, observe_support

    comparable, eval_lower, eval_upper, coord_reason = (
        resolve_d1_anchor_evaluation_bounds(
            anchor=anchor,
            target_ordinal=target_ordinal,
            sessions=sessions,
            row_map=row_map,
            today_coord=today_coord,
            prev_obs=prev_obs,
        )
    )
    if not comparable:
        obs = SupportObservation(
            anchor.anchor_id,
            target_ordinal,
            "UNKNOWN",
            "UNKNOWN",
            "STALE",
            0,
            0,
            prior_obs.test_count if prior_obs else 0,
            0,
            False,
            coord_reason,
        )
        return False, None, obs
    obs = observe_support(
        anchor,
        today=today,
        prior=prior_obs,
        lower=FieldValue(eval_lower),
        upper=FieldValue(eval_upper),
        atr_previous=atr_previous,
        clv=clv,
        actual=actual,
        capability_state="READY",
    )
    return True, eval_lower, obs


def compute_bounded_chart_qfq_indicators(
    *,
    sessions: Sequence[date],
    idx_s: int,
    rows_by_session: Mapping[date, Mapping[str, Any]],
    valid_bar_fn: Any,
) -> dict[str, float | None]:
    """在单股有界窗口（<=60 actual bars）内按经济坐标连续性补算同坐标 MA/ATR20/prior_high20。"""
    valid_rows: list[Mapping[str, Any]] = []
    valid_closes: list[Fraction] = []
    next_actual_row: Mapping[str, Any] | None = None

    for back_d in reversed(sessions[: idx_s + 1]):
        b_row = rows_by_session.get(back_d)
        if valid_bar_fn(b_row):
            assert b_row is not None
            if next_actual_row is not None and not qfq_pair_economically_comparable(
                b_row, next_actual_row
            ):
                break
            c_val = _positive_qfq_fraction(b_row, "qfq_close", "qfq_close_quality")
            if c_val is None:
                break
            valid_rows.append(b_row)
            valid_closes.append(c_val)
            next_actual_row = b_row
            if len(valid_closes) == 60:
                break
            continue
        t_state, _t_reason = trade_status_state_from_pg_row(
            b_row, price_coordinate="FORWARD_ADJUSTED"
        )
        if t_state == "CONFIRMED_SUSPENSION":
            continue
        break

    # prior_high20：严格前 20 个实际交易日（不含当日 valid_rows[0]）的 max(qfq_high)
    prior_high20: float | None = None
    if len(valid_rows) >= 21:
        highs: list[Fraction] = []
        for r in valid_rows[1:21]:
            h_val = _positive_qfq_fraction(r, "qfq_high", "qfq_high_quality")
            if h_val is None:
                highs = []
                break
            highs.append(h_val)
        if len(highs) == 20:
            prior_high20 = float(max(highs))

    # atr20：近 20 个实际交易日 True Range 均值
    atr20: float | None = None
    if len(valid_rows) >= 20:
        trs: list[Fraction] = []
        for r in valid_rows[:20]:
            h_v = _positive_qfq_fraction(r, "qfq_high", "qfq_high_quality")
            l_v = _positive_qfq_fraction(r, "qfq_low", "qfq_low_quality")
            pc_v = _positive_qfq_fraction(r, "qfq_preclose", "qfq_preclose_quality")
            if h_v is None or l_v is None:
                trs = []
                break
            if pc_v is not None:
                tr = max(h_v - l_v, abs(h_v - pc_v), abs(l_v - pc_v))
            else:
                tr = h_v - l_v
            trs.append(tr)
        if len(trs) == 20:
            atr20 = float(sum(trs, Fraction(0)) / 20)

    return {
        "ma5": float(sum(valid_closes[:5]) / 5) if len(valid_closes) >= 5 else None,
        "ma10": float(sum(valid_closes[:10]) / 10) if len(valid_closes) >= 10 else None,
        "ma20": float(sum(valid_closes[:20]) / 20) if len(valid_closes) >= 20 else None,
        "ma60": float(sum(valid_closes[:60]) / 60) if len(valid_closes) >= 60 else None,
        "atr20": atr20,
        "prior_high20": prior_high20,
    }


def reread_supplier_rebased_failure_line(
    *,
    birth_day: date | None,
    source_ref: str | None,
    target_session: date,
    sessions: Sequence[date],
    session_to_ordinal: Mapping[date, int],
    sym_raw_history: Mapping[date, Mapping[str, Any]],
    rebased_qfq_capture_ids: Sequence[int] | set[int] | frozenset[int],
    coord_proof_sessions: Sequence[date],
) -> Fraction | None:
    """在确认发生合法供应方除权换基时，仅对可无歧义按供应方同新坐标原值重读的失效线重读数值。"""
    if type(birth_day) is not date or not sym_raw_history:
        return None
    b_row = sym_raw_history.get(birth_day)
    if not isinstance(b_row, Mapping):
        return None
    b_cap = b_row.get("qfq_source_capture_id")
    if type(b_cap) is not int or b_cap not in rebased_qfq_capture_ids:
        return None
    b_idx = session_to_ordinal.get(birth_day)
    if b_idx is None:
        return None
    if source_ref == "T0_PHC20":
        if b_idx < 20:
            return None
        win_days = sessions[b_idx - 20 : b_idx]
        mode = "MAX"
    elif source_ref in ("T0_MA20", "T0_MA20_FALLBACK", "R20_MA20"):
        if b_idx < 19:
            return None
        win_days = sessions[b_idx - 19 : b_idx + 1]
        mode = "MEAN"
    elif source_ref in ("T0_MA5", "R5_MA5"):
        if b_idx < 4:
            return None
        win_days = sessions[b_idx - 4 : b_idx + 1]
        mode = "MEAN"
    else:
        return None
    if not qfq_series_economically_comparable(
        sym_raw_history,
        win_days[0],
        target_session,
        official_sessions=coord_proof_sessions,
    ):
        return None
    closes: list[Fraction] = []
    for d_win in win_days:
        w_row = sym_raw_history.get(d_win)
        if not isinstance(w_row, Mapping):
            return None
        w_state, _ = trade_status_state_from_pg_row(
            w_row, price_coordinate="FORWARD_ADJUSTED"
        )
        if w_state != "ACTUAL":
            return None
        c_val = _positive_qfq_fraction(w_row, "qfq_close", "qfq_close_quality")
        if c_val is None:
            return None
        closes.append(c_val)
    if len(closes) != len(win_days) or not closes:
        return None
    return max(closes) if mode == "MAX" else (sum(closes, Fraction(0)) / len(closes))


def reread_supplier_rebased_peak_event(
    *,
    peak: Any,
    peak_day: date | None,
    target_session: date,
    coord_id: str,
    sym_raw_history: Mapping[date, Mapping[str, Any]],
    rebased_qfq_capture_ids: Sequence[int] | set[int] | frozenset[int],
    coord_proof_sessions: Sequence[date],
) -> Any:
    """在确认供应方合法除权换基时，仅在内存中重读冻结峰当日的新坐标 high/close（绝不改写 PG 冻结表）。"""
    if type(peak_day) is not date or not sym_raw_history:
        return peak
    pk_row = sym_raw_history.get(peak_day)
    if not isinstance(pk_row, Mapping):
        return peak
    pk_cap = pk_row.get("qfq_source_capture_id")
    if type(pk_cap) is not int or pk_cap not in rebased_qfq_capture_ids:
        return peak
    if not qfq_series_economically_comparable(
        sym_raw_history,
        peak_day,
        target_session,
        official_sessions=coord_proof_sessions,
    ):
        return peak
    new_high = _positive_qfq_fraction(pk_row, "qfq_high", "qfq_high_quality")
    new_close = _positive_qfq_fraction(pk_row, "qfq_close", "qfq_close_quality")
    if new_high is None or new_close is None:
        return peak
    return _dc_replace(
        peak,
        peak_high=new_high,
        peak_close=new_close,
        coordinate_id=coord_id,
    )
