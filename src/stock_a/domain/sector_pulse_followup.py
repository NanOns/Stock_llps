"""板块PULSE冻结成员篮子的来源级后继收盘结果。"""

from __future__ import annotations

from datetime import date
from fractions import Fraction
from typing import Any, Mapping, Sequence

from stock_a.domain import exact_number


def _usable_close(
    row: Mapping[str, Any] | None,
    *,
    expected_session: date,
    source_capture_id: int,
    label: str,
    allow_any_valid_capture: bool = False,
) -> tuple[Fraction | None, str | None, tuple[str, Any] | None]:
    if row is None:
        return None, f"{label}_QFQ_ROW_MISSING", None
    if row.get("session_date") != expected_session:
        return None, f"{label}_SESSION_MISMATCH", None
    if row.get("qfq_bar_status") != "TARGET_PRESENT":
        return None, f"{label}_QFQ_BAR_NOT_PRESENT", None
    if row.get("qfq_tradestatus_quality") != "OBSERVED":
        return None, f"{label}_QFQ_TRADE_STATUS_UNKNOWN", None
    trade_status = row.get("qfq_tradestatus_value")
    if type(trade_status) not in (str, int):
        return None, f"{label}_QFQ_TRADE_STATUS_INVALID", None
    if str(trade_status) == "0":
        return None, f"{label}_CONFIRMED_SUSPENSION", None
    if str(trade_status) != "1":
        return None, f"{label}_QFQ_TRADE_STATUS_INVALID", None
    if row.get("qfq_price_coordinate") != "FORWARD_ADJUSTED":
        return None, f"{label}_QFQ_PRICE_COORDINATE_UNKNOWN", None
    capture_id = row.get("qfq_source_capture_id")
    if capture_id is None:
        capture_id = row.get("source_capture_id")
    if (
        type(capture_id) is not int
        or capture_id <= 0
        or (not allow_any_valid_capture and capture_id != source_capture_id)
    ):
        return None, f"{label}_SOURCE_IDENTITY_MISMATCH", None
    overall_quality = row.get("qfq_price_quality")
    known_values: dict[str, Fraction] = {}
    for field in ("open", "high", "low", "close"):
        raw_value = row.get(f"qfq_{field}")
        quality_column = f"qfq_{field}_quality"
        field_quality = (
            row.get(quality_column) if quality_column in row else overall_quality
        )
        if raw_value is None or field_quality != "OBSERVED":
            continue
        try:
            value = exact_number(raw_value)
        except (TypeError, ValueError, ZeroDivisionError):
            return None, f"{label}_OHLC_INVALID", None
        if value <= 0:
            return None, f"{label}_OHLC_INVALID", None
        known_values[field] = value
    close_quality_column = "qfq_close_quality"
    close_quality = (
        row.get(close_quality_column)
        if close_quality_column in row
        else overall_quality
    )
    if close_quality != "OBSERVED" or "close" not in known_values:
        return None, f"{label}_QFQ_CLOSE_NOT_OBSERVED", None
    known_open_close = [
        known_values[field] for field in ("open", "close") if field in known_values
    ]
    if (
        "high" in known_values
        and known_open_close
        and known_values["high"] < max(known_open_close)
        or "low" in known_values
        and known_open_close
        and known_values["low"] > min(known_open_close)
        or "high" in known_values
        and "low" in known_values
        and known_values["high"] < known_values["low"]
    ):
        return None, f"{label}_OHLC_INVALID", None
    close = known_values["close"]
    explicit_coordinate = row.get("qfq_coordinate_id")
    if (
        isinstance(explicit_coordinate, str)
        and explicit_coordinate.strip()
        and explicit_coordinate != "FORWARD_ADJUSTED"
    ):
        coordinate_identity = ("EXPLICIT", explicit_coordinate)
    else:
        # 一个完全相同的QFQ捕获身份可以证明同一经济坐标；不同捕获ID本身不能。
        coordinate_identity = ("CAPTURE", capture_id)
    return close, None, coordinate_identity


def _same_economic_coordinate(
    left: tuple[str, Any] | None, right: tuple[str, Any] | None
) -> bool:
    return left is not None and right is not None and left == right


_MAX_SUSPENSION_MARK_AGE_SESSIONS = 20


def _is_confirmed_suspension(
    row: Mapping[str, Any] | None, expected_session: date
) -> bool:
    if row is None or row.get("session_date") != expected_session:
        return False
    if row.get("qfq_bar_status") != "TARGET_PRESENT":
        return False
    if row.get("qfq_tradestatus_quality") != "OBSERVED":
        return False
    ts = row.get("qfq_tradestatus_value")
    return type(ts) in (str, int) and str(ts) == "0"


def _resolve_suspended_marked_estimate(
    *,
    by_session: Mapping[date, Mapping[str, Any]],
    t0_session: date,
    target_session: date,
    official_sessions: Sequence[date] | None,
    t0_source_capture_id: int,
) -> tuple[Fraction | None, date | None, tuple[str, Any] | None, str | None]:
    """按 §11.9 在确认停牌且连续停牌 <=20 官方会话时，回溯末次实际收盘价作 MARKED_ESTIMATE 估值。"""
    if not official_sessions:
        return None, None, None, "TARGET_CONFIRMED_SUSPENSION"
    try:
        t0_idx = official_sessions.index(t0_session)
        target_idx = official_sessions.index(target_session)
    except ValueError:
        return None, None, None, "TARGET_SUSPENSION_CALENDAR_UNPROVEN"
    if target_idx <= t0_idx:
        return None, None, None, "TARGET_CONFIRMED_SUSPENSION"

    # 从 target_session 沿官方会话向前回溯，仅允许连续确认停牌；遇非停牌缺口或超过 20 会话立即不可估值
    age = 0
    for idx in range(target_idx, t0_idx - 1, -1):
        sess = official_sessions[idx]
        row = by_session.get(sess)
        if idx == target_idx:
            if not _is_confirmed_suspension(row, sess):
                return None, None, None, "TARGET_CONFIRMED_SUSPENSION"
            age = 1
            continue
        if _is_confirmed_suspension(row, sess):
            age += 1
            if age > _MAX_SUSPENSION_MARK_AGE_SESSIONS:
                return None, None, None, "TARGET_SUSPENSION_QUOTE_AGE_EXCEEDED_20"
            continue
        # 遇非停牌日：核查是否为合法实际成交日且 quote_age <= 20
        if age > _MAX_SUSPENSION_MARK_AGE_SESSIONS:
            return None, None, None, "TARGET_SUSPENSION_QUOTE_AGE_EXCEEDED_20"
        close, reason, coord = _usable_close(
            row,
            expected_session=sess,
            source_capture_id=t0_source_capture_id,
            label="MARK_LAST_ACTUAL",
            allow_any_valid_capture=True,
        )
        if close is None:
            return None, None, None, reason or "TARGET_SUSPENSION_LAST_ACTUAL_UNKNOWN"
        return close, sess, coord, None
    return None, None, None, "TARGET_SUSPENSION_LAST_ACTUAL_UNKNOWN"


def source_sector_pulse_followup_outcome(
    *,
    member_symbols: Sequence[str],
    rows_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]],
    t0_session: date,
    target_session: date,
    t0_source_capture_id: int,
    target_source_capture_id: int,
    official_sessions: Sequence[date] | None = None,
) -> dict[str, Any]:
    """按现役post_R与§11.9规则计算T0收盘至一个官方后继会话的固定等权篮子（严禁后验重权）。"""
    if (
        type(t0_session) is not date
        or type(target_session) is not date
        or target_session <= t0_session
        or any(
            type(value) is not int or value <= 0
            for value in (
                t0_source_capture_id,
                target_source_capture_id,
            )
        )
        or len(set(member_symbols)) != len(member_symbols)
        or any(not isinstance(symbol, str) or not symbol for symbol in member_symbols)
    ):
        raise ValueError("板块PULSE后继计算输入身份或成员篮子无效")

    from stock_a.research.d0_price_facts import qfq_series_economically_comparable

    denominator = len(member_symbols)
    observed_returns: list[Fraction] = []
    estimated_member_count = 0
    reasons: set[str] = set()
    for symbol in member_symbols:
        rows = rows_by_symbol.get(symbol, ())
        by_session = {row.get("session_date"): row for row in rows}
        if len(by_session) != len(rows):
            reasons.add("DUPLICATE_RAW_MEMBER_SESSION")
            continue
        t0_row = by_session.get(t0_session)
        target_row = by_session.get(target_session)
        t0_close, t0_reason, t0_coordinate = _usable_close(
            t0_row,
            expected_session=t0_session,
            source_capture_id=t0_source_capture_id,
            label="T0",
            allow_any_valid_capture=True,
        )
        if t0_reason:
            reasons.add(t0_reason)
        target_close, target_reason, target_coordinate = _usable_close(
            target_row,
            expected_session=target_session,
            source_capture_id=target_source_capture_id,
            label="TARGET",
            allow_any_valid_capture=True,
        )
        effective_target_session = target_session
        used_marked_estimate = False
        if (
            target_close is None
            and target_reason == "TARGET_CONFIRMED_SUSPENSION"
            and t0_close is not None
        ):
            est_close, est_session, est_coord, est_reason = (
                _resolve_suspended_marked_estimate(
                    by_session=by_session,
                    t0_session=t0_session,
                    target_session=target_session,
                    official_sessions=official_sessions,
                    t0_source_capture_id=t0_source_capture_id,
                )
            )
            if est_close is not None and est_session is not None:
                target_close = est_close
                effective_target_session = est_session
                target_coordinate = est_coord
                target_reason = None
                used_marked_estimate = True
            else:
                target_reason = est_reason or "TARGET_CONFIRMED_SUSPENSION"

        if target_reason:
            reasons.add(target_reason)
        if t0_close is None or target_close is None:
            continue
        if effective_target_session != t0_session and not _same_economic_coordinate(
            t0_coordinate, target_coordinate
        ):
            if not qfq_series_economically_comparable(
                by_session,
                t0_session,
                effective_target_session,
                official_sessions=official_sessions,
            ):
                reasons.add("QFQ_ECONOMIC_COORDINATE_NOT_PROVEN")
                continue
        if used_marked_estimate:
            estimated_member_count += 1
            reasons.add("MARKED_ESTIMATE")
            reasons.add("SUSPENDED_MEMBER_MARKED_ESTIMATE")
        observed_returns.append(target_close / t0_close - 1)

    observed_count = len(observed_returns)
    unknown_count = denominator - observed_count
    if denominator == 0:
        reasons.add("EMPTY_FIXED_MEMBER_BASKET")
    # 严禁后验重权：仅当全部固定分母成员均已观测或合法停牌估值时给出等权均值
    mean_return = (
        sum(observed_returns, Fraction()) / denominator
        if denominator > 0 and observed_count == denominator
        else None
    )
    valuation_mode = (
        "MARKED_ESTIMATE"
        if mean_return is not None and estimated_member_count > 0
        else ("STRICT_OBSERVED" if mean_return is not None else "UNKNOWN")
    )
    return {
        "outcome_status": "OBSERVED" if mean_return is not None else "UNKNOWN",
        "valuation_mode": valuation_mode,
        "estimated_member_count": estimated_member_count,
        "fixed_member_denominator": denominator,
        "observed_member_count": observed_count,
        "unknown_member_count": unknown_count,
        "equal_weight_mean_return": mean_return,
        "reason_codes": sorted(reasons),
        "research_mode": "NON_PIT_RETROSPECTIVE",
        "membership_mode": "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT",
        "source_capture_id": t0_source_capture_id,
        "target_source_capture_id": target_source_capture_id,
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
    }


__all__ = ["source_sector_pulse_followup_outcome"]
