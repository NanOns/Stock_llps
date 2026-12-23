"""个股自然周/自然月聚合K线 PG 持久化读写模块。"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from typing import Any, Mapping, Sequence

from stock_a.research.raw_periods import RAW_PERIOD_ALGORITHM_ID, RawPeriodBar
from stock_a.storage.postgres import source_raw

PERIOD_BARS_TABLE = "stock.source_symbol_period_bars"
PERIOD_UPSERT_CHUNK_SIZE = 500
_PRICE_QUANT = Decimal("0.000001")
_ACTIVITY_QUANT = Decimal("0.0001")

_COLUMNS = (
    "period_kind",
    "period_key",
    "calendar_ordinal",
    "source_symbol",
    "price_coordinate",
    "calendar_start_session",
    "calendar_end_session",
    "as_of_session",
    "calendar_expected_session_count",
    "elapsed_expected_session_count",
    "stored_raw_row_count",
    "valid_price_bar_count",
    "suspended_session_count",
    "unknown_trade_status_count",
    "target_missing_count",
    "read_failed_count",
    "invalid_price_count",
    "missing_history_count",
    "window_truncated_session_count",
    "calendar_closed",
    "coverage_status",
    "reason_codes",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "open_session",
    "high_session",
    "low_session",
    "close_session",
    "raw_volume",
    "raw_volume_quality",
    "raw_volume_reason",
    "volume_unit_status",
    "raw_amount",
    "raw_amount_quality",
    "raw_amount_reason",
    "amount_unit_status",
    "source_capture_id",
    "time_role",
    "producer_version",
)


def _fraction_to_decimal(
    value: Fraction | Decimal | None, quant: Decimal
) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Fraction):
        dec = Decimal(value.numerator) / Decimal(value.denominator)
    elif isinstance(value, Decimal):
        dec = value
    else:
        dec = Decimal(str(value))
    return dec.quantize(quant, rounding=ROUND_HALF_UP)


def period_bar_to_record(
    period: RawPeriodBar,
    *,
    source_symbol: str,
    as_of_session: date,
    producer_version: str = RAW_PERIOD_ALGORITHM_ID,
) -> dict[str, Any]:
    """将现役 RawPeriodBar 转换为 stock.source_symbol_period_bars typed 行。"""
    expose_prices = period.calendar_closed and period.coverage_status == "COMPLETE"
    return {
        "period_kind": period.kind,
        "period_key": period.key,
        "calendar_ordinal": int(period.calendar_ordinal),
        "source_symbol": source_symbol,
        "price_coordinate": period.price_coordinate,
        "calendar_start_session": period.calendar_start_session,
        "calendar_end_session": period.calendar_end_session,
        "as_of_session": as_of_session,
        "calendar_expected_session_count": int(period.calendar_expected_session_count),
        "elapsed_expected_session_count": int(period.elapsed_expected_session_count),
        "stored_raw_row_count": int(period.stored_raw_row_count),
        "valid_price_bar_count": int(period.valid_price_bar_count),
        "suspended_session_count": int(period.suspended_session_count),
        "unknown_trade_status_count": int(period.unknown_trade_status_count),
        "target_missing_count": int(period.target_missing_count),
        "read_failed_count": int(period.read_failed_count),
        "invalid_price_count": int(period.invalid_price_count),
        "missing_history_count": int(period.missing_history_count),
        "window_truncated_session_count": int(period.window_truncated_session_count),
        "calendar_closed": bool(period.calendar_closed),
        "coverage_status": period.coverage_status,
        "reason_codes": list(period.reason_codes),
        "open_price": _fraction_to_decimal(period.open, _PRICE_QUANT)
        if expose_prices
        else None,
        "high_price": _fraction_to_decimal(period.high, _PRICE_QUANT)
        if expose_prices
        else None,
        "low_price": _fraction_to_decimal(period.low, _PRICE_QUANT)
        if expose_prices
        else None,
        "close_price": _fraction_to_decimal(period.close, _PRICE_QUANT)
        if expose_prices
        else None,
        "open_session": period.open_session if expose_prices else None,
        "high_session": period.high_session if expose_prices else None,
        "low_session": period.low_session if expose_prices else None,
        "close_session": period.close_session if expose_prices else None,
        "raw_volume": _fraction_to_decimal(period.raw_volume, _ACTIVITY_QUANT),
        "raw_volume_quality": period.raw_volume_quality,
        "raw_volume_reason": period.raw_volume_reason,
        "volume_unit_status": period.volume_unit_status,
        "raw_amount": _fraction_to_decimal(period.raw_amount, _ACTIVITY_QUANT),
        "raw_amount_quality": period.raw_amount_quality,
        "raw_amount_reason": period.raw_amount_reason,
        "amount_unit_status": period.amount_unit_status,
        "source_capture_id": period.source_capture_id,
        "time_role": period.time_role,
        "producer_version": producer_version,
    }


def upsert_period_bars_in_cursor(
    cursor: Any,
    records: Sequence[Mapping[str, Any]],
) -> int:
    """在既有写事务游标中幂等批量写入周/月K持久化行。"""
    if not records:
        return 0
    col_sql = ", ".join(_COLUMNS)
    update_cols = [
        c
        for c in _COLUMNS
        if c not in ("period_kind", "period_key", "source_symbol", "price_coordinate")
    ]
    update_sql = (
        ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols) + ", computed_at = now()"
    )
    row_tpl = f"({', '.join(['%s'] * len(_COLUMNS))})"
    written = 0
    for offset in range(0, len(records), PERIOD_UPSERT_CHUNK_SIZE):
        chunk = records[offset : offset + PERIOD_UPSERT_CHUNK_SIZE]
        values_sql = ", ".join(row_tpl for _ in chunk)
        params = [row[c] for row in chunk for c in _COLUMNS]
        cursor.execute(
            f"INSERT INTO {PERIOD_BARS_TABLE} ({col_sql}) "
            f"VALUES {values_sql} "
            "ON CONFLICT (period_kind, period_key, source_symbol, price_coordinate) "
            f"DO UPDATE SET {update_sql}",
            params,
        )
        written += len(chunk)
    return written


def upsert_period_bars(
    config: Mapping[str, Any],
    records: Sequence[Mapping[str, Any]],
    *,
    statement_timeout_ms: int = 60000,
) -> int:
    """独立写事务幂等批量写入周/月K持久化行。"""
    if not records:
        return 0
    with source_raw._transaction(
        config, write=True, statement_timeout_ms=statement_timeout_ms
    ) as (_conn, cur, _scope):
        return upsert_period_bars_in_cursor(cur, records)


def _decimal_to_fraction_payload(value: Decimal | None) -> dict[str, str] | None:
    if value is None:
        return None
    frac = Fraction(value)
    exact = (
        str(frac.numerator)
        if frac.denominator == 1
        else f"{frac.numerator}/{frac.denominator}"
    )
    return {"exact": exact, "decimal": format(value.normalize(), "f")}


def read_symbol_period_bars_as_payload(
    config: Mapping[str, Any],
    *,
    source_symbol: str,
    price_coordinate: str,
    start_session: date,
    target_session: date,
    statement_timeout_ms: int = 8000,
) -> dict[str, list[dict[str, Any]]] | None:
    """按严格无前视边界读取单股已落库周/月K；仅当目标窗口存在已闭合持久化行时返回。"""
    with source_raw._transaction(
        config, write=False, statement_timeout_ms=statement_timeout_ms
    ) as (_conn, cur, _scope):
        cur.execute(
            """
            SELECT
                period_kind, period_key, calendar_ordinal, price_coordinate,
                calendar_start_session, calendar_end_session, as_of_session,
                calendar_expected_session_count, elapsed_expected_session_count,
                stored_raw_row_count, valid_price_bar_count,
                suspended_session_count, unknown_trade_status_count,
                target_missing_count, read_failed_count, invalid_price_count,
                missing_history_count, window_truncated_session_count,
                calendar_closed, coverage_status, reason_codes,
                open_price, high_price, low_price, close_price,
                open_session, high_session, low_session, close_session,
                raw_volume, raw_volume_quality, raw_volume_reason, volume_unit_status,
                raw_amount, raw_amount_quality, raw_amount_reason, amount_unit_status,
                source_capture_id, time_role
            FROM stock.source_symbol_period_bars
            WHERE source_symbol = %s
              AND price_coordinate = %s
              AND calendar_start_session <= %s
              AND calendar_end_session >= %s
            ORDER BY period_kind, calendar_ordinal
            """,
            (source_symbol, price_coordinate, target_session, start_session),
        )
        rows = cur.fetchall()
    if not rows:
        return None
    result: dict[str, list[dict[str, Any]]] = {"WEEK": [], "MONTH": []}
    for r in rows:
        (
            kind,
            period_key,
            ordinal,
            coord,
            cal_start,
            cal_end,
            _as_of,
            cal_exp,
            elapsed_exp,
            stored_cnt,
            valid_cnt,
            susp_cnt,
            unk_ts_cnt,
            miss_cnt,
            fail_cnt,
            inv_cnt,
            miss_hist_cnt,
            trunc_cnt,
            cal_closed,
            cov_status,
            reasons,
            o_p,
            h_p,
            l_p,
            c_p,
            o_s,
            h_s,
            l_s,
            c_s,
            r_vol,
            r_vol_q,
            r_vol_r,
            vol_u,
            r_amt,
            r_amt_q,
            r_amt_r,
            amt_u,
            cap_id,
            time_role,
        ) = r
        # 严格防前视：若查询历史日 target_session 早于该周期结束日，绝不暴露未来已闭合价格
        effective_closed = bool(cal_closed) and cal_end <= target_session
        if not effective_closed:
            eff_status = "UNFINISHED"
            eff_reasons = list(
                dict.fromkeys(
                    [*(reasons or ()), "CALENDAR_PERIOD_NOT_CLOSED_AS_OF_TARGET"]
                )
            )
            o_p = h_p = l_p = c_p = None
            o_s = h_s = l_s = c_s = None
            r_vol = None
            r_vol_q = "NOT_COMPUTED"
            r_vol_r = "CALENDAR_PERIOD_NOT_CLOSED"
            r_amt = None
            r_amt_q = "NOT_COMPUTED"
            r_amt_r = "CALENDAR_PERIOD_NOT_CLOSED"
        else:
            eff_status = cov_status
            eff_reasons = list(reasons or ())
        result[kind].append(
            {
                "kind": kind,
                "price_coordinate": coord,
                "source_capture_id": cap_id,
                "time_role": time_role,
                "period_key": period_key,
                "calendar_ordinal": ordinal,
                "calendar_start_session": cal_start.isoformat(),
                "calendar_end_session": cal_end.isoformat(),
                "calendar_expected_session_count": cal_exp,
                "elapsed_expected_session_count": elapsed_exp,
                "stored_raw_row_count": stored_cnt,
                "valid_price_bar_count": valid_cnt,
                "suspended_session_count": susp_cnt,
                "unknown_trade_status_count": unk_ts_cnt,
                "target_missing_count": miss_cnt,
                "read_failed_count": fail_cnt,
                "invalid_price_count": inv_cnt,
                "missing_history_count": miss_hist_cnt,
                "window_truncated_session_count": trunc_cnt,
                "calendar_closed": effective_closed,
                "coverage_status": eff_status,
                "reason_codes": eff_reasons,
                "ohlc": {
                    "open": _decimal_to_fraction_payload(o_p),
                    "high": _decimal_to_fraction_payload(h_p),
                    "low": _decimal_to_fraction_payload(l_p),
                    "close": _decimal_to_fraction_payload(c_p),
                    "open_session": o_s.isoformat() if o_s else None,
                    "high_session": h_s.isoformat() if h_s else None,
                    "low_session": l_s.isoformat() if l_s else None,
                    "close_session": c_s.isoformat() if c_s else None,
                    "high_source_capture_id": cap_id if h_s else None,
                    "low_source_capture_id": cap_id if l_s else None,
                },
                "raw_activity": {
                    "price_coordinate": "RAW_UNADJUSTED",
                    "volume": {
                        "value": _decimal_to_fraction_payload(r_vol),
                        "quality": r_vol_q,
                        "reason": r_vol_r,
                        "unit": "SHARES",
                        "unit_status": vol_u,
                    },
                    "amount": {
                        "value": _decimal_to_fraction_payload(r_amt),
                        "quality": r_amt_q,
                        "reason": r_amt_r,
                        "unit": "CNY",
                        "unit_status": amt_u,
                    },
                },
                "daily_rows": [],
            }
        )
    return result
