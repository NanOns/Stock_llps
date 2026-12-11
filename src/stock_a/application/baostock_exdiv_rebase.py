"""BaoStock 除权除息前复权换基检测、规范回补与同事务失效衔接（TASK_EXDIV_R2 E01/E02/E03）。

从 baostock_daily_jobs.py 按真实职责拆出，保持原入口薄委托与 100% 签名兼容：
1. detect_ex_dividend_events_for_sessions：支持同股多事件断口全量检测；
2. backfill_ex_dividend_qfq_history：
   - 一次批量读取完整旧 QFQ 五价/质量/量额换手/ST/状态与 RAW3 列；
   - 保存规范响应过滤前合法日期键集，绝不隐藏新增未存 Bar；
   - 调用纯核 classify_batch_qfq_rebase 产出临时三类分类（不落库）；
   - 在写事务内校对分类依据旧行一致性、写入 BaoStock adjustflag=2 原始规范行，
     并在同一写事务内调用 on_rebased_in_tx 原子完成派生失效，任一步失败即整批回滚。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timezone as _tz
from decimal import Decimal
from fractions import Fraction
from typing import Any
from uuid import uuid4

from stock_a.research.d0_price_facts import (
    BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE,
    qfq_series_economically_comparable,
)
from stock_a.research.exdiv_rebase_classifier import classify_batch_qfq_rebase
from stock_a.sources.baostock.client import query_daily_range_rows
from stock_a.storage.postgres import baostock_price_facts, source_raw


def detect_ex_dividend_events_in_cursor(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
) -> dict[str, tuple[date, ...]]:
    """在既有 PG 事务内执行有界 LATERAL 除权断口检测（保留原合同 0.0001 阈值）。"""
    ordered_sessions = sorted({d for d in target_sessions if type(d) is date})
    if not ordered_sessions:
        return {}
    # P1-C：按目标日有界查找每股紧邻有效前序 Bar（利用 source_symbol+session_date 索引），
    # 彻底消除 <= max_session 全历史 LAG() 扫描；除权断口阈值严格遵循原合同 0.0001。
    cursor.execute(
        """
        WITH target_bars AS (
            SELECT source_symbol,
                   session_date,
                   raw_close,
                   raw_preclose,
                   raw_preclose_quality,
                   qfq_close,
                   qfq_preclose,
                   qfq_preclose_quality,
                   qfq_source_capture_id
            FROM stock.source_raw_daily
            WHERE session_date = ANY(%s::date[])
              AND bar_status = 'TARGET_PRESENT'
              AND qfq_bar_status = 'TARGET_PRESENT'
              AND raw_close_quality = 'OBSERVED'
              AND qfq_close_quality = 'OBSERVED'
              AND raw_close > 0
              AND qfq_close > 0
              AND raw_preclose_quality = 'OBSERVED'
              AND qfq_preclose_quality = 'OBSERVED'
              AND raw_preclose > 0
              AND qfq_preclose > 0
              AND (
                  qfq_tradestatus_value IS NULL
                  OR qfq_tradestatus_value::text <> '0'
              )
        )
        SELECT t.source_symbol,
               ARRAY_AGG(DISTINCT t.session_date ORDER BY t.session_date) AS ex_div_sessions
        FROM target_bars t
        CROSS JOIN LATERAL (
            SELECT p.raw_close AS prev_raw_close,
                   p.qfq_close AS prev_qfq_close,
                   p.qfq_source_capture_id AS prev_qfq_source_capture_id
            FROM stock.source_raw_daily p
            WHERE p.source_symbol = t.source_symbol
              AND p.session_date < t.session_date
              AND p.bar_status = 'TARGET_PRESENT'
              AND p.qfq_bar_status = 'TARGET_PRESENT'
              AND p.raw_close_quality = 'OBSERVED'
              AND p.qfq_close_quality = 'OBSERVED'
              AND p.raw_close > 0
              AND p.qfq_close > 0
              AND (
                  p.qfq_tradestatus_value IS NULL
                  OR p.qfq_tradestatus_value::text <> '0'
              )
            ORDER BY p.session_date DESC
            LIMIT 1
        ) prev
        WHERE (
            abs(t.qfq_preclose - prev.prev_qfq_close) > 0.01
            OR (
                abs(t.raw_preclose - prev.prev_raw_close) > 0.01
                AND t.qfq_source_capture_id IS DISTINCT FROM prev.prev_qfq_source_capture_id
                AND abs(prev.prev_qfq_close - prev.prev_raw_close) <= 0.01
            )
            OR (
                abs(t.raw_preclose - prev.prev_raw_close) <= 0.01
                AND t.qfq_source_capture_id IS DISTINCT FROM prev.prev_qfq_source_capture_id
                AND abs(
                    (prev.prev_qfq_close / prev.prev_raw_close)
                    - (t.qfq_close / t.raw_close)
                ) > 0.0001
            )
        )
        GROUP BY t.source_symbol
        ORDER BY t.source_symbol
        """,
        (ordered_sessions,),
    )
    out: dict[str, tuple[date, ...]] = {}
    for row in cursor.fetchall():
        sym = str(row[0]).upper()
        raw_days = row[1] or ()
        days_tuple = tuple(sorted({d for d in raw_days if type(d) is date}))
        if days_tuple:
            out[sym] = days_tuple
    return out


def detect_ex_dividend_events_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, tuple[date, ...]]:
    """基于 PG 已存双坐标事实，全量扫描目标会话集并筛出需换基股票及其全部除权断口日。

    与旧版按 MIN(session_date) 截断不同，本函数按每股返回有序元组，完整支持同股多事件。
    """
    ordered_sessions = sorted({d for d in target_sessions if type(d) is date})
    if not ordered_sessions:
        return {}

    with source_raw._transaction(config, write=False, statement_timeout_ms=45000) as (
        _conn,
        cursor,
        _scope,
    ):
        return detect_ex_dividend_events_in_cursor(
            cursor, target_sessions=ordered_sessions
        )


def detect_ex_dividend_symbols_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, date]:
    """兼容签名：返回每股最早除权断口日。"""
    events_by_sym = detect_ex_dividend_events_for_sessions(
        config, target_sessions=target_sessions
    )
    return {sym: events[0] for sym, events in events_by_sym.items() if events}


def detect_ex_dividend_symbols_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None = None,
) -> tuple[str, ...]:
    """兼容单日签名：委托 detect_ex_dividend_symbols_for_sessions 检出单日需换基股票代码。"""
    del prev_session
    detected = detect_ex_dividend_symbols_for_sessions(
        config, target_sessions=(target_session,)
    )
    return tuple(sorted(detected))


def _empty_backfill_result(
    *,
    status: str,
    target_session: date,
    scan_sessions: tuple[date, ...],
    failed_symbols: dict[str, str] | None = None,
    history_start: date | None = None,
) -> dict[str, Any]:
    res: dict[str, Any] = {
        "status": status,
        "target_session": target_session.isoformat(),
        "scanned_sessions": [d.isoformat() for d in scan_sessions],
        "symbols": [],
        "failed_symbols": dict(failed_symbols or {}),
        "new_qfq_capture_id": None,
        "affected_history_start": None,
        "affected_history_end": None,
        "affected_sessions": [],
        "ex_dividend_sessions_by_symbol": {},
        "ex_dividend_events_by_symbol": {},
        "pure_proportional_symbols": [],
        "non_proportional_symbols": [],
        "pure_proportional_events_by_symbol": {},
        "non_proportional_reasons_by_symbol": {},
        "extra_response_dates_by_symbol": {},
        "in_tx_invalidation_report": None,
        "updated_rows": 0,
        "updated_rows_by_session": {},
        "readback_verified": False,
    }
    if history_start is not None:
        res["history_start"] = history_start.isoformat()
        res["per_symbol_rows"] = {}
    return res


def _to_fraction_safe(val: Any) -> Fraction | None:
    if val is None or isinstance(val, (bool, float)):
        return None
    if isinstance(val, Fraction):
        return val
    if isinstance(val, Decimal):
        return Fraction(val) if val.is_finite() else None
    try:
        d = Decimal(str(val))
        return Fraction(d) if d.is_finite() else None
    except Exception:
        return None


def backfill_ex_dividend_qfq_history(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None,
    cutoff: date,
    target_sessions: Sequence[date] | None = None,
    official_sessions: Sequence[date] | None = None,
    unit_contract: Any | None = None,
    symbols_override: Sequence[str] | None = None,
    transport: object | None = None,
    enforce_quota: bool = True,
    raw_changed_symbols: Sequence[str] | None = None,
    on_rebased_in_tx: Callable[[Any, dict[str, Any]], Any] | None = None,
) -> dict[str, Any]:
    """对除权除息或基准未对齐的股票调用 BaoStock adjustflag=2 规范换基写入 PG 并独立读回。"""
    from stock_a.application.baostock_daily_jobs import (
        BaoStockDailyJobError,
        BaoUnitContract,
        _FIELD_MAP,
        _MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
        _normalize_daily_response_rows,
    )

    del prev_session
    if target_session > cutoff:
        raise BaoStockDailyJobError(
            "EX_DIVIDEND_BACKFILL_AFTER_CUTOFF", "除权补拉目标日不得晚于研究截止日"
        )

    scan_sessions = tuple(
        sorted(
            {
                d
                for d in (
                    target_sessions
                    if target_sessions is not None
                    else (target_session,)
                )
                if type(d) is date and d <= cutoff
            }
        )
    )
    if target_session not in scan_sessions:
        scan_sessions = tuple(sorted({*scan_sessions, target_session}))

    detected_events_by_sym = detect_ex_dividend_events_for_sessions(
        config, target_sessions=scan_sessions
    )
    if symbols_override is not None:
        target_symbols = tuple(
            sorted(
                {
                    str(s).strip().upper()
                    for s in symbols_override
                    if isinstance(s, str) and s.strip()
                }
            )
        )
    else:
        target_symbols = tuple(sorted(detected_events_by_sym))

    if not target_symbols:
        return _empty_backfill_result(
            status="NO_EX_DIVIDEND_SYMBOLS",
            target_session=target_session,
            scan_sessions=scan_sessions,
        )

    if official_sessions is not None:
        official_calendar_sessions = tuple(
            sorted({d for d in official_sessions if type(d) is date and d <= cutoff})
        )
    else:
        from stock_a.application.data_jobs import _load_official_sessions

        _, _, official_calendar_sessions = _load_official_sessions(cutoff)

    # 1. 一次批量只读查询每只待换基股在 PG 的完整旧双坐标行（含五价/质量/量额换手/ST/状态与 RAW3）
    expected_ohlc_dates_by_sym: dict[str, set[date]] = {
        sym: set() for sym in target_symbols
    }
    expected_close_dates_by_sym: dict[str, set[date]] = {
        sym: set() for sym in target_symbols
    }
    expected_suspended_dates_by_sym: dict[str, set[date]] = {
        sym: set() for sym in target_symbols
    }
    stored_rows_by_sym: dict[str, dict[date, dict[str, Any]]] = {
        sym: {} for sym in target_symbols
    }
    unit_versions_by_sym: dict[str, set[str]] = {sym: set() for sym in target_symbols}
    unit_contracts_by_version: dict[str, BaoUnitContract] = {}

    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        cursor.execute(
            """
            SELECT source_symbol,
                   session_date,
                   source_capture_id,
                   raw_source_capture_id,
                   qfq_source_capture_id,
                   bar_status,
                   raw_open, raw_high, raw_low, raw_close, raw_preclose,
                   raw_close_quality, raw_preclose_quality, price_quality,
                   raw_tradestatus_value, raw_tradestatus_quality,
                   qfq_open, qfq_open_quality,
                   qfq_high, qfq_high_quality,
                   qfq_low, qfq_low_quality,
                   qfq_close, qfq_close_quality,
                   qfq_preclose, qfq_preclose_quality,
                   qfq_price_quality,
                   qfq_volume, qfq_volume_quality, qfq_volume_unit_status,
                   qfq_amount, qfq_amount_quality, qfq_amount_unit_status,
                   qfq_turn_value, qfq_turn_quality,
                   qfq_tradestatus_value, qfq_tradestatus_quality,
                   qfq_is_st_value, qfq_is_st_quality,
                   qfq_bar_status,
                   qfq_response_session_date,
                   qfq_response_source_code,
                   qfq_adjustflag,
                   unit_contract_version
            FROM stock.source_raw_daily
            WHERE session_date <= %s
              AND source_symbol = ANY(%s)
            ORDER BY source_symbol, session_date
            """,
            (target_session, list(target_symbols)),
        )
        col_names = [desc[0] for desc in cursor.description]
        for raw_tuple in cursor.fetchall():
            rd = dict(zip(col_names, raw_tuple))
            sym_u = str(rd["source_symbol"]).upper()
            sdate = rd["session_date"]
            stored_rows_by_sym.setdefault(sym_u, {})[sdate] = rd
            ucv = rd.get("unit_contract_version")
            if isinstance(ucv, str) and ucv.strip():
                unit_versions_by_sym.setdefault(sym_u, set()).add(ucv.strip())
            is_confirmed_susp = (
                rd.get("qfq_bar_status") == "TARGET_PRESENT"
                and rd.get("qfq_tradestatus_quality") == "OBSERVED"
                and str(rd.get("qfq_tradestatus_value") or "") == "0"
            )
            if is_confirmed_susp:
                expected_suspended_dates_by_sym.setdefault(sym_u, set()).add(sdate)
            elif (
                rd.get("qfq_bar_status") == "TARGET_PRESENT"
                and rd.get("qfq_close_quality") == "OBSERVED"
                and rd.get("qfq_close") is not None
            ):
                expected_close_dates_by_sym.setdefault(sym_u, set()).add(sdate)
                if rd.get("qfq_price_quality") == "OBSERVED":
                    expected_ohlc_dates_by_sym.setdefault(sym_u, set()).add(sdate)

        all_ucvs = sorted(
            {v for vs in unit_versions_by_sym.values() for v in vs}
            | ({unit_contract.version} if unit_contract is not None else set())
        )
        if all_ucvs:
            cursor.execute(
                """
                SELECT unit_contract_version, close_input_unit, close_to_cny,
                       amount_input_unit, amount_to_cny, volume_input_unit,
                       volume_to_shares, turn_input_unit
                FROM stock.source_baostock_unit_contracts
                WHERE unit_contract_version = ANY(%s::text[])
                """,
                (all_ucvs,),
            )
            for row in cursor.fetchall():
                unit_contracts_by_version[str(row[0])] = BaoUnitContract(
                    version=str(row[0]),
                    close_input_unit=str(row[1]),
                    close_to_cny=Fraction(row[2]),
                    amount_input_unit=str(row[3]),
                    amount_to_cny=Fraction(row[4]),
                    volume_input_unit=str(row[5]),
                    volume_to_shares=Fraction(row[6]),
                    turn_input_unit=str(row[7]),
                )

    all_dates = [d for rows_map in stored_rows_by_sym.values() for d in rows_map.keys()]
    if not all_dates:
        return _empty_backfill_result(
            status="NO_STORED_HISTORY_FOR_EX_DIVIDEND",
            target_session=target_session,
            scan_sessions=scan_sessions,
            failed_symbols={sym: "NO_STORED_HISTORY_IN_PG" for sym in target_symbols},
        )
    history_start = min(all_dates)
    valid_official_window = tuple(
        d for d in official_calendar_sessions if history_start <= d <= target_session
    )
    history_session_count = max(1, len(valid_official_window) or len(set(all_dates)))

    # 校验并绑定唯一明确的单位合同
    failed_symbols: dict[str, str] = {}
    resolved_unit_by_sym: dict[str, BaoUnitContract] = {}
    query_symbols: list[str] = []
    for sym in target_symbols:
        if not stored_rows_by_sym.get(sym):
            failed_symbols[sym] = "NO_STORED_HISTORY_IN_PG"
            continue
        sym_ucvs = unit_versions_by_sym.get(sym, set())
        if unit_contract is not None:
            if sym_ucvs and sym_ucvs != {unit_contract.version}:
                failed_symbols[sym] = "EX_DIVIDEND_QFQ_UNIT_CONTRACT_CONFLICT"
                continue
            resolved_unit_by_sym[sym] = unit_contract
            query_symbols.append(sym)
        elif len(sym_ucvs) == 1:
            ucv_name = next(iter(sym_ucvs))
            uc_obj = unit_contracts_by_version.get(ucv_name)
            if uc_obj is None:
                failed_symbols[sym] = "EX_DIVIDEND_QFQ_UNIT_CONTRACT_UNREGISTERED"
                continue
            resolved_unit_by_sym[sym] = uc_obj
            query_symbols.append(sym)
        elif len(sym_ucvs) > 1:
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_UNIT_CONTRACT_AMBIGUOUS"
            continue
        else:
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_UNIT_CONTRACT_MISSING"
            continue

    if not query_symbols:
        return _empty_backfill_result(
            status="FAILED_NO_HISTORY_OVERWRITTEN",
            target_session=target_session,
            scan_sessions=scan_sessions,
            failed_symbols=failed_symbols,
            history_start=history_start,
        )

    source_policy = config.get("source_policy", {})
    primary = (
        source_policy.get("baostock_primary")
        if isinstance(source_policy, Mapping)
        else None
    )
    budget = primary.get("request_budget") if isinstance(primary, Mapping) else {}
    timeout_seconds = float(budget.get("query_timeout_seconds", 30.0))
    max_api_calls = int(budget.get("max_api_calls_per_batch", 100))

    raw_codes = tuple(query_symbols)
    query_started_at = datetime.now(_tz.utc)
    response = query_daily_range_rows(
        raw_codes,
        history_start.isoformat(),
        target_session.isoformat(),
        timeout_seconds=timeout_seconds,
        max_rows_per_symbol=_MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
        adjustflag="2",
        max_api_calls=max(max_api_calls, len(raw_codes)),
        target_session_count=history_session_count,
        transport=transport,
        config=config,
        enforce_quota=enforce_quota,
        bypass_cache=True,
        observation_context=target_session.isoformat(),
    )
    query_completed_at = datetime.now(_tz.utc)

    # 2. 校验顶层响应与逐股完整规范化（保留过滤前合法日期键集，绝不隐藏新 Bar）
    if not isinstance(response, Mapping) or response.get("status") == "LOGOUT_FAILED":
        top_err = (
            "EX_DIVIDEND_QFQ_SESSION_LOGOUT_FAILED"
            if isinstance(response, Mapping)
            and response.get("status") == "LOGOUT_FAILED"
            else "EX_DIVIDEND_QFQ_RESPONSE_INVALID"
        )
        for sym in query_symbols:
            failed_symbols[sym] = top_err
        return _empty_backfill_result(
            status="FAILED_NO_HISTORY_OVERWRITTEN",
            target_session=target_session,
            scan_sessions=scan_sessions,
            failed_symbols=failed_symbols,
            history_start=history_start,
        )

    required_fields = set(_FIELD_MAP.values()) | {"adjustflag"}
    results_by_code = response.get("responses")
    if not isinstance(results_by_code, Mapping):
        results_by_code = {}
    validated_rows_by_sym: dict[str, list[dict[str, Any]]] = {}
    validated_payload_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
    response_all_dates_by_sym: dict[str, set[date]] = {}
    validated_fields_by_sym: dict[str, list[str]] = {}
    validated_unit_versions: set[str] = set()

    for sym in query_symbols:
        entry = results_by_code.get(sym)
        if (
            not isinstance(entry, Mapping)
            or entry.get("status") != "RESPONSE_RECEIVED"
            or entry.get("complete") is not True
            or str(entry.get("query_error_code", "")) != "0"
            or str(entry.get("adjustflag", "")) != "2"
        ):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_FETCH_INCOMPLETE_OR_FAILED"
            continue
        raw_fields = entry.get("response_fields")
        if raw_fields is None:
            raw_fields = entry.get("fields")
        if (
            not isinstance(raw_fields, (list, tuple))
            or any(not isinstance(f, str) or not f.strip() for f in raw_fields)
            or len(raw_fields) != len(set(raw_fields))
            or not required_fields.issubset(set(raw_fields))
        ):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_RESPONSE_FIELDS_INCOMPLETE"
            continue
        returned_fields = [str(f) for f in raw_fields]
        rows = entry.get("rows")
        if not isinstance(rows, list):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_ROWS_INVALID"
            continue

        sym_unit_obj = resolved_unit_by_sym[sym]
        norm_sessions = (
            valid_official_window
            if valid_official_window
            else tuple(sorted(stored_rows_by_sym[sym].keys()))
        )
        observations, norm_err = _normalize_daily_response_rows(
            sym,
            rows,
            returned_fields,
            sessions=norm_sessions,
            cutoff=target_session,
            units=sym_unit_obj,
            adjustflag="2",
        )
        if norm_err is not None:
            failed_symbols[sym] = f"EX_DIVIDEND_QFQ_CONTRACT_INVALID:{norm_err}"
            continue

        # E01：保存过滤前规范响应完整键集合，绝不静默吞掉 PG 原无日期
        response_all_dates_by_sym[sym] = set(observations.keys())
        stored_map = stored_rows_by_sym[sym]
        payload_by_date: dict[date, dict[str, Any]] = {}
        payload_err: str | None = None
        for sdate, obs in sorted(observations.items()):
            if sdate not in stored_map:
                continue
            try:
                qfq_p = baostock_price_facts._qfq_payload(
                    {"qfq_observation": obs},
                    request_complete=True,
                    response_fields=tuple(returned_fields),
                )
            except Exception as exc:  # noqa: BLE001
                payload_err = f"EX_DIVIDEND_QFQ_PAYLOAD_INVALID:{getattr(exc, 'code', type(exc).__name__)}"
                break
            if (
                qfq_p.get("qfq_bar_status") != "TARGET_PRESENT"
                or str(qfq_p.get("qfq_response_source_code") or "").strip().lower()
                != sym.lower()
                or qfq_p.get("qfq_response_session_date") != sdate
                or qfq_p.get("qfq_adjustflag") != 2
            ):
                payload_err = "EX_DIVIDEND_QFQ_RESPONSE_IDENTITY_INVALID"
                break
            qfq_p["session_date"] = sdate
            payload_by_date[sdate] = qfq_p
        if payload_err is not None:
            failed_symbols[sym] = payload_err
            continue

        expected_ohlc_dates = expected_ohlc_dates_by_sym.get(sym, set())
        expected_close_dates = expected_close_dates_by_sym.get(sym, set())
        covered_full_ohlc_dates = {
            d
            for d, item in payload_by_date.items()
            if item.get("qfq_bar_status") == "TARGET_PRESENT"
            and item.get("qfq_price_quality") == "OBSERVED"
            and item.get("qfq_close_quality") == "OBSERVED"
            and item.get("qfq_open") is not None
            and item.get("qfq_high") is not None
            and item.get("qfq_low") is not None
            and item.get("qfq_close") is not None
            and str(item.get("qfq_tradestatus_value") or "") != "0"
        }
        covered_close_dates = {
            d
            for d, item in payload_by_date.items()
            if item.get("qfq_bar_status") == "TARGET_PRESENT"
            and item.get("qfq_close_quality") == "OBSERVED"
            and item.get("qfq_close") is not None
            and str(item.get("qfq_tradestatus_value") or "") != "0"
        }
        missing_ohlc = expected_ohlc_dates - covered_full_ohlc_dates
        missing_close = expected_close_dates - covered_close_dates
        if missing_ohlc or missing_close:
            failed_symbols[sym] = (
                f"EX_DIVIDEND_QFQ_HISTORY_INCOMPLETE(ohlc_missing={len(missing_ohlc)},close_missing={len(missing_close)})"
            )
            continue

        susp_conflict = False
        for susp_d in expected_suspended_dates_by_sym.get(sym, set()):
            cand = payload_by_date.get(susp_d)
            if cand is not None and not (
                cand.get("qfq_tradestatus_quality") == "OBSERVED"
                and str(cand.get("qfq_tradestatus_value") or "") == "0"
            ):
                susp_conflict = True
                break
        if susp_conflict:
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_SUSPENSION_STATUS_CONFLICT"
            continue

        anchor_day: date | None = None
        for d in sorted(stored_map.keys(), reverse=True):
            old_row = stored_map[d]
            if (
                old_row.get("qfq_bar_status") == "TARGET_PRESENT"
                and old_row.get("qfq_close_quality") == "OBSERVED"
                and old_row.get("qfq_close") is not None
                and str(old_row.get("qfq_tradestatus_value") or "") != "0"
            ):
                anchor_day = d
                break
        if anchor_day is None or anchor_day not in payload_by_date:
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_TARGET_ANCHOR_MISSING"
            continue
        old_anchor = stored_map[anchor_day]
        anchor_close_f = _to_fraction_safe(old_anchor.get("qfq_close"))
        anchor_preclose_f = _to_fraction_safe(old_anchor.get("qfq_preclose"))
        parsed_anchor = payload_by_date[anchor_day]
        parsed_anchor_close = _to_fraction_safe(parsed_anchor.get("qfq_close"))
        if (
            anchor_close_f is None
            or parsed_anchor_close is None
            or abs(parsed_anchor_close - anchor_close_f)
            > BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        ):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_TARGET_ANCHOR_MISMATCH"
            continue

        prior_actual_dates = sorted(d for d in covered_close_dates if d < anchor_day)
        if prior_actual_dates:
            if anchor_preclose_f is None:
                failed_symbols[sym] = "EX_DIVIDEND_QFQ_TARGET_PRECLOSE_ANCHOR_MISSING"
                continue
            prev_parsed_close = _to_fraction_safe(
                payload_by_date[prior_actual_dates[-1]].get("qfq_close")
            )
            if (
                prev_parsed_close is None
                or abs(prev_parsed_close - anchor_preclose_f)
                > BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
            ):
                failed_symbols[sym] = "EX_DIVIDEND_QFQ_PRECLOSE_CONTINUITY_MISMATCH"
                continue

        rows_for_pg = [payload_by_date[d] for d in sorted(payload_by_date)]
        if not rows_for_pg:
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_NO_MATCHING_STORED_ROWS"
            continue
        merged_check_by_date: dict[date, dict[str, Any]] = {}
        for d, old_row in stored_map.items():
            if d in payload_by_date:
                new_p = payload_by_date[d]
                merged_check_by_date[d] = {
                    **old_row,
                    **new_p,
                    "qfq_source_capture_id": 1,
                    "qfq_price_coordinate": "FORWARD_ADJUSTED",
                }
            else:
                merged_check_by_date[d] = {
                    **old_row,
                    "qfq_price_coordinate": "FORWARD_ADJUSTED",
                }
        sym_min_d = rows_for_pg[0]["session_date"]
        sym_max_d = rows_for_pg[-1]["session_date"]
        if not qfq_series_economically_comparable(
            merged_check_by_date,
            sym_min_d,
            sym_max_d,
            official_sessions=valid_official_window or None,
        ):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_SERIES_NOT_ECONOMICALLY_COMPARABLE"
            continue

        validated_rows_by_sym[sym] = rows_for_pg
        validated_payload_by_sym[sym] = payload_by_date
        validated_fields_by_sym[sym] = returned_fields
        validated_unit_versions.add(sym_unit_obj.version)

    if not validated_rows_by_sym:
        return _empty_backfill_result(
            status="FAILED_NO_HISTORY_OVERWRITTEN",
            target_session=target_session,
            scan_sessions=scan_sessions,
            failed_symbols=failed_symbols,
            history_start=history_start,
        )

    if len(validated_unit_versions) != 1:
        for sym in list(validated_rows_by_sym):
            failed_symbols[sym] = "EX_DIVIDEND_QFQ_BATCH_UNIT_CONTRACT_MIXED"
        return _empty_backfill_result(
            status="FAILED_NO_HISTORY_OVERWRITTEN",
            target_session=target_session,
            scan_sessions=scan_sessions,
            failed_symbols=failed_symbols,
            history_start=history_start,
        )

    validated_symbols = sorted(validated_rows_by_sym)
    effective_unit_contract = next(iter(validated_unit_versions))
    effective_unit_obj = resolved_unit_by_sym[validated_symbols[0]]

    # E02 & C01：写入前执行三态实证分类（从真实字段小数位推导误差界，绝不默认 1e-4）
    batch_classification = classify_batch_qfq_rebase(
        validated_symbols=validated_symbols,
        stored_rows_by_sym=stored_rows_by_sym,
        new_payload_by_sym=validated_payload_by_sym,
        response_all_dates_by_sym=response_all_dates_by_sym,
        detected_events_by_sym=detected_events_by_sym,
        official_sessions=valid_official_window or None,
        raw_changed_symbols=raw_changed_symbols,
    )

    # 3. 同事务校对分类依据旧行、写入新 QFQ 规范响应并原子执行派生失效回调
    affected_dates_sorted = sorted(
        {
            item["session_date"]
            for rows in validated_rows_by_sym.values()
            for item in rows
        }
    )
    min_written_date = affected_dates_sorted[0]
    max_written_date = affected_dates_sorted[-1]
    capture_uuid = uuid4()
    updated_rows = 0
    per_symbol_counts: dict[str, int] = {}
    new_qfq_capture_id: int | None = None
    expected_keys_written: dict[tuple[str, date], dict[str, Any]] = {}
    in_tx_callback_result: Any = None

    ex_div_events_out: dict[str, list[str]] = {}
    ex_div_sessions_out: dict[str, str] = {}
    for sym in validated_symbols:
        cls_obj = batch_classification.classifications_by_symbol.get(sym)
        ev_days = (
            cls_obj.event_sessions
            if cls_obj is not None and cls_obj.event_sessions
            else detected_events_by_sym.get(sym, ())
        )
        if ev_days:
            ex_div_events_out[sym] = [d.isoformat() for d in ev_days]
            ex_div_sessions_out[sym] = ev_days[0].isoformat()

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _conn,
        cursor,
        _scope,
    ):
        # E03 & C02：同事务一致性校对——补全分类所依据的全部关键字段投影，防并发脏读
        _tx_snapshot_cols = (
            "qfq_source_capture_id",
            "bar_status",
            "raw_close",
            "raw_preclose",
            "raw_close_quality",
            "raw_preclose_quality",
            "qfq_open",
            "qfq_high",
            "qfq_low",
            "qfq_close",
            "qfq_preclose",
            "qfq_price_quality",
            "qfq_open_quality",
            "qfq_high_quality",
            "qfq_low_quality",
            "qfq_close_quality",
            "qfq_preclose_quality",
            "qfq_volume",
            "qfq_amount",
            "qfq_turn_value",
            "qfq_volume_quality",
            "qfq_amount_quality",
            "qfq_turn_quality",
            "qfq_bar_status",
            "qfq_tradestatus_value",
            "qfq_tradestatus_quality",
            "qfq_is_st_value",
            "qfq_is_st_quality",
        )
        cursor.execute(
            f"""
            SELECT source_symbol,
                   session_date,
                   {", ".join(_tx_snapshot_cols)}
            FROM stock.source_raw_daily
            WHERE session_date <= %s
              AND source_symbol = ANY(%s)
            FOR UPDATE
            """,
            (target_session, validated_symbols),
        )
        tx_cols = [desc[0] for desc in cursor.description]
        tx_rows_by_key: dict[tuple[str, date], dict[str, Any]] = {}
        for row_t in cursor.fetchall():
            rd_tx = dict(zip(tx_cols, row_t))
            tx_rows_by_key[
                (str(rd_tx["source_symbol"]).upper(), rd_tx["session_date"])
            ] = rd_tx

        expected_old_keys = {
            (sym, d)
            for sym in validated_symbols
            for d in stored_rows_by_sym.get(sym, {}).keys()
        }
        if set(tx_rows_by_key.keys()) != expected_old_keys:
            raise BaoStockDailyJobError(
                "EX_DIVIDEND_QFQ_CONCURRENT_SNAPSHOT_CHANGED",
                "除权换基写事务内历史键集与分类前快照不一致，已回滚事务。",
            )
        for (sym, sdate), tx_row in tx_rows_by_key.items():
            old_row = stored_rows_by_sym[sym][sdate]
            for chk_col in _tx_snapshot_cols:
                if tx_row.get(chk_col) != old_row.get(chk_col):
                    raise BaoStockDailyJobError(
                        "EX_DIVIDEND_QFQ_CONCURRENT_SNAPSHOT_CHANGED",
                        f"除权换基写事务内 {sym}@{sdate.isoformat()} 列 {chk_col} 与分类前快照不一致，已回滚事务。",
                    )

        baostock_price_facts._ensure_unit_contract(cursor, effective_unit_obj)
        cursor.execute(
            """
            INSERT INTO stock.source_captures
              (provider, capture_uuid, range_start_session, range_end_session,
               price_coordinates, parser_contract, read_started_at, validated_at,
               source_available_at, source_time_quality, source_clock_role,
               normalized_count, requested_symbol_count, unit_contract_version)
            VALUES ('BAOSTOCK', %s, %s, %s, %s, %s, %s, %s, NULL,
                    'NON_PIT_OBSERVED', 'BAOSTOCK_QUERY_CAPTURED_NON_PIT',
                    0, %s, %s)
            RETURNING capture_id
            """,
            (
                capture_uuid,
                min_written_date,
                max_written_date,
                ["FORWARD_ADJUSTED"],
                "BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1",
                query_started_at,
                query_completed_at,
                len(validated_symbols),
                effective_unit_contract,
            ),
        )
        new_qfq_capture_id = int(cursor.fetchone()[0])

        for sym in validated_symbols:
            sym_rows = validated_rows_by_sym[sym]
            sym_fields = validated_fields_by_sym[sym]
            sym_dates = [r["session_date"] for r in sym_rows]
            sym_min = min(sym_dates)
            sym_max = max(sym_dates)
            cursor.execute(
                """
                INSERT INTO stock.source_capture_requests
                  (capture_id, source_code, adjustment_flag,
                   range_start_session, range_end_session,
                   eligible_start_session, eligible_end_session,
                   request_status, attempt_count, completed_through_session,
                   response_row_count, returned_fields,
                   last_attempt_started_at, last_attempt_completed_at)
                VALUES (%s, %s, '2', %s, %s, %s, %s,
                        'COMPLETED', 1, %s, %s, %s, %s, %s)
                """,
                (
                    new_qfq_capture_id,
                    sym.lower(),
                    min_written_date,
                    max_written_date,
                    sym_min,
                    sym_max,
                    sym_max,
                    len(sym_rows),
                    sym_fields,
                    query_started_at,
                    query_completed_at,
                ),
            )
            sym_updated = 0
            for item in sym_rows:
                sdate = item["session_date"]
                cursor.execute(
                    """
                    UPDATE stock.source_raw_daily
                    SET qfq_source_capture_id = %s,
                        qfq_open = %s,
                        qfq_open_quality = %s,
                        qfq_open_reason = %s,
                        qfq_high = %s,
                        qfq_high_quality = %s,
                        qfq_high_reason = %s,
                        qfq_low = %s,
                        qfq_low_quality = %s,
                        qfq_low_reason = %s,
                        qfq_close = %s,
                        qfq_close_quality = %s,
                        qfq_close_reason = %s,
                        qfq_preclose = %s,
                        qfq_preclose_quality = %s,
                        qfq_preclose_reason = %s,
                        qfq_price_quality = %s,
                        qfq_price_reason = %s,
                        qfq_volume = %s,
                        qfq_volume_quality = %s,
                        qfq_volume_reason = %s,
                        qfq_volume_unit_status = %s,
                        qfq_amount = %s,
                        qfq_amount_quality = %s,
                        qfq_amount_reason = %s,
                        qfq_amount_unit_status = %s,
                        qfq_turn_value = %s,
                        qfq_turn_quality = %s,
                        qfq_turn_reason = %s,
                        qfq_tradestatus_value = %s,
                        qfq_tradestatus_quality = %s,
                        qfq_tradestatus_reason = %s,
                        qfq_is_st_value = %s,
                        qfq_is_st_quality = %s,
                        qfq_is_st_reason = %s,
                        qfq_bar_status = %s,
                        qfq_bar_reason = %s,
                        qfq_response_session_date = %s,
                        qfq_response_source_code = %s,
                        qfq_adjustflag = 2,
                        qfq_response_fields = %s,
                        qfq_observed_started_at = %s,
                        qfq_observed_completed_at = %s
                    WHERE source_symbol = %s
                      AND session_date = %s
                    """,
                    (
                        new_qfq_capture_id,
                        item["qfq_open"],
                        item["qfq_open_quality"],
                        item["qfq_open_reason"],
                        item["qfq_high"],
                        item["qfq_high_quality"],
                        item["qfq_high_reason"],
                        item["qfq_low"],
                        item["qfq_low_quality"],
                        item["qfq_low_reason"],
                        item["qfq_close"],
                        item["qfq_close_quality"],
                        item["qfq_close_reason"],
                        item["qfq_preclose"],
                        item["qfq_preclose_quality"],
                        item["qfq_preclose_reason"],
                        item["qfq_price_quality"],
                        item["qfq_price_reason"],
                        item["qfq_volume"],
                        item["qfq_volume_quality"],
                        item["qfq_volume_reason"],
                        item["qfq_volume_unit_status"],
                        item["qfq_amount"],
                        item["qfq_amount_quality"],
                        item["qfq_amount_reason"],
                        item["qfq_amount_unit_status"],
                        item["qfq_turn_value"],
                        item["qfq_turn_quality"],
                        item["qfq_turn_reason"],
                        item["qfq_tradestatus_value"],
                        item["qfq_tradestatus_quality"],
                        item["qfq_tradestatus_reason"],
                        item["qfq_is_st_value"],
                        item["qfq_is_st_quality"],
                        item["qfq_is_st_reason"],
                        item["qfq_bar_status"],
                        item["qfq_bar_reason"],
                        item["qfq_response_session_date"],
                        item["qfq_response_source_code"],
                        sym_fields,
                        query_started_at,
                        query_completed_at,
                        sym,
                        sdate,
                    ),
                )
                if int(cursor.rowcount or 0) != 1:
                    raise BaoStockDailyJobError(
                        "EX_DIVIDEND_QFQ_UPDATE_ROWCOUNT_MISMATCH",
                        f"除权换基更新 {sym}@{sdate.isoformat()} 影响行数={cursor.rowcount}，预期=1，已回滚事务。",
                    )
                sym_updated += 1
                expected_keys_written[(sym, sdate)] = item
            if sym_updated != len(sym_rows):
                raise BaoStockDailyJobError(
                    "EX_DIVIDEND_QFQ_SYMBOL_ROWCOUNT_MISMATCH",
                    f"除权换基更新 {sym} 总行数={sym_updated}，预期={len(sym_rows)}，已回滚事务。",
                )
            per_symbol_counts[sym] = sym_updated
            updated_rows += sym_updated

        cursor.execute(
            """
            UPDATE stock.source_captures
            SET normalized_count = %s,
                validated_at = %s
            WHERE capture_id = %s
            """,
            (updated_rows, datetime.now(_tz.utc), new_qfq_capture_id),
        )

        # 同事务按真实换基证券与日期标记受影响本日及跨停牌后继有效 Bar 为 PENDING，防换基回写遗漏脏边
        if expected_keys_written:
            from stock_a.storage.postgres import completeness_ledger

            dirty_days = completeness_ledger.mark_qfq_exdiv_dirty_edges_in_cursor(
                cursor,
                dirty_symbol_dates=sorted(expected_keys_written.keys()),
                reason="EXDIV_REBASE_WRITTEN",
            )
            completeness_ledger.refresh_price_domain_completeness_in_cursor(
                cursor,
                sessions=sorted({day for _, day in expected_keys_written}),
                domains=("BAOSTOCK_QFQ",),
                dirty_qfq_sessions=dirty_days,
            )

        # E03：在同一写事务内执行派生失效回调；若回调抛异常，本批换基与派生失效一起原子回滚
        if on_rebased_in_tx is not None:
            rebase_tx_summary = {
                "target_session": target_session,
                "cutoff": cutoff,
                "new_qfq_capture_id": new_qfq_capture_id,
                "symbols": tuple(validated_symbols),
                "affected_sessions": tuple(affected_dates_sorted),
                "pure_proportional_symbols": batch_classification.pure_proportional_symbols,
                "rounding_compatible_symbols": batch_classification.rounding_compatible_symbols,
                "non_proportional_symbols": batch_classification.non_proportional_symbols,
                "pure_proportional_events_by_symbol": dict(
                    batch_classification.pure_proportional_events_by_symbol
                ),
                "rounding_compatible_events_by_symbol": dict(
                    batch_classification.rounding_compatible_events_by_symbol
                ),
                "non_proportional_reasons_by_symbol": dict(
                    batch_classification.non_proportional_reasons_by_symbol
                ),
                "actual_changed_dates_by_symbol": dict(
                    batch_classification.actual_changed_dates_by_symbol
                ),
                "ex_dividend_events_by_symbol": {
                    sym: tuple(date.fromisoformat(d_s) for d_s in d_list)
                    for sym, d_list in ex_div_events_out.items()
                },
                "extra_response_dates_by_symbol": dict(
                    batch_classification.extra_response_dates_by_symbol
                ),
                "affected_sessions_by_symbol": {
                    sym: tuple(
                        sorted(r["session_date"] for r in validated_rows_by_sym[sym])
                    )
                    for sym in validated_symbols
                },
            }
            in_tx_callback_result = on_rebased_in_tx(cursor, rebase_tx_summary)

    # 4. 事务提交后独立只读事务读回核验；C02：写事务已提交，无论读回是否抛异常均须清旧缓存
    from stock_a.storage.postgres import data_jobs as data_job_pg

    try:
        readback_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
        with source_raw._transaction(
            config, write=False, statement_timeout_ms=15000
        ) as (
            _conn,
            cursor,
            _scope,
        ):
            cursor.execute(
                """
                SELECT source_symbol, session_date, source_capture_id,
                       raw_source_capture_id, qfq_source_capture_id,
                       bar_status, raw_open, raw_high, raw_low, raw_close, raw_preclose,
                       raw_close_quality, raw_preclose_quality, price_quality,
                       qfq_open, qfq_high, qfq_low, qfq_close, qfq_preclose,
                       qfq_price_quality, qfq_close_quality, qfq_preclose_quality,
                       qfq_bar_status, qfq_adjustflag,
                       qfq_response_session_date, qfq_response_source_code,
                       qfq_tradestatus_value, qfq_tradestatus_quality,
                       CASE WHEN qfq_adjustflag::text = '2' THEN 'FORWARD_ADJUSTED' ELSE NULL END AS qfq_price_coordinate
                FROM stock.source_raw_daily
                WHERE source_symbol = ANY(%s::text[])
                  AND session_date >= %s
                  AND session_date <= %s
                ORDER BY source_symbol, session_date
                """,
                (validated_symbols, min_written_date, max_written_date),
            )
            rb_cols = [desc[0] for desc in cursor.description]
            for rb_tuple in cursor.fetchall():
                rb_row = dict(zip(rb_cols, rb_tuple))
                readback_by_sym.setdefault(str(rb_row["source_symbol"]).upper(), {})[
                    rb_row["session_date"]
                ] = rb_row

        actual_rebased_keys: set[tuple[str, date]] = set()
        for (sym, sdate), exp_item in expected_keys_written.items():
            rb_row = readback_by_sym.get(sym, {}).get(sdate)
            old_row = stored_rows_by_sym.get(sym, {}).get(sdate)
            if rb_row is None or old_row is None:
                raise BaoStockDailyJobError(
                    "EX_DIVIDEND_QFQ_READBACK_MISSING",
                    f"除权换基独立读回缺少业务键 {sym}@{sdate.isoformat()}。",
                )
            if rb_row.get("qfq_source_capture_id") != new_qfq_capture_id:
                raise BaoStockDailyJobError(
                    "EX_DIVIDEND_QFQ_READBACK_CAPTURE_MISMATCH",
                    f"除权换基独立读回 {sym}@{sdate.isoformat()} 的 qfq_source_capture_id 不等于新捕获 {new_qfq_capture_id}。",
                )
            actual_rebased_keys.add((sym, sdate))
            for q_col in (
                "qfq_open",
                "qfq_high",
                "qfq_low",
                "qfq_close",
                "qfq_preclose",
                "qfq_price_quality",
                "qfq_close_quality",
                "qfq_bar_status",
            ):
                if rb_row.get(q_col) != exp_item.get(q_col):
                    raise BaoStockDailyJobError(
                        "EX_DIVIDEND_QFQ_READBACK_VALUE_MISMATCH",
                        f"除权换基独立读回 {sym}@{sdate.isoformat()} 列 {q_col} 与写入值不一致。",
                    )
            for raw_col in (
                "source_capture_id",
                "raw_source_capture_id",
                "raw_open",
                "raw_high",
                "raw_low",
                "raw_close",
                "raw_preclose",
            ):
                if rb_row.get(raw_col) != old_row.get(raw_col):
                    raise BaoStockDailyJobError(
                        "EX_DIVIDEND_QFQ_RAW3_MUTATED",
                        f"除权换基独立读回发现未复权列 {raw_col} 在 {sym}@{sdate.isoformat()} 被非法改动。",
                    )

        if actual_rebased_keys != set(expected_keys_written.keys()):
            raise BaoStockDailyJobError(
                "EX_DIVIDEND_QFQ_READBACK_KEYSET_MISMATCH",
                "除权换基独立读回更新键集合与预期写入键集合不一致。",
            )
        for sym in validated_symbols:
            sym_dates_written = sorted(
                r["session_date"] for r in validated_rows_by_sym[sym]
            )
            if not qfq_series_economically_comparable(
                readback_by_sym.get(sym, {}),
                sym_dates_written[0],
                sym_dates_written[-1],
                official_sessions=valid_official_window or None,
            ):
                raise BaoStockDailyJobError(
                    "EX_DIVIDEND_QFQ_READBACK_NOT_COMPARABLE",
                    f"除权换基独立读回 {sym} 区间未通过经济坐标连续可比核验。",
                )
    finally:
        data_job_pg.clear_raw_coverage_caches()

    updated_rows_by_session: dict[str, int] = {}
    for _sym, sdate in expected_keys_written:
        d_iso = sdate.isoformat()
        updated_rows_by_session[d_iso] = updated_rows_by_session.get(d_iso, 0) + 1

    return {
        "status": "PARTIAL_BACKFILLED" if failed_symbols else "BACKFILLED",
        "target_session": target_session.isoformat(),
        "scanned_sessions": [d.isoformat() for d in scan_sessions],
        "history_start": history_start.isoformat(),
        "affected_history_start": min_written_date.isoformat(),
        "affected_history_end": max_written_date.isoformat(),
        "affected_sessions": [d.isoformat() for d in affected_dates_sorted],
        "ex_dividend_sessions_by_symbol": ex_div_sessions_out,
        "ex_dividend_events_by_symbol": ex_div_events_out,
        "pure_proportional_symbols": list(
            batch_classification.pure_proportional_symbols
        ),
        "rounding_compatible_symbols": list(
            batch_classification.rounding_compatible_symbols
        ),
        "non_proportional_symbols": list(batch_classification.non_proportional_symbols),
        "pure_proportional_events_by_symbol": {
            sym: [d.isoformat() for d in evs]
            for sym, evs in batch_classification.pure_proportional_events_by_symbol.items()
        },
        "rounding_compatible_events_by_symbol": {
            sym: [d.isoformat() for d in evs]
            for sym, evs in batch_classification.rounding_compatible_events_by_symbol.items()
        },
        "non_proportional_reasons_by_symbol": dict(
            batch_classification.non_proportional_reasons_by_symbol
        ),
        "actual_changed_dates_by_symbol": {
            sym: [d.isoformat() for d in ds]
            for sym, ds in batch_classification.actual_changed_dates_by_symbol.items()
        },
        "extra_response_dates_by_symbol": {
            sym: [d.isoformat() for d in ds]
            for sym, ds in batch_classification.extra_response_dates_by_symbol.items()
        },
        "in_tx_invalidation_report": in_tx_callback_result,
        "new_qfq_capture_id": new_qfq_capture_id,
        "capture_uuid": str(capture_uuid),
        "symbols": validated_symbols,
        "failed_symbols": failed_symbols,
        "per_symbol_rows": per_symbol_counts,
        "updated_rows": updated_rows,
        "updated_rows_by_session": updated_rows_by_session,
        "readback_verified": True,
    }
