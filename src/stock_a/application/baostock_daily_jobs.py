"""用户手动触发的有界BaoStock日线读取、规范化与PG保存（M03 拆分后主采集入口）。

请求规划/拆段/合并归属 baostock_daily_planning.py，全市场快路径归属 baostock_market_day.py，
错误分类/脱敏统一复用 data_jobs_errors.py（已删除重复实现）。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from math import isfinite
from time import perf_counter, sleep
from typing import Any
from uuid import UUID

from stock_a.application.baostock_daily_planning import (
    BaoStockDailyJobError,
    BaoStockDailyValuation,
    BaoStockPriceWindowRecord,
    BaoStockQfqOhlc,
    _CAPTURE_CLOCK_ROLE,
    _FIELD_MAP,
    _FIELD_NAMES,
    _MAX_CALENDAR_DAYS_PER_RANGE,
    _MAX_LOGIN_BATCHES_PER_JOB,
    _MAX_QUERIES_PER_TARGET_SESSION,
    _MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
    _MAX_ROWS_PER_SYMBOL,
    _cacheable_daily_response,
    _merge_segmented_range_responses,
    _normalize_daily_response_rows,
    _read_raw_valuations,
    _readback_record_matches,
    _request_budget,
    _request_budget_plan,
    _response_time,
    _split_sessions_for_daily_range_query,
    _valid_sessions,
    plan_baostock_capture_batches,
)
from stock_a.application.baostock_market_day import fetch_baostock_market_day_window
from stock_a.application.data_jobs_errors import (
    classify_baostock_batch_exception as _classify_baostock_batch_exception,
    sanitize_error_text as _sanitize_error_text,
)
from stock_a.domain import ContractError, FieldValue
from stock_a.sources.baostock.client import query_daily_range_rows
from stock_a.sources.baostock.daily import (
    BaoDailyObservation,
    BaoStockResponseContractError,
    BaoUnitContract,
    normalize_daily_row,
)
from stock_a.sources.baostock.identity import normalize_baostock_symbol
from stock_a.storage.postgres import baostock as postgres_baostock


def fetch_baostock_price_window(
    symbols: Sequence[str],
    official_sessions: Sequence[date],
    *,
    cutoff: date,
    units: BaoUnitContract,
    max_api_calls_per_batch: int,
    max_login_batches: int,
    query_timeout_seconds: float,
    max_history_session_count: int,
    max_retry_attempts: int,
    retry_backoff_seconds: float,
    coordinates: Sequence[str] | None = None,
    transport: object | None = None,
    request_attempt_offsets: Mapping[str, Mapping[str, int]] | None = None,
    config: Mapping[str, Any] | None = None,
    progress_callback: Any | None = None,
    enforce_quota: bool = False,
    bypass_cache: bool = False,
    observation_context: str | None = None,
) -> dict[str, Any]:
    """按显式证券和官方会话读取并配对BaoStock未复权/前复权价格。"""
    if (
        not isinstance(symbols, Sequence)
        or isinstance(symbols, (str, bytes))
        or not symbols
    ):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_REQUIRED", "必须显式提供BaoStock证券代码"
        )
    normalized_symbols = tuple(normalize_baostock_symbol(value) for value in symbols)
    if any(value is None for value in normalized_symbols) or len(
        set(normalized_symbols)
    ) != len(normalized_symbols):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_INVALID", "BaoStock证券代码须有效且不重复"
        )
    if (
        not isinstance(official_sessions, Sequence)
        or isinstance(official_sessions, (str, bytes))
        or not official_sessions
        or any(type(value) is not date for value in official_sessions)
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
        or type(max_history_session_count) is not int
        or not 1 <= max_history_session_count <= 250
        or len(official_sessions) > max_history_session_count
        or type(cutoff) is not date
        or any(value > cutoff for value in official_sessions)
    ):
        raise BaoStockDailyJobError(
            "OFFICIAL_SESSION_REQUIRED",
            "必须提供唯一、递增且不超过cutoff的1至250个官方会话",
        )
    if not isinstance(units, BaoUnitContract):
        raise BaoStockDailyJobError("UNIT_CONTRACT_REQUIRED", "缺少BaoStock单位合同")
    if (
        type(max_api_calls_per_batch) is not int
        or not 1 <= max_api_calls_per_batch <= 100
        or type(max_login_batches) is not int
        or not 1 <= max_login_batches <= _MAX_LOGIN_BATCHES_PER_JOB
        or type(max_retry_attempts) is not int
        or not 0 <= max_retry_attempts <= 3
        or isinstance(query_timeout_seconds, bool)
        or not isinstance(query_timeout_seconds, (int, float))
        or not isfinite(float(query_timeout_seconds))
        or not 0.2 <= float(query_timeout_seconds) <= 30.0
        or isinstance(retry_backoff_seconds, bool)
        or not isinstance(retry_backoff_seconds, (int, float))
        or not isfinite(float(retry_backoff_seconds))
        or not 0 <= float(retry_backoff_seconds) <= 60.0
    ):
        raise BaoStockDailyJobError(
            "REQUEST_BUDGET_INVALID",
            "API/登录预算、重试次数、超时或退避时间超出有界合同",
        )

    target_sessions = tuple(official_sessions)
    session_segments = _split_sessions_for_daily_range_query(target_sessions)
    source_symbols = tuple(normalized_symbols)
    all_coordinate_specs = (("3", "RAW_UNADJUSTED"),)
    selected_coordinates = (
        tuple(coordinates) if coordinates is not None else ("RAW_UNADJUSTED",)
    )
    if "FORWARD_ADJUSTED" in selected_coordinates:
        raise BaoStockDailyJobError(
            "QFQ_NETWORK_DOWNLOAD_RETIRED",
            "正式路径已退出 BaoStock adjustflag=2 前复权行情下载，请使用 RAW3 + 官方复权因子本地计算。",
        )
    if (
        not selected_coordinates
        or len(set(selected_coordinates)) != len(selected_coordinates)
        or any(
            coordinate not in {item[1] for item in all_coordinate_specs}
            for coordinate in selected_coordinates
        )
    ):
        raise BaoStockDailyJobError(
            "PRICE_COORDINATES_INVALID",
            "价格坐标下载请求仅允许 RAW_UNADJUSTED。",
        )
    coordinate_specs = tuple(
        item for item in all_coordinate_specs if item[1] in selected_coordinates
    )
    request_attempt_offsets = request_attempt_offsets or {}
    if not isinstance(request_attempt_offsets, Mapping) or any(
        not isinstance(attempts, Mapping)
        or any(
            symbol not in source_symbols
            or type(attempt_count) is not int
            or attempt_count < 0
            for symbol, attempt_count in attempts.items()
        )
        for attempts in request_attempt_offsets.values()
    ):
        raise BaoStockDailyJobError(
            "REQUEST_ATTEMPT_OFFSETS_INVALID",
            "来源请求台账中的历史尝试次数无效。",
        )
    request_attempts: dict[str, dict[str, dict[str, Any]]] = {
        coordinate: {
            symbol: {
                "request_started_at": None,
                "request_completed_at": None,
                "status": "NOT_ATTEMPTED",
                "response_row_count": 0,
                "attempt_count": int(
                    request_attempt_offsets.get(coordinate, {}).get(symbol, 0)
                ),
                "local_error": None,
                "returned_fields": None,
            }
            for symbol in normalized_symbols
        }
        for _, coordinate in coordinate_specs
    }
    initial_batches_per_coordinate = (
        len(source_symbols) + max_api_calls_per_batch - 1
    ) // max_api_calls_per_batch
    initial_login_batches = initial_batches_per_coordinate * len(coordinate_specs)
    total_api_budget = max_login_batches * max_api_calls_per_batch
    planned_api_calls = len(source_symbols) * len(coordinate_specs)
    started = perf_counter()

    if (
        initial_login_batches > max_login_batches
        or planned_api_calls > total_api_budget
    ):
        for by_symbol in request_attempts.values():
            for attempt in by_symbol.values():
                attempt["status"] = "NOT_ATTEMPTED_BUDGET"
                attempt["local_error"] = "REQUEST_BUDGET_EXCEEDED"
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "time_role": "NON_PIT_RETROSPECTIVE",
            "capture_clock_role": _CAPTURE_CLOCK_ROLE,
            "cutoff": cutoff.isoformat(),
            "target_sessions": [session.isoformat() for session in target_sessions],
            "requested_symbols": len(source_symbols),
            "planned_api_calls": planned_api_calls,
            "total_api_budget": total_api_budget,
            "max_api_calls_per_batch": max_api_calls_per_batch,
            "max_login_batches": max_login_batches,
            "required_initial_login_batches": initial_login_batches,
            "login_batches": 0,
            "login_budget_batches": 0,
            "login_batch_count_unknown": 0,
            "api_call_count_unknown_batches": 0,
            "api_calls": 0,
            "retry_count": 0,
            "retry_passes_used": 0,
            "records": (),
            "record_count": 0,
            "errors": (),
            "request_attempts": request_attempts,
            "unattempted_symbols": {
                coordinate: list(source_symbols) for _, coordinate in coordinate_specs
            },
            "coordinate_stats": {
                coordinate: {
                    "adjustflag": flag,
                    "api_calls": 0,
                    "login_batches": 0,
                    "elapsed_seconds": 0.0,
                    "successful_symbols": [],
                    "failed_symbols": [],
                    "unattempted_symbols": list(source_symbols),
                    "first_captured_at": None,
                    "last_captured_at": None,
                }
                for flag, coordinate in coordinate_specs
            },
            "reason": "初始双坐标请求超过显式登录/API预算，未登录、未发送查询",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
            "elapsed_seconds": perf_counter() - started,
        }

    raw_valuations: dict[str, dict[date, BaoStockDailyValuation]] = {}
    coordinate_rows: dict[str, dict[str, dict[date, BaoDailyObservation]]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    coordinate_capture_times: dict[str, dict[str, datetime]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    coordinate_session_capture_times: dict[str, dict[str, dict[date, datetime]]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    attempted_symbols: dict[str, set[str]] = {
        coordinate: set() for _, coordinate in coordinate_specs
    }
    coordinate_stats: dict[str, dict[str, Any]] = {
        coordinate: {
            "adjustflag": flag,
            "api_calls": 0,
            "login_batches": 0,
            "elapsed_seconds": 0.0,
            "successful_symbols": [],
            "failed_symbols": [],
            "unattempted_symbols": [],
            "first_captured_at": None,
            "last_captured_at": None,
        }
        for flag, coordinate in coordinate_specs
    }
    errors: list[dict[str, Any]] = []
    login_batches = 0
    login_budget_batches = 0
    login_batch_count_unknown = 0
    api_call_count_unknown_batches = 0
    api_calls = 0
    cache_hits = 0
    cache_misses = 0
    retry_api_calls = 0
    retry_passes_used = 0
    required_fields = {
        "date",
        "code",
        "open",
        "high",
        "low",
        "close",
        "preclose",
        "volume",
        "amount",
        "adjustflag",
        "turn",
        "tradestatus",
        "isST",
    }

    for attempt in range(max_retry_attempts + 1):
        if attempt > 0:
            if all(
                len(coordinate_rows[coordinate]) == len(source_symbols)
                for _, coordinate in coordinate_specs
            ):
                break
            if login_budget_batches >= max_login_batches:
                break
            retry_passes_used = attempt
            delay = min(float(retry_backoff_seconds) * (2 ** (attempt - 1)), 60.0)
            if delay > 0:
                sleep(delay)

        for adjustflag, coordinate in coordinate_specs:
            pending_symbols = [
                symbol
                for symbol in source_symbols
                if symbol not in coordinate_rows[coordinate]
            ]
            coordinate_started = perf_counter()
            for offset in range(0, len(pending_symbols), max_api_calls_per_batch):
                batch_symbols = tuple(
                    pending_symbols[offset : offset + max_api_calls_per_batch]
                )
                symbols_to_query = list(batch_symbols)

                network_response: Mapping[str, Any] = {}
                network_responses: Mapping[str, Any] = {}
                remote_attempted: set[str] = set()
                if symbols_to_query:
                    if login_budget_batches >= max_login_batches:
                        break
                    remaining_login_batches = max_login_batches - login_budget_batches
                    try:
                        if len(session_segments) == 1:
                            seg = session_segments[0]
                            network_response = query_daily_range_rows(
                                symbols=tuple(symbols_to_query),
                                start_date=seg[0].isoformat(),
                                end_date=seg[-1].isoformat(),
                                timeout_seconds=float(query_timeout_seconds),
                                max_rows_per_symbol=_MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
                                adjustflag=adjustflag,
                                max_api_calls=max_api_calls_per_batch,
                                target_session_count=len(seg),
                                transport=transport,
                                config=config,
                                enforce_quota=enforce_quota,
                                bypass_cache=bypass_cache,
                                observation_context=observation_context,
                                cache_response_valid=lambda symbol, response, _s=seg: (
                                    _cacheable_daily_response(
                                        symbol,
                                        response,
                                        sessions=_s,
                                        cutoff=cutoff,
                                        units=units,
                                        adjustflag=adjustflag,
                                    )
                                ),
                                required_sessions=seg,
                                max_login_batches=remaining_login_batches,
                            )
                        else:
                            seg_results: list[Mapping[str, Any]] = []
                            seg_login_left = remaining_login_batches
                            for seg in session_segments:
                                seg_res = query_daily_range_rows(
                                    symbols=tuple(symbols_to_query),
                                    start_date=seg[0].isoformat(),
                                    end_date=seg[-1].isoformat(),
                                    timeout_seconds=float(query_timeout_seconds),
                                    max_rows_per_symbol=_MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
                                    adjustflag=adjustflag,
                                    max_api_calls=max_api_calls_per_batch,
                                    target_session_count=len(seg),
                                    transport=transport,
                                    config=config,
                                    enforce_quota=enforce_quota,
                                    bypass_cache=bypass_cache,
                                    observation_context=observation_context,
                                    cache_response_valid=lambda symbol, response, _s=seg: (
                                        _cacheable_daily_response(
                                            symbol,
                                            response,
                                            sessions=_s,
                                            cutoff=cutoff,
                                            units=units,
                                            adjustflag=adjustflag,
                                        )
                                    ),
                                    required_sessions=seg,
                                    max_login_batches=max(0, seg_login_left),
                                )
                                seg_results.append(seg_res)
                                if isinstance(seg_res, Mapping):
                                    raw_slc = seg_res.get("login_calls")
                                    used_slc = (
                                        raw_slc
                                        if type(raw_slc) is int and raw_slc >= 0
                                        else (
                                            1
                                            if seg_res.get("login_attempted") is True
                                            else 0
                                        )
                                    )
                                    seg_login_left = max(0, seg_login_left - used_slc)
                            network_response = _merge_segmented_range_responses(
                                symbols_to_query, seg_results
                            )
                    except Exception as error:
                        login_budget_batches += 1
                        login_batch_count_unknown += 1
                        api_call_count_unknown_batches += 1
                        status_code, orig_err_code, retryable = (
                            _classify_baostock_batch_exception(error)
                        )
                        sanitized_msg = _sanitize_error_text(error, max_len=240)
                        err_detail = f"{orig_err_code}:{sanitized_msg[:120]}"
                        for symbol in symbols_to_query:
                            request_attempt = request_attempts[coordinate][symbol]
                            request_attempt["attempt_count"] += 1
                            request_attempt["status"] = status_code
                            request_attempt["local_error"] = err_detail
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "session_range": (
                                    f"{session_segments[0][0].isoformat()}..{session_segments[-1][-1].isoformat()}"
                                    if session_segments
                                    else None
                                ),
                                "symbols": list(symbols_to_query),
                                "status": status_code,
                                "error_code": orig_err_code,
                                "error_type": type(error).__name__,
                                "error_message": sanitized_msg,
                                "retryable": retryable,
                            }
                        )
                        if not retryable:
                            break
                        continue
                    if not isinstance(network_response, Mapping):
                        network_response = {}
                    session_cleanup_failed = (
                        network_response.get("status") == "LOGOUT_FAILED"
                    )
                    login_attempted = network_response.get("login_attempted") is True
                    raw_login_calls = network_response.get("login_calls")
                    if type(raw_login_calls) is int and raw_login_calls >= 0:
                        actual_login_calls = raw_login_calls
                    else:
                        actual_login_calls = 1 if login_attempted else 0
                    query_count = network_response.get("query_calls", 0)
                    extra_rebase_calls = network_response.get(
                        "qfq_rebase_refetch_calls", 0
                    )
                    seg_count = len(session_segments)
                    max_allowed_calls = min(
                        max_api_calls_per_batch * seg_count,
                        len(symbols_to_query) * seg_count
                        + (
                            extra_rebase_calls
                            if type(extra_rebase_calls) is int
                            and 0
                            <= extra_rebase_calls
                            <= len(symbols_to_query) * seg_count
                            else 0
                        ),
                    )
                    if (
                        type(query_count) is not int
                        or not 0 <= query_count <= max_allowed_calls
                    ):
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbols": list(symbols_to_query),
                                "status": "API_CALL_COUNT_INVALID",
                            }
                        )
                        query_count = (
                            min(max_allowed_calls, max(0, query_count))
                            if type(query_count) is int
                            else 0
                        )
                    if query_count > 0 and not login_attempted:
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbols": list(symbols_to_query),
                                "status": "API_CALLS_WITHOUT_LOGIN",
                            }
                        )
                        query_count = 0
                    if actual_login_calls > 0:
                        login_batches += actual_login_calls
                        login_budget_batches += actual_login_calls
                        coordinate_stats[coordinate]["login_batches"] += (
                            actual_login_calls
                        )
                    api_calls += query_count
                    coordinate_stats[coordinate]["api_calls"] += query_count
                    if attempt > 0:
                        retry_api_calls += query_count
                    cached_syms = set(network_response.get("cached_symbols") or ())
                    net_syms = set(
                        network_response.get("network_symbols")
                        if network_response.get("network_symbols") is not None
                        else symbols_to_query[:query_count]
                    )
                    cache_hits += int(
                        network_response.get("cache_hits") or len(cached_syms)
                    )
                    cache_misses += int(
                        network_response.get("cache_misses") or len(net_syms)
                    )
                    remote_attempted = cached_syms | net_syms
                    attempted_symbols[coordinate].update(remote_attempted)
                    remote_responses = network_response.get("responses")
                    if isinstance(remote_responses, Mapping):
                        network_responses = remote_responses
                response_map = network_responses
                batch_errors: list[dict[str, Any]] = []
                for symbol in batch_symbols:
                    if symbol not in remote_attempted:
                        if symbol in network_responses:
                            batch_errors.append(
                                {
                                    "adjustflag": adjustflag,
                                    "coordinate": coordinate,
                                    "attempt": attempt,
                                    "symbol": symbol,
                                    "status": "RESPONSE_FOR_UNATTEMPTED_SYMBOL",
                                }
                            )
                        continue
                    symbol_response = response_map.get(symbol)
                    request_attempt = request_attempts[coordinate][symbol]
                    request_attempt["attempt_count"] += 1
                    if isinstance(symbol_response, Mapping):
                        request_started_at = symbol_response.get("request_started_at")
                        request_completed_at = symbol_response.get(
                            "request_completed_at"
                        )
                        if request_attempt["request_started_at"] is None and isinstance(
                            request_started_at, str
                        ):
                            request_attempt["request_started_at"] = request_started_at
                        if isinstance(request_completed_at, str):
                            request_attempt["request_completed_at"] = (
                                request_completed_at
                            )
                    if isinstance(symbol_response, Mapping):
                        response_rows = symbol_response.get("rows")
                        request_attempt["response_row_count"] = (
                            len(response_rows) if isinstance(response_rows, list) else 0
                        )
                        request_attempt["status"] = (
                            "LOGOUT_FAILED"
                            if session_cleanup_failed
                            else symbol_response.get("status", "QUERY_FAILED")
                        )
                        request_attempt["local_error"] = (
                            network_response.get("logout_error_code") or "LOGOUT_FAILED"
                            if session_cleanup_failed
                            else symbol_response.get("local_error")
                            or symbol_response.get("query_error_code")
                        )
                        if isinstance(symbol_response.get("response_fields"), list):
                            request_attempt["returned_fields"] = tuple(
                                symbol_response["response_fields"]
                            )
                    else:
                        request_attempt["status"] = "NO_SYMBOL_RESPONSE"
                        request_attempt["response_row_count"] = 0
                        request_attempt["local_error"] = network_response.get("status")
                    if (
                        session_cleanup_failed
                        or not isinstance(symbol_response, Mapping)
                        or symbol_response.get("status") != "RESPONSE_RECEIVED"
                        or symbol_response.get("complete") is not True
                    ):
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": (
                                    "LOGOUT_FAILED"
                                    if session_cleanup_failed
                                    else symbol_response.get(
                                        "status", "NO_SYMBOL_RESPONSE"
                                    )
                                    if isinstance(symbol_response, Mapping)
                                    else "NO_SYMBOL_RESPONSE"
                                ),
                                "error_code": (
                                    network_response.get("logout_error_code")
                                    or "LOGOUT_FAILED"
                                    if session_cleanup_failed
                                    else symbol_response.get("local_error")
                                    if isinstance(symbol_response, Mapping)
                                    else network_response.get("status")
                                ),
                                "query_error_code": (
                                    symbol_response.get("query_error_code")
                                    if isinstance(symbol_response, Mapping)
                                    else None
                                ),
                            }
                        )
                        continue

                    response_fields = symbol_response.get("response_fields")
                    rows = symbol_response.get("rows")
                    if (
                        not isinstance(response_fields, list)
                        or len(response_fields) != len(set(response_fields))
                        or not required_fields.issubset(response_fields)
                        or not isinstance(rows, list)
                        or symbol_response.get("adjustflag") != adjustflag
                        or symbol_response.get("coordinate") != coordinate
                    ):
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = (
                            "RESPONSE_FIELDS_OR_COORDINATE_INVALID"
                        )
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": "RESPONSE_FIELDS_OR_COORDINATE_INVALID",
                            }
                        )
                        continue

                    request_attempt["returned_fields"] = tuple(response_fields)

                    try:
                        captured_at = _response_time(
                            symbol_response.get("request_completed_at")
                        )
                    except BaoStockDailyJobError as error:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = error.code
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": error.code,
                            }
                        )
                        continue

                    symbol_rows, invalid_reason = _normalize_daily_response_rows(
                        symbol,
                        rows,
                        response_fields,
                        sessions=target_sessions,
                        cutoff=cutoff,
                        units=units,
                        adjustflag=adjustflag,
                    )

                    if invalid_reason is not None:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = invalid_reason
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": invalid_reason,
                            }
                        )
                        continue

                    raw_row_clocks = symbol_response.get("row_completed_at_by_date")
                    session_clocks: dict[date, datetime] = {}
                    clock_invalid_code: str | None = None
                    if raw_row_clocks is not None:
                        if not isinstance(raw_row_clocks, Mapping):
                            clock_invalid_code = "CAPTURE_CLOCK_INVALID"
                        else:
                            for sess in symbol_rows:
                                sess_iso = sess.isoformat()
                                if sess_iso in raw_row_clocks:
                                    try:
                                        session_clocks[sess] = _response_time(
                                            raw_row_clocks[sess_iso]
                                        )
                                    except BaoStockDailyJobError as error:
                                        clock_invalid_code = error.code
                                        break
                                else:
                                    session_clocks[sess] = captured_at
                    else:
                        for sess in symbol_rows:
                            session_clocks[sess] = captured_at

                    if clock_invalid_code is not None:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = clock_invalid_code
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": clock_invalid_code,
                            }
                        )
                        continue

                    coordinate_rows[coordinate][symbol] = symbol_rows
                    if adjustflag == "3":
                        raw_valuations[symbol] = _read_raw_valuations(
                            symbol_response, session_clocks
                        )
                    coordinate_capture_times[coordinate][symbol] = captured_at
                    coordinate_session_capture_times[coordinate][symbol] = (
                        session_clocks
                    )
                    stats = coordinate_stats[coordinate]
                    all_times = list(session_clocks.values()) or [captured_at]
                    sym_min_t = min(all_times)
                    sym_max_t = max(all_times)
                    first = stats["first_captured_at"]
                    last = stats["last_captured_at"]
                    stats["first_captured_at"] = (
                        sym_min_t if first is None else min(first, sym_min_t)
                    )
                    stats["last_captured_at"] = (
                        sym_max_t if last is None else max(last, sym_max_t)
                    )
                errors.extend(batch_errors)
                if callable(progress_callback):
                    try:
                        batch_succeeded = sum(
                            1
                            for sym in batch_symbols
                            if sym in coordinate_rows[coordinate]
                        )
                        progress_callback(
                            {
                                "phase": "FETCHING",
                                "coordinate": coordinate,
                                "batch_index": (offset // max_api_calls_per_batch) + 1,
                                "total_batches": max(
                                    1,
                                    (len(pending_symbols) + max_api_calls_per_batch - 1)
                                    // max_api_calls_per_batch,
                                ),
                                "processed_symbols": min(
                                    len(pending_symbols), offset + len(batch_symbols)
                                ),
                                "total_symbols": len(pending_symbols),
                                "succeeded_symbols": len(coordinate_rows[coordinate]),
                                "batch_succeeded": batch_succeeded,
                                "batch_failed": len(batch_errors),
                                "retry_count": attempt,
                                "api_calls": api_calls,
                            }
                        )
                    except Exception:  # noqa: BLE001 - 进度回调不得阻断价格采集
                        pass

            coordinate_stats[coordinate]["elapsed_seconds"] += max(
                0.0, perf_counter() - coordinate_started
            )
            if login_budget_batches >= max_login_batches:
                break

        if login_budget_batches >= max_login_batches:
            break

    records: list[BaoStockPriceWindowRecord] = []
    for symbol in source_symbols:
        raw_rows = coordinate_rows.get("RAW_UNADJUSTED", {}).get(symbol, {})
        qfq_rows = coordinate_rows.get("FORWARD_ADJUSTED", {}).get(symbol, {})
        raw_default_captured_at = coordinate_capture_times.get(
            "RAW_UNADJUSTED", {}
        ).get(symbol)
        qfq_default_captured_at = coordinate_capture_times.get(
            "FORWARD_ADJUSTED", {}
        ).get(symbol)
        raw_session_times = coordinate_session_capture_times.get(
            "RAW_UNADJUSTED", {}
        ).get(symbol, {})
        qfq_session_times = coordinate_session_capture_times.get(
            "FORWARD_ADJUSTED", {}
        ).get(symbol, {})
        for session in target_sessions:
            raw_observation = raw_rows.get(session)
            qfq_observation = qfq_rows.get(session)
            raw_captured_at = raw_session_times.get(session, raw_default_captured_at)
            qfq_captured_at = qfq_session_times.get(session, qfq_default_captured_at)
            response_fields_by_coordinate = {
                coordinate: tuple(
                    request_attempts[coordinate][symbol]["returned_fields"]
                )
                for _, coordinate in coordinate_specs
                if request_attempts[coordinate][symbol].get("returned_fields")
                is not None
            }
            qfq_ohlc = (
                BaoStockQfqOhlc(
                    open=qfq_observation.open,
                    high=qfq_observation.high,
                    low=qfq_observation.low,
                    close=qfq_observation.close,
                    preclose=qfq_observation.preclose,
                )
                if qfq_observation is not None
                else None
            )
            if raw_observation is not None and qfq_ohlc is not None:
                coverage_status = "PAIRED_RAW_AND_QFQ"
            elif raw_observation is not None:
                coverage_status = "QFQ_BAR_MISSING_UNKNOWN"
            elif qfq_ohlc is not None:
                coverage_status = "RAW_BAR_MISSING_UNKNOWN"
            else:
                coverage_status = "NO_BAR_IN_EITHER_COORDINATE_UNKNOWN"
            records.append(
                BaoStockPriceWindowRecord(
                    source_symbol=symbol,
                    requested_source_code=symbol.lower(),
                    source_code=(
                        raw_observation.source_code
                        if raw_observation is not None
                        else qfq_observation.source_code
                        if qfq_observation is not None
                        else symbol.lower()
                    ),
                    session_date=session,
                    raw_observation=raw_observation,
                    qfq_ohlc=qfq_ohlc,
                    qfq_observation=qfq_observation,
                    response_fields_by_coordinate=response_fields_by_coordinate,
                    raw_captured_at=raw_captured_at,
                    qfq_captured_at=qfq_captured_at,
                    coverage_status=coverage_status,
                    valuation=raw_valuations.get(symbol, {}).get(session),
                )
            )

    unattempted_by_coordinate: dict[str, list[str]] = {}
    failed_by_coordinate: dict[str, list[str]] = {}
    all_queries_completed = True
    for _, coordinate in coordinate_specs:
        successful = set(coordinate_rows[coordinate])
        attempted = attempted_symbols[coordinate]
        unattempted = [symbol for symbol in source_symbols if symbol not in attempted]
        failed = [
            symbol
            for symbol in source_symbols
            if symbol in attempted and symbol not in successful
        ]
        unattempted_by_coordinate[coordinate] = unattempted
        failed_by_coordinate[coordinate] = failed
        stats = coordinate_stats[coordinate]
        stats["successful_symbols"] = [
            symbol for symbol in source_symbols if symbol in successful
        ]
        stats["failed_symbols"] = failed
        stats["unattempted_symbols"] = unattempted
        if len(successful) != len(source_symbols):
            all_queries_completed = False

    pair_count = sum(
        record.coverage_status == "PAIRED_RAW_AND_QFQ" for record in records
    )
    missing_bar_count = len(records) - pair_count
    return {
        "status": "COMPLETED" if all_queries_completed else "INCOMPLETE",
        "completion_status": "COMPLETED" if all_queries_completed else "INCOMPLETE",
        "source": "BAOSTOCK",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "capture_clock_role": _CAPTURE_CLOCK_ROLE,
        "cutoff": cutoff.isoformat(),
        "target_sessions": [session.isoformat() for session in target_sessions],
        "requested_symbols": len(source_symbols),
        "planned_api_calls": planned_api_calls,
        "total_api_budget": total_api_budget,
        "max_api_calls_per_batch": max_api_calls_per_batch,
        "max_login_batches": max_login_batches,
        "required_initial_login_batches": initial_login_batches,
        "login_batches": login_batches,
        "login_budget_batches": login_budget_batches,
        "login_batch_count_unknown": login_batch_count_unknown,
        "api_call_count_unknown_batches": api_call_count_unknown_batches,
        "api_calls": api_calls,
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "retry_count": retry_api_calls,
        "retry_passes_used": retry_passes_used,
        "records": tuple(records),
        "record_count": len(records),
        "paired_record_count": pair_count,
        "missing_bar_pair_count": missing_bar_count,
        "coverage_status": (
            "COMPLETE_COORDINATE_ROWS"
            if missing_bar_count == 0
            else "INCOMPLETE_NO_BAR_UNKNOWN"
        ),
        "errors": tuple(errors),
        "request_attempts": request_attempts,
        "failed_symbols": failed_by_coordinate,
        "unattempted_symbols": unattempted_by_coordinate,
        "coordinate_stats": coordinate_stats,
        "source_network_called": transport is None
        and (login_batches > 0 or login_batch_count_unknown > 0),
        "database_write": False,
        "database_write_attempted": False,
        "elapsed_seconds": perf_counter() - started,
    }


def run_manual_baostock_daily_capture(
    config: Mapping[str, Any],
    *,
    manual_start: bool,
    capture_id: UUID,
    source_symbols: Sequence[str],
    target_sessions: Sequence[date],
    official_sessions: Sequence[date],
    cutoff: date,
    units: BaoUnitContract,
    transport: object | None = None,
    persist: Callable[..., Mapping[str, int]] | None = None,
    readback: Callable[..., Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """读取一个有界官方会话区间；无Bar及字段未知保留未知语义。"""
    if not isinstance(config, Mapping):
        raise BaoStockDailyJobError("RUNTIME_CONFIG_INVALID", "缺少唯一运行配置")
    if manual_start is not True:
        raise BaoStockDailyJobError(
            "MANUAL_START_REQUIRED", "BaoStock采集必须由用户手动启动"
        )
    if not isinstance(capture_id, UUID):
        raise BaoStockDailyJobError("CAPTURE_ID_INVALID", "BaoStock捕获标识必须是UUID")
    if not isinstance(units, BaoUnitContract):
        raise BaoStockDailyJobError(
            "UNIT_CONTRACT_REQUIRED", "BaoStock来源需要显式单位合同"
        )
    sessions = _valid_sessions(target_sessions, official_sessions, cutoff=cutoff)
    if (
        not isinstance(source_symbols, Sequence)
        or isinstance(source_symbols, (str, bytes))
        or not source_symbols
    ):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_REQUIRED", "必须显式提供来源证券代码"
        )
    symbols = tuple(normalize_baostock_symbol(value) for value in source_symbols)
    if any(value is None for value in symbols) or len(set(symbols)) != len(symbols):
        raise BaoStockDailyJobError("SOURCE_SYMBOLS_INVALID", "证券代码须有效且不重复")
    max_logins, max_queries, timeout = _request_budget(config)
    budget_plan = _request_budget_plan(
        requested_symbols=len(symbols),
        target_session_count=len(sessions),
        calendar_day_span=(sessions[-1] - sessions[0]).days + 1,
        max_login_batches=max_logins,
        max_queries_per_target_session=max_queries,
    )
    planned_symbol_sessions = len(symbols) * len(sessions)
    if budget_plan["required_login_batches"] > max_logins:
        session_symbol_counts = {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": 0,
                "not_attempted": len(symbols),
            }
            for value in sessions
        }
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "capture_id": str(capture_id),
            "cutoff": cutoff.isoformat(),
            "target_sessions": [value.isoformat() for value in sessions],
            "requested_symbols": len(symbols),
            "planned_symbol_sessions": planned_symbol_sessions,
            "attempted_symbol_queries": 0,
            "attempted_symbol_sessions": 0,
            "successful_bar_rows": 0,
            "unknown_symbol_sessions": 0,
            "no_bar_unknown_sessions": 0,
            "failed_symbol_queries": 0,
            "not_attempted_symbols": len(symbols),
            "not_attempted_symbol_sessions": planned_symbol_sessions,
            "session_symbol_counts": session_symbol_counts,
            "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
            "rejected_rows": 0,
            "non_observed_field_values": 0,
            "succeeded_symbol_sessions": 0,
            "unknown_count": planned_symbol_sessions,
            "query_status": "REQUEST_BUDGET_EXCEEDED",
            "query_calls": 0,
            "retry_count": 0,
            "budget_plan": budget_plan,
            "reason": (
                "BaoStock目标证券数超出当前逐会话查询预算；未抽样、未登录且未发送网络请求"
            ),
            "adjustment_flag": "3",
            "price_coordinate": "RAW_UNADJUSTED",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
        }
    if len(symbols) > max_queries:
        raise BaoStockDailyJobError(
            "SYMBOL_BATCH_REQUIRED",
            "本批来源代码超过单批查询预算；数据任务必须先按预算拆分证券批次。",
        )

    response = query_daily_range_rows(
        symbols=symbols,
        start_date=sessions[0].isoformat(),
        end_date=sessions[-1].isoformat(),
        timeout_seconds=timeout,
        max_rows_per_symbol=min(_MAX_ROWS_PER_SYMBOL, len(sessions)),
        max_api_calls=max_queries,
        target_session_count=len(sessions),
        transport=transport,
        config=config,
        cache_response_valid=lambda symbol, response: _cacheable_daily_response(
            symbol,
            response,
            sessions=sessions,
            cutoff=cutoff,
            units=units,
            adjustflag="3",
        ),
        required_sessions=sessions,
        max_login_batches=max_logins,
    )
    response_status = response.get("status")
    if (
        response_status == "REQUEST_BUDGET_EXCEEDED"
        and int(response.get("query_calls") or 0) == 0
    ):
        session_symbol_counts = {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": 0,
                "not_attempted": len(symbols),
            }
            for value in sessions
        }
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "capture_id": str(capture_id),
            "cutoff": cutoff.isoformat(),
            "target_sessions": [value.isoformat() for value in sessions],
            "requested_symbols": len(symbols),
            "planned_symbol_sessions": planned_symbol_sessions,
            "attempted_symbol_queries": 0,
            "attempted_symbol_sessions": 0,
            "successful_bar_rows": 0,
            "unknown_symbol_sessions": 0,
            "no_bar_unknown_sessions": 0,
            "failed_symbol_queries": 0,
            "not_attempted_symbols": len(symbols),
            "not_attempted_symbol_sessions": planned_symbol_sessions,
            "session_symbol_counts": session_symbol_counts,
            "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
            "rejected_rows": 0,
            "non_observed_field_values": 0,
            "succeeded_symbol_sessions": 0,
            "unknown_count": planned_symbol_sessions,
            "query_status": response_status,
            "query_calls": 0,
            "retry_count": 0,
            "budget_plan": response.get("budget_plan", budget_plan),
            "reason": response.get("reason", "超出BaoStock逐会话查询预算；未发起请求"),
            "adjustment_flag": "3",
            "price_coordinate": "RAW_UNADJUSTED",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
        }
    symbol_responses = response.get("responses")
    if not isinstance(symbol_responses, Mapping):
        symbol_responses = {}
    attempted_queries = response.get("query_calls", 0)
    if type(attempted_queries) is not int or attempted_queries < 0:
        attempted_queries = 0

    session_set = set(sessions)
    session_cleanup_failed = response_status == "LOGOUT_FAILED"
    records: list[postgres_baostock.BaoStockDailyRecord] = []
    returned_by_symbol: dict[str, set[date]] = {}
    query_failed_symbols = 0
    no_bar_sessions = 0
    rejected_rows = 0
    for symbol in symbols:
        result = symbol_responses.get(symbol)
        if not isinstance(result, Mapping):
            continue
        if (
            session_cleanup_failed
            or result.get("status") != "RESPONSE_RECEIVED"
            or result.get("complete") is not True
        ):
            query_failed_symbols += 1
            continue
        rows = result.get("rows")
        fields = result.get("response_fields")
        if not isinstance(rows, list) or not isinstance(fields, list):
            query_failed_symbols += 1
            continue
        if (
            result.get("adjustflag") != "3"
            or result.get("coordinate") != "RAW_UNADJUSTED"
        ):
            query_failed_symbols += 1
            continue
        captured_at = _response_time(result.get("request_completed_at"))
        raw_row_clocks = result.get("row_completed_at_by_date")
        if raw_row_clocks is not None and not isinstance(raw_row_clocks, Mapping):
            query_failed_symbols += 1
            continue
        observed_dates: set[date] = set()
        returned_dates: set[date] = set()
        duplicates: set[date] = set()
        symbol_records: list[postgres_baostock.BaoStockDailyRecord] = []
        for row in rows:
            if isinstance(row, Mapping):
                raw_session = row.get("date")
                if isinstance(raw_session, str):
                    try:
                        parsed_raw_session = date.fromisoformat(raw_session)
                    except ValueError:
                        parsed_raw_session = None
                    if parsed_raw_session in session_set:
                        returned_dates.add(parsed_raw_session)
            try:
                if not isinstance(row, Mapping) or row.get("adjustflag") != "3":
                    raise ContractError("响应行缺少未复权adjustflag=3合同")
                observation = normalize_daily_row(
                    row,
                    fields,
                    _FIELD_MAP,
                    units,
                )
                if (
                    observation.session_date not in session_set
                    or observation.session_date > cutoff
                    or normalize_baostock_symbol(observation.source_code) != symbol
                ):
                    raise ContractError("响应交易日或来源证券代码超出显式请求范围")
                if observation.session_date in observed_dates:
                    duplicates.add(observation.session_date)
                    rejected_rows += 1
                    continue
                sess_iso = observation.session_date.isoformat()
                if isinstance(raw_row_clocks, Mapping) and sess_iso in raw_row_clocks:
                    try:
                        row_captured_at = _response_time(raw_row_clocks[sess_iso])
                    except BaoStockDailyJobError as clock_err:
                        raise ContractError("逐日捕获时钟非法") from clock_err
                else:
                    row_captured_at = captured_at
                observed_dates.add(observation.session_date)
                symbol_records.append(
                    postgres_baostock.BaoStockDailyRecord(
                        source_symbol=symbol,
                        observation=observation,
                        captured_at=row_captured_at,
                        adjustment_flag=str(result.get("adjustflag", "3")),
                        price_coordinate=str(
                            result.get("coordinate", "RAW_UNADJUSTED")
                        ),
                    )
                )
            except ContractError:
                rejected_rows += 1
        if duplicates:
            rejected_rows += sum(
                1
                for item in symbol_records
                if item.observation.session_date in duplicates
            )
            symbol_records = [
                item
                for item in symbol_records
                if item.observation.session_date not in duplicates
            ]
        returned_by_symbol[symbol] = returned_dates
        records.extend(symbol_records)

    if "cached_symbols" in response or "network_symbols" in response:
        attempted_symbol_set = (
            set(response.get("cached_symbols") or ())
            | set(response.get("network_symbols") or ())
        ) & set(symbols)
        attempted_symbol_list = [s for s in symbols if s in attempted_symbol_set]
    else:
        attempted_symbol_list = list(symbols[: min(attempted_queries, len(symbols))])
    attempted_symbols = len(attempted_symbol_list)
    query_failed_symbols += sum(
        1 for symbol in attempted_symbol_list if symbol not in symbol_responses
    )
    attempted_symbol_sessions = attempted_symbols * len(sessions)
    successful_bar_rows = len(records)
    unknown_symbol_sessions = max(0, attempted_symbol_sessions - successful_bar_rows)
    for symbol in attempted_symbol_list:
        if symbol not in returned_by_symbol:
            continue
        no_bar_sessions += len(session_set - returned_by_symbol[symbol])

    field_unknown_count = sum(
        1
        for record in records
        for field_name in (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
            "turn",
            "tradestatus",
            "is_st",
        )
        if getattr(record.observation, field_name).quality != "OBSERVED"
    )
    outcome: dict[str, Any] = {
        "status": "NOT_AVAILABLE" if not records else "SOURCE_OBSERVED_NOT_PERSISTED",
        "source": "BAOSTOCK",
        "capture_id": str(capture_id),
        "cutoff": cutoff.isoformat(),
        "target_sessions": [value.isoformat() for value in sessions],
        "requested_symbols": len(symbols),
        "planned_symbol_sessions": planned_symbol_sessions,
        "attempted_symbol_queries": attempted_queries,
        "attempted_symbol_sessions": attempted_symbol_sessions,
        "successful_bar_rows": successful_bar_rows,
        "unknown_symbol_sessions": unknown_symbol_sessions,
        "no_bar_unknown_sessions": no_bar_sessions,
        "failed_symbol_queries": query_failed_symbols,
        "not_attempted_symbol_sessions": max(
            0, planned_symbol_sessions - attempted_symbol_sessions
        ),
        "not_attempted_symbols": max(0, len(symbols) - attempted_symbols),
        "session_symbol_counts": {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": attempted_symbols,
                "not_attempted": max(0, len(symbols) - attempted_symbols),
            }
            for value in sessions
        },
        "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
        "rejected_rows": rejected_rows,
        "non_observed_field_values": field_unknown_count,
        "succeeded_symbol_sessions": successful_bar_rows,
        "unknown_count": unknown_symbol_sessions,
        "query_status": response_status,
        "query_calls": response.get("query_calls", 0),
        "retry_count": response.get("retry_count", 0),
        "budget_plan": budget_plan,
        "adjustment_flag": "3",
        "price_coordinate": "RAW_UNADJUSTED",
        "no_bar_means_suspension": False,
        "source_network_called": (
            bool(response.get("source_network_called"))
            if "source_network_called" in response
            else transport is None
        ),
        "synthetic_transport_injected": transport is not None,
        "database_write": False,
        "database_write_attempted": False,
    }
    if not records:
        outcome["status"] = "NOT_AVAILABLE"
        outcome["reason"] = "未取得可验证目标日Bar；缺Bar不推断停牌或退市"
        return outcome

    writer = persist or postgres_baostock.persist_baostock_daily_capture
    try:
        persisted = writer(
            config,
            capture_id=capture_id,
            records=records,
            units=units,
            cutoff=cutoff,
        )
    except Exception as error:
        outcome.update(
            {
                "status": "SOURCE_OBSERVED_PERSIST_FAILED",
                "persistence_error_type": type(error).__name__,
                "persistence_error_code": getattr(error, "code", None)
                or "PG_WRITE_FAILED",
                "database_write": False,
                "database_write_attempted": persist is None,
                "persistence_sink_injected": persist is not None,
            }
        )
        return outcome
    if not isinstance(persisted, Mapping):
        raise BaoStockDailyJobError(
            "PERSIST_RESULT_INVALID", "BaoStock来源写入器未返回typed计数"
        )
    inserted = persisted.get("inserted_rows", 0)
    unchanged = persisted.get("unchanged_rows", 0)
    if (
        type(inserted) is not int
        or inserted < 0
        or type(unchanged) is not int
        or unchanged < 0
    ):
        raise BaoStockDailyJobError(
            "PERSIST_RESULT_INVALID", "来源写入行数必须为非负整数"
        )
    if inserted + unchanged != successful_bar_rows:
        outcome["status"] = "PG_READBACK_MISMATCH"
    else:
        outcome["status"] = (
            "COMPLETED"
            if unknown_symbol_sessions == 0
            and field_unknown_count == 0
            and query_failed_symbols == 0
            and attempted_symbols == len(symbols)
            and response_status == "RESPONSE_RECEIVED"
            else "INCOMPLETE"
        )
    outcome.update(
        {
            "inserted_rows": inserted,
            "unchanged_rows": unchanged,
            "persisted_rows": inserted + unchanged,
            "database_write": persist is None,
            "database_write_attempted": persist is None,
            "persistence_sink_injected": persist is not None,
            "pg_readback_verified": False,
        }
    )
    inserted_by_session = persisted.get("inserted_rows_by_session")
    if (
        not isinstance(inserted_by_session, Mapping)
        or any(
            not isinstance(key, str) or type(value) is not int or value < 0
            for key, value in inserted_by_session.items()
        )
        or sum(inserted_by_session.values()) != inserted
    ):
        outcome.update(
            {
                "status": "PERSIST_RESULT_INVALID",
                "persistence_error_code": "PERSIST_SESSION_COUNTS_INVALID",
                "reason": "BaoStock写入回执缺少按官方会话分解的插入行数；结果不可闭合。",
            }
        )
        return outcome
    reader = readback or postgres_baostock.read_baostock_daily_capture
    expected_records = {
        (
            record.source_symbol,
            record.observation.session_date.isoformat(),
            units.version,
        ): record
        for record in records
    }
    read_rows: list[Mapping[str, Any]] = []
    readback_total: int | None = None
    readback_available = True
    pagination_complete = True
    page_offset = 0
    while True:
        try:
            verified = reader(
                config,
                capture_id=capture_id,
                source_symbols=symbols,
                start_session=sessions[0],
                end_session=sessions[-1],
                cutoff=cutoff,
                limit=500,
                offset=page_offset,
            )
        except Exception as error:
            outcome.update(
                {
                    "status": "PERSISTED_READBACK_FAILED",
                    "readback_error_type": type(error).__name__,
                    "readback_error_code": getattr(error, "code", None)
                    or "PG_READ_FAILED",
                    "pg_readback_verified": False,
                    "pg_readback_rows": len(read_rows),
                    "pg_readback_total": readback_total,
                }
            )
            return outcome
        if not isinstance(verified, Mapping):
            raise BaoStockDailyJobError(
                "READBACK_RESULT_INVALID", "BaoStock独立读回未返回typed结果"
            )
        page_rows = verified.get("rows")
        page = verified.get("page")
        if not isinstance(page_rows, list) or not isinstance(page, Mapping):
            raise BaoStockDailyJobError(
                "READBACK_RESULT_INVALID", "BaoStock独立读回缺少分页行和计数"
            )
        page_count = page.get("count")
        page_total = page.get("total")
        next_offset = page.get("next_offset")
        if (
            type(page_count) is not int
            or page_count < 0
            or page_count > 500
            or page_count != len(page_rows)
            or type(page_total) is not int
            or page_total < 0
            or type(page.get("offset")) is not int
            or page.get("offset") != page_offset
            or (next_offset is not None and type(next_offset) is not int)
            or page_total != len(expected_records)
        ):
            pagination_complete = False
            if readback_total is None and type(page_total) is int and page_total >= 0:
                readback_total = page_total
            break
        if readback_total is None:
            readback_total = page_total
        elif page_total != readback_total:
            pagination_complete = False
            break
        readback_available = (
            readback_available and verified.get("status") == "AVAILABLE"
        )
        if any(not isinstance(row, Mapping) for row in page_rows):
            pagination_complete = False
            break
        read_rows.extend(page_rows)
        expected_next_offset = (
            page_offset + page_count if page_offset + page_count < page_total else None
        )
        if next_offset != expected_next_offset:
            pagination_complete = False
            break
        if next_offset is None:
            break
        if page_count == 0:
            pagination_complete = False
            break
        page_offset = next_offset

    actual_rows: dict[tuple[object, ...], Mapping[str, Any]] = {}
    duplicate_readback_key = False
    for row in read_rows:
        key = (
            row.get("source_symbol"),
            row.get("session_date"),
            row.get("unit_contract_version"),
        )
        if key in actual_rows:
            duplicate_readback_key = True
        actual_rows[key] = row
    readback_matches = (
        pagination_complete
        and readback_available
        and readback_total == len(expected_records)
        and len(read_rows) == readback_total
        and len(read_rows) == len(expected_records)
        and not duplicate_readback_key
        and set(actual_rows) == set(expected_records)
        and all(
            _readback_record_matches(
                actual_rows[key],
                expected_record,
                capture_id=capture_id,
                units=units,
            )
            for key, expected_record in expected_records.items()
        )
    )
    outcome.update(
        {
            "pg_readback_verified": readback_matches,
            "pg_readback_rows": len(read_rows),
            "pg_readback_total": readback_total,
        }
    )
    if not readback_matches:
        outcome["status"] = "PG_READBACK_MISMATCH"
        return outcome
    persisted_rows_by_session = {value.isoformat(): 0 for value in sessions}
    for record in records:
        session_key = record.observation.session_date.isoformat()
        persisted_rows_by_session[session_key] += 1
    outcome["persisted_rows_by_session"] = persisted_rows_by_session
    outcome["inserted_rows_by_session"] = {
        value.isoformat(): int(inserted_by_session.get(value.isoformat(), 0))
        for value in sessions
    }
    if (
        unknown_symbol_sessions > 0
        or field_unknown_count > 0
        or query_failed_symbols > 0
        or attempted_symbols < len(symbols)
        or response_status != "RESPONSE_RECEIVED"
    ):
        outcome["status"] = "INCOMPLETE"
    else:
        outcome["status"] = "COMPLETED"
    return outcome


def detect_ex_dividend_events_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, tuple[date, ...]]:
    """委托 baostock_exdiv_rebase 全量扫描每股全部除权断口日。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_events_for_sessions as _impl,
    )

    return _impl(config, target_sessions=target_sessions)


def detect_ex_dividend_symbols_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, date]:
    """委托 baostock_exdiv_rebase 筛出需换基股票及其最早除权断口日。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_symbols_for_sessions as _impl,
    )

    return _impl(config, target_sessions=target_sessions)


def detect_ex_dividend_symbols_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None = None,
) -> tuple[str, ...]:
    """兼容单日签名：委托 baostock_exdiv_rebase 检出单日需换基股票代码。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_symbols_for_session as _impl,
    )

    return _impl(config, target_session=target_session, prev_session=prev_session)


def backfill_ex_dividend_qfq_history(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None,
    cutoff: date,
    target_sessions: Sequence[date] | None = None,
    official_sessions: Sequence[date] | None = None,
    unit_contract: BaoUnitContract | None = None,
    symbols_override: Sequence[str] | None = None,
    transport: object | None = None,
    enforce_quota: bool = True,
    raw_changed_symbols: Sequence[str] | None = None,
    on_rebased_in_tx: Callable[[Any, dict[str, Any]], Any] | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
    known_factor_series_by_symbol: Mapping[str, Any] | None = None,
    official_ex_dividend_symbols: Sequence[str] | None = None,
    official_ex_dividend_events_by_symbol: Mapping[str, Sequence[date]] | None = None,
) -> dict[str, Any]:
    """委托 baostock_exdiv_rebase 执行除权换基检测、分类、同事务失效与独立读回。"""
    from stock_a.application.baostock_exdiv_rebase import (
        backfill_ex_dividend_qfq_history as _impl,
    )

    return _impl(
        config,
        target_session=target_session,
        prev_session=prev_session,
        cutoff=cutoff,
        target_sessions=target_sessions,
        official_sessions=official_sessions,
        unit_contract=unit_contract,
        symbols_override=symbols_override,
        transport=transport,
        enforce_quota=enforce_quota,
        raw_changed_symbols=raw_changed_symbols,
        on_rebased_in_tx=on_rebased_in_tx,
        sdk_loader=sdk_loader,
        known_factor_series_by_symbol=known_factor_series_by_symbol,
        official_ex_dividend_symbols=official_ex_dividend_symbols,
        official_ex_dividend_events_by_symbol=official_ex_dividend_events_by_symbol,
    )
