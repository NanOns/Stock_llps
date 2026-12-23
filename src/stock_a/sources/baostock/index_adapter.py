"""BaoStock 通用参考指数日线 SDK 接口适配（M03）。

从 sources/baostock/client.py 按真实职责迁出，统一复用 sdk_protocol 唯一会话守卫与采集原语。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.sdk_protocol import (
    _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    _PINNED_SDK_VERSION,
    _SYMBOL_PATTERN,
    _code,
    _collect_sdk_rows,
    _error_message,
    _invoke_sdk_call,
    _load_sdk,
    _resolve_sdk_page_size,
    _run_with_baostock_guard,
    _set_sdk_socket_timeout,
    _timestamp,
)

_INDEX_DAILY_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,pctChg"


def query_index_daily_range(
    *,
    symbols: tuple[str, ...],
    start_date: str,
    end_date: str,
    expected_sessions: Sequence[str | date] | None = None,
    config: Mapping[str, Any] | None = None,
    transport: object | None = None,
    enforce_quota: bool = False,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows_per_symbol: int = 250,
    bypass_cache: bool = False,
) -> dict[str, Any]:
    """按配置指数清单采集通用参考指数日线（固定 adjustflag=3），先查本地合法缓存，仅MISS联网。"""
    from stock_a.sources import local_cache

    if not isinstance(symbols, tuple) or not symbols:
        raise ContractError("INDEX_SYMBOLS_REQUIRED")
    for sym in symbols:
        if _SYMBOL_PATTERN.fullmatch(sym) is None:
            raise ContractError(f"INVALID_INDEX_SYMBOL:{sym}")
    start_d = date.fromisoformat(start_date)
    end_d = date.fromisoformat(end_date)
    if end_d < start_d:
        raise ContractError("INVALID_INDEX_DATE_RANGE")
    normalized_expected_sessions: tuple[str, ...] | None = None
    if expected_sessions is not None:
        parsed_expected: set[str] = set()
        for item in expected_sessions:
            if isinstance(item, date):
                sess_d = item
                sess_text = item.isoformat()
            else:
                sess_text = str(item)
                try:
                    sess_d = date.fromisoformat(sess_text)
                except ValueError as error:
                    raise ContractError("INVALID_INDEX_EXPECTED_SESSIONS") from error
                if sess_d.isoformat() != sess_text:
                    raise ContractError("INVALID_INDEX_EXPECTED_SESSIONS")
            if not (start_d <= sess_d <= end_d):
                raise ContractError("INVALID_INDEX_EXPECTED_SESSIONS")
            parsed_expected.add(sess_text)
        normalized_expected_sessions = tuple(sorted(parsed_expected))

    cached_by_sym: dict[str, dict[str, Any]] = {}
    miss_symbols: list[str] = []
    if not bypass_cache and config is not None:
        for sym in symbols:
            hit = local_cache.read_baostock_index_daily_cache(
                config,
                symbol=sym,
                start_date=start_date,
                end_date=end_date,
                expected_sessions=normalized_expected_sessions,
            )
            if hit is not None:
                cached_by_sym[sym] = hit
            else:
                miss_symbols.append(sym)
    else:
        miss_symbols = list(symbols)

    if not miss_symbols:
        clocks = [
            t
            for hit in cached_by_sym.values()
            for t in (hit["request_started_at"], hit["request_completed_at"])
        ]
        return {
            "status": "RESPONSE_RECEIVED",
            "complete": True,
            "query_calls": 0,
            "request_started_at": min(clocks) if clocks else _timestamp(),
            "request_completed_at": max(clocks) if clocks else _timestamp(),
            "rows_by_symbol": {sym: cached_by_sym[sym]["rows"] for sym in symbols},
            "reason": None,
            "from_local_cache": True,
            "cache_hits": len(symbols),
            "cache_misses": 0,
        }

    def _do(request_sdk_call: Callable[..., Any]) -> dict[str, Any]:
        started_at = _timestamp()
        sdk, sdk_version = _load_sdk(transport)
        if transport is None and sdk_version != _PINNED_SDK_VERSION:
            raise ContractError(f"UNSUPPORTED_BAOSTOCK_SDK:{sdk_version}")
        rows_by_symbol: dict[str, list[dict[str, str]]] = {
            sym: cached_by_sym[sym]["rows"] for sym in cached_by_sym
        }
        parallel_workers = 1
        use_real_sdk = False
        if transport is None:
            from stock_a.sources.baostock import session_pool

            use_real_sdk = session_pool.is_real_baostock_module(sdk)
            if use_real_sdk and len(miss_symbols) > 1:
                parallel_workers = session_pool.resolve_baostock_parallel_workers(
                    config
                )
        if use_real_sdk and parallel_workers > 1 and len(miss_symbols) > 1:
            from concurrent.futures import as_completed
            from stock_a.sources.baostock import session_pool

            verify_lock = getattr(request_sdk_call, "_verify_lock_alive", None)
            account_ext = getattr(request_sdk_call, "_account_external_calls", None)
            if callable(verify_lock):
                verify_lock()
            chunks = session_pool.partition_items_round_robin(
                tuple(miss_symbols), parallel_workers
            )
            pool = session_pool.get_baostock_worker_pool(parallel_workers)
            futures = {
                pool.submit(
                    session_pool.worker_fetch_index_daily_chunk,
                    symbols=chunk,
                    start_date=start_date,
                    end_date=end_date,
                    timeout_seconds=float(timeout_seconds),
                    max_rows_per_symbol=max_rows_per_symbol,
                ): chunk
                for chunk in chunks
            }
            calls = 0
            failed_status: str | None = None
            failed_reason: str | None = None
            try:
                for fut in as_completed(futures):
                    chunk = futures[fut]
                    if callable(verify_lock):
                        verify_lock()
                    try:
                        part = fut.result()
                    except Exception as error:  # noqa: BLE001
                        calls += len(chunk)
                        if callable(account_ext):
                            account_ext(len(chunk), len(chunk), 1)
                        if failed_status is None:
                            failed_status = "QUERY_FAILED"
                            failed_reason = type(error).__name__
                        continue
                    p_calls = int(part.get("query_calls") or 0)
                    p_failed = int(part.get("failed_calls") or 0)
                    p_sess_fail = int(part.get("session_failures") or 0)
                    calls += p_calls
                    if callable(account_ext):
                        account_ext(p_calls, p_failed, p_sess_fail)
                    for sym, item in (part.get("by_symbol") or {}).items():
                        rows = item["rows"]
                        if config is not None:
                            local_cache.write_baostock_index_daily_cache(
                                config,
                                symbol=sym,
                                start_date=start_date,
                                end_date=end_date,
                                query_fields=_INDEX_DAILY_FIELDS,
                                response_fields=item["fields"],
                                rows=rows,
                                request_started_at=item["request_started_at"],
                                request_completed_at=item["request_completed_at"],
                                sdk_version=sdk_version,
                                expected_sessions=normalized_expected_sessions,
                            )
                        rows_by_symbol[sym] = rows
                    if (
                        part.get("status") != "RESPONSE_RECEIVED"
                        and failed_status is None
                    ):
                        failed_status = str(part.get("status") or "QUERY_FAILED")
                        failed_reason = str(part.get("reason") or "")
            except Exception:
                for pending_fut in futures:
                    pending_fut.cancel()
                raise
            if failed_status is not None or any(
                sym not in rows_by_symbol for sym in symbols
            ):
                return {
                    "status": failed_status or "RESPONSE_INCOMPLETE",
                    "complete": False,
                    "query_calls": calls,
                    "rows_by_symbol": rows_by_symbol,
                    "reason": failed_reason,
                }
            ordered_rows = {sym: rows_by_symbol[sym] for sym in symbols}
            return {
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "query_calls": calls,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "rows_by_symbol": ordered_rows,
                "reason": None,
                "cache_hits": len(cached_by_sym),
                "cache_misses": len(miss_symbols),
            }

        use_real_sdk = False
        if transport is None:
            from stock_a.sources.baostock import session_pool

            use_real_sdk = session_pool.is_real_baostock_module(sdk)
        if use_real_sdk:
            from stock_a.sources.baostock import session_pool

            login_code, login_msg, _, _ = session_pool.ensure_persistent_login(
                sdk,
                sdk_version=sdk_version,
                timeout_seconds=float(timeout_seconds),
                invoke_login=lambda fn: _invoke_sdk_call(
                    request_sdk_call, fn, quota_counted=False
                ),
            )
            if login_code != "0":
                return {
                    "status": "LOGIN_FAILED",
                    "complete": False,
                    "query_calls": 0,
                    "rows_by_symbol": rows_by_symbol,
                    "reason": login_msg,
                }
        else:
            _set_sdk_socket_timeout(float(timeout_seconds), injected_transport=True)
            login_res = _invoke_sdk_call(
                request_sdk_call, sdk.login, quota_counted=False
            )
            if _code(login_res) != "0":
                return {
                    "status": "LOGIN_FAILED",
                    "complete": False,
                    "query_calls": 0,
                    "rows_by_symbol": rows_by_symbol,
                    "reason": _error_message(login_res),
                }
        calls = 0
        try:
            for sym in miss_symbols:
                sym_started = _timestamp()
                market, digits = _SYMBOL_PATTERN.fullmatch(sym).groups()
                rs = _invoke_sdk_call(
                    request_sdk_call,
                    lambda: sdk.query_history_k_data_plus(
                        f"{market.lower()}.{digits}",
                        _INDEX_DAILY_FIELDS,
                        start_date=start_date,
                        end_date=end_date,
                        frequency="d",
                        adjustflag="3",
                    ),
                    quota_counted=True,
                )
                calls += 1
                if _code(rs) != "0":
                    if transport is None:
                        from stock_a.sources.baostock import session_pool

                        if session_pool.is_transient_session_error(
                            _code(rs), _error_message(rs)
                        ):
                            session_pool.invalidate_persistent_session()
                    return {
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "query_calls": calls,
                        "rows_by_symbol": rows_by_symbol,
                        "reason": _error_message(rs),
                    }
                fields, rows, complete, err_reason = _collect_sdk_rows(
                    rs,
                    max_rows=max_rows_per_symbol,
                    required_fields=(
                        "date",
                        "code",
                        "open",
                        "high",
                        "low",
                        "close",
                        "preclose",
                    ),
                    sdk_page_size=_resolve_sdk_page_size(
                        rs, injected_transport=transport is not None
                    ),
                )
                if not complete:
                    if err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED" and transport is None:
                        from stock_a.sources.baostock import session_pool

                        session_pool.invalidate_persistent_session()
                    return {
                        "status": "RESPONSE_INCOMPLETE",
                        "complete": False,
                        "query_calls": calls,
                        "rows_by_symbol": rows_by_symbol,
                        "reason": f"{sym}:{err_reason}",
                    }
                sym_completed = _timestamp()
                if config is not None:
                    local_cache.write_baostock_index_daily_cache(
                        config,
                        symbol=sym,
                        start_date=start_date,
                        end_date=end_date,
                        query_fields=_INDEX_DAILY_FIELDS,
                        response_fields=fields,
                        rows=rows,
                        request_started_at=sym_started,
                        request_completed_at=sym_completed,
                        sdk_version=sdk_version,
                        expected_sessions=normalized_expected_sessions,
                    )
                rows_by_symbol[sym] = rows
            ordered_rows = {sym: rows_by_symbol[sym] for sym in symbols}
            return {
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "query_calls": calls,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "rows_by_symbol": ordered_rows,
                "reason": None,
                "cache_hits": len(cached_by_sym),
                "cache_misses": len(miss_symbols),
            }
        except Exception:
            if transport is None:
                from stock_a.sources.baostock import session_pool

                session_pool.invalidate_persistent_session()
            raise
        finally:
            if not use_real_sdk:
                try:
                    _invoke_sdk_call(request_sdk_call, sdk.logout, quota_counted=False)
                except Exception:  # noqa: BLE001
                    pass

    return _run_with_baostock_guard(
        config=config,
        planned_calls=len(miss_symbols),
        api_name="query_history_k_data_plus",
        injected_transport=transport is not None,
        enforce_quota=enforce_quota,
        action=_do,
    )
