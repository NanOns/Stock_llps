"""BaoStock 证券主资料（stock_basic）与逐日名录（all_stock）SDK 接口适配（M03）。

从 sources/baostock/client.py 按真实职责迁出，统一复用 sdk_protocol 唯一会话守卫与采集原语。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime
import importlib
import io
import socket
from time import perf_counter
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.identity import normalize_baostock_symbol
from stock_a.sources.baostock.sdk_protocol import (
    _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    _PINNED_SDK_VERSION,
    _SYMBOL_PATTERN,
    _clear_anonymous_api_key,
    _close_sdk_socket,
    _code,
    _collect_sdk_rows,
    _endpoint_snapshot,
    _error_message,
    _invoke_sdk_call,
    _issue_verified_identity_capture,
    _load_sdk,
    _message,
    _resolve_sdk_page_size,
    _run_with_baostock_guard,
    _set_sdk_socket_timeout,
    _timestamp,
    _unavailable_result,
)


def _basic_rows_cover_all_stock_rows(
    basic_rows: Any,
    all_stock_rows_list: Sequence[Any],
) -> bool:
    """核验全市场 stock_basic 行是否覆盖已知 all_stock 名录中的全部证券代码，防止截断响应写入缓存。"""
    if not isinstance(basic_rows, (list, tuple)) or not basic_rows:
        return False
    basic_codes: set[str] = set()
    for row in basic_rows:
        if isinstance(row, Mapping):
            code = str(row.get("code") or "").strip().upper()
            if code:
                basic_codes.add(code)
    if not basic_codes:
        return False
    for day_rows in all_stock_rows_list:
        if not isinstance(day_rows, (list, tuple)):
            continue
        for row in day_rows:
            if isinstance(row, Mapping):
                code = str(row.get("code") or "").strip().upper()
                if code and code not in basic_codes:
                    return False
    return True


def query_identity_reference(
    target_sessions: tuple[str, ...],
    *,
    target_symbol: str | None = None,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_total_seconds: float = 25.0,
    max_rows_per_query: int = 10000,
    transport: object | None = None,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = False,
    bypass_cache: bool = False,
    observation_context: str | None = None,
    basic_rows_valid: Callable[[Any], bool] | None = None,
    directory_rows_valid: Callable[[str, Any], bool] | None = None,
) -> dict[str, Any]:
    """一次登录内有限读取单证券基本资料及最多两个目标日名录；先查本地合法缓存，仅MISS走锁与配额护栏。"""
    from stock_a.sources import local_cache

    if (
        not isinstance(target_sessions, tuple)
        or not 1 <= len(target_sessions) <= 2
        or any(not isinstance(value, str) for value in target_sessions)
        or len(set(target_sessions)) != len(target_sessions)
    ):
        raise ContractError("BaoStock身份探针必须显式提供一至两个不同目标日")
    try:
        for value in target_sessions:
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError("non-canonical date")
    except ValueError as error:
        raise ContractError("BaoStock身份探针日期必须是YYYY-MM-DD") from error

    cached_basic: dict[str, Any] | None = None
    cached_all_stock: dict[str, dict[str, Any]] = {}
    if not bypass_cache and config is not None:
        cached_basic = local_cache.read_baostock_stock_basic_cache(
            config,
            target_symbol=target_symbol,
            observation_context=observation_context,
            rows_valid=basic_rows_valid,
        )
        for day_text in target_sessions:
            hit = local_cache.read_baostock_all_stock_cache(
                config,
                session_date=day_text,
                rows_valid=(
                    (lambda rows: directory_rows_valid(day_text, rows))
                    if directory_rows_valid is not None
                    else None
                ),
            )
            if hit is not None:
                cached_all_stock[day_text] = hit

    miss_sessions = tuple(d for d in target_sessions if d not in cached_all_stock)
    need_basic_net = cached_basic is None
    basic_query_code = None
    if target_symbol is not None and _SYMBOL_PATTERN.fullmatch(target_symbol):
        m_sym, c_sym = _SYMBOL_PATTERN.fullmatch(target_symbol).groups()
        basic_query_code = f"{m_sym.lower()}.{c_sym}"

    def _basic_call_from_cache(hit: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "query": "query_stock_basic",
            "requested_code": basic_query_code,
            "status": "RESPONSE_RECEIVED",
            "query_error_code": "0",
            "query_error_message": "success",
            "response_fields": list(hit["response_fields"]),
            "rows_seen": len(hit["rows"]),
            "rows": list(hit["rows"]),
            "complete": True,
            "local_error": None,
            "request_started_at": hit["request_started_at"],
            "request_completed_at": hit["request_completed_at"],
            "api_call_elapsed_ms": 0.0,
            "row_read_elapsed_ms": 0.0,
            "elapsed_ms": 0.0,
            "from_local_cache": True,
        }

    def _all_stock_call_from_cache(
        day_text: str, hit: Mapping[str, Any]
    ) -> dict[str, Any]:
        return {
            "query": "query_all_stock",
            "target_session": day_text,
            "status": "RESPONSE_RECEIVED",
            "query_error_code": "0",
            "query_error_message": "success",
            "response_fields": list(hit["response_fields"]),
            "rows_seen": len(hit["rows"]),
            "rows": list(hit["rows"]),
            "complete": True,
            "local_error": None,
            "request_started_at": hit["request_started_at"],
            "request_completed_at": hit["request_completed_at"],
            "api_call_elapsed_ms": 0.0,
            "row_read_elapsed_ms": 0.0,
            "elapsed_ms": 0.0,
            "from_local_cache": True,
        }

    if not need_basic_net and not miss_sessions:
        assert cached_basic is not None
        all_clocks = [
            cached_basic["request_started_at"],
            cached_basic["request_completed_at"],
        ]
        for hit in cached_all_stock.values():
            all_clocks.extend([hit["request_started_at"], hit["request_completed_at"]])
        return {
            "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
            "status": "RESPONSE_RECEIVED",
            "source": "BAOSTOCK",
            "target_sessions": list(target_sessions),
            "request_started_at": min(all_clocks),
            "request_completed_at": max(all_clocks),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": cached_basic.get("sdk_version"),
            "target_symbol": target_symbol,
            "basic_query_code": basic_query_code,
            "endpoint": {
                "auth_mode": "LOCAL_SOURCE_CACHE",
                "configured_host": None,
                "configured_port": None,
                "connected_peer_ip": None,
                "connected_peer_port": None,
            },
            "socket_timeout_seconds": float(timeout_seconds),
            "max_total_seconds": float(max_total_seconds),
            "total_elapsed_ms": 0.0,
            "stage_elapsed_ms": {
                "login": None,
                "stock_basic_api_call": 0.0,
                "stock_basic_row_read": 0.0,
                "stock_basic_total": 0.0,
                "all_stock_api_call": 0.0,
                "all_stock_row_read": 0.0,
                "all_stock_total": 0.0,
                "logout": None,
            },
            "login_attempted": False,
            "login_error_code": None,
            "login_error_message": None,
            "logout_attempted": False,
            "logout_error_code": None,
            "logout_error_message": None,
            "query_calls": 0,
            "max_rows_per_query": max_rows_per_query,
            "query_scope": (
                "ONE_SYMBOL_PLUS_EXPLICIT_TARGET_DAY_LIST"
                if target_symbol
                else "FULL_BASIC_LIST_PLUS_TARGET_DAY_LIST"
            ),
            "retry_count": 0,
            "calls": {
                "stock_basic": _basic_call_from_cache(cached_basic),
                "all_stock": {
                    day_text: _all_stock_call_from_cache(
                        day_text, cached_all_stock[day_text]
                    )
                    for day_text in target_sessions
                },
            },
            "captured_sdk_output_chars": 0,
            "error_type": None,
            "reason": "BaoStock身份参考全部命中本地合法来源缓存；未发起登录或网络请求",
            "from_local_cache": True,
            "cache_hits": 1 + len(target_sessions),
            "cache_misses": 0,
        }

    # 存在 MISS：仅对实际需要联网的部分发起调用（全 MISS 走原 _query_identity_reference_impl；部分 MISS 复用单接口）
    if need_basic_net and len(miss_sessions) == len(target_sessions):
        planned = len(target_sessions) + 1
        result = _run_with_baostock_guard(
            config=config,
            planned_calls=max(1, planned),
            api_name="query_all_stock",
            injected_transport=transport is not None,
            enforce_quota=enforce_quota,
            action=lambda request_sdk_call: _query_identity_reference_impl(
                target_sessions,
                target_symbol=target_symbol,
                timeout_seconds=timeout_seconds,
                max_total_seconds=max_total_seconds,
                max_rows_per_query=max_rows_per_query,
                transport=transport,
                request_sdk_call=request_sdk_call,
            ),
        )
        if config is not None and isinstance(result, Mapping):
            calls_map = result.get("calls")
            if isinstance(calls_map, Mapping):
                b_call = calls_map.get("stock_basic")
                a_map = calls_map.get("all_stock")
                verified_all_stock_rows = [
                    a_call.get("rows")
                    for a_call in (a_map.values() if isinstance(a_map, Mapping) else ())
                    if isinstance(a_call, Mapping)
                    and a_call.get("complete") is True
                    and a_call.get("status") == "RESPONSE_RECEIVED"
                    and isinstance(a_call.get("rows"), list)
                ]
                basic_covers_directory = (
                    target_symbol is not None
                    or not verified_all_stock_rows
                    or _basic_rows_cover_all_stock_rows(
                        b_call.get("rows") if isinstance(b_call, Mapping) else None,
                        verified_all_stock_rows,
                    )
                )
                if (
                    isinstance(b_call, Mapping)
                    and b_call.get("complete") is True
                    and b_call.get("status") == "RESPONSE_RECEIVED"
                    and basic_covers_directory
                    and (
                        basic_rows_valid is None or basic_rows_valid(b_call.get("rows"))
                    )
                ):
                    local_cache.write_baostock_stock_basic_cache(
                        config,
                        target_symbol=target_symbol,
                        response_fields=b_call.get("response_fields") or (),
                        rows=b_call.get("rows") or (),
                        request_started_at=str(
                            b_call.get("request_started_at")
                            or result.get("request_started_at")
                        ),
                        request_completed_at=str(
                            b_call.get("request_completed_at")
                            or result.get("request_completed_at")
                        ),
                        sdk_version=result.get("sdk_version"),
                        observation_context=observation_context,
                    )
                if isinstance(a_map, Mapping):
                    for day_text, a_call in a_map.items():
                        if (
                            isinstance(a_call, Mapping)
                            and a_call.get("complete") is True
                            and a_call.get("status") == "RESPONSE_RECEIVED"
                            and (
                                directory_rows_valid is None
                                or directory_rows_valid(
                                    str(day_text), a_call.get("rows")
                                )
                            )
                        ):
                            local_cache.write_baostock_all_stock_cache(
                                config,
                                session_date=str(day_text),
                                response_fields=a_call.get("response_fields") or (),
                                rows=a_call.get("rows") or (),
                                request_started_at=str(
                                    a_call.get("request_started_at")
                                    or result.get("request_started_at")
                                ),
                                request_completed_at=str(
                                    a_call.get("request_completed_at")
                                    or result.get("request_completed_at")
                                ),
                                sdk_version=result.get("sdk_version"),
                            )
        return result

    # 部分命中：只拉缺失的 basic 或 miss_sessions，零冗余外源调用
    calls_merged: dict[str, Any] = {"all_stock": {}}
    total_calls = 0
    any_login = False
    any_logout = False
    sdk_ver: str | None = cached_basic.get("sdk_version") if cached_basic else None
    clocks: list[str] = []
    if cached_basic is not None:
        calls_merged["stock_basic"] = _basic_call_from_cache(cached_basic)
        clocks.extend(
            [cached_basic["request_started_at"], cached_basic["request_completed_at"]]
        )
    else:
        cached_dir_rows = [
            hit.get("rows")
            for hit in cached_all_stock.values()
            if isinstance(hit, Mapping) and isinstance(hit.get("rows"), list)
        ]

        def _partial_basic_rows_valid(rows: Any) -> bool:
            if basic_rows_valid is not None and not basic_rows_valid(rows):
                return False
            if target_symbol is None and cached_dir_rows:
                return _basic_rows_cover_all_stock_rows(rows, cached_dir_rows)
            return True

        b_res = query_stock_basic_catalog(
            config=config,
            transport=transport,
            enforce_quota=enforce_quota,
            timeout_seconds=timeout_seconds,
            max_rows=max_rows_per_query,
            bypass_cache=True,
            observation_context=observation_context,
            rows_valid=_partial_basic_rows_valid,
        )
        total_calls += int(b_res.get("query_calls") or 0)
        any_login = any_login or (int(b_res.get("query_calls") or 0) > 0)
        any_logout = any_login
        if not b_res.get("complete") or b_res.get("status") != "RESPONSE_RECEIVED":
            return {
                "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
                "status": str(b_res.get("status") or "QUERY_FAILED"),
                "source": "BAOSTOCK",
                "target_sessions": list(target_sessions),
                "request_started_at": b_res.get("request_started_at") or _timestamp(),
                "request_completed_at": b_res.get("request_completed_at")
                or _timestamp(),
                "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
                "login_attempted": any_login,
                "query_calls": total_calls,
                "calls": calls_merged,
                "reason": b_res.get("reason") or "BaoStock证券基本资料查询失败",
            }
        calls_merged["stock_basic"] = {
            "query": "query_stock_basic",
            "requested_code": basic_query_code,
            "status": "RESPONSE_RECEIVED",
            "query_error_code": "0",
            "query_error_message": "success",
            "response_fields": list(b_res.get("response_fields") or ()),
            "rows_seen": len(b_res.get("rows") or ()),
            "rows": list(b_res.get("rows") or ()),
            "complete": True,
            "local_error": None,
            "request_started_at": b_res["request_started_at"],
            "request_completed_at": b_res["request_completed_at"],
        }
        clocks.extend([b_res["request_started_at"], b_res["request_completed_at"]])

    for day_text in target_sessions:
        if day_text in cached_all_stock:
            hit = cached_all_stock[day_text]
            calls_merged["all_stock"][day_text] = _all_stock_call_from_cache(
                day_text, hit
            )
            clocks.extend([hit["request_started_at"], hit["request_completed_at"]])
    if miss_sessions:
        d_res = query_session_directory_rows(
            session_dates=miss_sessions,
            config=config,
            transport=transport,
            enforce_quota=enforce_quota,
            timeout_seconds=timeout_seconds,
            max_rows_per_day=max_rows_per_query,
            bypass_cache=True,
            rows_valid=directory_rows_valid,
        )
        total_calls += int(d_res.get("query_calls") or 0)
        any_login = any_login or (int(d_res.get("query_calls") or 0) > 0)
        any_logout = any_login
        if not d_res.get("complete") or d_res.get("status") != "RESPONSE_RECEIVED":
            return {
                "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
                "status": str(d_res.get("status") or "QUERY_FAILED"),
                "source": "BAOSTOCK",
                "target_sessions": list(target_sessions),
                "request_started_at": d_res.get("request_started_at") or _timestamp(),
                "request_completed_at": d_res.get("request_completed_at")
                or _timestamp(),
                "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
                "login_attempted": any_login,
                "query_calls": total_calls,
                "calls": calls_merged,
                "reason": d_res.get("reason") or "BaoStock逐日名录查询失败",
            }
        rows_map = d_res.get("rows_by_session") or {}
        for day_text in miss_sessions:
            day_rows = list(rows_map.get(day_text) or ())
            calls_merged["all_stock"][day_text] = {
                "query": "query_all_stock",
                "target_session": day_text,
                "status": "RESPONSE_RECEIVED",
                "query_error_code": "0",
                "query_error_message": "success",
                "response_fields": list(day_rows[0].keys())
                if day_rows
                else ["code", "tradeStatus", "code_name"],
                "rows_seen": len(day_rows),
                "rows": day_rows,
                "complete": True,
                "local_error": None,
                "request_started_at": d_res["request_started_at"],
                "request_completed_at": d_res["request_completed_at"],
            }
        clocks.extend([d_res["request_started_at"], d_res["request_completed_at"]])

    return {
        "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
        "status": "RESPONSE_RECEIVED",
        "source": "BAOSTOCK",
        "target_sessions": list(target_sessions),
        "request_started_at": min(clocks) if clocks else _timestamp(),
        "request_completed_at": max(clocks) if clocks else _timestamp(),
        "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
        "available_at": None,
        "published_at": None,
        "sdk_version": sdk_ver,
        "target_symbol": target_symbol,
        "basic_query_code": basic_query_code,
        "login_attempted": any_login,
        "login_error_code": "0" if any_login else None,
        "login_error_message": None,
        "logout_attempted": any_logout,
        "logout_error_code": "0" if any_logout else None,
        "logout_error_message": None,
        "query_calls": total_calls,
        "max_rows_per_query": max_rows_per_query,
        "query_scope": (
            "ONE_SYMBOL_PLUS_EXPLICIT_TARGET_DAY_LIST"
            if target_symbol
            else "FULL_BASIC_LIST_PLUS_TARGET_DAY_LIST"
        ),
        "retry_count": 0,
        "calls": calls_merged,
        "captured_sdk_output_chars": 0,
        "error_type": None,
        "reason": "BaoStock身份参考混合缓存与增量查询完成",
        "cache_hits": (0 if need_basic_net else 1) + len(cached_all_stock),
        "cache_misses": (1 if need_basic_net else 0) + len(miss_sessions),
    }


def _query_identity_reference_impl(
    target_sessions: tuple[str, ...],
    *,
    target_symbol: str | None = None,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_total_seconds: float = 25.0,
    max_rows_per_query: int = 10000,
    transport: object | None = None,
    request_sdk_call: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """一次登录内有限读取单证券基本资料及最多两个目标日名录，不写文件或推断历史PIT。"""
    if (
        not isinstance(target_sessions, tuple)
        or not 1 <= len(target_sessions) <= 2
        or any(not isinstance(value, str) for value in target_sessions)
        or len(set(target_sessions)) != len(target_sessions)
    ):
        raise ContractError("BaoStock身份探针必须显式提供一至两个不同目标日")
    try:
        for value in target_sessions:
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError("non-canonical date")
    except ValueError as error:
        raise ContractError("BaoStock身份探针日期必须是YYYY-MM-DD") from error
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not 0 < float(timeout_seconds) <= 30
    ):
        raise ContractError("BaoStock身份探针超时必须大于0且不超过30秒")
    if (
        isinstance(max_total_seconds, bool)
        or not isinstance(max_total_seconds, (int, float))
        or not 0.5 <= float(max_total_seconds) <= 120
    ):
        raise ContractError("BaoStock身份查询总预算必须在0.5至120秒之间")
    if type(max_rows_per_query) is not int or not 1 <= max_rows_per_query <= 10000:
        raise ContractError("BaoStock身份探针每次响应行数上限必须在1至10000之间")
    basic_query_code = None
    if target_symbol is not None:
        if not isinstance(target_symbol, str) or not _SYMBOL_PATTERN.fullmatch(
            target_symbol
        ):
            raise ContractError(
                "BaoStock单股基本资料查询代码必须是SH./SZ./BJ.加六位数字"
            )
        market, code = _SYMBOL_PATTERN.fullmatch(target_symbol).groups()
        basic_query_code = f"{market.lower()}.{code}"

    started_at = _timestamp()
    total_started = perf_counter()
    deadline = total_started + float(max_total_seconds)

    def remaining_seconds() -> float:
        return max(0.0, deadline - perf_counter())

    def limit_socket_to_remaining() -> bool:
        remaining = remaining_seconds()
        if remaining <= 0:
            return False
        _set_sdk_socket_timeout(
            min(float(timeout_seconds), remaining),
            injected_transport=transport is not None,
        )
        return True

    output_capture = io.StringIO()
    try:
        sdk, sdk_version = _load_sdk(transport)
    except Exception as error:
        return {
            "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
            "status": "SOURCE_UNAVAILABLE",
            "source": "BAOSTOCK",
            "target_sessions": list(target_sessions),
            "request_started_at": started_at,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": None,
            "login_attempted": False,
            "login_error_code": None,
            "query_calls": 0,
            "max_rows_per_query": max_rows_per_query,
            "max_total_seconds": float(max_total_seconds),
            "target_symbol": target_symbol,
            "retry_count": 0,
            "total_elapsed_ms": round((perf_counter() - total_started) * 1000, 3),
            "error_type": type(error).__name__,
            "reason": "BaoStock客户端不可导入；未发送网络请求",
        }
    if transport is None and sdk_version != _PINNED_SDK_VERSION:
        return {
            "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
            "status": "UNSUPPORTED_SDK_VERSION",
            "source": "BAOSTOCK",
            "target_sessions": list(target_sessions),
            "request_started_at": started_at,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": sdk_version,
            "login_attempted": False,
            "login_error_code": None,
            "query_calls": 0,
            "max_rows_per_query": max_rows_per_query,
            "max_total_seconds": float(max_total_seconds),
            "target_symbol": target_symbol,
            "retry_count": 0,
            "calls": {},
            "total_elapsed_ms": round((perf_counter() - total_started) * 1000, 3),
            "error_type": None,
            "reason": f"BaoStock运行包版本不符合固定合同{_PINNED_SDK_VERSION}；未发送网络请求",
        }

    previous_timeout = socket.getdefaulttimeout()
    login_attempted = False
    login_code = None
    login_message = None
    logout_attempted = False
    logout_code = None
    logout_message = None
    calls: dict[str, Any] = {}
    query_calls = 0
    error_type = None
    status = "RESPONSE_RECEIVED"
    reason = "BaoStock只读身份接口探针完成"
    login_elapsed_ms = None
    logout_elapsed_ms = None
    login_started = None
    endpoint: dict[str, Any] = {
        "auth_mode": "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
    }

    def read_result(
        result: object,
        *,
        label: str,
        query_started: str,
        max_rows: int,
        target_session: str | None = None,
    ) -> dict[str, Any]:
        fields = tuple(str(value) for value in (getattr(result, "fields", None) or ()))
        code = _code(result)
        message = _error_message(result)
        rows: list[dict[str, str]] = []
        complete = code == "0"
        local_error = None
        row_read_started = perf_counter()
        if len(fields) != len(set(fields)):
            complete = False
            local_error = "DUPLICATE_RESPONSE_FIELDS"
        if code == "0" and complete:
            try:
                while True:
                    if remaining_seconds() <= 0:
                        complete = False
                        local_error = "TIME_BUDGET_EXHAUSTED"
                        break
                    if not limit_socket_to_remaining():
                        complete = False
                        local_error = "TIME_BUDGET_EXHAUSTED"
                        break
                    if not result.next():
                        break
                    if len(rows) >= max_rows:
                        complete = False
                        local_error = "ROW_LIMIT_EXCEEDED"
                        break
                    values = result.get_row_data()
                    if not isinstance(values, (list, tuple)) or len(values) != len(
                        fields
                    ):
                        complete = False
                        local_error = "ROW_SCHEMA_LENGTH_MISMATCH"
                        break
                    rows.append(
                        {
                            name: str(value)
                            for name, value in zip(fields, values, strict=True)
                        }
                    )
            except (socket.timeout, TimeoutError):
                complete = False
                local_error = "SOCKET_TIMEOUT"
            except Exception as error:
                complete = False
                local_error = type(error).__name__
        if not complete and local_error is None and code == "0":
            local_error = "ROW_BUDGET_EXHAUSTED"
        return {
            "query": label,
            "target_session": target_session,
            "status": "RESPONSE_RECEIVED" if complete else "QUERY_FAILED",
            "query_error_code": code,
            "query_error_message": message,
            "response_fields": list(fields),
            "rows_seen": len(rows),
            "rows": rows,
            "max_rows_limit": max_rows,
            "complete": complete,
            "request_started_at": query_started,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "local_error": local_error,
            "row_read_elapsed_ms": round((perf_counter() - row_read_started) * 1000, 3),
        }

    try:
        socket.setdefaulttimeout(min(float(timeout_seconds), float(max_total_seconds)))
        _clear_anonymous_api_key(injected_transport=transport is not None)
        login_attempted = True
        login_started = perf_counter()
        with redirect_stdout(output_capture), redirect_stderr(output_capture):
            login = _invoke_sdk_call(request_sdk_call, sdk.login, quota_counted=False)
        login_elapsed_ms = round((perf_counter() - login_started) * 1000, 3)
        login_code = _code(login)
        login_message = _error_message(login)
        endpoint = _endpoint_snapshot(
            timeout_seconds=float(timeout_seconds),
            injected_transport=transport is not None,
        )
        limit_socket_to_remaining()
        if login_code != "0":
            status = "LOGIN_FAILED"
            reason = f"BaoStock登录失败：{login_code or 'UNKNOWN'} {login_message or ''}".strip()
        elif remaining_seconds() <= 0:
            status = "TIME_BUDGET_EXHAUSTED"
            reason = "BaoStock登录后已耗尽单次总预算；未发起身份查询"
        else:
            query_started = _timestamp()
            basic_stage_started = perf_counter()
            try:
                if not limit_socket_to_remaining():
                    calls["stock_basic"] = {
                        "query": "query_stock_basic",
                        "requested_code": basic_query_code,
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "local_error": "TIME_BUDGET_EXHAUSTED_BEFORE_API",
                        "request_started_at": query_started,
                        "request_completed_at": _timestamp(),
                        "api_call_elapsed_ms": 0.0,
                        "row_read_elapsed_ms": 0.0,
                    }
                    status = "TIME_BUDGET_EXHAUSTED"
                    reason = "BaoStock会话总预算在query_stock_basic前耗尽；未发起Basic或后续查询"
                else:
                    query_calls += 1
                    api_started = perf_counter()
                    with (
                        redirect_stdout(output_capture),
                        redirect_stderr(output_capture),
                    ):
                        basic_result = _invoke_sdk_call(
                            request_sdk_call,
                            lambda: (
                                sdk.query_stock_basic(code=basic_query_code)
                                if basic_query_code is not None
                                else sdk.query_stock_basic()
                            ),
                            quota_counted=True,
                        )
                    api_elapsed_ms = round((perf_counter() - api_started) * 1000, 3)
                    calls["stock_basic"] = read_result(
                        basic_result,
                        label="query_stock_basic",
                        query_started=query_started,
                        max_rows=1
                        if basic_query_code is not None
                        else max_rows_per_query,
                    )
                    calls["stock_basic"].update(
                        {
                            "requested_code": basic_query_code,
                            "api_call_elapsed_ms": api_elapsed_ms,
                            "elapsed_ms": round(
                                (perf_counter() - basic_stage_started) * 1000, 3
                            ),
                        }
                    )
            except (socket.timeout, TimeoutError) as error:
                calls["stock_basic"] = {
                    "query": "query_stock_basic",
                    "requested_code": basic_query_code,
                    "status": "QUERY_FAILED",
                    "complete": False,
                    "local_error": "SOCKET_TIMEOUT",
                    "request_started_at": query_started,
                    "request_completed_at": _timestamp(),
                    "api_call_elapsed_ms": round(
                        (perf_counter() - basic_stage_started) * 1000, 3
                    ),
                    "row_read_elapsed_ms": 0.0,
                }
                status = "NETWORK_TIMEOUT"
                error_type = type(error).__name__
                reason = f"BaoStock证券基本资料查询socket超时；timeout_seconds≤{timeout_seconds:g}，未重试"
            except Exception as error:
                calls["stock_basic"] = {
                    "query": "query_stock_basic",
                    "requested_code": basic_query_code,
                    "status": "QUERY_FAILED",
                    "complete": False,
                    "local_error": type(error).__name__,
                    "request_started_at": query_started,
                    "request_completed_at": _timestamp(),
                    "api_call_elapsed_ms": round(
                        (perf_counter() - basic_stage_started) * 1000, 3
                    ),
                    "row_read_elapsed_ms": 0.0,
                }
                status = "QUERY_FAILED"
                error_type = type(error).__name__
                reason = f"BaoStock证券基本资料接口异常：{type(error).__name__}；未重试"
            basic_local_error = calls.get("stock_basic", {}).get("local_error")
            if (
                status == "RESPONSE_RECEIVED"
                and calls["stock_basic"]["status"] != "RESPONSE_RECEIVED"
            ):
                local_error = basic_local_error
                status = (
                    "TIME_BUDGET_EXHAUSTED"
                    if local_error == "TIME_BUDGET_EXHAUSTED"
                    else "NETWORK_TIMEOUT"
                    if local_error == "SOCKET_TIMEOUT"
                    else "QUERY_FAILED"
                )
                code = calls["stock_basic"].get("query_error_code")
                message = calls["stock_basic"].get("query_error_message")
                reason = (
                    f"BaoStock证券基本资料查询未完整返回：{code or 'UNKNOWN'} {message or ''}"
                    f"；local_error={calls['stock_basic'].get('local_error')}"
                    if code == "0"
                    else f"BaoStock证券基本资料查询失败：{code or 'UNKNOWN'} {message or ''}"
                ).strip()
            elif status in {"TIME_BUDGET_EXHAUSTED", "NETWORK_TIMEOUT"}:
                if basic_local_error == "TIME_BUDGET_EXHAUSTED_BEFORE_API":
                    reason = "BaoStock会话总预算在query_stock_basic前耗尽；未发起Basic或后续查询"
                elif status == "TIME_BUDGET_EXHAUSTED":
                    reason = "BaoStock证券基本资料逐行读取耗尽单次总预算；未发起日名录查询或重试"
                else:
                    reason = (
                        "BaoStock证券基本资料逐行读取socket超时；未发起日名录查询或重试"
                    )
            if status == "RESPONSE_RECEIVED":
                for target_session in target_sessions:
                    if remaining_seconds() <= 0:
                        status = "TIME_BUDGET_EXHAUSTED"
                        reason = "BaoStock单次总预算在目标日名录查询前耗尽；未重试"
                        break
                    query_started = _timestamp()
                    list_stage_started = perf_counter()
                    try:
                        if not limit_socket_to_remaining():
                            calls.setdefault("all_stock", {})[target_session] = {
                                "query": "query_all_stock",
                                "target_session": target_session,
                                "status": "QUERY_FAILED",
                                "complete": False,
                                "local_error": "TIME_BUDGET_EXHAUSTED_BEFORE_API",
                                "request_started_at": query_started,
                                "request_completed_at": _timestamp(),
                                "api_call_elapsed_ms": 0.0,
                                "row_read_elapsed_ms": 0.0,
                            }
                            status = "TIME_BUDGET_EXHAUSTED"
                            reason = f"BaoStock总预算在{target_session}日名录查询前耗尽；未发起该查询或重试"
                        else:
                            query_calls += 1
                            api_started = perf_counter()
                            with (
                                redirect_stdout(output_capture),
                                redirect_stderr(output_capture),
                            ):
                                result = _invoke_sdk_call(
                                    request_sdk_call,
                                    lambda: sdk.query_all_stock(day=target_session),
                                    quota_counted=True,
                                )
                            api_elapsed_ms = round(
                                (perf_counter() - api_started) * 1000, 3
                            )
                            daily = read_result(
                                result,
                                label="query_all_stock",
                                query_started=query_started,
                                max_rows=max_rows_per_query,
                                target_session=target_session,
                            )
                            daily["api_call_elapsed_ms"] = api_elapsed_ms
                            daily["elapsed_ms"] = round(
                                (perf_counter() - list_stage_started) * 1000, 3
                            )
                            calls.setdefault("all_stock", {})[target_session] = daily
                    except (socket.timeout, TimeoutError) as error:
                        calls.setdefault("all_stock", {})[target_session] = {
                            "query": "query_all_stock",
                            "target_session": target_session,
                            "status": "QUERY_FAILED",
                            "complete": False,
                            "local_error": "SOCKET_TIMEOUT",
                            "request_started_at": query_started,
                            "request_completed_at": _timestamp(),
                            "api_call_elapsed_ms": round(
                                (perf_counter() - list_stage_started) * 1000, 3
                            ),
                            "row_read_elapsed_ms": 0.0,
                        }
                        status = "NETWORK_TIMEOUT"
                        error_type = type(error).__name__
                        reason = f"BaoStock指定日{target_session}名录socket超时；timeout_seconds≤{timeout_seconds:g}，未重试"
                    except Exception as error:
                        calls.setdefault("all_stock", {})[target_session] = {
                            "query": "query_all_stock",
                            "target_session": target_session,
                            "status": "QUERY_FAILED",
                            "complete": False,
                            "local_error": type(error).__name__,
                            "request_started_at": query_started,
                            "request_completed_at": _timestamp(),
                            "api_call_elapsed_ms": round(
                                (perf_counter() - list_stage_started) * 1000, 3
                            ),
                            "row_read_elapsed_ms": 0.0,
                        }
                        status = "QUERY_FAILED"
                        error_type = type(error).__name__
                        reason = f"BaoStock指定日{target_session}名录接口异常：{type(error).__name__}；未重试"
                    if (
                        status == "RESPONSE_RECEIVED"
                        and calls["all_stock"][target_session]["status"]
                        != "RESPONSE_RECEIVED"
                    ):
                        local_error = calls["all_stock"][target_session].get(
                            "local_error"
                        )
                        status = (
                            "TIME_BUDGET_EXHAUSTED"
                            if local_error == "TIME_BUDGET_EXHAUSTED"
                            else "NETWORK_TIMEOUT"
                            if local_error == "SOCKET_TIMEOUT"
                            else "QUERY_FAILED"
                        )
                        item = calls["all_stock"][target_session]
                        code = item.get("query_error_code")
                        message = item.get("query_error_message")
                        reason = (
                            f"BaoStock指定日{target_session}名录未完整返回：{code or 'UNKNOWN'} {message or ''}"
                            f"；local_error={item.get('local_error')}"
                            if code == "0"
                            else f"BaoStock指定日{target_session}名录查询失败：{code or 'UNKNOWN'} {message or ''}"
                        ).strip()
                        break
                    elif status in {"TIME_BUDGET_EXHAUSTED", "NETWORK_TIMEOUT"}:
                        local_error = (
                            calls.get("all_stock", {})
                            .get(target_session, {})
                            .get("local_error")
                        )
                        if local_error == "TIME_BUDGET_EXHAUSTED_BEFORE_API":
                            reason = f"BaoStock总预算在{target_session}日名录查询前耗尽；未发起该查询或重试"
                        elif status == "TIME_BUDGET_EXHAUSTED":
                            reason = f"BaoStock指定日{target_session}名录逐行读取耗尽单次总预算；未重试"
                        else:
                            reason = f"BaoStock指定日{target_session}名录逐行读取socket超时；未重试"
                    if status != "RESPONSE_RECEIVED":
                        break
    except (socket.timeout, TimeoutError) as error:
        status = "NETWORK_TIMEOUT"
        error_type = type(error).__name__
        if login_started is not None and login_elapsed_ms is None:
            login_elapsed_ms = round((perf_counter() - login_started) * 1000, 3)
        reason = "BaoStock登录或身份查询socket超时；未重试，已关闭当前连接"
    except Exception as error:
        status = "SOURCE_UNAVAILABLE"
        error_type = type(error).__name__
        if login_started is not None and login_elapsed_ms is None:
            login_elapsed_ms = round((perf_counter() - login_started) * 1000, 3)
        reason = f"BaoStock身份查询阶段异常：{type(error).__name__}；未重试"
    finally:
        if login_code == "0":
            remaining = remaining_seconds()
            if remaining > 0 and limit_socket_to_remaining():
                logout_attempted = True
                logout_started = perf_counter()
                try:
                    with (
                        redirect_stdout(output_capture),
                        redirect_stderr(output_capture),
                    ):
                        logout = _invoke_sdk_call(
                            request_sdk_call, sdk.logout, quota_counted=False
                        )
                    logout_code = _code(logout)
                    logout_message = _error_message(logout)
                    if logout_code != "0" and status == "RESPONSE_RECEIVED":
                        status = "LOGOUT_FAILED"
                        reason = f"BaoStock查询完成但登出失败：{logout_code or 'UNKNOWN'} {logout_message or ''}".strip()
                except (socket.timeout, TimeoutError) as error:
                    logout_code = "SOCKET_TIMEOUT"
                    logout_message = "登出socket达到剩余总预算"
                    error_type = error_type or type(error).__name__
                    if status == "RESPONSE_RECEIVED":
                        status = "LOGOUT_FAILED"
                        reason = (
                            "BaoStock查询完成但logout在剩余预算内超时；socket已关闭"
                        )
                except Exception as error:
                    logout_code = "EXCEPTION"
                    logout_message = type(error).__name__
                    error_type = error_type or type(error).__name__
                    if status == "RESPONSE_RECEIVED":
                        status = "LOGOUT_FAILED"
                        reason = f"BaoStock查询完成但登出异常：{type(error).__name__}；socket已关闭"
                logout_elapsed_ms = round((perf_counter() - logout_started) * 1000, 3)
            else:
                logout_message = "总预算耗尽，未调用logout；随后关闭SDK socket"
                if status == "RESPONSE_RECEIVED":
                    status = "TIME_BUDGET_EXHAUSTED"
                    reason = (
                        "BaoStock身份响应完整但总预算耗尽，未能尝试logout；socket已关闭"
                    )
        if login_attempted:
            _close_sdk_socket(injected_transport=transport is not None)
        socket.setdefaulttimeout(previous_timeout)

    snapshot = {
        "contract": "STOCK-A-BAOSTOCK-IDENTITY-READ/R1",
        "status": status,
        "source": "BAOSTOCK",
        "target_sessions": list(target_sessions),
        "request_started_at": started_at,
        "request_completed_at": _timestamp(),
        "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
        "available_at": None,
        "published_at": None,
        "sdk_version": sdk_version,
        "target_symbol": target_symbol,
        "basic_query_code": basic_query_code,
        "endpoint": endpoint,
        "socket_timeout_seconds": float(timeout_seconds),
        "max_total_seconds": float(max_total_seconds),
        "total_elapsed_ms": round((perf_counter() - total_started) * 1000, 3),
        "stage_elapsed_ms": {
            "login": login_elapsed_ms,
            "stock_basic_api_call": calls.get("stock_basic", {}).get(
                "api_call_elapsed_ms"
            ),
            "stock_basic_row_read": calls.get("stock_basic", {}).get(
                "row_read_elapsed_ms"
            ),
            "stock_basic_total": calls.get("stock_basic", {}).get("elapsed_ms"),
            "all_stock_api_call": max(
                (
                    value.get("api_call_elapsed_ms", 0.0)
                    for value in calls.get("all_stock", {}).values()
                ),
                default=None,
            ),
            "all_stock_row_read": max(
                (
                    value.get("row_read_elapsed_ms", 0.0)
                    for value in calls.get("all_stock", {}).values()
                ),
                default=None,
            ),
            "all_stock_total": max(
                (
                    value.get("elapsed_ms", 0.0)
                    for value in calls.get("all_stock", {}).values()
                ),
                default=None,
            ),
            "logout": logout_elapsed_ms,
        },
        "login_attempted": login_attempted,
        "login_error_code": login_code,
        "login_error_message": login_message,
        "logout_attempted": logout_attempted,
        "logout_error_code": logout_code,
        "logout_error_message": logout_message,
        "query_calls": query_calls,
        "max_rows_per_query": max_rows_per_query,
        "query_scope": (
            "ONE_SYMBOL_PLUS_EXPLICIT_TARGET_DAY_LIST"
            if target_symbol
            else "FULL_BASIC_LIST_PLUS_TARGET_DAY_LIST"
        ),
        "retry_count": 0,
        "calls": calls,
        "captured_sdk_output_chars": len(output_capture.getvalue()),
        "error_type": error_type,
        "reason": reason,
    }
    return snapshot


def query_stock_basic_catalog(
    *,
    config: Mapping[str, Any] | None = None,
    transport: object | None = None,
    enforce_quota: bool = False,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows: int = 20000,
    bypass_cache: bool = False,
    observation_context: str | None = None,
    rows_valid: Callable[[Any], bool] | None = None,
) -> dict[str, Any]:
    """采集 BaoStock 全市场证券基本资料（query_stock_basic），先查本地合法缓存，仅MISS联网。"""
    from stock_a.sources import local_cache

    if not bypass_cache and config is not None:
        cached = local_cache.read_baostock_stock_basic_cache(
            config,
            target_symbol=None,
            observation_context=observation_context,
            rows_valid=rows_valid,
        )
        if cached is not None:
            return cached

    def _do(request_sdk_call: Callable[..., Any]) -> dict[str, Any]:
        started_at = _timestamp()
        sdk, sdk_version = _load_sdk(transport)
        if transport is None and sdk_version != _PINNED_SDK_VERSION:
            raise ContractError(f"UNSUPPORTED_BAOSTOCK_SDK:{sdk_version}")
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
                    "rows": [],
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
                    "rows": [],
                    "reason": _error_message(login_res),
                }
        try:
            # 登录会创建新连接，分页读取必须使用登录后的连接超时。
            _set_sdk_socket_timeout(
                float(timeout_seconds), injected_transport=transport is not None
            )
            rs = _invoke_sdk_call(
                request_sdk_call,
                lambda: sdk.query_stock_basic(code=""),
                quota_counted=True,
            )
            if _code(rs) != "0":
                err_msg = _error_message(rs)
                if transport is None:
                    from stock_a.sources.baostock import session_pool

                    err_low = str(err_msg or "").lower()
                    if session_pool.is_transient_session_error(
                        _code(rs), err_msg
                    ) or any(
                        token in err_low
                        for token in (
                            "网络接收错误",
                            "网络",
                            "timeout",
                            "timed out",
                            "connection",
                            "reset",
                            "broken pipe",
                            "eof",
                        )
                    ):
                        session_pool.invalidate_persistent_session()
                return {
                    "status": "QUERY_FAILED",
                    "complete": False,
                    "query_calls": 1,
                    "rows": [],
                    "reason": err_msg,
                }
            sdk_page_size = _resolve_sdk_page_size(
                rs, injected_transport=transport is not None
            )
            fields, rows, complete, err_reason = _collect_sdk_rows(
                rs,
                max_rows=max_rows,
                required_fields=(
                    "code",
                    "code_name",
                    "ipoDate",
                    "outDate",
                    "type",
                    "status",
                ),
                sdk_page_size=sdk_page_size,
            )
            if (
                not complete
                and err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
                and transport is None
            ):
                from stock_a.sources.baostock import session_pool

                session_pool.invalidate_persistent_session()
            completed_at = _timestamp()
            if (
                complete
                and config is not None
                and (rows_valid is None or rows_valid(rows))
            ):
                local_cache.write_baostock_stock_basic_cache(
                    config,
                    target_symbol=None,
                    response_fields=fields,
                    rows=rows,
                    request_started_at=started_at,
                    request_completed_at=completed_at,
                    sdk_version=sdk_version,
                    observation_context=observation_context,
                )
            return {
                "status": "RESPONSE_RECEIVED" if complete else "RESPONSE_INCOMPLETE",
                "complete": complete,
                "query_calls": 1,
                "request_started_at": started_at,
                "request_completed_at": completed_at,
                "response_fields": fields,
                "rows": rows,
                "sdk_version": sdk_version,
                "reason": err_reason,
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
        planned_calls=1,
        api_name="query_stock_basic",
        injected_transport=transport is not None,
        enforce_quota=enforce_quota,
        action=_do,
    )


def query_session_directory_rows(
    *,
    session_dates: tuple[str, ...],
    config: Mapping[str, Any] | None = None,
    transport: object | None = None,
    enforce_quota: bool = False,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows_per_day: int = 20000,
    bypass_cache: bool = False,
    rows_valid: Callable[[str, Any], bool] | None = None,
    on_session_received: Callable[[str, bool], None] | None = None,
) -> dict[str, Any]:
    """逐日采集 BaoStock 在市证券名录（query_all_stock），先逐日查本地合法缓存，仅MISS联网。"""
    from stock_a.sources import local_cache

    if not isinstance(session_dates, tuple) or not session_dates:
        raise ContractError("SESSION_DATES_REQUIRED")
    for day_text in session_dates:
        if date.fromisoformat(day_text).isoformat() != day_text:
            raise ContractError(f"INVALID_SESSION_DATE:{day_text}")

    cached_by_day: dict[str, dict[str, Any]] = {}
    miss_dates: list[str] = []
    if not bypass_cache and config is not None:
        for day_text in session_dates:
            hit = local_cache.read_baostock_all_stock_cache(
                config,
                session_date=day_text,
                rows_valid=(
                    (lambda rows: rows_valid(day_text, rows))
                    if rows_valid is not None
                    else None
                ),
            )
            if hit is not None:
                cached_by_day[day_text] = hit
                if on_session_received is not None:
                    on_session_received(day_text, True)
            else:
                miss_dates.append(day_text)
    else:
        miss_dates = list(session_dates)

    if not miss_dates:
        clocks = [
            t
            for hit in cached_by_day.values()
            for t in (hit["request_started_at"], hit["request_completed_at"])
        ]
        return {
            "status": "RESPONSE_RECEIVED",
            "complete": True,
            "query_calls": 0,
            "request_started_at": min(clocks) if clocks else _timestamp(),
            "request_completed_at": max(clocks) if clocks else _timestamp(),
            "rows_by_session": {
                day_text: cached_by_day[day_text]["rows"] for day_text in session_dates
            },
            "reason": None,
            "from_local_cache": True,
            "cache_hits": len(session_dates),
            "cache_misses": 0,
        }

    def _do(request_sdk_call: Callable[..., Any]) -> dict[str, Any]:
        started_at = _timestamp()
        sdk, sdk_version = _load_sdk(transport)
        if transport is None and sdk_version != _PINNED_SDK_VERSION:
            raise ContractError(f"UNSUPPORTED_BAOSTOCK_SDK:{sdk_version}")
        rows_by_session: dict[str, list[dict[str, str]]] = {
            d: cached_by_day[d]["rows"] for d in cached_by_day
        }
        parallel_workers = 1
        use_real_sdk = False
        if transport is None:
            from stock_a.sources.baostock import session_pool

            use_real_sdk = session_pool.is_real_baostock_module(sdk)
            if use_real_sdk and len(miss_dates) > 1:
                parallel_workers = session_pool.resolve_baostock_parallel_workers(
                    config
                )
        if use_real_sdk and parallel_workers > 1 and len(miss_dates) > 1:
            from concurrent.futures import as_completed
            from stock_a.sources.baostock import session_pool

            verify_lock = getattr(request_sdk_call, "_verify_lock_alive", None)
            account_ext = getattr(request_sdk_call, "_account_external_calls", None)
            if callable(verify_lock):
                verify_lock()
            chunks = session_pool.partition_items_round_robin(
                tuple(miss_dates), parallel_workers
            )
            pool = session_pool.get_baostock_worker_pool(parallel_workers)
            futures = {
                pool.submit(
                    session_pool.worker_fetch_session_directory_chunk,
                    session_dates=chunk,
                    timeout_seconds=float(timeout_seconds),
                    max_rows_per_day=max_rows_per_day,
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
                    for day_text, item in (part.get("sessions") or {}).items():
                        rows = item["rows"]
                        valid_rows = rows_valid is None or rows_valid(day_text, rows)
                        if config is not None and valid_rows:
                            local_cache.write_baostock_all_stock_cache(
                                config,
                                session_date=day_text,
                                response_fields=item["fields"],
                                rows=rows,
                                request_started_at=item["request_started_at"],
                                request_completed_at=item["request_completed_at"],
                                sdk_version=sdk_version,
                            )
                        rows_by_session[day_text] = rows
                        if on_session_received is not None and valid_rows:
                            on_session_received(day_text, False)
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
                d not in rows_by_session for d in session_dates
            ):
                return {
                    "status": failed_status or "RESPONSE_INCOMPLETE",
                    "complete": False,
                    "query_calls": calls,
                    "rows_by_session": rows_by_session,
                    "reason": failed_reason,
                }
            ordered_rows = {d: rows_by_session[d] for d in session_dates}
            return {
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "query_calls": calls,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "rows_by_session": ordered_rows,
                "reason": None,
                "cache_hits": len(cached_by_day),
                "cache_misses": len(miss_dates),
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
                    "rows_by_session": rows_by_session,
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
                    "rows_by_session": rows_by_session,
                    "reason": _error_message(login_res),
                }
        calls = 0
        close_broken_socket = False
        try:
            # 登录会创建新连接，分页读取必须使用登录后的连接超时。
            _set_sdk_socket_timeout(
                float(timeout_seconds), injected_transport=transport is not None
            )
            sdk_page_size = (
                importlib.import_module(
                    "baostock.common.contants"
                ).BAOSTOCK_PER_PAGE_COUNT
                if transport is None
                else None
            )
            for day_text in miss_dates:
                day_started = _timestamp()
                rs = _invoke_sdk_call(
                    request_sdk_call,
                    lambda: sdk.query_all_stock(day=day_text),
                    quota_counted=True,
                )
                calls += 1
                if _code(rs) != "0":
                    err_msg = _error_message(rs)
                    err_low = str(err_msg or "").lower()
                    close_broken_socket = any(
                        token in err_low
                        for token in (
                            "网络接收错误",
                            "网络",
                            "timeout",
                            "timed out",
                            "connection",
                            "reset",
                            "broken pipe",
                            "eof",
                        )
                    )
                    if close_broken_socket and transport is None:
                        from stock_a.sources.baostock import session_pool

                        session_pool.invalidate_persistent_session()
                    return {
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "query_calls": calls,
                        "rows_by_session": rows_by_session,
                        "reason": err_msg,
                    }
                fields, rows, complete, err_reason = _collect_sdk_rows(
                    rs,
                    max_rows=max_rows_per_day,
                    required_fields=("code", "tradeStatus", "code_name"),
                    sdk_page_size=sdk_page_size,
                )
                if not complete:
                    close_broken_socket = err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
                    if close_broken_socket and transport is None:
                        from stock_a.sources.baostock import session_pool

                        session_pool.invalidate_persistent_session()
                    return {
                        "status": "RESPONSE_INCOMPLETE",
                        "complete": False,
                        "query_calls": calls,
                        "rows_by_session": rows_by_session,
                        "reason": f"{day_text}:{err_reason}",
                    }
                day_completed = _timestamp()
                valid_rows = rows_valid is None or rows_valid(day_text, rows)
                if config is not None and valid_rows:
                    local_cache.write_baostock_all_stock_cache(
                        config,
                        session_date=day_text,
                        response_fields=fields,
                        rows=rows,
                        request_started_at=day_started,
                        request_completed_at=day_completed,
                        sdk_version=sdk_version,
                    )
                rows_by_session[day_text] = rows
                if on_session_received is not None and valid_rows:
                    on_session_received(day_text, False)
            ordered_rows = {d: rows_by_session[d] for d in session_dates}
            return {
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "query_calls": calls,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "rows_by_session": ordered_rows,
                "reason": None,
                "cache_hits": len(cached_by_day),
                "cache_misses": len(miss_dates),
            }
        except Exception:
            if transport is None:
                from stock_a.sources.baostock import session_pool

                session_pool.invalidate_persistent_session()
            raise
        finally:
            if close_broken_socket and transport is None:
                if use_real_sdk:
                    from stock_a.sources.baostock import session_pool

                    session_pool.invalidate_persistent_session()
                else:
                    _close_sdk_socket(injected_transport=False)
            elif not use_real_sdk:
                try:
                    _invoke_sdk_call(request_sdk_call, sdk.logout, quota_counted=False)
                except Exception:  # noqa: BLE001
                    pass

    return _run_with_baostock_guard(
        config=config,
        planned_calls=len(miss_dates),
        api_name="query_all_stock",
        injected_transport=transport is not None,
        enforce_quota=enforce_quota,
        action=_do,
    )
