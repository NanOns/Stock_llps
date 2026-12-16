"""BaoStock 股票日线（单日/区间）与全市场快路径 SDK 接口适配（M03/S05）。

从 sources/baostock/client.py 按真实职责迁出，统一复用 sdk_protocol 中的唯一会话守卫、
_iter_sdk_rows / _collect_sdk_rows 原语，不复制登录或请求预算守卫。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime
from importlib import metadata
import io
import socket
from time import perf_counter
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.financial import daily_query_fields
from stock_a.sources.baostock.sdk_protocol import (
    _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    _MAX_API_QUERIES_PER_BATCH,
    _MAX_OFFICIAL_SESSIONS_PER_RANGE,
    _MAX_QUERY_ROWS,
    _PINNED_SDK_VERSION,
    _QUERY_FIELDS,
    _SYMBOL_PATTERN,
    _clear_anonymous_api_key,
    _close_sdk_socket,
    _code,
    _collect_sdk_rows,
    _endpoint_snapshot,
    _error_message,
    _invoke_sdk_call,
    _issue_verified_daily_capture,
    _issue_verified_daily_row_capture,
    _iter_sdk_rows,
    _load_sdk,
    _message,
    _price_coordinate,
    _resolve_sdk_page_size,
    _run_with_baostock_guard,
    _set_sdk_socket_timeout,
    _timestamp,
    _unavailable_result,
    _validate_adjustflag,
)


def query_daily_rows(
    symbol: str,
    target_session: str,
    *,
    adjustflag: str | int = "3",
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows: int = _MAX_QUERY_ROWS,
    transport: object | None = None,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = False,
    allow_non_production_qfq_verification: bool = False,
) -> dict[str, Any]:
    """查询一个显式来源代码和单个历史交易日；在线路径经全局串行锁与日配额护栏。"""
    norm_flag = _validate_adjustflag(adjustflag)
    if norm_flag == "2" and not allow_non_production_qfq_verification:
        raise ContractError(
            "QFQ_NETWORK_DOWNLOAD_RETIRED: 正式生产路径已退出 BaoStock adjustflag=2 前复权行情下载，"
            "请使用 RAW3 + 官方复权因子本地计算。"
        )
    return _run_with_baostock_guard(
        config=config,
        planned_calls=1,
        api_name="query_history_k_data_plus",
        injected_transport=transport is not None,
        enforce_quota=enforce_quota,
        action=lambda request_sdk_call: _query_daily_rows_impl(
            symbol,
            target_session,
            adjustflag=norm_flag,
            timeout_seconds=timeout_seconds,
            max_rows=max_rows,
            transport=transport,
            valuation_authorized=_valuation_authorized(config),
            request_sdk_call=request_sdk_call,
        ),
    )


def _valuation_authorized(config: Mapping[str, Any] | None) -> bool:
    policy = config.get("fundamental_source") if config is not None else None
    return (
        isinstance(policy, Mapping)
        and policy.get("valuation_network_authorized") is True
    )


def _query_daily_rows_impl(
    symbol: str,
    target_session: str,
    *,
    adjustflag: str | int = "3",
    valuation_authorized: bool = False,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows: int = _MAX_QUERY_ROWS,
    transport: object | None = None,
    request_sdk_call: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """查询一个显式来源代码和单个历史交易日；不重试、不写文件、不改TDX。"""
    adjustflag = _validate_adjustflag(adjustflag)
    if not isinstance(symbol, str) or _SYMBOL_PATTERN.fullmatch(symbol) is None:
        raise ContractError("BaoStock查询代码必须是SH/SZ/BJ.六位代码")
    if not isinstance(target_session, str):
        raise ContractError("BaoStock目标交易日必须是YYYY-MM-DD字符串")
    try:
        parsed_session = date.fromisoformat(target_session)
    except ValueError as error:
        raise ContractError("BaoStock目标交易日必须是有效YYYY-MM-DD日期") from error
    if parsed_session.isoformat() != target_session:
        raise ContractError("BaoStock目标交易日必须使用规范YYYY-MM-DD格式")
    if isinstance(timeout_seconds, bool) or not isinstance(
        timeout_seconds, (int, float)
    ):
        raise ContractError("BaoStock网络超时必须是有限秒数")
    if not 0.2 <= float(timeout_seconds) <= 30.0:
        raise ContractError("BaoStock网络超时必须在0.2至30秒之间")
    if type(max_rows) is not int or not 1 <= max_rows <= _MAX_QUERY_ROWS:
        raise ContractError(f"BaoStock单次响应行数上限必须在1至{_MAX_QUERY_ROWS}之间")

    market, code = _SYMBOL_PATTERN.fullmatch(symbol).groups()
    source_code = f"{market.lower()}.{code}"
    started_at = _timestamp()
    sdk_version: str | None = None
    try:
        sdk, sdk_version = _load_sdk(transport)
    except (ImportError, metadata.PackageNotFoundError) as error:
        return _unavailable_result(
            status="DEPENDENCY_UNAVAILABLE",
            symbol=symbol,
            target_session=target_session,
            adjustflag=adjustflag,
            started_at=started_at,
            sdk_version=sdk_version,
            message="未安装BaoStock客户端",
            error_type=type(error).__name__,
            completed_at=_timestamp(),
        )
    if transport is None and sdk_version != _PINNED_SDK_VERSION:
        return _unavailable_result(
            status="UNSUPPORTED_SDK_VERSION",
            symbol=symbol,
            target_session=target_session,
            adjustflag=adjustflag,
            started_at=started_at,
            sdk_version=sdk_version,
            message=f"BaoStock运行包版本不符合固定合同{_PINNED_SDK_VERSION}；未发送网络请求",
            completed_at=_timestamp(),
        )

    previous_timeout = socket.getdefaulttimeout()
    login_attempted = False
    login_code: str | None = None
    login_message: str | None = None
    query_code: str | None = None
    query_message: str | None = None
    logout_attempted = False
    logout_code: str | None = None
    logout_message: str | None = None
    response_fields: tuple[str, ...] = ()
    rows: list[dict[str, str]] = []
    status = "QUERY_FAILED"
    reason = "BaoStock查询尚未完成"
    error_type: str | None = None
    output_capture = io.StringIO()
    endpoint: dict[str, Any] = {
        "auth_mode": "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
    }

    try:
        # BaoStock 通过标准socket建立连接；真实在线模式复用进程长连接，Mock transport 保持原逐次登录登出语义。
        socket.setdefaulttimeout(float(timeout_seconds))
        login_attempted = True
        if transport is None:
            from stock_a.sources.baostock import session_pool

            login_code, login_message, _, endpoint = (
                session_pool.ensure_persistent_login(
                    sdk,
                    sdk_version=sdk_version,
                    timeout_seconds=float(timeout_seconds),
                    invoke_login=lambda fn: _invoke_sdk_call(
                        request_sdk_call, fn, quota_counted=False
                    ),
                )
            )
        else:
            _clear_anonymous_api_key(injected_transport=True)
            with redirect_stdout(output_capture), redirect_stderr(output_capture):
                login_result = _invoke_sdk_call(
                    request_sdk_call, sdk.login, quota_counted=False
                )
            endpoint = _endpoint_snapshot(
                timeout_seconds=float(timeout_seconds),
                injected_transport=True,
            )
            login_code = _code(login_result)
            login_message = _error_message(login_result)
        if login_code != "0":
            status = "LOGIN_FAILED"
            reason = login_message or "BaoStock登录未成功"
        else:
            with redirect_stdout(output_capture), redirect_stderr(output_capture):
                response = _invoke_sdk_call(
                    request_sdk_call,
                    lambda: sdk.query_history_k_data_plus(
                        source_code,
                        daily_query_fields(
                            _QUERY_FIELDS,
                            adjustflag,
                            valuation_authorized=valuation_authorized,
                        ),
                        start_date=target_session,
                        end_date=target_session,
                        frequency="d",
                        adjustflag=adjustflag,
                    ),
                    quota_counted=True,
                )
            query_code = _code(response)
            query_message = _error_message(response)
            fields = getattr(response, "fields", ())
            if isinstance(fields, (list, tuple)) and all(
                isinstance(field, str) for field in fields
            ):
                response_fields = tuple(fields)
            if query_code != "0":
                if transport is None:
                    from stock_a.sources.baostock import session_pool

                    if session_pool.is_transient_session_error(
                        query_code, query_message
                    ):
                        session_pool.invalidate_persistent_session()
                status = "QUERY_FAILED"
                reason = query_message or "BaoStock查询未成功"
            elif len(response_fields) != len(set(response_fields)) or not set(
                _QUERY_FIELDS.split(",")
            ).issubset(response_fields):
                status = "PROTOCOL_INVALID"
                reason = "BaoStock单日响应字段缺失、重复或顺序协议异常"
            else:
                for ev_kind, ev_payload in _iter_sdk_rows(
                    response,
                    max_rows=max_rows,
                    sdk_page_size=_resolve_sdk_page_size(
                        response, injected_transport=transport is not None
                    ),
                ):
                    if ev_kind == "ROW":
                        raw_values = ev_payload
                        if not isinstance(raw_values, (list, tuple)) or len(
                            raw_values
                        ) != len(response_fields):
                            status = "PROTOCOL_INVALID"
                            reason = "BaoStock响应行宽与实际字段数不一致"
                            break
                        row = dict(zip(response_fields, raw_values, strict=True))
                        if (
                            row.get("code", "").lower() != source_code
                            or row.get("date") != target_session
                            or row.get("adjustflag") != adjustflag
                        ):
                            status = "PROTOCOL_INVALID"
                            reason = "BaoStock单日响应代码、日期或价格坐标与请求不符"
                            break
                        rows.append(row)
                    elif ev_kind == "ROW_LIMIT_EXCEEDED":
                        status = "ROW_LIMIT_EXCEEDED"
                        reason = f"BaoStock响应超过{max_rows}行上限"
                        break
                    elif ev_kind == "ROW_READ_FAILED":
                        status = "RESPONSE_INCOMPLETE"
                        reason = f"BaoStock单日响应读取失败:{type(ev_payload).__name__}"
                        break
                    elif ev_kind == "ITERATION_ERROR":
                        if transport is None:
                            from stock_a.sources.baostock import session_pool

                            session_pool.invalidate_persistent_session()
                        status = "RESPONSE_INCOMPLETE"
                        reason = f"BaoStock单日响应迭代未正常结束:{ev_payload}"
                        break
                    elif ev_kind == "CLOSED":
                        status = "RESPONSE_RECEIVED"
                        reason = "单日来源响应完成"
                if status == "RESPONSE_RECEIVED" and len(rows) > 1:
                    status = "PROTOCOL_INVALID"
                    reason = "BaoStock单日响应包含重复日期行"
    except (socket.timeout, TimeoutError) as error:
        if transport is None:
            from stock_a.sources.baostock import session_pool

            session_pool.invalidate_persistent_session()
        status = "NETWORK_TIMEOUT"
        reason = "BaoStock网络socket达到有限超时；未重试"
        error_type = type(error).__name__
    except Exception as error:  # SDK可能抛出协议或socket异常。
        if transport is None:
            from stock_a.sources.baostock import session_pool

            session_pool.invalidate_persistent_session()
        status = "NETWORK_OR_PROTOCOL_ERROR"
        reason = _message(error) or "BaoStock客户端发生网络或协议异常"
        error_type = type(error).__name__
    finally:
        if login_code == "0" and transport is not None:
            logout_attempted = True
            try:
                with redirect_stdout(output_capture), redirect_stderr(output_capture):
                    logout_result = _invoke_sdk_call(
                        request_sdk_call, sdk.logout, quota_counted=False
                    )
                logout_code = _code(logout_result)
                logout_message = _error_message(logout_result)
                if logout_code != "0" and status == "RESPONSE_RECEIVED":
                    status = "LOGOUT_FAILED"
                    reason = "BaoStock登出失败；查询结果按来源清理失败披露"
            except Exception as error:  # 登出失败仅作为来源清理披露。
                logout_code = "EXCEPTION"
                logout_message = _message(error)
                if status in ("RESPONSE_RECEIVED", "QUERY_FAILED", "LOGIN_FAILED"):
                    status = "LOGOUT_FAILED"
                    reason = "BaoStock登出异常；查询结果按来源清理失败披露"
                error_type = error_type or type(error).__name__
        elif login_code == "0" and transport is None:
            logout_attempted = False
            logout_code = "0"
            logout_message = "reused"
        if login_attempted and transport is not None:
            _close_sdk_socket(injected_transport=True)
        socket.setdefaulttimeout(previous_timeout)

    completed_at = _timestamp()
    verified_capture = None
    if (
        status == "RESPONSE_RECEIVED"
        and login_code == "0"
        and query_code == "0"
        and logout_code == "0"
    ):
        verified_capture = _issue_verified_daily_capture(
            symbol=source_code,
            target_session=target_session,
            fields=response_fields,
            rows=rows,
            completed_at=completed_at,
            adjustflag=adjustflag,
            injected_transport=transport is not None,
        )
    return _unavailable_result(
        status=status,
        symbol=symbol,
        target_session=target_session,
        adjustflag=adjustflag,
        started_at=started_at,
        sdk_version=sdk_version,
        message=reason,
        error_type=error_type,
        login_code=login_code,
        login_message=login_message,
        login_attempted=login_attempted,
        query_code=query_code,
        query_message=query_message,
        logout_attempted=logout_attempted,
        logout_code=logout_code,
        logout_message=logout_message,
        response_fields=response_fields,
        rows=tuple(rows),
        completed_at=completed_at,
        endpoint=endpoint,
    ) | {
        "requested_source_code": source_code,
        "request": {
            "start_date": target_session,
            "end_date": target_session,
            "frequency": "d",
            "adjustflag": adjustflag,
            "coordinate": _price_coordinate(adjustflag),
            "fields": _QUERY_FIELDS.split(","),
            "socket_timeout_seconds": float(timeout_seconds),
            "max_rows": max_rows,
            "retry_count": 0,
        },
        "captured_sdk_output_chars": len(output_capture.getvalue()),
        "query_calls": 1 if query_code is not None else 0,
        "verified_source_capture_id": verified_capture.capture_id
        if verified_capture
        else None,
    }


def query_daily_range_rows(
    symbols: tuple[str, ...],
    start_date: str,
    end_date: str,
    *,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows_per_symbol: int | None = None,
    adjustflag: str | int = "3",
    max_api_calls: int = _MAX_API_QUERIES_PER_BATCH,
    target_session_count: int | None = None,
    transport: object | None = None,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = False,
    bypass_cache: bool = False,
    observation_context: str | None = None,
    cache_response_valid: Callable[[str, Mapping[str, Any]], bool] | None = None,
    required_sessions: Sequence[date] | None = None,
    max_login_batches: int | None = None,
    allow_non_production_qfq_verification: bool = False,
) -> dict[str, Any]:
    """按显式范围和坐标查询；缓存命中在登录与配额预扣前确定，正式路径仅允许 RAW(adjustflag=3)。"""
    from stock_a.sources import local_cache

    norm_adjustflag = _validate_adjustflag(adjustflag)
    if norm_adjustflag == "2" and not allow_non_production_qfq_verification:
        raise ContractError(
            "QFQ_NETWORK_DOWNLOAD_RETIRED: 正式生产路径已退出 BaoStock adjustflag=2 前复权行情下载，"
            "请使用 RAW3 + 官方复权因子本地计算。"
        )
    query_fields = daily_query_fields(
        _QUERY_FIELDS,
        norm_adjustflag,
        valuation_authorized=_valuation_authorized(config),
    )
    if (
        not isinstance(symbols, tuple)
        or not symbols
        or any(
            not isinstance(symbol, str) or _SYMBOL_PATTERN.fullmatch(symbol) is None
            for symbol in symbols
        )
        or len(set(symbols)) != len(symbols)
    ):
        raise ContractError("BaoStock日线范围查询必须显式提供不重复沪深/北交所代码")

    if (
        type(max_api_calls) is not int
        or not 1 <= max_api_calls <= _MAX_API_QUERIES_PER_BATCH
    ):
        raise ContractError(
            f"BaoStock单批API查询预算必须在1至{_MAX_API_QUERIES_PER_BATCH}次之间"
        )
    if max_login_batches is not None and (
        type(max_login_batches) is not int or max_login_batches < 0
    ):
        raise ContractError("BaoStock登录预算必须为非负整数")

    def _response_dates_within_sessions(
        resp: Mapping[str, Any],
        *,
        range_start: str,
        range_end: str,
        allowed_sessions: set[str] | None,
    ) -> bool:
        rows = resp.get("rows")
        if not isinstance(rows, list):
            return False
        seen: set[str] = set()
        for row in rows:
            if not isinstance(row, Mapping):
                return False
            d_val = row.get("date")
            if not isinstance(d_val, str) or d_val in seen:
                return False
            if not (range_start <= d_val <= range_end):
                return False
            if allowed_sessions is not None and d_val not in allowed_sessions:
                return False
            seen.add(d_val)
        return True

    required_session_isos: set[str] | None = (
        {d.isoformat() for d in required_sessions if isinstance(d, date)}
        if required_sessions is not None
        else None
    )

    def _issue_verified_captures_for_response(
        sym: str, resp: Mapping[str, Any]
    ) -> list[dict[str, str]] | None:
        if transport is not None:
            return []
        issued: list[dict[str, str]] = []
        row_clocks = resp.get("row_completed_at_by_date")
        default_clock = resp.get("request_completed_at")
        for row in resp.get("rows", ()):
            row_clock = (
                row_clocks.get(row["date"], default_clock)
                if isinstance(row_clocks, Mapping)
                else default_clock
            )
            cap = _issue_verified_daily_row_capture(
                symbol=sym,
                start_session=start_date,
                end_session=end_date,
                fields=tuple(resp["response_fields"]),
                row=row,
                captured_at=row_clock,
                adjustflag=norm_adjustflag,
                injected_transport=transport is not None,
            )
            if cap is None:
                return None
            issued.append(
                {
                    "date": row["date"],
                    "code": row["code"],
                    "verified_source_capture_id": cap.capture_id,
                }
            )
        return issued

    cached_responses: dict[str, dict[str, Any]] = {}
    cached_verified: dict[str, list[dict[str, str]]] = {}
    miss_symbols: list[str] = []
    required_fields = tuple(_QUERY_FIELDS.split(","))
    if not bypass_cache and config is not None:
        for sym in symbols:
            hit = local_cache.read_baostock_daily_cache(
                config,
                symbol=sym,
                start_date=start_date,
                end_date=end_date,
                adjustflag=norm_adjustflag,
                required_fields=required_fields,
                observation_context=observation_context,
                response_valid=(
                    (lambda response: cache_response_valid(sym, response))
                    if cache_response_valid is not None
                    else None
                ),
                required_sessions=required_sessions,
            )
            if hit is not None:
                issued = _issue_verified_captures_for_response(sym, hit)
                if issued is not None:
                    cached_responses[sym] = hit
                    cached_verified[sym] = issued
                    continue
            miss_symbols.append(sym)
    else:
        miss_symbols = list(symbols)

    if not miss_symbols:
        clocks = [
            t
            for resp in cached_responses.values()
            for t in (resp.get("request_started_at"), resp.get("request_completed_at"))
            if isinstance(t, str)
        ]
        sample_sdk = next(
            (
                resp.get("sdk_version")
                for resp in cached_responses.values()
                if resp.get("sdk_version")
            ),
            None,
        )
        return {
            "contract": "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1",
            "status": "RESPONSE_RECEIVED",
            "source": "BAOSTOCK",
            "symbols": list(symbols),
            "cached_symbols": list(symbols),
            "network_symbols": [],
            "start_date": start_date,
            "end_date": end_date,
            "request_started_at": min(clocks) if clocks else _timestamp(),
            "request_completed_at": max(clocks) if clocks else _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": sample_sdk,
            "max_api_calls": max_api_calls,
            "fields": list(required_fields),
            "adjustflag": norm_adjustflag,
            "coordinate": _price_coordinate(norm_adjustflag),
            "login_attempted": False,
            "login_calls": 0,
            "login_error_code": None,
            "login_error_message": None,
            "logout_attempted": False,
            "logout_calls": 0,
            "logout_error_code": None,
            "logout_error_message": None,
            "query_calls": 0,
            "retry_count": 0,
            "responses": {sym: cached_responses[sym] for sym in symbols},
            "verified_source_captures": {sym: cached_verified[sym] for sym in symbols},
            "source_network_called": False,
            "cache_hits": len(symbols),
            "cache_misses": 0,
            "qfq_rebase_refetch_calls": 0,
            "cache_gap_filled_symbols": [],
            "error_type": None,
            "reason": f"BaoStock{_price_coordinate(norm_adjustflag)}日线全部命中本地合法缓存；未登录或发送网络请求",
        }

    # 对未完全命中的证券尝试规划局部缺口补拉（仅 RAW3 分段拼接；QFQ2 不跨观察日拼接）
    gap_groups: dict[tuple[str, str, int], list[tuple[str, dict[str, Any]]]] = {}
    full_miss_symbols: list[str] = []
    if not bypass_cache and config is not None and norm_adjustflag == "3":
        for sym in miss_symbols:
            gap_plan = local_cache.plan_baostock_daily_cache_gap_fill(
                config,
                symbol=sym,
                start_date=start_date,
                end_date=end_date,
                adjustflag=norm_adjustflag,
                required_fields=required_fields,
                observation_context=observation_context,
                required_sessions=required_sessions,
            )
            if gap_plan is not None and gap_plan.get("mode") == "RAW_GAP_FILL":
                gkey = (
                    str(gap_plan["gap_start"]),
                    str(gap_plan["gap_end"]),
                    int(gap_plan["gap_session_count"]),
                )
                gap_groups.setdefault(gkey, []).append((sym, gap_plan))
            else:
                full_miss_symbols.append(sym)
    else:
        full_miss_symbols = list(miss_symbols)

    gap_filled_responses: dict[str, dict[str, Any]] = {}
    gap_filled_verified: dict[str, list[dict[str, str]]] = {}
    gap_network_symbols: list[str] = []
    fallback_refetch_symbols: list[str] = []
    total_query_calls = 0
    total_login_calls = 0
    total_logout_calls = 0
    total_retry_count = 0
    any_login_attempted = False
    any_logout_attempted = False
    failure_status: str | None = None
    failure_error_type: str | None = None
    failure_reason: str | None = None
    failure_login_code: Any = None
    failure_login_msg: Any = None
    failure_logout_code: Any = None
    failure_logout_msg: Any = None
    last_net_res: dict[str, Any] | None = None

    def _record_net_res_stats(res: Mapping[str, Any]) -> int:
        nonlocal total_query_calls, total_login_calls, total_logout_calls
        nonlocal total_retry_count, any_login_attempted, any_logout_attempted
        nonlocal failure_status, failure_error_type, failure_reason
        nonlocal failure_login_code, failure_login_msg
        nonlocal failure_logout_code, failure_logout_msg
        calls = int(res.get("query_calls") or 0)
        total_query_calls += calls
        if res.get("login_attempted") is True:
            raw_lc = res.get("login_calls")
            total_login_calls += raw_lc if type(raw_lc) is int and raw_lc >= 0 else 1
            any_login_attempted = True
        if res.get("logout_attempted") is True:
            total_logout_calls += 1
            any_logout_attempted = True
        total_retry_count += int(res.get("retry_count") or 0)
        st = res.get("status")
        if st and st != "RESPONSE_RECEIVED":
            # LOGOUT_FAILED 具有最高会话异常优先级，绝不被后续成功状态覆盖
            if st == "LOGOUT_FAILED" or failure_status is None:
                failure_status = str(st)
                failure_error_type = res.get("error_type")
                failure_reason = res.get("reason")
            if (
                res.get("login_error_code") not in (None, "0")
                and failure_login_code is None
            ):
                failure_login_code = res.get("login_error_code")
                failure_login_msg = res.get("login_error_message")
            if (
                res.get("logout_error_code") not in (None, "0")
                and failure_logout_code is None
            ):
                failure_logout_code = res.get("logout_error_code")
                failure_logout_msg = res.get("logout_error_message")
        return calls

    for (gap_start, gap_end, gap_sess_cnt), items in gap_groups.items():
        grp_syms = tuple(sym for sym, _ in items)
        remaining_api_calls = max_api_calls - total_query_calls
        if remaining_api_calls <= 0:
            if failure_status is None:
                failure_status = "REQUEST_BUDGET_EXCEEDED"
                failure_reason = (
                    f"本批API调用预算已用尽({total_query_calls}/{max_api_calls})；"
                    "后续缺口分组未登录或发送请求"
                )
            continue
        if max_login_batches is not None and total_login_calls >= max_login_batches:
            if failure_status is None:
                failure_status = "REQUEST_BUDGET_EXCEEDED"
                failure_reason = (
                    f"本批登录预算已用尽({total_login_calls}/{max_login_batches})；"
                    "后续缺口分组未登录或发送请求"
                )
            continue
        gap_max_rows = (
            min(max_rows_per_symbol, gap_sess_cnt)
            if isinstance(max_rows_per_symbol, int) and max_rows_per_symbol > 0
            else gap_sess_cnt
        )
        gap_res = _run_with_baostock_guard(
            config=config,
            planned_calls=max(1, len(grp_syms)),
            api_name="query_history_k_data_plus",
            injected_transport=transport is not None,
            enforce_quota=enforce_quota,
            action=lambda request_sdk_call, _gs=grp_syms, _s=gap_start, _e=gap_end, _cnt=gap_sess_cnt, _mr=gap_max_rows, _rem=remaining_api_calls: (
                _query_daily_range_rows_impl(
                    _gs,
                    _s,
                    _e,
                    timeout_seconds=timeout_seconds,
                    max_rows_per_symbol=_mr,
                    adjustflag=norm_adjustflag,
                    max_api_calls=_rem,
                    target_session_count=_cnt,
                    transport=transport,
                    request_sdk_call=request_sdk_call,
                    config=config,
                )
            ),
        )
        if not isinstance(gap_res, Mapping):
            if failure_status is None:
                failure_status = "QUERY_FAILED"
                failure_reason = "BaoStock缺口分组查询未返回合法映射响应"
            continue
        last_net_res = dict(gap_res)
        g_calls = _record_net_res_stats(gap_res)
        gap_network_symbols.extend(grp_syms[:g_calls])
        gap_batch_ok = gap_res.get("status") == "RESPONSE_RECEIVED"
        gap_resp_map = gap_res.get("responses")
        if not isinstance(gap_resp_map, Mapping):
            continue

        gap_allowed_sessions = (
            {d for d in required_session_isos if gap_start <= d <= gap_end}
            if required_session_isos is not None
            else None
        )
        for sym, gap_plan in items:
            sym_gap_resp = gap_resp_map.get(sym)
            if (
                not gap_batch_ok
                or not isinstance(sym_gap_resp, Mapping)
                or sym_gap_resp.get("complete") is not True
                or sym_gap_resp.get("status") != "RESPONSE_RECEIVED"
                or str(sym_gap_resp.get("query_error_code") or "") != "0"
            ):
                # 批次或单股失败/被限流时，禁止写入缓存，且绝不原样保留 RESPONSE_RECEIVED/complete=True
                batch_err = str(gap_res.get("status") or "GAP_BATCH_FAILED")
                if batch_err == "RESPONSE_RECEIVED":
                    batch_err = "GAP_BATCH_FAILED"
                if isinstance(sym_gap_resp, Mapping):
                    raw_sym_status = sym_gap_resp.get("status")
                    failed_status = (
                        batch_err
                        if not gap_batch_ok
                        else (
                            str(raw_sym_status)
                            if isinstance(raw_sym_status, str)
                            and raw_sym_status != "RESPONSE_RECEIVED"
                            else "QUERY_FAILED"
                        )
                    )
                    q_err_code = str(sym_gap_resp.get("query_error_code") or "")
                    failed_local_error = (
                        sym_gap_resp.get("local_error")
                        or (batch_err if not gap_batch_ok else None)
                        or (
                            f"QUERY_ERROR_{q_err_code}"
                            if q_err_code not in ("", "0")
                            else "GAP_RESPONSE_FAILED"
                        )
                    )
                    failed_reason = (
                        sym_gap_resp.get("reason")
                        or gap_res.get("reason")
                        or f"缺口补拉失败({failed_status})，拒绝作为完整区间响应"
                    )
                    failed_resp = dict(sym_gap_resp)
                    failed_resp["status"] = failed_status
                    failed_resp["complete"] = False
                    failed_resp["local_error"] = failed_local_error
                    failed_resp["reason"] = failed_reason
                    gap_filled_responses[sym] = failed_resp
                    if failure_status is None:
                        failure_status = failed_status
                        failure_error_type = str(failed_local_error)
                        failure_reason = str(failed_reason)
                elif failure_status is None:
                    failure_status = batch_err if not gap_batch_ok else "QUERY_FAILED"
                    failure_reason = (
                        str(gap_res.get("reason"))
                        if gap_res.get("reason")
                        else f"缺口补拉未返回有效响应({failure_status})"
                    )
                continue

            # 缓存准入：必须先通过对应官方交易日范围与现有规范化合同校验，再写入合法原始缓存
            gap_dates_ok = _response_dates_within_sessions(
                sym_gap_resp,
                range_start=gap_start,
                range_end=gap_end,
                allowed_sessions=gap_allowed_sessions,
            )
            gap_valid = gap_dates_ok and (
                cache_response_valid is None or cache_response_valid(sym, sym_gap_resp)
            )
            if not gap_valid:
                reject_code = (
                    "GAP_RESPONSE_OUT_OF_RANGE"
                    if not gap_dates_ok
                    else "GAP_RESPONSE_INVALID"
                )
                reject_reason = (
                    f"缺口补拉响应日期超出请求缺口区间[{gap_start},{gap_end}]或不在允许会话内，拒绝合并与缓存"
                    if not gap_dates_ok
                    else f"缺口补拉响应未通过规范化合同校验[{gap_start},{gap_end}]，拒绝合并与缓存"
                )
                rejected_resp = dict(sym_gap_resp)
                rejected_resp["status"] = "RESPONSE_REJECTED"
                rejected_resp["complete"] = False
                rejected_resp["local_error"] = reject_code
                rejected_resp["reason"] = reject_reason
                gap_filled_responses[sym] = rejected_resp
                if failure_status is None:
                    failure_status = "RESPONSE_REJECTED"
                    failure_error_type = reject_code
                    failure_reason = reject_reason
                continue

            if config is not None:
                local_cache.write_baostock_daily_cache(
                    config,
                    symbol=sym,
                    start_date=gap_start,
                    end_date=gap_end,
                    adjustflag=norm_adjustflag,
                    query_fields=query_fields,
                    required_fields=required_fields,
                    symbol_response=sym_gap_resp,
                    sdk_version=gap_res.get("sdk_version"),
                    observation_context=observation_context,
                )

            merged_raw = local_cache.merge_baostock_daily_responses(
                [*gap_plan["cached_segments"], sym_gap_resp],
                symbol=sym,
                req_start=start_date,
                req_end=end_date,
                adjustflag="3",
                required_fields=required_fields,
            )
            if merged_raw is not None and (
                cache_response_valid is None or cache_response_valid(sym, merged_raw)
            ):
                issued = _issue_verified_captures_for_response(sym, merged_raw)
                if issued is not None:
                    merged_raw["cache_gap_filled"] = True
                    gap_filled_responses[sym] = merged_raw
                    gap_filled_verified[sym] = issued
                    continue
            # 合并或校验失败则回退全段重拉（受剩余单批预算严格约束）
            full_miss_symbols.append(sym)
            fallback_refetch_symbols.append(sym)

    full_net_res: dict[str, Any] | None = None
    full_calls = 0
    full_tuple: tuple[str, ...] = ()
    if full_miss_symbols:
        full_tuple = tuple(dict.fromkeys(full_miss_symbols))
        remaining_api_calls = max_api_calls - total_query_calls
        if remaining_api_calls <= 0:
            if failure_status is None:
                failure_status = "REQUEST_BUDGET_EXCEEDED"
                failure_reason = (
                    f"本批API调用预算已用尽({total_query_calls}/{max_api_calls})；"
                    "全段回退未登录或发送请求"
                )
        elif max_login_batches is not None and total_login_calls >= max_login_batches:
            if failure_status is None:
                failure_status = "REQUEST_BUDGET_EXCEEDED"
                failure_reason = (
                    f"本批登录预算已用尽({total_login_calls}/{max_login_batches})；"
                    "全段回退未登录或发送请求"
                )
        else:
            raw_full_res = _run_with_baostock_guard(
                config=config,
                planned_calls=max(1, len(full_tuple)),
                api_name="query_history_k_data_plus",
                injected_transport=transport is not None,
                enforce_quota=enforce_quota,
                action=lambda request_sdk_call, _rem=remaining_api_calls: (
                    _query_daily_range_rows_impl(
                        full_tuple,
                        start_date,
                        end_date,
                        timeout_seconds=timeout_seconds,
                        max_rows_per_symbol=max_rows_per_symbol,
                        adjustflag=norm_adjustflag,
                        max_api_calls=_rem,
                        target_session_count=target_session_count,
                        transport=transport,
                        request_sdk_call=request_sdk_call,
                        config=config,
                    )
                ),
            )
            if isinstance(raw_full_res, Mapping):
                full_calls = _record_net_res_stats(raw_full_res)
                full_batch_ok = raw_full_res.get("status") == "RESPONSE_RECEIVED"
                if config is not None and full_batch_ok:
                    net_responses = raw_full_res.get("responses")
                    if isinstance(net_responses, Mapping):
                        for sym, sym_resp in net_responses.items():
                            if (
                                isinstance(sym_resp, Mapping)
                                and sym_resp.get("complete") is True
                                and sym_resp.get("status") == "RESPONSE_RECEIVED"
                                and str(sym_resp.get("query_error_code") or "") == "0"
                                and _response_dates_within_sessions(
                                    sym_resp,
                                    range_start=start_date,
                                    range_end=end_date,
                                    allowed_sessions=required_session_isos,
                                )
                                and (
                                    cache_response_valid is None
                                    or cache_response_valid(str(sym), sym_resp)
                                )
                            ):
                                local_cache.write_baostock_daily_cache(
                                    config,
                                    symbol=str(sym),
                                    start_date=start_date,
                                    end_date=end_date,
                                    adjustflag=norm_adjustflag,
                                    query_fields=query_fields,
                                    required_fields=required_fields,
                                    symbol_response=sym_resp,
                                    sdk_version=raw_full_res.get("sdk_version"),
                                    observation_context=observation_context,
                                )
            if isinstance(raw_full_res, dict):
                full_net_res = raw_full_res
                last_net_res = raw_full_res
            elif not gap_filled_responses:
                return raw_full_res

    base_res: dict[str, Any] = (
        dict(full_net_res)
        if full_net_res is not None
        else (dict(last_net_res) if last_net_res is not None else {})
    )
    merged_responses: dict[str, Any] = {}
    merged_verified: dict[str, Any] = {}
    full_resp_map = (
        full_net_res.get("responses") or {} if isinstance(full_net_res, Mapping) else {}
    )
    full_ver_map = (
        full_net_res.get("verified_source_captures") or {}
        if isinstance(full_net_res, Mapping)
        else {}
    )
    for sym in symbols:
        if sym in cached_responses:
            merged_responses[sym] = cached_responses[sym]
            if sym in cached_verified:
                merged_verified[sym] = cached_verified[sym]
        elif sym in full_resp_map:
            merged_responses[sym] = full_resp_map[sym]
            if sym in full_ver_map:
                merged_verified[sym] = full_ver_map[sym]
        elif sym in gap_filled_responses:
            merged_responses[sym] = gap_filled_responses[sym]
            if sym in gap_filled_verified:
                merged_verified[sym] = gap_filled_verified[sym]

    full_net_syms = list(full_tuple[:full_calls]) if full_calls > 0 else []
    all_net_syms = list(dict.fromkeys([*gap_network_symbols, *full_net_syms]))
    base_res.setdefault("contract", "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1")
    base_res.setdefault("source", "BAOSTOCK")
    base_res.setdefault("fields", list(required_fields))
    base_res.setdefault("adjustflag", norm_adjustflag)
    base_res.setdefault("coordinate", _price_coordinate(norm_adjustflag))
    base_res["symbols"] = list(symbols)
    base_res["start_date"] = start_date
    base_res["end_date"] = end_date
    base_res["max_api_calls"] = max_api_calls
    base_res["cached_symbols"] = list(cached_responses.keys())
    base_res["cache_gap_filled_symbols"] = [
        sym
        for sym in symbols
        if sym in gap_filled_responses
        and bool(gap_filled_responses[sym].get("cache_gap_filled"))
    ]
    base_res["network_symbols"] = all_net_syms
    base_res["responses"] = merged_responses
    base_res["verified_source_captures"] = merged_verified
    base_res["query_calls"] = total_query_calls
    base_res["login_calls"] = total_login_calls
    base_res["logout_calls"] = total_logout_calls
    base_res["retry_count"] = total_retry_count
    base_res["login_attempted"] = any_login_attempted
    base_res["logout_attempted"] = any_logout_attempted
    base_res["source_network_called"] = bool(
        any_login_attempted or total_query_calls > 0
    )
    if failure_status is not None:
        base_res["status"] = failure_status
        if failure_error_type is not None:
            base_res["error_type"] = failure_error_type
        if failure_reason is not None:
            base_res["reason"] = failure_reason
        if failure_login_code is not None:
            base_res["login_error_code"] = failure_login_code
            base_res["login_error_message"] = failure_login_msg
        if failure_logout_code is not None:
            base_res["logout_error_code"] = failure_logout_code
            base_res["logout_error_message"] = failure_logout_msg
    base_res["cache_hits"] = len(cached_responses)
    base_res["cache_misses"] = len(miss_symbols)
    base_res["qfq_rebase_refetch_calls"] = len(
        set(fallback_refetch_symbols) & set(full_net_syms)
    )
    return base_res


def _query_daily_range_rows_impl(
    symbols: tuple[str, ...],
    start_date: str,
    end_date: str,
    *,
    timeout_seconds: float = _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    max_rows_per_symbol: int | None = None,
    adjustflag: str | int = "3",
    max_api_calls: int = _MAX_API_QUERIES_PER_BATCH,
    target_session_count: int | None = None,
    transport: object | None = None,
    request_sdk_call: Callable[..., Any] | None = None,
    config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """按显式范围和坐标查询，并将校验后的响应交给规范化层。"""
    adjustflag = _validate_adjustflag(adjustflag)
    query_fields = daily_query_fields(
        _QUERY_FIELDS, adjustflag, valuation_authorized=_valuation_authorized(config)
    )
    if (
        not isinstance(symbols, tuple)
        or not symbols
        or any(
            not isinstance(symbol, str) or _SYMBOL_PATTERN.fullmatch(symbol) is None
            for symbol in symbols
        )
        or len(set(symbols)) != len(symbols)
    ):
        raise ContractError("BaoStock日线范围查询必须显式提供不重复沪深/北交所代码")
    if not isinstance(start_date, str) or not isinstance(end_date, str):
        raise ContractError("BaoStock日线范围必须提供YYYY-MM-DD起止日期")
    try:
        start_day, end_day = (
            date.fromisoformat(start_date),
            date.fromisoformat(end_date),
        )
    except ValueError as error:
        raise ContractError("BaoStock日线范围日期必须为YYYY-MM-DD") from error
    if start_day.isoformat() != start_date or end_day.isoformat() != end_date:
        raise ContractError("BaoStock日线范围日期必须使用规范YYYY-MM-DD格式")
    if end_day < start_day:
        raise ContractError("BaoStock日线范围必须按日期正序")
    calendar_day_span = (end_day - start_day).days + 1
    if (
        type(target_session_count) is not int
        or not 1 <= target_session_count <= _MAX_OFFICIAL_SESSIONS_PER_RANGE
        or calendar_day_span > (target_session_count * 7 + 4) // 5 + 30
    ):
        raise ContractError(
            "BaoStock范围须显式提供1至250个官方会话，起止日跨度须与会话数相称"
        )
    if (
        type(max_api_calls) is not int
        or not 1 <= max_api_calls <= _MAX_API_QUERIES_PER_BATCH
    ):
        raise ContractError(
            f"BaoStock单批API查询预算必须在1至{_MAX_API_QUERIES_PER_BATCH}次之间"
        )
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not 0 < float(timeout_seconds) <= 30
    ):
        raise ContractError("BaoStock日线查询超时必须大于0且不超过30秒")
    if max_rows_per_symbol is None:
        max_rows_per_symbol = min(target_session_count, _MAX_QUERY_ROWS)
    if (
        type(max_rows_per_symbol) is not int
        or not 1 <= max_rows_per_symbol <= _MAX_QUERY_ROWS
    ):
        raise ContractError("BaoStock每证券原始响应行数上限须在1到250行之间")
    started_at = _timestamp()
    request_budget = max_api_calls
    budget_plan = {
        "max_api_calls": max_api_calls,
        "target_session_count": target_session_count,
        "calendar_day_span": calendar_day_span,
        "api_calls_per_symbol_and_coordinate": 1,
        "total_request_budget": request_budget,
        "requests_required": len(symbols),
        "max_symbols_per_batch": request_budget,
        "requested_symbols": len(symbols),
        "symbols_over_batch_bound": max(0, len(symbols) - request_budget),
        "not_attempted_symbols": max(0, len(symbols) - request_budget),
    }
    if budget_plan["requests_required"] > request_budget:
        return {
            "contract": "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1",
            "status": "REQUEST_BUDGET_EXCEEDED",
            "source": "BAOSTOCK",
            "symbols": list(symbols),
            "start_date": start_date,
            "end_date": end_date,
            "request_started_at": started_at,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": None,
            "max_api_calls": max_api_calls,
            "adjustflag": adjustflag,
            "coordinate": _price_coordinate(adjustflag),
            "budget_plan": budget_plan,
            "login_attempted": False,
            "query_calls": 0,
            "retry_count": 0,
            "responses": {},
            "verified_source_captures": {},
            "source_network_called": False,
            "not_attempted_symbols": max(0, len(symbols) - max_api_calls),
            "error_type": None,
            "reason": (
                f"本坐标请求{len(symbols)}只证券，超过单批{max_api_calls}次API调用预算；未登录或发送请求"
            ),
        }
    try:
        sdk, sdk_version = _load_sdk(transport)
    except Exception as error:
        return {
            "contract": "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1",
            "status": "SOURCE_UNAVAILABLE",
            "source": "BAOSTOCK",
            "symbols": list(symbols),
            "start_date": start_date,
            "end_date": end_date,
            "request_started_at": started_at,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": None,
            "max_api_calls": max_api_calls,
            "adjustflag": adjustflag,
            "coordinate": _price_coordinate(adjustflag),
            "budget_plan": budget_plan,
            "login_attempted": False,
            "query_calls": 0,
            "retry_count": 0,
            "error_type": type(error).__name__,
            "reason": "BaoStock客户端不可导入；未发送网络请求",
        }
    if transport is None and sdk_version != _PINNED_SDK_VERSION:
        return {
            "contract": "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1",
            "status": "UNSUPPORTED_SDK_VERSION",
            "source": "BAOSTOCK",
            "symbols": list(symbols),
            "start_date": start_date,
            "end_date": end_date,
            "request_started_at": started_at,
            "request_completed_at": _timestamp(),
            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
            "available_at": None,
            "published_at": None,
            "sdk_version": sdk_version,
            "max_api_calls": max_api_calls,
            "adjustflag": adjustflag,
            "coordinate": _price_coordinate(adjustflag),
            "budget_plan": budget_plan,
            "login_attempted": False,
            "query_calls": 0,
            "retry_count": 0,
            "error_type": None,
            "reason": f"BaoStock运行包版本不符合固定合同{_PINNED_SDK_VERSION}；未发送网络请求",
        }
    previous_timeout = socket.getdefaulttimeout()
    output_capture = io.StringIO()
    login_attempted = False
    login_calls = 0
    login_code = None
    login_message = None
    logout_attempted = False
    logout_code = None
    logout_message = None
    rows_by_symbol: dict[str, Any] = {}
    verified_captures: dict[str, list[dict[str, str]]] = {}
    query_calls = 0
    failed_calls_total = 0
    status = "RESPONSE_RECEIVED"
    reason = f"BaoStock{_price_coordinate(adjustflag)}日线范围查询完成"
    error_type = None
    endpoint: dict[str, Any] = {
        "auth_mode": "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
    }
    parallel_workers = 1
    use_real_sdk = False
    if transport is None:
        from stock_a.sources.baostock import session_pool

        use_real_sdk = session_pool.is_real_baostock_module(sdk)
        if use_real_sdk and len(symbols) > 1:
            parallel_workers = session_pool.resolve_baostock_parallel_workers(config)

    if use_real_sdk and parallel_workers > 1 and len(symbols) > 1:
        from concurrent.futures import as_completed
        from stock_a.sources.baostock import session_pool

        verify_lock = getattr(request_sdk_call, "_verify_lock_alive", None)
        account_ext = getattr(request_sdk_call, "_account_external_calls", None)
        if callable(verify_lock):
            verify_lock()
        chunks = session_pool.partition_items_round_robin(symbols, parallel_workers)
        pool = session_pool.get_baostock_worker_pool(parallel_workers)
        login_attempted = True
        login_code = "0"
        login_message = "reused"
        logout_attempted = False
        logout_code = "0"
        logout_message = "reused"
        futures = {
            pool.submit(
                session_pool.worker_fetch_daily_range_chunk,
                symbols=chunk,
                start_date=start_date,
                end_date=end_date,
                adjustflag=adjustflag,
                timeout_seconds=float(timeout_seconds),
                max_rows_per_symbol=max_rows_per_symbol,
                query_fields=query_fields,
            ): chunk
            for chunk in chunks
        }
        try:
            for fut in as_completed(futures):
                chunk = futures[fut]
                if callable(verify_lock):
                    verify_lock()
                try:
                    part = fut.result()
                except Exception as error:  # noqa: BLE001
                    part_calls = len(chunk)
                    query_calls += part_calls
                    failed_calls_total += part_calls
                    if callable(account_ext):
                        account_ext(part_calls, part_calls, 1)
                    if status == "RESPONSE_RECEIVED":
                        status = "QUERY_FAILED"
                        error_type = type(error).__name__
                        reason = "BaoStock多进程日线拉取异常；异常文本已省略"
                    continue
                p_calls = int(part.get("query_calls") or 0)
                p_failed = int(part.get("failed_calls") or 0)
                p_sess_fail = int(part.get("session_failures") or 0)
                query_calls += p_calls
                failed_calls_total += p_failed
                login_calls += int(part.get("login_calls") or 0)
                if callable(account_ext):
                    account_ext(p_calls, p_failed, p_sess_fail)
                part_ep = part.get("endpoint")
                if isinstance(part_ep, Mapping) and part_ep.get("connected_peer_ip"):
                    endpoint = dict(part_ep)
                part_responses = part.get("responses")
                if isinstance(part_responses, Mapping):
                    for sym, sym_resp in part_responses.items():
                        rows_by_symbol[str(sym)] = sym_resp
                part_status = str(part.get("status") or "QUERY_FAILED")
                if part_status != "RESPONSE_RECEIVED" and status == "RESPONSE_RECEIVED":
                    status = part_status
                    error_type = part.get("error_type")
                    reason = str(part.get("reason") or reason)
                    if part.get("login_error_code") not in (None, "0"):
                        login_code = part.get("login_error_code")
                        login_message = part.get("login_error_message")
        except Exception:
            for pending_fut in futures:
                pending_fut.cancel()
            raise
    else:
        try:
            socket.setdefaulttimeout(float(timeout_seconds))
            login_attempted = True
            if transport is None:
                from stock_a.sources.baostock import session_pool

                login_code, login_message, newly_logged_in, endpoint = (
                    session_pool.ensure_persistent_login(
                        sdk,
                        sdk_version=sdk_version,
                        timeout_seconds=float(timeout_seconds),
                        invoke_login=lambda fn: _invoke_sdk_call(
                            request_sdk_call, fn, quota_counted=False
                        ),
                    )
                )
                if newly_logged_in:
                    login_calls += 1
            else:
                _clear_anonymous_api_key(injected_transport=True)
                with redirect_stdout(output_capture), redirect_stderr(output_capture):
                    login = _invoke_sdk_call(
                        request_sdk_call, sdk.login, quota_counted=False
                    )
                    login_code = _code(login)
                    login_message = _error_message(login)
                login_calls = 1
                endpoint = _endpoint_snapshot(
                    timeout_seconds=float(timeout_seconds),
                    injected_transport=True,
                )
            if login_code != "0":
                status = "LOGIN_FAILED"
                reason = "BaoStock登录失败；未发起日线查询"
            else:
                for symbol in symbols:
                    query_started = _timestamp()
                    source_code = f"{symbol[:2].lower()}.{symbol[3:]}"
                    try:
                        result = _invoke_sdk_call(
                            request_sdk_call,
                            lambda: sdk.query_history_k_data_plus(
                                source_code,
                                query_fields,
                                start_date=start_date,
                                end_date=end_date,
                                frequency="d",
                                adjustflag=adjustflag,
                            ),
                            quota_counted=True,
                        )
                        query_calls += 1
                        fields = tuple(
                            str(value)
                            for value in (getattr(result, "fields", None) or ())
                        )
                        code = _code(result)
                        message = _error_message(result)
                        normalized_rows: list[dict[str, str]] = []
                        raw_row_values: list[list[str]] = []
                        complete = code == "0"
                        local_error = None
                        if complete and (
                            len(fields) != len(set(fields))
                            or not set(_QUERY_FIELDS.split(",")).issubset(fields)
                        ):
                            complete = False
                            local_error = "RESPONSE_FIELDS_INVALID"
                        if code == "0":
                            seen_dates: set[str] = set()
                            skipped_unadjusted_in_qfq = 0
                            matched_qfq_rows = 0
                            iteration_closed = False
                            try:
                                for _ev_kind, _ev_payload in _iter_sdk_rows(
                                    result,
                                    max_rows=max_rows_per_symbol,
                                    sdk_page_size=_resolve_sdk_page_size(
                                        result,
                                        injected_transport=transport is not None,
                                    ),
                                ):
                                    if _ev_kind == "ROW_LIMIT_EXCEEDED":
                                        complete = False
                                        local_error = (
                                            local_error or "ROW_BUDGET_EXHAUSTED"
                                        )
                                        break
                                    if _ev_kind == "ROW_READ_FAILED":
                                        complete = False
                                        local_error = local_error or (
                                            "ROW_READ_FAILED:"
                                            + type(_ev_payload).__name__
                                        )
                                        break
                                    if _ev_kind == "ITERATION_ERROR":
                                        complete = False
                                        local_error = local_error or str(_ev_payload)
                                        if transport is None:
                                            from stock_a.sources.baostock import (
                                                session_pool,
                                            )

                                            session_pool.invalidate_persistent_session()
                                        break
                                    if _ev_kind == "CLOSED":
                                        iteration_closed = True
                                        break
                                    values = _ev_payload
                                    if isinstance(values, (list, tuple)):
                                        raw_values = [str(value) for value in values]
                                    else:
                                        raw_values = [str(values)]
                                    if not isinstance(values, (list, tuple)):
                                        raw_row_values.append(raw_values)
                                        complete = False
                                        local_error = local_error or "ROW_NOT_SEQUENCE"
                                        continue
                                    range_violation = False
                                    for date_index, field_name in enumerate(fields):
                                        if field_name != "date" or date_index >= len(
                                            raw_values
                                        ):
                                            continue
                                        try:
                                            raw_session = date.fromisoformat(
                                                raw_values[date_index]
                                            )
                                        except ValueError:
                                            continue
                                        if (
                                            raw_session < start_day
                                            or raw_session > end_day
                                        ):
                                            range_violation = True
                                            break
                                    if range_violation:
                                        complete = False
                                        local_error = "SOURCE_RANGE_VIOLATION"
                                        break
                                    raw_row_values.append(raw_values)
                                    if len(raw_values) != len(fields):
                                        complete = False
                                        local_error = (
                                            local_error or "ROW_SCHEMA_LENGTH_MISMATCH"
                                        )
                                        continue
                                    if len(fields) != len(set(fields)):
                                        continue
                                    row = dict(zip(fields, raw_values, strict=True))
                                    row_date = row.get("date", "")
                                    try:
                                        parsed_row_date = date.fromisoformat(row_date)
                                        valid_date = (
                                            parsed_row_date.isoformat() == row_date
                                            and start_day <= parsed_row_date <= end_day
                                        )
                                    except ValueError:
                                        valid_date = False
                                    if (
                                        row.get("code", "").lower() != source_code
                                        or not valid_date
                                    ):
                                        complete = False
                                        local_error = local_error or (
                                            "RESPONSE_ROW_KEY_OR_COORDINATE_MISMATCH"
                                        )
                                        continue
                                    if row_date in seen_dates:
                                        complete = False
                                        local_error = (
                                            local_error or "DUPLICATE_RESPONSE_SESSION"
                                        )
                                        continue
                                    row_adj = row.get("adjustflag")
                                    if row_adj != adjustflag:
                                        # BaoStock 上游偶发在 adjustflag=2 响应中对个别日（如新股上市首日）漏算前复权并原样返回 adjustflag=3：
                                        # 严禁混入未复权价，仅剔除该异常行（由下游按 TARGET_MISSING 诚实记缺）；若整股全为 3 则仍整股拒收。
                                        if adjustflag == "2" and row_adj == "3":
                                            seen_dates.add(row_date)
                                            skipped_unadjusted_in_qfq += 1
                                            continue
                                        complete = False
                                        local_error = local_error or (
                                            "RESPONSE_ROW_KEY_OR_COORDINATE_MISMATCH"
                                        )
                                        continue
                                    if adjustflag == "2":
                                        matched_qfq_rows += 1
                                    seen_dates.add(row_date)
                                    normalized_rows.append(row)
                                if (
                                    skipped_unadjusted_in_qfq > 0
                                    and matched_qfq_rows == 0
                                ):
                                    complete = False
                                    local_error = local_error or (
                                        "RESPONSE_ROW_KEY_OR_COORDINATE_MISMATCH"
                                    )
                                if complete and not iteration_closed:
                                    complete = False
                                    local_error = (
                                        local_error or "RESPONSE_ITERATION_NOT_CLOSED"
                                    )
                            except Exception as error:
                                complete = False
                                local_error = local_error or (
                                    "RESPONSE_ITERATION_FAILED:" + type(error).__name__
                                )
                                if transport is None:
                                    from stock_a.sources.baostock import session_pool

                                    session_pool.invalidate_persistent_session()

                        if not complete:
                            normalized_rows = []
                            if transport is None:
                                from stock_a.sources.baostock import session_pool

                                if session_pool.is_transient_session_error(
                                    code, message
                                ):
                                    session_pool.invalidate_persistent_session()
                        symbol_response = {
                            "status": (
                                "RESPONSE_RECEIVED" if complete else "QUERY_FAILED"
                            ),
                            "query_error_code": code,
                            "query_error_message": message,
                            "response_fields": list(fields),
                            "raw_response_fields": list(fields),
                            "rows_seen": len(raw_row_values),
                            "rows": normalized_rows,
                            "raw_row_values": raw_row_values,
                            "complete": complete,
                            "adjustflag": adjustflag,
                            "coordinate": _price_coordinate(adjustflag),
                            "request_started_at": query_started,
                            "request_completed_at": _timestamp(),
                            "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
                            "local_error": local_error,
                        }
                        rows_by_symbol[symbol] = symbol_response
                        if not complete:
                            status = "QUERY_FAILED"
                            reason = "BaoStock日线响应字段、行键、重复日或范围校验失败"
                            break
                    except Exception as error:
                        if transport is None:
                            from stock_a.sources.baostock import session_pool

                            session_pool.invalidate_persistent_session()
                        status = "QUERY_FAILED"
                        error_type = type(error).__name__
                        reason = "BaoStock日线查询异常；异常文本已省略"
                        break
        except Exception as error:
            if transport is None:
                from stock_a.sources.baostock import session_pool

                session_pool.invalidate_persistent_session()
            status = "SOURCE_UNAVAILABLE"
            error_type = type(error).__name__
            reason = "BaoStock日线来源未能完成登录或响应；异常文本已省略"
        finally:
            if login_code == "0" and transport is not None:
                logout_attempted = True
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
                        reason = "BaoStock日线读取完成但登出返回失败"
                except Exception as error:
                    logout_code = "EXCEPTION"
                    error_type = error_type or type(error).__name__
                    if status == "RESPONSE_RECEIVED":
                        status = "LOGOUT_FAILED"
                        reason = "BaoStock日线读取完成但登出异常；异常文本已省略"
            elif login_code == "0" and transport is None:
                logout_attempted = False
                logout_code = "0"
                logout_message = "reused"
            if login_attempted and transport is not None:
                _close_sdk_socket(injected_transport=True)
            socket.setdefaulttimeout(previous_timeout)
    # 只有登录、全部请求/逐行读取和会话状态正常后才签发；
    # 一个证券的重复、越界或错代码行会使该证券整个响应不获签发。
    if status == "RESPONSE_RECEIVED" and login_code == logout_code == "0":
        for symbol, response in rows_by_symbol.items():
            rows = response.get("rows", [])
            dates = [row.get("date") for row in rows]
            valid_rows = (
                response.get("complete") is True
                and len(response.get("response_fields", []))
                == len(set(response.get("response_fields", [])))
                and set(_QUERY_FIELDS.split(",")).issubset(
                    response.get("response_fields", [])
                )
                and len(dates) == len(set(dates))
                and all(
                    isinstance(value, str) and start_date <= value <= end_date
                    for value in dates
                )
                and all(
                    row.get("code", "").upper() == f"{symbol[:2]}.{symbol[3:]}".upper()
                    and row.get("adjustflag") == adjustflag
                    for row in rows
                )
            )
            if not valid_rows:
                continue
            issued: list[dict[str, str]] = []
            for row in rows:
                capture = _issue_verified_daily_row_capture(
                    symbol=symbol,
                    start_session=start_date,
                    end_session=end_date,
                    fields=tuple(response["response_fields"]),
                    row=row,
                    captured_at=response["request_completed_at"],
                    adjustflag=adjustflag,
                    injected_transport=transport is not None,
                )
                if capture is None:
                    issued = []
                    break
                issued.append(
                    {
                        "date": row["date"],
                        "code": row["code"],
                        "verified_source_capture_id": capture.capture_id,
                    }
                )
            verified_captures[symbol] = issued
    return {
        "contract": "STOCK-A-BAOSTOCK-DAILY-RANGE-READ/R1",
        "status": status,
        "source": "BAOSTOCK",
        "symbols": list(symbols),
        "start_date": start_date,
        "end_date": end_date,
        "request_started_at": started_at,
        "request_completed_at": _timestamp(),
        "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
        "available_at": None,
        "published_at": None,
        "sdk_version": sdk_version,
        "max_api_calls": max_api_calls,
        "budget_plan": budget_plan,
        "endpoint": endpoint,
        "socket_timeout_seconds": float(timeout_seconds),
        "fields": _QUERY_FIELDS.split(","),
        "adjustflag": adjustflag,
        "coordinate": _price_coordinate(adjustflag),
        "max_rows_per_symbol": max_rows_per_symbol,
        "login_attempted": login_attempted,
        "login_calls": login_calls,
        "login_error_code": login_code,
        "login_error_message": login_message,
        "logout_attempted": logout_attempted,
        "logout_error_code": logout_code,
        "logout_error_message": logout_message,
        "query_calls": query_calls,
        "failed_calls": failed_calls_total,
        "retry_count": 0,
        "responses": rows_by_symbol,
        "verified_source_captures": verified_captures,
        "captured_sdk_output_chars": len(output_capture.getvalue()),
        "error_type": error_type,
        "reason": reason,
    }


def _query_daily_market_snapshot(
    session_date: date,
    *,
    api_name: str,
    timeout_seconds: float = 60.0,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """通用按日全市场快照查询（query_daily_history_k_AStock / query_daily_adjust_factor）。"""
    if type(session_date) is not date:
        raise ContractError("按日全市场查询必须提供明确交易日期")
    day_iso = session_date.isoformat()

    def _do(request_sdk_call: Any) -> dict[str, Any]:
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
            record_baostock_risk_control_block,
        )
        from stock_a.sources.baostock import session_pool

        started_at = _timestamp()
        sdk, sdk_version = sdk_loader() if sdk_loader is not None else _load_sdk(None)
        if sdk is None:
            return {
                "status": "SOURCE_UNAVAILABLE",
                "complete": False,
                "session_date": day_iso,
                "query_error_code": "SDK_MISSING",
                "query_error_message": "BaoStock SDK 未安装或不可用",
                "response_fields": (),
                "raw_row_values": [],
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "sdk_version": sdk_version,
                "api_calls": 0,
                "login_batches": 0,
            }
        use_real_sdk = session_pool.is_real_baostock_module(sdk)
        login_batches = 0
        calls = 0
        try:
            if use_real_sdk:
                login_code, login_msg, newly_logged_in, _ = (
                    session_pool.ensure_persistent_login(
                        sdk,
                        sdk_version=sdk_version,
                        timeout_seconds=float(timeout_seconds),
                        invoke_login=lambda fn: _invoke_sdk_call(
                            request_sdk_call, fn, quota_counted=False
                        ),
                    )
                )
                if newly_logged_in:
                    login_batches += 1
            else:
                login_res = _invoke_sdk_call(
                    request_sdk_call, sdk.login, quota_counted=False
                )
                login_code = _code(login_res)
                login_msg = _error_message(login_res)
                login_batches += 1

            if login_code != "0":
                risk_blocked = _is_baostock_risk_control_10001011(login_code, login_msg)
                if risk_blocked:
                    record_baostock_risk_control_block(error_message=login_msg)
                return {
                    "status": "LOGIN_FAILED",
                    "complete": False,
                    "risk_control_blocked": risk_blocked,
                    "session_date": day_iso,
                    "query_error_code": login_code,
                    "query_error_message": login_msg,
                    "response_fields": (),
                    "raw_row_values": [],
                    "request_started_at": started_at,
                    "request_completed_at": _timestamp(),
                    "sdk_version": sdk_version,
                    "api_calls": calls,
                    "login_batches": login_batches,
                }

            api_fn = getattr(sdk, api_name, None)
            if not callable(api_fn):
                return {
                    "status": "API_UNSUPPORTED",
                    "complete": False,
                    "session_date": day_iso,
                    "query_error_code": "API_NOT_FOUND",
                    "query_error_message": f"BaoStock SDK 不支持 {api_name}",
                    "response_fields": (),
                    "raw_row_values": [],
                    "request_started_at": started_at,
                    "request_completed_at": _timestamp(),
                    "sdk_version": sdk_version,
                    "api_calls": calls,
                    "login_batches": login_batches,
                }

            calls += 1
            rs = _invoke_sdk_call(
                request_sdk_call,
                lambda: api_fn(date=day_iso),
                quota_counted=True,
            )
            code = _code(rs)
            msg = _error_message(rs)
            if (
                use_real_sdk
                and code != "0"
                and session_pool.is_transient_session_error(code, msg)
            ):
                session_pool.invalidate_persistent_session()
                re_code, re_msg, re_new, _ = session_pool.ensure_persistent_login(
                    sdk,
                    sdk_version=sdk_version,
                    timeout_seconds=float(timeout_seconds),
                    invoke_login=lambda fn: _invoke_sdk_call(
                        request_sdk_call, fn, quota_counted=False
                    ),
                )
                if re_new:
                    login_batches += 1
                if re_code == "0":
                    calls += 1
                    rs = _invoke_sdk_call(
                        request_sdk_call,
                        lambda: api_fn(date=day_iso),
                        quota_counted=True,
                    )
                    code = _code(rs)
                    msg = _error_message(rs)
                else:
                    code, msg = re_code, re_msg

            if code != "0":
                risk_blocked = _is_baostock_risk_control_10001011(code, msg)
                if risk_blocked:
                    record_baostock_risk_control_block(error_message=msg)
                return {
                    "status": "QUERY_FAILED",
                    "complete": False,
                    "risk_control_blocked": risk_blocked,
                    "session_date": day_iso,
                    "query_error_code": code,
                    "query_error_message": msg,
                    "response_fields": (),
                    "raw_row_values": [],
                    "request_started_at": started_at,
                    "request_completed_at": _timestamp(),
                    "sdk_version": sdk_version,
                    "api_calls": calls,
                    "login_batches": login_batches,
                }

            req_fields = (
                (
                    "date",
                    "code",
                    "open",
                    "high",
                    "low",
                    "close",
                    "preclose",
                    "adjustflag",
                )
                if api_name == "query_daily_history_k_AStock"
                else ("code", "dividOperateDate", "foreAdjustFactor")
            )
            sdk_page_size = _resolve_sdk_page_size(
                rs, injected_transport=not use_real_sdk
            )
            collected_fields, collected_rows, complete, err_reason = _collect_sdk_rows(
                rs,
                max_rows=20000,
                required_fields=req_fields,
                sdk_page_size=sdk_page_size,
            )
            fields = tuple(collected_fields)
            post_code = _code(rs)
            post_msg = _error_message(rs)
            if not complete or post_code not in (None, "0"):
                eff_code = post_code if post_code not in (None, "0") else "0"
                eff_msg = (
                    f"{err_reason or ''}{(' ' + post_msg) if post_msg else ''}".strip()
                    or "SDK_MARKET_SNAPSHOT_INCOMPLETE"
                )
                risk_blocked = _is_baostock_risk_control_10001011(eff_code, eff_msg)
                if risk_blocked:
                    record_baostock_risk_control_block(error_message=eff_msg)
                if use_real_sdk and (
                    err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
                    or session_pool.is_transient_session_error(eff_code, eff_msg)
                ):
                    session_pool.invalidate_persistent_session()
                return {
                    "status": (
                        "QUERY_FAILED"
                        if post_code not in (None, "0")
                        else "RESPONSE_INCOMPLETE"
                    ),
                    "complete": False,
                    "risk_control_blocked": risk_blocked,
                    "session_date": day_iso,
                    "query_error_code": eff_code,
                    "query_error_message": eff_msg,
                    "response_fields": fields,
                    "raw_row_values": [],
                    "request_started_at": started_at,
                    "request_completed_at": _timestamp(),
                    "sdk_version": sdk_version,
                    "api_calls": calls,
                    "login_batches": login_batches,
                }
            raw_rows = [[str(row.get(f, "")) for f in fields] for row in collected_rows]
            return {
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "risk_control_blocked": False,
                "session_date": day_iso,
                "query_error_code": "0",
                "query_error_message": msg,
                "response_fields": fields,
                "raw_row_values": raw_rows,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "sdk_version": sdk_version,
                "api_calls": calls,
                "login_batches": login_batches,
                "cache_hit": False,
            }
        except Exception:
            if use_real_sdk:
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
        planned_calls=2,
        api_name=api_name,
        injected_transport=sdk_loader is not None,
        enforce_quota=enforce_quota,
        action=_do,
    )


def query_daily_market_k_astock(
    session_date: date,
    *,
    timeout_seconds: float = 60.0,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """调用 BaoStock query_daily_history_k_AStock 一次获取指定日全市场 A 股未复权日 K 线。"""
    return _query_daily_market_snapshot(
        session_date,
        api_name="query_daily_history_k_AStock",
        timeout_seconds=timeout_seconds,
        config=config,
        enforce_quota=enforce_quota,
        sdk_loader=sdk_loader,
    )


def query_daily_market_adjust_factor(
    session_date: date,
    *,
    timeout_seconds: float = 60.0,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """调用 BaoStock query_daily_adjust_factor 一次获取指定日全市场除权复权因子清单。"""
    return _query_daily_market_snapshot(
        session_date,
        api_name="query_daily_adjust_factor",
        timeout_seconds=timeout_seconds,
        config=config,
        enforce_quota=enforce_quota,
        sdk_loader=sdk_loader,
    )


def query_adjust_factor_batch(
    symbols: Sequence[str],
    *,
    start_date: date,
    end_date: date,
    start_date_by_symbol: Mapping[str, date] | None = None,
    timeout_seconds: float = 30.0,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """同会话批量调用 BaoStock query_adjust_factor(code, start_date, end_date) 获取单股完整历史因子。

    - 复用全局串行锁、配额护栏、长连接会话池、SDK 分页完整迭代及 10001011 风控长停；
    - 必须显式传入合法 start_date（严禁退回 SDK 默认近期年份起点），end_date 受授权 cutoff 约束；
    - 绝不因空结果或失败跳过分页完整性与错误码检查。
    """
    from stock_a.sources.baostock.identity import normalize_baostock_symbol

    if (
        not isinstance(symbols, Sequence)
        or isinstance(symbols, (str, bytes))
        or not symbols
    ):
        raise ContractError("query_adjust_factor_batch 必须提供非空证券代码序列")
    if (
        type(start_date) is not date
        or type(end_date) is not date
        or start_date > end_date
    ):
        raise ContractError("query_adjust_factor_batch 必须提供合法递增起止日期")

    norm_symbols: list[str] = []
    seen: set[str] = set()
    for raw_sym in symbols:
        norm = normalize_baostock_symbol(raw_sym)
        if norm is None:
            raise ContractError(f"query_adjust_factor_batch 证券代码非法：{raw_sym!r}")
        if norm not in seen:
            seen.add(norm)
            norm_symbols.append(norm)

    effective_starts: dict[str, date] = {}
    for sym in norm_symbols:
        sym_start = (
            start_date_by_symbol.get(sym, start_date)
            if isinstance(start_date_by_symbol, Mapping)
            else start_date
        )
        if type(sym_start) is not date or sym_start > end_date:
            raise ContractError(
                f"query_adjust_factor_batch 证券 {sym} 起始日 {sym_start!r} 非法或晚于结束日 {end_date}"
            )
        effective_starts[sym] = sym_start

    end_iso = end_date.isoformat()

    def _do(request_sdk_call: Any) -> dict[str, Any]:
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
            record_baostock_risk_control_block,
        )
        from stock_a.sources.baostock import session_pool

        batch_started_at = _timestamp()
        sdk, sdk_version = sdk_loader() if sdk_loader is not None else _load_sdk(None)
        if sdk is None:
            return {
                "status": "SOURCE_UNAVAILABLE",
                "complete": False,
                "risk_control_blocked": False,
                "responses": {},
                "api_calls": 0,
                "login_batches": 0,
                "sdk_version": sdk_version,
                "request_started_at": batch_started_at,
                "request_completed_at": _timestamp(),
                "error_code": "SDK_MISSING",
                "error_message": "BaoStock SDK 未安装或不可用",
            }
        use_real_sdk = session_pool.is_real_baostock_module(sdk)
        login_batches = 0
        calls = 0
        responses: dict[str, dict[str, Any]] = {}
        try:
            if use_real_sdk:
                login_code, login_msg, newly_logged_in, _ = (
                    session_pool.ensure_persistent_login(
                        sdk,
                        sdk_version=sdk_version,
                        timeout_seconds=float(timeout_seconds),
                        invoke_login=lambda fn: _invoke_sdk_call(
                            request_sdk_call, fn, quota_counted=False
                        ),
                    )
                )
                if newly_logged_in:
                    login_batches += 1
            else:
                login_res = _invoke_sdk_call(
                    request_sdk_call, sdk.login, quota_counted=False
                )
                login_code = _code(login_res)
                login_msg = _error_message(login_res)
                login_batches += 1

            if login_code != "0":
                risk_blocked = _is_baostock_risk_control_10001011(login_code, login_msg)
                if risk_blocked:
                    record_baostock_risk_control_block(error_message=login_msg)
                return {
                    "status": "LOGIN_FAILED",
                    "complete": False,
                    "risk_control_blocked": risk_blocked,
                    "responses": {},
                    "api_calls": calls,
                    "login_batches": login_batches,
                    "sdk_version": sdk_version,
                    "request_started_at": batch_started_at,
                    "request_completed_at": _timestamp(),
                    "error_code": login_code,
                    "error_message": login_msg,
                }

            api_fn = getattr(sdk, "query_adjust_factor", None)
            if not callable(api_fn):
                return {
                    "status": "API_UNSUPPORTED",
                    "complete": False,
                    "risk_control_blocked": False,
                    "responses": {},
                    "api_calls": calls,
                    "login_batches": login_batches,
                    "sdk_version": sdk_version,
                    "request_started_at": batch_started_at,
                    "request_completed_at": _timestamp(),
                    "error_code": "API_NOT_FOUND",
                    "error_message": "BaoStock SDK 不支持 query_adjust_factor",
                }

            req_fields = ("code", "dividOperateDate", "foreAdjustFactor")
            for sym in norm_symbols:
                sym_started = _timestamp()
                bs_code = sym.lower()
                sym_start_iso = effective_starts[sym].isoformat()
                calls += 1
                rs = _invoke_sdk_call(
                    request_sdk_call,
                    lambda c=bs_code, s=sym_start_iso, e=end_iso: api_fn(
                        code=c, start_date=s, end_date=e
                    ),
                    quota_counted=True,
                )
                code = _code(rs)
                msg = _error_message(rs)
                if (
                    use_real_sdk
                    and code != "0"
                    and session_pool.is_transient_session_error(code, msg)
                ):
                    session_pool.invalidate_persistent_session()
                    re_code, re_msg, re_new, _ = session_pool.ensure_persistent_login(
                        sdk,
                        sdk_version=sdk_version,
                        timeout_seconds=float(timeout_seconds),
                        invoke_login=lambda fn: _invoke_sdk_call(
                            request_sdk_call, fn, quota_counted=False
                        ),
                    )
                    if re_new:
                        login_batches += 1
                    if re_code == "0":
                        calls += 1
                        rs = _invoke_sdk_call(
                            request_sdk_call,
                            lambda c=bs_code, s=sym_start_iso, e=end_iso: api_fn(
                                code=c, start_date=s, end_date=e
                            ),
                            quota_counted=True,
                        )
                        code = _code(rs)
                        msg = _error_message(rs)
                    else:
                        code, msg = re_code, re_msg

                if code != "0":
                    risk_blocked = _is_baostock_risk_control_10001011(code, msg)
                    if risk_blocked:
                        record_baostock_risk_control_block(error_message=msg)
                    responses[sym] = {
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "risk_control_blocked": risk_blocked,
                        "symbol": sym,
                        "source_code": bs_code,
                        "start_date": sym_start_iso,
                        "end_date": end_iso,
                        "query_error_code": code,
                        "query_error_message": msg,
                        "response_fields": (),
                        "raw_row_values": [],
                        "request_started_at": sym_started,
                        "request_completed_at": _timestamp(),
                        "sdk_version": sdk_version,
                        "cache_hit": False,
                    }
                    if risk_blocked:
                        return {
                            "status": "RISK_CONTROL_BLOCKED",
                            "complete": False,
                            "risk_control_blocked": True,
                            "responses": responses,
                            "api_calls": calls,
                            "login_batches": login_batches,
                            "sdk_version": sdk_version,
                            "request_started_at": batch_started_at,
                            "request_completed_at": _timestamp(),
                            "error_code": code,
                            "error_message": msg,
                        }
                    continue

                sdk_page_size = _resolve_sdk_page_size(
                    rs, injected_transport=not use_real_sdk
                )
                collected_fields, collected_rows, complete, err_reason = (
                    _collect_sdk_rows(
                        rs,
                        max_rows=5000,
                        required_fields=req_fields,
                        sdk_page_size=sdk_page_size,
                    )
                )
                fields = tuple(collected_fields)
                post_code = _code(rs)
                post_msg = _error_message(rs)
                if not complete or post_code not in (None, "0"):
                    eff_code = post_code if post_code not in (None, "0") else "0"
                    eff_msg = (
                        f"{err_reason or ''}{(' ' + post_msg) if post_msg else ''}".strip()
                        or "SDK_ADJUST_FACTOR_INCOMPLETE"
                    )
                    risk_blocked = _is_baostock_risk_control_10001011(eff_code, eff_msg)
                    if risk_blocked:
                        record_baostock_risk_control_block(error_message=eff_msg)
                    if use_real_sdk and (
                        err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
                        or session_pool.is_transient_session_error(eff_code, eff_msg)
                    ):
                        session_pool.invalidate_persistent_session()
                    responses[sym] = {
                        "status": (
                            "QUERY_FAILED"
                            if post_code not in (None, "0")
                            else "RESPONSE_INCOMPLETE"
                        ),
                        "complete": False,
                        "risk_control_blocked": risk_blocked,
                        "symbol": sym,
                        "source_code": bs_code,
                        "start_date": sym_start_iso,
                        "end_date": end_iso,
                        "query_error_code": eff_code,
                        "query_error_message": eff_msg,
                        "response_fields": fields,
                        "raw_row_values": [],
                        "request_started_at": sym_started,
                        "request_completed_at": _timestamp(),
                        "sdk_version": sdk_version,
                        "cache_hit": False,
                    }
                    if risk_blocked:
                        return {
                            "status": "RISK_CONTROL_BLOCKED",
                            "complete": False,
                            "risk_control_blocked": True,
                            "responses": responses,
                            "api_calls": calls,
                            "login_batches": login_batches,
                            "sdk_version": sdk_version,
                            "request_started_at": batch_started_at,
                            "request_completed_at": _timestamp(),
                            "error_code": eff_code,
                            "error_message": eff_msg,
                        }
                    continue

                raw_rows = [
                    [str(row.get(f, "")) for f in fields] for row in collected_rows
                ]
                responses[sym] = {
                    "status": "RESPONSE_RECEIVED",
                    "complete": True,
                    "risk_control_blocked": False,
                    "symbol": sym,
                    "source_code": bs_code,
                    "start_date": sym_start_iso,
                    "end_date": end_iso,
                    "query_error_code": "0",
                    "query_error_message": msg,
                    "response_fields": fields,
                    "raw_row_values": raw_rows,
                    "request_started_at": sym_started,
                    "request_completed_at": _timestamp(),
                    "sdk_version": sdk_version,
                    "cache_hit": False,
                }

            all_ok = len(responses) == len(norm_symbols) and all(
                r.get("complete") is True and r.get("status") == "RESPONSE_RECEIVED"
                for r in responses.values()
            )
            return {
                "status": "RESPONSE_RECEIVED" if all_ok else "PARTIAL_FAILED",
                "complete": all_ok,
                "risk_control_blocked": False,
                "responses": responses,
                "api_calls": calls,
                "login_batches": login_batches,
                "sdk_version": sdk_version,
                "request_started_at": batch_started_at,
                "request_completed_at": _timestamp(),
            }
        except Exception:
            if use_real_sdk:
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
        planned_calls=max(1, len(norm_symbols)),
        api_name="query_adjust_factor",
        injected_transport=sdk_loader is not None,
        enforce_quota=enforce_quota,
        action=_do,
    )


def query_adjust_factor(
    source_symbol: str,
    *,
    start_date: date,
    end_date: date,
    timeout_seconds: float = 30.0,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """调用 BaoStock query_adjust_factor(code, start_date, end_date) 获取单股完整历史复权因子。"""
    from stock_a.sources.baostock.identity import normalize_baostock_symbol

    norm_sym = normalize_baostock_symbol(source_symbol)
    if norm_sym is None:
        raise ContractError(f"query_adjust_factor 证券代码非法：{source_symbol!r}")
    batch = query_adjust_factor_batch(
        (norm_sym,),
        start_date=start_date,
        end_date=end_date,
        timeout_seconds=timeout_seconds,
        config=config,
        enforce_quota=enforce_quota,
        sdk_loader=sdk_loader,
    )
    entry = (batch.get("responses") or {}).get(norm_sym)
    if isinstance(entry, dict):
        return {
            **entry,
            "api_calls": int(batch.get("api_calls") or 0),
            "login_batches": int(batch.get("login_batches") or 0),
        }
    return {
        "status": batch.get("status", "QUERY_FAILED"),
        "complete": False,
        "risk_control_blocked": bool(batch.get("risk_control_blocked")),
        "symbol": norm_sym,
        "source_code": norm_sym.lower(),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "query_error_code": batch.get("error_code", "UNKNOWN"),
        "query_error_message": batch.get("error_message", "单股复权因子查询失败"),
        "response_fields": (),
        "raw_row_values": [],
        "request_started_at": batch.get("request_started_at"),
        "request_completed_at": batch.get("request_completed_at"),
        "sdk_version": batch.get("sdk_version"),
        "api_calls": int(batch.get("api_calls") or 0),
        "login_batches": int(batch.get("login_batches") or 0),
        "cache_hit": False,
    }
