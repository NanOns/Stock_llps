"""BaoStock单股历史日线的有界只读查询边界。"""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from collections.abc import Callable, Mapping, Sequence
from calendar import monthrange
from datetime import date, datetime, timezone
import importlib
from importlib import metadata
from dataclasses import dataclass
import io
from itertools import count
import re
import socket
from time import perf_counter
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.financial import (
    FINANCIAL_FAMILIES,
    OPTIONAL_QUARTER_FIELDS,
    FinancialObservation,
    daily_query_fields,
    parse_financial_row,
)
from stock_a.sources.baostock.identity import normalize_baostock_symbol


_SYMBOL_PATTERN = re.compile(r"^(SH|SZ|BJ)\.([0-9]{6})$")
_PINNED_SDK_VERSION = "0.9.3"
_QUERY_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,isST"
_MAX_QUERY_ROWS = 250
_MAX_OFFICIAL_SESSIONS_PER_RANGE = 250
_MAX_API_QUERIES_PER_BATCH = 100
_MAX_VERIFIED_DAILY_CAPTURES = (
    _MAX_OFFICIAL_SESSIONS_PER_RANGE * _MAX_API_QUERIES_PER_BATCH
)
_DEFAULT_SOCKET_TIMEOUT_SECONDS = 30.0
_VERIFIED_DAILY_CAPTURES: dict[int, "BaoStockDailySourceCapture"] = {}
_VERIFIED_IDENTITY_CAPTURES: dict[int, "BaoStockIdentitySourceCapture"] = {}
_CAPTURE_ID_SEQUENCE = count(1)


def _invoke_sdk_call(
    request_sdk_call: Callable[..., Any] | None,
    call: Callable[[], Any],
    *,
    quota_counted: bool = False,
) -> Any:
    """在线SDK操作先核锁；仅查询接口占用工程调用预算。"""
    if request_sdk_call is None:
        return call()
    return request_sdk_call(call, quota_counted=quota_counted)


@dataclass(frozen=True)
class BaoStockDailySourceCapture:
    """本进程内由真实SDK成功响应签发的单代码/单日/坐标原始行绑定。"""

    capture_id: int
    source_symbol: str
    target_session: date
    adjustflag: str
    price_coordinate: str
    amount_raw: str
    volume_raw: str
    captured_at: datetime


@dataclass(frozen=True)
class BaoStockIdentitySourceCapture:
    """本进程内由真实SDK成功身份接口响应签发的内容摘要绑定。"""

    capture_id: int
    normalized_count: int
    request_started_at: datetime
    request_completed_at: datetime


def resolve_verified_baostock_capture(
    capture_id: int,
) -> BaoStockDailySourceCapture | None:
    """解析本进程内真实SDK签发的来源引用；合成transport不会进入注册表。"""
    if type(capture_id) is not int or capture_id <= 0:
        return None
    return _VERIFIED_DAILY_CAPTURES.get(capture_id)


def resolve_verified_baostock_identity_capture(
    capture_id: int,
) -> BaoStockIdentitySourceCapture | None:
    """解析真实SDK完成的身份查询封套；伪造Mapping与测试transport不签发。"""
    if type(capture_id) is not int or capture_id <= 0:
        return None
    return _VERIFIED_IDENTITY_CAPTURES.get(capture_id)


def _issue_verified_identity_capture(
    snapshot: dict[str, Any], *, injected_transport: bool
) -> str | None:
    if injected_transport or snapshot.get("status") != "RESPONSE_RECEIVED":
        return None
    calls = snapshot.get("calls")
    if not isinstance(calls, dict) or not calls:
        return None
    flat_calls: list[dict[str, Any]] = []
    for value in calls.values():
        if isinstance(value, dict) and "query" in value:
            flat_calls.append(value)
        elif isinstance(value, dict):
            flat_calls.extend(item for item in value.values() if isinstance(item, dict))
    if not flat_calls or any(
        item.get("status") != "RESPONSE_RECEIVED" or item.get("complete") is not True
        for item in flat_calls
    ):
        return None
    rows_count = 0
    for item in flat_calls:
        rows, fields = item.get("rows"), item.get("response_fields")
        if (
            not isinstance(rows, list)
            or not isinstance(fields, list)
            or item.get("rows_seen") != len(rows)
        ):
            return None
        rows_count += len(rows)
    if rows_count <= 0:
        return None
    try:
        started = min(
            datetime.fromisoformat(item["request_started_at"]) for item in flat_calls
        )
        completed = max(
            datetime.fromisoformat(item["request_completed_at"]) for item in flat_calls
        )
        if (
            started.tzinfo is None
            or completed.tzinfo is None
            or started > completed
            or snapshot.get("capture_clock_role")
            != "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE"
        ):
            return None
    except (TypeError, ValueError, KeyError, OverflowError):
        return None
    capture = BaoStockIdentitySourceCapture(
        next(_CAPTURE_ID_SEQUENCE), rows_count, started, completed
    )
    _VERIFIED_IDENTITY_CAPTURES[capture.capture_id] = capture
    while len(_VERIFIED_IDENTITY_CAPTURES) > 64:
        _VERIFIED_IDENTITY_CAPTURES.pop(next(iter(_VERIFIED_IDENTITY_CAPTURES)))
    return capture.capture_id


def _issue_verified_daily_capture(
    *,
    symbol: str,
    target_session: str,
    fields: tuple[str, ...],
    rows: list[dict[str, str]],
    completed_at: str,
    adjustflag: str,
    injected_transport: bool,
) -> BaoStockDailySourceCapture | None:
    if injected_transport or len(rows) != 1:
        return None
    row = rows[0]
    required = set(_QUERY_FIELDS.split(","))
    if (
        not required.issubset(fields)
        or row.get("code", "").lower() != symbol.lower()
        or row.get("date") != target_session
        or row.get("adjustflag") != adjustflag
    ):
        return None
    try:
        captured_at = datetime.fromisoformat(completed_at)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            return None
        capture = BaoStockDailySourceCapture(
            capture_id=next(_CAPTURE_ID_SEQUENCE),
            source_symbol=symbol.upper(),
            target_session=date.fromisoformat(target_session),
            adjustflag=adjustflag,
            price_coordinate=_price_coordinate(adjustflag),
            amount_raw=row["amount"],
            volume_raw=row["volume"],
            captured_at=captured_at,
        )
    except (KeyError, TypeError, ValueError):
        return None
    _VERIFIED_DAILY_CAPTURES[capture.capture_id] = capture
    while len(_VERIFIED_DAILY_CAPTURES) > _MAX_VERIFIED_DAILY_CAPTURES:
        _VERIFIED_DAILY_CAPTURES.pop(next(iter(_VERIFIED_DAILY_CAPTURES)))
    return capture


def _issue_verified_daily_row_capture(
    *,
    symbol: str,
    start_session: str,
    end_session: str,
    fields: tuple[str, ...],
    row: dict[str, str],
    captured_at: str,
    adjustflag: str,
    injected_transport: bool,
) -> BaoStockDailySourceCapture | None:
    """为一次真实完整范围响应中的单个行签发本进程内capture。"""
    if injected_transport:
        return None
    required = set(_QUERY_FIELDS.split(","))
    if len(fields) != len(set(fields)) or not required.issubset(fields):
        return None
    if (
        row.get("code", "").upper() != symbol.upper()
        or row.get("adjustflag") != adjustflag
        or not start_session <= row.get("date", "") <= end_session
    ):
        return None
    try:
        session = date.fromisoformat(row["date"])
        if session.isoformat() != row["date"]:
            return None
        captured_clock = datetime.fromisoformat(captured_at)
        if captured_clock.tzinfo is None or captured_clock.utcoffset() is None:
            return None
        capture = BaoStockDailySourceCapture(
            capture_id=next(_CAPTURE_ID_SEQUENCE),
            source_symbol=symbol.upper(),
            target_session=session,
            adjustflag=adjustflag,
            price_coordinate=_price_coordinate(adjustflag),
            amount_raw=row["amount"],
            volume_raw=row["volume"],
            captured_at=captured_clock,
        )
    except (KeyError, TypeError, ValueError):
        return None
    _VERIFIED_DAILY_CAPTURES[capture.capture_id] = capture
    while len(_VERIFIED_DAILY_CAPTURES) > _MAX_VERIFIED_DAILY_CAPTURES:
        _VERIFIED_DAILY_CAPTURES.pop(next(iter(_VERIFIED_DAILY_CAPTURES)))
    return capture


def _price_coordinate(adjustflag: str) -> str:
    """将供应方复权参数映射到独立价格坐标。"""
    return {
        "3": "RAW_UNADJUSTED",
        "2": "FORWARD_ADJUSTED",
    }[adjustflag]


def _validate_adjustflag(value: object) -> str:
    if isinstance(value, bool):
        raise ContractError("BaoStock复权参数只支持2前复权或3未复权")
    if isinstance(value, int) and value in (2, 3):
        return str(value)
    if isinstance(value, str) and value in ("2", "3"):
        return value
    raise ContractError("BaoStock复权参数只支持2前复权或3未复权")


def _timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _message(value: object, *, limit: int = 320) -> str:
    text = str(value or "").strip()
    return text[:limit]


def _code(result: object) -> str | None:
    value = getattr(result, "error_code", None)
    return None if value is None else str(value)


def _error_message(result: object) -> str | None:
    value = getattr(result, "error_msg", None)
    return None if value is None else _message(value)


def _load_sdk(transport: object | None = None) -> tuple[object, str]:
    if transport is None:
        sdk = importlib.import_module("baostock")
        return sdk, metadata.version("baostock")
    return transport, str(getattr(transport, "version", "TEST_TRANSPORT"))


@dataclass(frozen=True)
class BaoStockQuarterResponse:
    status: str
    captured_at: datetime
    observation: FinancialObservation | None = None
    fields: tuple[str, ...] = ()
    raw_values: tuple[str, ...] = ()
    error: str | None = None


def query_financial_quarter(
    *,
    family: str,
    source_symbol: str,
    report_end: date,
    timeout_seconds: float,
    request_sdk_call: Callable[..., Any],
) -> BaoStockQuarterResponse:
    """借用调用方已取得的来源请求护栏，读取一个证券的一族报告。"""
    from stock_a.sources.baostock import session_pool

    symbol = normalize_baostock_symbol(source_symbol)
    if (
        symbol is None
        or family not in FINANCIAL_FAMILIES
        or type(report_end) is not date
        or report_end.month % 3 != 0
        or report_end.day != monthrange(report_end.year, report_end.month)[1]
        or not callable(request_sdk_call)
    ):
        raise ValueError("财务查询须提供有效证券、财务族、季度末和请求护栏")

    sdk, version = _load_sdk(None)
    if version != _PINNED_SDK_VERSION:
        return BaoStockQuarterResponse(
            "FAILED", datetime.now(timezone.utc), error="SDK_VERSION_UNSUPPORTED"
        )
    code, message, _, _ = session_pool.ensure_persistent_login(
        sdk,
        sdk_version=version,
        timeout_seconds=timeout_seconds,
        invoke_login=lambda fn: _invoke_sdk_call(request_sdk_call, fn),
    )
    account_result = getattr(request_sdk_call, "_account_external_calls", None)
    if code != "0":
        if callable(account_result):
            account_result(0, session_failures=1)
        return BaoStockQuarterResponse(
            "FAILED",
            datetime.now(timezone.utc),
            error=f"LOGIN_FAILED: {code} {message}",
        )
    method, metric_fields = FINANCIAL_FAMILIES[family]
    try:
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            result = _invoke_sdk_call(
                request_sdk_call,
                lambda: getattr(sdk, method)(
                    symbol.lower(), report_end.year, report_end.month // 3
                ),
                quota_counted=True,
            )
    except OSError as error:
        # 护栏已按异常结算实际发送，财务检查仍需记录失败并可续跑。
        session_pool.invalidate_persistent_session()
        return BaoStockQuarterResponse(
            "FAILED",
            datetime.now(timezone.utc),
            error=f"QUERY_TRANSPORT_FAILED: {type(error).__name__}",
        )
    captured_at = datetime.now(timezone.utc)

    def failed_response(reason: str) -> BaoStockQuarterResponse:
        if callable(account_result):
            account_result(0, failed=1)
        return BaoStockQuarterResponse("FAILED", captured_at, error=reason)

    code = _code(result)
    if code != "0":
        message = _error_message(result) or ""
        if session_pool.is_transient_session_error(code or "", message):
            session_pool.invalidate_persistent_session()
        return failed_response(f"QUERY_FAILED: {code} {message}")
    returned_fields = getattr(result, "fields", None)
    if not isinstance(returned_fields, (list, tuple)) or not all(
        isinstance(field, str) and field for field in returned_fields
    ):
        return failed_response("RESPONSE_KEY_OR_FIELDS_INVALID")
    fields = tuple(returned_fields)
    # 固定 SDK 的季频首请求回包包含当前页数据和请求键。空页或单行
    # 远小于 SDK 的分页阈值；两行即已违反一季一键，不读取后续页。
    if (
        getattr(result, "method", None) != method
        or str(getattr(result, "cur_page_num", None)) != "1"
        or normalize_baostock_symbol(getattr(result, "code", None)) != symbol
        or str(result.year) != str(report_end.year)
        or str(result.quarter) != str(report_end.month // 3)
        or not isinstance(result.data, list)
        or len(result.data) > 1
        or len(fields) != len(set(fields))
    ):
        return failed_response("RESPONSE_KEY_OR_FIELDS_INVALID")
    if not {"code", "statDate", "pubDate"}.issubset(fields) or not set(
        metric_fields
    ).intersection(fields):
        return failed_response("RESPONSE_KEY_OR_FIELDS_INVALID")
    if not result.data:
        if set(metric_fields).difference(
            OPTIONAL_QUARTER_FIELDS.get(family, ()), fields
        ):
            return failed_response("EMPTY_RESPONSE_FIELDS_INCOMPLETE")
        return BaoStockQuarterResponse("EMPTY", captured_at, fields=fields)
    (raw_row,) = result.data
    if (
        not isinstance(raw_row, list)
        or len(raw_row) != len(fields)
        or not all(isinstance(value, str) for value in raw_row)
    ):
        return failed_response("RESPONSE_KEY_OR_FIELDS_INVALID")
    raw_values = tuple(raw_row)
    try:
        observation = parse_financial_row(
            dict(zip(fields, raw_values, strict=True)),
            family=family,
            source_symbol=symbol,
            report_end=report_end,
            captured_at=captured_at,
        )
    except ValueError as error:
        return failed_response(str(error))
    return BaoStockQuarterResponse(
        "FOUND", captured_at, observation, fields, raw_values
    )


def _endpoint_snapshot(
    *, timeout_seconds: float, injected_transport: bool
) -> dict[str, Any]:
    endpoint: dict[str, Any] = {
        "auth_mode": "TEST_TRANSPORT" if injected_transport else "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
    }
    if injected_transport:
        return endpoint
    try:
        constants = importlib.import_module("baostock.common.contants")
        context = importlib.import_module("baostock.common.context")
        endpoint["configured_host"] = getattr(constants, "BAOSTOCK_SERVER_IP", None)
        port = getattr(constants, "BAOSTOCK_SERVER_PORT", None)
        endpoint["configured_port"] = int(port) if port is not None else None
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            try:
                peer = sock.getpeername()
                endpoint["connected_peer_ip"] = peer[0]
                endpoint["connected_peer_port"] = peer[1]
            except OSError:
                pass
            try:
                sock.settimeout(timeout_seconds)
            except OSError:
                pass
    except (ImportError, AttributeError, OSError, TypeError, ValueError):
        pass
    return endpoint


def _clear_anonymous_api_key(*, injected_transport: bool) -> None:
    if injected_transport:
        return
    try:
        context = importlib.import_module("baostock.common.context")
        if hasattr(context, "apiKey"):
            delattr(context, "apiKey")
    except ImportError:
        pass


def _close_sdk_socket(*, injected_transport: bool) -> None:
    if injected_transport:
        return
    try:
        from stock_a.sources.baostock import session_pool

        session_pool.invalidate_persistent_session()
    except Exception:  # noqa: BLE001
        pass
    try:
        context = importlib.import_module("baostock.common.context")
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            sock.close()
    except (ImportError, AttributeError, OSError, TypeError):
        pass


def _set_sdk_socket_timeout(
    timeout_seconds: float, *, injected_transport: bool
) -> None:
    """在有限网络预算下降低当前SDK连接的阻塞上限。"""
    if injected_transport:
        return
    try:
        context = importlib.import_module("baostock.common.context")
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            sock.settimeout(timeout_seconds)
    except (ImportError, AttributeError, OSError, TypeError, ValueError):
        pass


def _unavailable_result(
    *,
    status: str,
    symbol: str,
    target_session: str,
    adjustflag: str,
    started_at: str,
    sdk_version: str | None,
    message: str,
    error_type: str | None = None,
    login_code: str | None = None,
    login_message: str | None = None,
    login_attempted: bool = False,
    query_code: str | None = None,
    query_message: str | None = None,
    logout_attempted: bool = False,
    logout_code: str | None = None,
    logout_message: str | None = None,
    response_fields: tuple[str, ...] = (),
    rows: tuple[dict[str, str], ...] = (),
    completed_at: str | None = None,
    endpoint: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "source": "BAOSTOCK",
        "requested_symbol": symbol,
        "requested_source_code": None,
        "target_session": target_session,
        "adjustflag": adjustflag,
        "coordinate": _price_coordinate(adjustflag),
        "request": {
            "start_date": target_session,
            "end_date": target_session,
            "frequency": "d",
            "adjustflag": adjustflag,
            "coordinate": _price_coordinate(adjustflag),
            "fields": _QUERY_FIELDS.split(","),
            "socket_timeout_seconds": _DEFAULT_SOCKET_TIMEOUT_SECONDS,
            "max_rows": _MAX_QUERY_ROWS,
            "retry_count": 0,
        },
        "sdk_version": sdk_version,
        "endpoint": endpoint
        or {
            "auth_mode": "PUBLIC_ANONYMOUS",
            "configured_host": None,
            "configured_port": None,
            "connected_peer_ip": None,
            "connected_peer_port": None,
        },
        "request_started_at": started_at,
        "request_completed_at": completed_at or _timestamp(),
        "capture_clock_role": "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE",
        "login_attempted": login_attempted,
        "login_error_code": login_code,
        "login_error_message": login_message,
        "query_error_code": query_code,
        "query_error_message": query_message,
        "logout_attempted": logout_attempted,
        "logout_error_code": logout_code,
        "logout_error_message": logout_message,
        "response_fields": list(response_fields),
        "rows_seen": len(rows),
        "rows": list(rows),
        "error_type": error_type,
        "reason": _message(message),
        "authority": "BAOSTOCK_PRICE_OBSERVATION_NOT_OFFICIAL_IDENTITY_OR_PIT",
    }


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
) -> dict[str, Any]:
    """查询一个显式来源代码和单个历史交易日；在线路径经全局串行锁与日配额护栏。"""
    return _run_with_baostock_guard(
        config=config,
        planned_calls=1,
        api_name="query_history_k_data_plus",
        injected_transport=transport is not None,
        enforce_quota=enforce_quota,
        action=lambda request_sdk_call: _query_daily_rows_impl(
            symbol,
            target_session,
            adjustflag=adjustflag,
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
                while response.next():
                    raw_values = response.get_row_data()
                    if len(raw_values) != len(response_fields):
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
                    if len(rows) > max_rows:
                        status = "ROW_LIMIT_EXCEEDED"
                        reason = f"BaoStock响应超过{max_rows}行上限"
                        break
                else:
                    closed_err = _verify_sdk_iteration_closed(
                        response,
                        sdk_page_size=_resolve_sdk_page_size(
                            response, injected_transport=transport is not None
                        ),
                    )
                    if closed_err is not None:
                        if transport is None:
                            from stock_a.sources.baostock import session_pool

                            session_pool.invalidate_persistent_session()
                        status = "RESPONSE_INCOMPLETE"
                        reason = f"BaoStock单日响应迭代未正常结束:{closed_err}"
                    else:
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
) -> dict[str, Any]:
    """按显式范围和坐标查询；缓存命中在登录与配额预扣前确定，支持分段缺口补拉与QFQ连续性核验。"""
    from stock_a.sources import local_cache

    norm_adjustflag = _validate_adjustflag(adjustflag)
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
                            try:
                                while result.next():
                                    if len(raw_row_values) >= max_rows_per_symbol:
                                        complete = False
                                        local_error = (
                                            local_error or "ROW_BUDGET_EXHAUSTED"
                                        )
                                        break
                                    try:
                                        values = result.get_row_data()
                                    except Exception as error:
                                        complete = False
                                        local_error = local_error or (
                                            "ROW_READ_FAILED:" + type(error).__name__
                                        )
                                        break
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
                                if complete:
                                    closed_err = _verify_sdk_iteration_closed(
                                        result,
                                        sdk_page_size=_resolve_sdk_page_size(
                                            result,
                                            injected_transport=transport is not None,
                                        ),
                                    )
                                    if closed_err is not None:
                                        complete = False
                                        local_error = local_error or closed_err
                                        if transport is None:
                                            from stock_a.sources.baostock import (
                                                session_pool,
                                            )

                                            session_pool.invalidate_persistent_session()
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


def _run_with_baostock_guard(
    *,
    config: Mapping[str, Any] | None,
    planned_calls: int,
    api_name: str,
    injected_transport: bool,
    enforce_quota: bool,
    action: Any,
) -> dict[str, Any]:
    """在线 BaoStock 入口统一护栏：锁、事前预扣及逐次SDK请求结算。"""
    if enforce_quota and config is None:
        raise ContractError("BAOSTOCK_QUOTA_CONFIG_REQUIRED")
    if not injected_transport and config is None:
        raise ContractError("BAOSTOCK_ONLINE_GUARD_CONFIG_REQUIRED")
    if injected_transport and not enforce_quota:
        return action(lambda call, *, quota_counted=False: call())
    from stock_a.storage.postgres.baostock_quota import (
        BaoStockQuotaError,
        current_baostock_quota_date,
        baostock_serial_lock,
        consume_baostock_api_quota,
        preflight_baostock_api_quota,
        settle_baostock_api_quota,
    )

    with baostock_serial_lock(config) as verify_lock_alive:
        verify_lock_alive()
        # 预扣、实际发送和退款固定绑定同一北京时间额度日，避免跨午夜退款写到次日。
        quota_date = current_baostock_quota_date()
        preflight_baostock_api_quota(
            config, planned_calls=planned_calls, quota_date=quota_date
        )
        # 严格遵守 R3/R08 裁定：发送请求前先通过独立短事务预扣计划调用数，返回后按实际发送与失败次数结算
        consume_baostock_api_quota(
            config,
            api_name=api_name,
            count=planned_calls,
            failed=0,
            quota_date=quota_date,
        )
        request_counts = {
            "actual_calls": 0,
            "failed_calls": 0,
            "session_failures": 0,
            "lock_lost": False,
        }

        def _verify_lock_and_track() -> None:
            try:
                verify_lock_alive()
            except BaoStockQuotaError as error:
                if error.code == "BAOSTOCK_SERIAL_LOCK_LOST":
                    request_counts["lock_lost"] = True
                raise

        def _account_external_calls(
            actual: int, failed: int = 0, session_failures: int = 0
        ) -> None:
            if actual > 0:
                if request_counts["actual_calls"] + actual > planned_calls:
                    request_counts["actual_calls"] = max(
                        request_counts["actual_calls"], planned_calls
                    )
                    raise BaoStockQuotaError(
                        "BAOSTOCK_REQUEST_COUNT_EXCEEDS_PREALLOCATION",
                        "BaoStock多进程实际查询数将超过事前核准数量，已停止",
                    )
                request_counts["actual_calls"] += int(actual)
            if failed > 0:
                request_counts["failed_calls"] += int(failed)
            if session_failures > 0:
                request_counts["session_failures"] += int(session_failures)

        def request_sdk_call(
            call: Callable[[], Any], *, quota_counted: bool = False
        ) -> Any:
            _verify_lock_and_track()
            if quota_counted:
                if request_counts["actual_calls"] >= planned_calls:
                    raise BaoStockQuotaError(
                        "BAOSTOCK_REQUEST_COUNT_EXCEEDS_PREALLOCATION",
                        "BaoStock实际查询数将超过事前核准数量，已在发送前停止",
                    )
                # 先记为已发送/发送状态未知，再进入SDK；异常路径不会错误退款。
                request_counts["actual_calls"] += 1
            try:
                return call()
            except Exception:
                if quota_counted:
                    request_counts["failed_calls"] += 1
                else:
                    request_counts["session_failures"] += 1
                raise

        request_sdk_call._verify_lock_alive = _verify_lock_and_track  # type: ignore[attr-defined]
        request_sdk_call._account_external_calls = _account_external_calls  # type: ignore[attr-defined]

        try:
            verify_lock_alive()
            result = action(request_sdk_call)
        except Exception:
            actual_calls = request_counts["actual_calls"]
            failed_calls = (
                request_counts["failed_calls"] + request_counts["session_failures"]
            )
            settle_baostock_api_quota(
                config,
                api_name=api_name,
                planned_calls=planned_calls,
                actual_calls=actual_calls,
                failed_calls=failed_calls,
                quota_date=quota_date,
            )
            raise
        actual_calls = request_counts["actual_calls"]
        status = str(result.get("status") or "") if isinstance(result, Mapping) else ""
        failure_statuses = {
            "LOGIN_FAILED",
            "QUERY_FAILED",
            "RESPONSE_INCOMPLETE",
            "SDK_ERROR",
            "NETWORK_TIMEOUT",
            "NETWORK_OR_PROTOCOL_ERROR",
            "PROTOCOL_INVALID",
            "ROW_LIMIT_EXCEEDED",
            "LOGOUT_FAILED",
        }
        result_failed_calls = (
            int(result.get("failed_calls", 0))
            if isinstance(result, Mapping)
            and isinstance(result.get("failed_calls"), int)
            and result.get("failed_calls", 0) >= 0
            else 0
        )
        status_indicates_failure = isinstance(result, Mapping) and (
            result.get("complete") is False or status in failure_statuses
        )
        # SDK抛错由逐次调用闭包记录；失败码/不完整响应由真实结果状态补记。
        # 锁失联导致的未发送请求只退未发预留，不伪造成来源接口失败。
        failed_calls = max(
            request_counts["failed_calls"] + request_counts["session_failures"],
            result_failed_calls,
            int(
                status_indicates_failure
                and not request_counts["lock_lost"]
                and (
                    actual_calls > 0
                    or status == "LOGIN_FAILED"
                    or bool(result.get("login_attempted"))
                )
            ),
        )
        settlement = settle_baostock_api_quota(
            config,
            api_name=api_name,
            planned_calls=planned_calls,
            actual_calls=actual_calls,
            failed_calls=failed_calls,
            quota_date=quota_date,
        )
        from stock_a.sources.local_cache import _track_inc

        succeeded_calls = max(0, actual_calls - failed_calls)
        if succeeded_calls > 0:
            _track_inc("network_calls_succeeded", succeeded_calls)
        if failed_calls > 0:
            _track_inc("network_calls_failed", failed_calls)
        if isinstance(result, dict):
            result["query_calls"] = actual_calls
            result["quota_settlement"] = {
                "planned_calls": planned_calls,
                "actual_calls": actual_calls,
                "failed_calls": failed_calls,
                "delta_calls": settlement["delta_calls"],
                "quota_date": settlement["quota_date"],
            }
        return result


def _resolve_sdk_page_size(result_set: Any, *, injected_transport: bool) -> int | None:
    """S05：统一提取 BaoStock SDK 分页大小（优先真实 SDK 常量，注入传输读取 per_page_count）。"""
    if not injected_transport:
        try:
            page_size = int(
                importlib.import_module(
                    "baostock.common.contants"
                ).BAOSTOCK_PER_PAGE_COUNT
            )
            return page_size if page_size > 0 else None
        except Exception:  # noqa: BLE001
            pass
    raw_page_size = getattr(result_set, "per_page_count", None)
    try:
        parsed_page_size = (
            int(raw_page_size) if raw_page_size not in (None, "") else None
        )
    except (TypeError, ValueError):
        parsed_page_size = None
    return (
        parsed_page_size
        if parsed_page_size is not None and parsed_page_size > 0
        else None
    )


def _verify_sdk_iteration_closed(
    result_set: Any, *, sdk_page_size: int | None
) -> str | None:
    """S05：共用 SDK 迭代终止核验原语；检测迭代错误码与满页下一页未收到的静默截断。

    返回 None 表示已证实正常结束；否则返回明确错误原因码。
    """
    err_code = _code(result_set)
    if err_code not in (None, "0"):
        return f"SDK_ITERATION_ERROR:{err_code}"
    if sdk_page_size is not None and sdk_page_size > 0:
        page_data = getattr(result_set, "data", None)
        cur_row_num = getattr(result_set, "cur_row_num", None)
        if (
            isinstance(page_data, (list, tuple))
            and isinstance(cur_row_num, int)
            and len(page_data) == sdk_page_size
            and cur_row_num >= sdk_page_size
        ):
            return "SDK_NEXT_PAGE_NOT_RECEIVED"
    return None


def _collect_sdk_rows(
    result_set: Any,
    *,
    max_rows: int,
    required_fields: tuple[str, ...] = (),
    sdk_page_size: int | None = None,
) -> tuple[list[str], list[dict[str, str]], bool, str | None]:
    """严格校验字段完整性、迭代错误、行宽匹配及截断检测，不静默补空或吞截断。"""
    raw_fields = list(getattr(result_set, "fields", ()) or ())
    fields = [str(f).strip() for f in raw_fields]
    if not fields or len(fields) != len(set(fields)):
        return (fields, [], False, "SDK_RESPONSE_FIELDS_INVALID_OR_DUPLICATE")
    missing_req = [f for f in required_fields if f not in fields]
    if missing_req:
        return (
            fields,
            [],
            False,
            f"SDK_RESPONSE_MISSING_FIELDS:{','.join(missing_req)}",
        )

    rows: list[dict[str, str]] = []
    while len(rows) < max_rows:
        has_next = bool(result_set.next())
        err_code = _code(result_set)
        if err_code not in (None, "0"):
            return (fields, rows, False, f"SDK_ITERATION_ERROR:{err_code}")
        if not has_next:
            closed_err = _verify_sdk_iteration_closed(
                result_set, sdk_page_size=sdk_page_size
            )
            if closed_err is not None:
                return (fields, rows, False, closed_err)
            return (fields, rows, True, None)
        raw_row = result_set.get_row_data()
        if not isinstance(raw_row, (list, tuple)) or len(raw_row) != len(fields):
            return (fields, rows, False, "SDK_ROW_FIELD_COUNT_MISMATCH")
        rows.append({fields[idx]: str(raw_row[idx]) for idx in range(len(fields))})

    # 达到 max_rows 后探查是否还有剩余行，防止静默截断被当成完整总体
    if bool(result_set.next()):
        return (fields, rows, False, "SDK_RESPONSE_TRUNCATED_AT_MAX_ROWS")
    closed_err = _verify_sdk_iteration_closed(result_set, sdk_page_size=sdk_page_size)
    if closed_err is not None:
        return (fields, rows, False, closed_err)
    return (fields, rows, True, None)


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
                else ("code", "dividOperateDate")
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
