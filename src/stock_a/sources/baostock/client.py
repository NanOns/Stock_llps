"""BaoStock 外部数据源公共入口与季频财务查询（M03 拆分后薄导出层）。

协议/会话守卫/共用原语归属 sdk_protocol.py，日线/快路径归属 daily_adapter.py，
名录/身份归属 catalog_adapter.py，指数归属 index_adapter.py；本模块保留季频财务查询与
现役公共符号薄 re-export，保证唯一实现与调用兼容。
"""

from __future__ import annotations

from calendar import monthrange
from collections.abc import Callable, Mapping
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import date, datetime, timezone
import io
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.identity import normalize_baostock_symbol
from stock_a.sources.baostock.catalog_adapter import (
    _basic_rows_cover_all_stock_rows,
    _query_identity_reference_impl,
    query_identity_reference,
    query_session_directory_rows,
    query_stock_basic_catalog,
)
from stock_a.sources.baostock.daily_adapter import (
    _query_daily_market_snapshot,
    _query_daily_range_rows_impl,
    _query_daily_rows_impl,
    _valuation_authorized,
    query_adjust_factor,
    query_adjust_factor_batch,
    query_daily_market_adjust_factor,
    query_daily_market_k_astock,
    query_daily_range_rows,
    query_daily_rows,
)
from stock_a.sources.baostock.financial import (
    FINANCIAL_FAMILIES,
    OPTIONAL_QUARTER_FIELDS,
    FinancialObservation,
    parse_financial_row,
)
from stock_a.sources.baostock.index_adapter import query_index_daily_range
from stock_a.sources.baostock.sdk_protocol import (
    _CAPTURE_ID_SEQUENCE,
    _DEFAULT_SOCKET_TIMEOUT_SECONDS,
    _MAX_API_QUERIES_PER_BATCH,
    _MAX_OFFICIAL_SESSIONS_PER_RANGE,
    _MAX_QUERY_ROWS,
    _MAX_VERIFIED_DAILY_CAPTURES,
    _PINNED_SDK_VERSION,
    _QUERY_FIELDS,
    _SYMBOL_PATTERN,
    _VERIFIED_DAILY_CAPTURES,
    _VERIFIED_IDENTITY_CAPTURES,
    BaoStockDailySourceCapture,
    BaoStockIdentitySourceCapture,
    _clear_anonymous_api_key,
    _close_sdk_socket,
    _code,
    _collect_sdk_rows,
    _endpoint_snapshot,
    _error_message,
    _invoke_sdk_call,
    _issue_verified_daily_capture,
    _issue_verified_daily_row_capture,
    _issue_verified_identity_capture,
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
    _verify_sdk_iteration_closed,
    resolve_verified_baostock_capture,
    resolve_verified_baostock_identity_capture,
)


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
