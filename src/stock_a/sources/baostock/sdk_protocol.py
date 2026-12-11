"""BaoStock SDK 底层协议、会话守卫、认证捕获及共用行迭代/截断校验原语（M03/S05）。

从 sources/baostock/client.py 按真实职责迁出，保持唯一实现：
1. 唯一已验证捕获表与 _run_with_baostock_guard；
2. _resolve_sdk_page_size / _verify_sdk_iteration_closed / _iter_sdk_rows / _collect_sdk_rows 共用原语；
3. S05：满页仅为截断线索，具备明确合法终止证据（page_eof=True / has_next_page=False / total_rows 对齐）
   时合法接受，未证则保守触发有限恢复。
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import date, datetime, timezone
import importlib
from importlib import metadata
import io
from itertools import count
import re
import socket
from time import perf_counter
from typing import Any

from stock_a.domain import ContractError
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


def _has_explicit_sdk_eof_evidence(
    result_set: Any, *, observed_row_count: int | None = None
) -> bool:
    """S05/F04：检查结果集是否提供显式终止证据。

    静态核查 baostock 0.9.3 resultset.py：真实 ResultData 无 page_eof/has_next_page/
    expected_row_count/total_rows 属性（真实 SDK 满页正常结束时会请求下一页并将 data 置空、
    cur_row_num 归零；若下一页空包断连则保持满页 data 与 cur_row_num >= page_size）。
    以下属性仅在显式提供该合同的注入传输对象上生效，不代表真实 SDK 0.9.3 合同。
    """
    if getattr(result_set, "page_eof", None) is True:
        return True
    if getattr(result_set, "has_next_page", None) is False:
        return True
    if type(observed_row_count) is int and observed_row_count >= 0:
        for attr in ("expected_row_count", "total_rows"):
            val = getattr(result_set, attr, None)
            if type(val) is int and val == observed_row_count:
                return True
    return False


def _verify_sdk_iteration_closed(
    result_set: Any,
    *,
    sdk_page_size: int | None,
    observed_row_count: int | None = None,
) -> str | None:
    """S05：共用 SDK 迭代终止核验原语；检测迭代错误码与满页下一页未收到的静默截断。

    满页仅为截断线索：若存在明确合法终止证据则接受，否则保守视为未证完整返回原因码供有限恢复。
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
            if _has_explicit_sdk_eof_evidence(
                result_set, observed_row_count=observed_row_count
            ):
                return None
            return "SDK_NEXT_PAGE_NOT_RECEIVED"
    return None


def _iter_sdk_rows(
    result_set: Any,
    *,
    max_rows: int,
    sdk_page_size: int | None = None,
) -> Iterator[tuple[str, Any]]:
    """S05：流式共用 SDK 行迭代原语，边读边核迭代错误码、行上限与分页终止证据。

    每次产出 (event_kind, payload)：
    - ("ROW", raw_values)
    - ("ROW_READ_FAILED", exc)
    - ("ROW_LIMIT_EXCEEDED", row_count)
    - ("ITERATION_ERROR", error_reason)
    - ("CLOSED", row_count)
    """
    count_read = 0
    while True:
        has_next = bool(result_set.next())
        err_code = _code(result_set)
        if err_code not in (None, "0"):
            yield ("ITERATION_ERROR", f"SDK_ITERATION_ERROR:{err_code}")
            return
        if not has_next:
            closed_err = _verify_sdk_iteration_closed(
                result_set,
                sdk_page_size=sdk_page_size,
                observed_row_count=count_read,
            )
            if closed_err is not None:
                yield ("ITERATION_ERROR", closed_err)
                return
            yield ("CLOSED", count_read)
            return
        if count_read >= max_rows:
            yield ("ROW_LIMIT_EXCEEDED", count_read)
            return
        try:
            raw_row = result_set.get_row_data()
        except Exception as exc:  # noqa: BLE001
            yield ("ROW_READ_FAILED", exc)
            return
        count_read += 1
        yield ("ROW", raw_row)


def _collect_sdk_rows(
    result_set: Any,
    *,
    max_rows: int,
    required_fields: tuple[str, ...] = (),
    sdk_page_size: int | None = None,
) -> tuple[list[str], list[dict[str, str]], bool, str | None]:
    """严格校验字段完整性、迭代错误、行宽匹配及截断检测，复用 _iter_sdk_rows 唯一原语。"""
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
    for event_kind, payload in _iter_sdk_rows(
        result_set,
        max_rows=max_rows,
        sdk_page_size=sdk_page_size,
    ):
        if event_kind == "ROW":
            if not isinstance(payload, (list, tuple)) or len(payload) != len(fields):
                return (fields, rows, False, "SDK_ROW_FIELD_COUNT_MISMATCH")
            rows.append({fields[idx]: str(payload[idx]) for idx in range(len(fields))})
        elif event_kind == "ROW_READ_FAILED":
            return (
                fields,
                rows,
                False,
                f"SDK_ROW_READ_FAILED:{type(payload).__name__}",
            )
        elif event_kind == "ROW_LIMIT_EXCEEDED":
            return (fields, rows, False, "SDK_RESPONSE_TRUNCATED_AT_MAX_ROWS")
        elif event_kind == "ITERATION_ERROR":
            return (fields, rows, False, str(payload))
        elif event_kind == "CLOSED":
            return (fields, rows, True, None)
    return (fields, rows, False, "SDK_ITERATION_INCOMPLETE")
