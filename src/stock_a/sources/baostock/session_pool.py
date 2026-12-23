"""BaoStock 进程级长连接复用与有界多进程并发拉取池。

设计原则：
1. BaoStock Python SDK 使用进程级全局 socket，不支持同进程多线程并发；
   本模块在单个受 PG 额度护栏保护的在线任务内，通过常驻多进程 Worker 池并发拉取。
2. 每个进程（主进程与各 Worker 进程）各自维护一条 BaoStock 长连接，首次请求时登录，
   后续请求直接复用，仅在网络断线/登录态失效/分页异常时关闭重登，进程退出时统一登出。
3. 所有 Worker 进程严禁连接或写入 PG；PG 咨询锁、40,000 日上限事前预扣、实际调用结算、
   verified capture 签发与业务表落库全部由唯一主进程完成。
4. 每个 Worker 严格受分配到的 chunk_budget 硬上限约束，数学上不可能突破主进程事前预扣额度。
"""

from __future__ import annotations

import atexit
from collections.abc import Callable, Mapping
from concurrent.futures import ProcessPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timezone
import importlib
from importlib import metadata as importlib_metadata
import io
import socket
import sys
import threading
import types
from typing import Any

DEFAULT_PARALLEL_WORKERS = 1
MAX_PARALLEL_WORKERS = 1
_PINNED_SDK_VERSION = "0.9.3"
_QUERY_FIELDS = (
    "date,code,open,high,low,close,preclose,volume,amount,adjustflag,"
    "turn,tradestatus,isST"
)
_INDEX_DAILY_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,pctChg"

_SESSION_LOCK = threading.Lock()
_SESSION_STATE: dict[str, Any] = {
    "logged_in": False,
    "sdk_version": None,
    "endpoint": None,
}

_POOL_LOCK = threading.Lock()
_WORKER_POOL: ProcessPoolExecutor | None = None
_WORKER_POOL_SIZE = 0


def _timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def _code(result: Any) -> str:
    return str(getattr(result, "error_code", "UNKNOWN"))


def _error_message(result: Any) -> str:
    return str(getattr(result, "error_msg", ""))


def _price_coordinate(adjustflag: str) -> str:
    return "RAW_UNADJUSTED" if adjustflag == "3" else "FORWARD_ADJUSTED"


def resolve_baostock_parallel_workers(config: Mapping[str, Any] | None) -> int:
    """解析 BaoStock 多进程并发度（默认 6，安全上限 8，支持配置覆盖）。"""
    if isinstance(config, Mapping):
        source_policy = config.get("source_policy")
        if isinstance(source_policy, Mapping):
            bs_policy = source_policy.get("baostock_primary")
            if isinstance(bs_policy, Mapping):
                budget = bs_policy.get("request_budget")
                if isinstance(budget, Mapping):
                    raw = budget.get("max_parallel_workers")
                    if type(raw) is int and raw >= 1:
                        return min(raw, MAX_PARALLEL_WORKERS)
    return DEFAULT_PARALLEL_WORKERS


def is_real_baostock_module(sdk: Any) -> bool:
    """判断加载的 SDK 是否为真实 baostock 模块（排除测试 mock/fake 对象）。"""
    return (
        isinstance(sdk, types.ModuleType) and getattr(sdk, "__name__", "") == "baostock"
    )


def _clear_anonymous_api_key() -> None:
    context = sys.modules.get("baostock.common.context")
    if context is None:
        try:
            context = importlib.import_module("baostock.common.context")
        except ImportError:
            return
    if hasattr(context, "apiKey"):
        delattr(context, "apiKey")


def _close_sdk_socket() -> None:
    context = sys.modules.get("baostock.common.context")
    if context is None:
        return
    try:
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            sock.close()
            try:
                context.default_socket = None
            except Exception:  # noqa: BLE001
                pass
    except (AttributeError, OSError, TypeError):
        pass


def _set_sdk_socket_timeout(timeout_seconds: float) -> None:
    context = sys.modules.get("baostock.common.context")
    if context is None:
        return
    try:
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            sock.settimeout(timeout_seconds)
    except (AttributeError, OSError, TypeError, ValueError):
        pass


def _is_sdk_socket_alive() -> bool:
    context = sys.modules.get("baostock.common.context")
    if context is None:
        return False
    try:
        sock = getattr(context, "default_socket", None)
        if sock is None:
            return False
        fileno_fn = getattr(sock, "fileno", None)
        if callable(fileno_fn) and fileno_fn() == -1:
            return False
        return True
    except (AttributeError, OSError, TypeError):
        return False


def _endpoint_snapshot(*, timeout_seconds: float) -> dict[str, Any]:
    endpoint: dict[str, Any] = {
        "auth_mode": "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
        "timeout_seconds": timeout_seconds,
    }
    try:
        constants = importlib.import_module("baostock.common.contants")
        endpoint["configured_host"] = getattr(constants, "BAOSTOCK_SERVER_IP", None)
        endpoint["configured_port"] = getattr(constants, "BAOSTOCK_SERVER_PORT", None)
    except ImportError:
        pass
    try:
        context = importlib.import_module("baostock.common.context")
        sock = getattr(context, "default_socket", None)
        if sock is not None:
            peer = sock.getpeername()
            if isinstance(peer, tuple) and len(peer) >= 2:
                endpoint["connected_peer_ip"] = peer[0]
                endpoint["connected_peer_port"] = peer[1]
    except (ImportError, AttributeError, OSError, TypeError):
        pass
    return endpoint


def is_transient_session_error(code: str, message: str) -> bool:
    """判断错误码/报错文本是否属于长连接断线或登录态失效（需重建会话）。"""
    code_str = str(code or "").strip()
    if code_str in {"10001001", "10001002", "10001004"}:
        return True
    low = str(message or "").lower()
    return any(
        token in low
        for token in (
            "用户未登录",
            "未登录",
            "网络接收错误",
            "网络",
            "timeout",
            "timed out",
            "connection",
            "reset",
            "broken pipe",
            "eof",
            "socket",
        )
    )


def invalidate_persistent_session() -> None:
    """强制关闭当前进程已失效的 BaoStock 长连接并重置登录状态。"""
    with _SESSION_LOCK:
        _SESSION_STATE["logged_in"] = False
        _SESSION_STATE["endpoint"] = None
        _close_sdk_socket()


def ensure_persistent_login(
    sdk: Any,
    *,
    sdk_version: str | None,
    timeout_seconds: float,
    invoke_login: Callable[[Callable[[], Any]], Any] | None = None,
) -> tuple[str, str, bool, dict[str, Any]]:
    """确保当前进程存在已登录的 BaoStock 长连接；已存活时直接复用不重复登录。

    返回 (login_code, login_message, newly_logged_in, endpoint)。
    """
    with _SESSION_LOCK:
        if _SESSION_STATE["logged_in"] and _is_sdk_socket_alive():
            _set_sdk_socket_timeout(timeout_seconds)
            ep = dict(
                _SESSION_STATE["endpoint"]
                or _endpoint_snapshot(timeout_seconds=timeout_seconds)
            )
            ep["timeout_seconds"] = timeout_seconds
            return ("0", "reused", False, ep)

        _SESSION_STATE["logged_in"] = False
        _SESSION_STATE["endpoint"] = None
        _close_sdk_socket()
        socket.setdefaulttimeout(timeout_seconds)
        _clear_anonymous_api_key()
        output_capture = io.StringIO()
        with redirect_stdout(output_capture), redirect_stderr(output_capture):
            if invoke_login is not None:
                login_res = invoke_login(sdk.login)
            else:
                login_res = sdk.login()
        login_code = _code(login_res)
        login_msg = _error_message(login_res)
        endpoint = _endpoint_snapshot(timeout_seconds=timeout_seconds)
        if login_code == "0":
            _set_sdk_socket_timeout(timeout_seconds)
            _SESSION_STATE["logged_in"] = True
            _SESSION_STATE["sdk_version"] = sdk_version
            _SESSION_STATE["endpoint"] = dict(endpoint)
        else:
            _close_sdk_socket()
        return (login_code, login_msg, True, endpoint)


def shutdown_persistent_session() -> None:
    """进程退出时优雅登出并关闭 BaoStock 长连接（绝不在退出阶段触发新模块导入）。"""
    with _SESSION_LOCK:
        was_logged_in = bool(_SESSION_STATE.get("logged_in"))
        _SESSION_STATE["logged_in"] = False
        _SESSION_STATE["endpoint"] = None
    if was_logged_in:
        sdk = sys.modules.get("baostock")
        if sdk is not None:
            try:
                output_capture = io.StringIO()
                with redirect_stdout(output_capture), redirect_stderr(output_capture):
                    sdk.logout()
            except Exception:  # noqa: BLE001
                pass
        _close_sdk_socket()


def shutdown_baostock_worker_pool() -> None:
    """关闭常驻多进程 Worker 池。"""
    global _WORKER_POOL, _WORKER_POOL_SIZE
    with _POOL_LOCK:
        pool = _WORKER_POOL
        _WORKER_POOL = None
        _WORKER_POOL_SIZE = 0
    if pool is not None:
        try:
            pool.shutdown(wait=False, cancel_futures=True)
        except Exception:  # noqa: BLE001
            pass


def get_baostock_worker_pool(max_workers: int) -> ProcessPoolExecutor:
    """获取或初始化常驻多进程 Worker 池（按需惰性启动并复用）。"""
    global _WORKER_POOL, _WORKER_POOL_SIZE
    size = max(1, min(int(max_workers), MAX_PARALLEL_WORKERS))
    with _POOL_LOCK:
        if _WORKER_POOL is not None and _WORKER_POOL_SIZE == size:
            return _WORKER_POOL
        old_pool = _WORKER_POOL
        _WORKER_POOL = ProcessPoolExecutor(max_workers=size)
        _WORKER_POOL_SIZE = size
    if old_pool is not None:
        try:
            old_pool.shutdown(wait=False, cancel_futures=True)
        except Exception:  # noqa: BLE001
            pass
    return _WORKER_POOL


atexit.register(shutdown_baostock_worker_pool)
atexit.register(shutdown_persistent_session)


def partition_items_round_robin(
    items: tuple[Any, ...], num_chunks: int
) -> list[tuple[Any, ...]]:
    """按轮询均匀切分任务，平衡各 Worker 的代码分布与响应体量。"""
    if not items or num_chunks <= 1:
        return [items] if items else []
    k = min(num_chunks, len(items))
    buckets: list[list[Any]] = [[] for _ in range(k)]
    for idx, item in enumerate(items):
        buckets[idx % k].append(item)
    return [tuple(bucket) for bucket in buckets if bucket]


def _load_real_sdk() -> tuple[Any, str]:
    sdk = importlib.import_module("baostock")
    try:
        sdk_version = str(importlib_metadata.version("baostock"))
    except importlib_metadata.PackageNotFoundError:
        sdk_version = str(getattr(sdk, "__version__", ""))
    if sdk_version != _PINNED_SDK_VERSION:
        raise RuntimeError(f"UNSUPPORTED_BAOSTOCK_SDK:{sdk_version}")
    return sdk, sdk_version


def _collect_worker_rows(
    rs: Any,
    *,
    max_rows: int,
    required_fields: tuple[str, ...],
    sdk_page_size: int | None = None,
) -> tuple[list[str], list[dict[str, str]], bool, str | None]:
    fields = [str(f) for f in (getattr(rs, "fields", None) or ())]
    if len(fields) != len(set(fields)) or not set(required_fields).issubset(fields):
        return (fields, [], False, "RESPONSE_FIELDS_INVALID")
    rows: list[dict[str, str]] = []
    while rs.next():
        if len(rows) >= max_rows:
            return (fields, rows, False, "ROW_LIMIT_EXCEEDED")
        vals = rs.get_row_data()
        if not isinstance(vals, (list, tuple)) or len(vals) != len(fields):
            return (fields, rows, False, "ROW_SCHEMA_LENGTH_MISMATCH")
        rows.append(dict(zip(fields, (str(v) for v in vals), strict=True)))
    if (
        sdk_page_size is not None
        and len(rows) > 0
        and len(rows) % sdk_page_size == 0
        and getattr(rs, "error_code", "0") != "0"
    ):
        return (fields, rows, False, "SDK_NEXT_PAGE_NOT_RECEIVED")
    return (fields, rows, True, None)


def worker_fetch_daily_range_chunk(
    *,
    symbols: tuple[str, ...],
    start_date: str,
    end_date: str,
    adjustflag: str,
    timeout_seconds: float,
    max_rows_per_symbol: int,
    query_fields: str = _QUERY_FIELDS,
) -> dict[str, Any]:
    """Worker 进程函数：在独立长连接上拉取一批证券的日线范围数据（不连 PG）。"""
    started_at = _timestamp()
    start_day = date.fromisoformat(start_date)
    end_day = date.fromisoformat(end_date)
    chunk_budget = len(symbols)
    query_calls = 0
    failed_calls = 0
    session_failures = 0
    login_calls = 0
    rows_by_symbol: dict[str, Any] = {}
    status = "RESPONSE_RECEIVED"
    reason = f"BaoStock{_price_coordinate(adjustflag)}日线范围查询完成"
    error_type: str | None = None
    login_code = "0"
    login_message = ""
    endpoint: dict[str, Any] = {
        "auth_mode": "PUBLIC_ANONYMOUS",
        "configured_host": None,
        "configured_port": None,
        "connected_peer_ip": None,
        "connected_peer_port": None,
    }
    sdk_version: str | None = None
    previous_timeout = socket.getdefaulttimeout()
    try:
        sdk, sdk_version = _load_real_sdk()
        socket.setdefaulttimeout(float(timeout_seconds))
        login_code, login_message, newly_logged_in, endpoint = ensure_persistent_login(
            sdk, sdk_version=sdk_version, timeout_seconds=float(timeout_seconds)
        )
        if newly_logged_in:
            login_calls += 1
        if login_code != "0":
            session_failures += 1
            return {
                "status": "LOGIN_FAILED",
                "sdk_version": sdk_version,
                "login_attempted": True,
                "login_calls": login_calls,
                "login_error_code": login_code,
                "login_error_message": login_message,
                "query_calls": 0,
                "failed_calls": 0,
                "session_failures": session_failures,
                "responses": {},
                "endpoint": endpoint,
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "error_type": None,
                "reason": "BaoStock登录失败；未发起日线查询",
            }

        for symbol in symbols:
            if query_calls >= chunk_budget:
                break
            query_started = _timestamp()
            source_code = f"{symbol[:2].lower()}.{symbol[3:]}"
            try:
                query_calls += 1
                result = sdk.query_history_k_data_plus(
                    source_code,
                    query_fields,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    adjustflag=adjustflag,
                )
                code = _code(result)
                message = _error_message(result)
                # 若复用长连接遇到登录态失效，关闭坏连接以便后续重试时重建，但绝不超 chunk_budget
                if code != "0" and is_transient_session_error(code, message):
                    invalidate_persistent_session()
                    if query_calls < chunk_budget:
                        re_code, re_msg, re_new, re_ep = ensure_persistent_login(
                            sdk,
                            sdk_version=sdk_version,
                            timeout_seconds=float(timeout_seconds),
                        )
                        if re_new:
                            login_calls += 1
                        if re_code == "0":
                            endpoint = re_ep
                            query_calls += 1
                            result = sdk.query_history_k_data_plus(
                                source_code,
                                query_fields,
                                start_date=start_date,
                                end_date=end_date,
                                frequency="d",
                                adjustflag=adjustflag,
                            )
                            code = _code(result)
                            message = _error_message(result)
                        else:
                            session_failures += 1
                            login_code = re_code
                            login_message = re_msg

                fields = tuple(
                    str(value) for value in (getattr(result, "fields", None) or ())
                )
                normalized_rows: list[dict[str, str]] = []
                raw_row_values: list[list[str]] = []
                complete = code == "0"
                local_error: str | None = None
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
                                local_error = local_error or "ROW_BUDGET_EXHAUSTED"
                                break
                            try:
                                values = result.get_row_data()
                            except Exception as error:  # noqa: BLE001
                                complete = False
                                local_error = local_error or (
                                    "ROW_READ_FAILED:" + type(error).__name__
                                )
                                break
                            if isinstance(values, (list, tuple)):
                                raw_values = [str(value) for value in values]
                            else:
                                raw_values = [str(values)]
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
                                if raw_session < start_day or raw_session > end_day:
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
                        if skipped_unadjusted_in_qfq > 0 and matched_qfq_rows == 0:
                            complete = False
                            local_error = local_error or (
                                "RESPONSE_ROW_KEY_OR_COORDINATE_MISMATCH"
                            )
                    except Exception as error:  # noqa: BLE001
                        complete = False
                        local_error = local_error or (
                            "RESPONSE_ITERATION_FAILED:" + type(error).__name__
                        )
                        invalidate_persistent_session()

                if not complete:
                    normalized_rows = []
                    failed_calls += 1
                    if is_transient_session_error(code, message):
                        invalidate_persistent_session()
                rows_by_symbol[symbol] = {
                    "status": "RESPONSE_RECEIVED" if complete else "QUERY_FAILED",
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
                if not complete:
                    status = "QUERY_FAILED"
                    reason = "BaoStock日线响应字段、行键、重复日或范围校验失败"
                    break
            except Exception as error:  # noqa: BLE001
                failed_calls += 1
                invalidate_persistent_session()
                status = "QUERY_FAILED"
                error_type = type(error).__name__
                reason = "BaoStock日线查询异常；异常文本已省略"
                break
    except Exception as error:  # noqa: BLE001
        session_failures += 1
        invalidate_persistent_session()
        status = "SOURCE_UNAVAILABLE"
        error_type = type(error).__name__
        reason = "BaoStock日线来源未能完成登录或响应；异常文本已省略"
    finally:
        socket.setdefaulttimeout(previous_timeout)

    return {
        "status": status,
        "sdk_version": sdk_version,
        "login_attempted": True,
        "login_calls": login_calls,
        "login_error_code": login_code,
        "login_error_message": login_message,
        "query_calls": query_calls,
        "failed_calls": failed_calls,
        "session_failures": session_failures,
        "responses": rows_by_symbol,
        "endpoint": endpoint,
        "request_started_at": started_at,
        "request_completed_at": _timestamp(),
        "error_type": error_type,
        "reason": reason,
    }


def worker_fetch_session_directory_chunk(
    *,
    session_dates: tuple[str, ...],
    timeout_seconds: float,
    max_rows_per_day: int,
) -> dict[str, Any]:
    """Worker 进程函数：在独立长连接上拉取一批交易日的 query_all_stock 名录（不连 PG）。"""
    started_at = _timestamp()
    chunk_budget = len(session_dates)
    query_calls = 0
    failed_calls = 0
    session_failures = 0
    login_calls = 0
    rows_by_session: dict[str, dict[str, Any]] = {}
    status = "RESPONSE_RECEIVED"
    reason: str | None = None
    sdk_version: str | None = None
    previous_timeout = socket.getdefaulttimeout()
    try:
        sdk, sdk_version = _load_real_sdk()
        socket.setdefaulttimeout(float(timeout_seconds))
        login_code, login_msg, newly_logged_in, _ = ensure_persistent_login(
            sdk, sdk_version=sdk_version, timeout_seconds=float(timeout_seconds)
        )
        if newly_logged_in:
            login_calls += 1
        if login_code != "0":
            session_failures += 1
            return {
                "status": "LOGIN_FAILED",
                "complete": False,
                "sdk_version": sdk_version,
                "login_calls": login_calls,
                "query_calls": 0,
                "failed_calls": 0,
                "session_failures": session_failures,
                "sessions": {},
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "reason": login_msg,
            }
        sdk_page_size = importlib.import_module(
            "baostock.common.contants"
        ).BAOSTOCK_PER_PAGE_COUNT
        for day_text in session_dates:
            if query_calls >= chunk_budget:
                break
            day_started = _timestamp()
            try:
                query_calls += 1
                rs = sdk.query_all_stock(day=day_text)
                code = _code(rs)
                err_msg = _error_message(rs)
                if code != "0" and is_transient_session_error(code, err_msg):
                    invalidate_persistent_session()
                    if query_calls < chunk_budget:
                        re_code, _, re_new, _ = ensure_persistent_login(
                            sdk,
                            sdk_version=sdk_version,
                            timeout_seconds=float(timeout_seconds),
                        )
                        if re_new:
                            login_calls += 1
                        if re_code == "0":
                            query_calls += 1
                            rs = sdk.query_all_stock(day=day_text)
                            code = _code(rs)
                            err_msg = _error_message(rs)
                        else:
                            session_failures += 1
                if code != "0":
                    failed_calls += 1
                    if is_transient_session_error(code, err_msg):
                        invalidate_persistent_session()
                    status = "QUERY_FAILED"
                    reason = err_msg
                    break
                fields, rows, complete, err_reason = _collect_worker_rows(
                    rs,
                    max_rows=max_rows_per_day,
                    required_fields=("code", "tradeStatus", "code_name"),
                    sdk_page_size=sdk_page_size,
                )
                if not complete:
                    failed_calls += 1
                    if err_reason == "SDK_NEXT_PAGE_NOT_RECEIVED":
                        invalidate_persistent_session()
                    status = "RESPONSE_INCOMPLETE"
                    reason = f"{day_text}:{err_reason}"
                    break
                rows_by_session[day_text] = {
                    "fields": fields,
                    "rows": rows,
                    "request_started_at": day_started,
                    "request_completed_at": _timestamp(),
                }
            except Exception as error:  # noqa: BLE001
                failed_calls += 1
                invalidate_persistent_session()
                status = "QUERY_FAILED"
                reason = f"{day_text}:{type(error).__name__}"
                break
    except Exception as error:  # noqa: BLE001
        session_failures += 1
        invalidate_persistent_session()
        status = "SOURCE_UNAVAILABLE"
        reason = type(error).__name__
    finally:
        socket.setdefaulttimeout(previous_timeout)

    return {
        "status": status,
        "complete": status == "RESPONSE_RECEIVED"
        and len(rows_by_session) == len(session_dates),
        "sdk_version": sdk_version,
        "login_calls": login_calls,
        "query_calls": query_calls,
        "failed_calls": failed_calls,
        "session_failures": session_failures,
        "sessions": rows_by_session,
        "request_started_at": started_at,
        "request_completed_at": _timestamp(),
        "reason": reason,
    }


def worker_fetch_index_daily_chunk(
    *,
    symbols: tuple[str, ...],
    start_date: str,
    end_date: str,
    timeout_seconds: float,
    max_rows_per_symbol: int,
) -> dict[str, Any]:
    """Worker 进程函数：在独立长连接上拉取一批参考指数日线数据（不连 PG）。"""
    started_at = _timestamp()
    chunk_budget = len(symbols)
    query_calls = 0
    failed_calls = 0
    session_failures = 0
    login_calls = 0
    by_symbol: dict[str, dict[str, Any]] = {}
    status = "RESPONSE_RECEIVED"
    reason: str | None = None
    sdk_version: str | None = None
    previous_timeout = socket.getdefaulttimeout()
    try:
        sdk, sdk_version = _load_real_sdk()
        socket.setdefaulttimeout(float(timeout_seconds))
        login_code, login_msg, newly_logged_in, _ = ensure_persistent_login(
            sdk, sdk_version=sdk_version, timeout_seconds=float(timeout_seconds)
        )
        if newly_logged_in:
            login_calls += 1
        if login_code != "0":
            session_failures += 1
            return {
                "status": "LOGIN_FAILED",
                "complete": False,
                "sdk_version": sdk_version,
                "login_calls": login_calls,
                "query_calls": 0,
                "failed_calls": 0,
                "session_failures": session_failures,
                "by_symbol": {},
                "request_started_at": started_at,
                "request_completed_at": _timestamp(),
                "reason": login_msg,
            }
        for sym in symbols:
            if query_calls >= chunk_budget:
                break
            sym_started = _timestamp()
            source_code = f"{sym[:2].lower()}.{sym[3:]}"
            try:
                query_calls += 1
                rs = sdk.query_history_k_data_plus(
                    source_code,
                    _INDEX_DAILY_FIELDS,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    adjustflag="3",
                )
                code = _code(rs)
                err_msg = _error_message(rs)
                if code != "0" and is_transient_session_error(code, err_msg):
                    invalidate_persistent_session()
                    if query_calls < chunk_budget:
                        re_code, _, re_new, _ = ensure_persistent_login(
                            sdk,
                            sdk_version=sdk_version,
                            timeout_seconds=float(timeout_seconds),
                        )
                        if re_new:
                            login_calls += 1
                        if re_code == "0":
                            query_calls += 1
                            rs = sdk.query_history_k_data_plus(
                                source_code,
                                _INDEX_DAILY_FIELDS,
                                start_date=start_date,
                                end_date=end_date,
                                frequency="d",
                                adjustflag="3",
                            )
                            code = _code(rs)
                            err_msg = _error_message(rs)
                        else:
                            session_failures += 1
                if code != "0":
                    failed_calls += 1
                    if is_transient_session_error(code, err_msg):
                        invalidate_persistent_session()
                    status = "QUERY_FAILED"
                    reason = err_msg
                    break
                fields, rows, complete, err_reason = _collect_worker_rows(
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
                )
                if not complete:
                    failed_calls += 1
                    status = "RESPONSE_INCOMPLETE"
                    reason = f"{sym}:{err_reason}"
                    break
                by_symbol[sym] = {
                    "fields": fields,
                    "rows": rows,
                    "request_started_at": sym_started,
                    "request_completed_at": _timestamp(),
                }
            except Exception as error:  # noqa: BLE001
                failed_calls += 1
                invalidate_persistent_session()
                status = "QUERY_FAILED"
                reason = f"{sym}:{type(error).__name__}"
                break
    except Exception as error:  # noqa: BLE001
        session_failures += 1
        invalidate_persistent_session()
        status = "SOURCE_UNAVAILABLE"
        reason = type(error).__name__
    finally:
        socket.setdefaulttimeout(previous_timeout)

    return {
        "status": status,
        "complete": status == "RESPONSE_RECEIVED" and len(by_symbol) == len(symbols),
        "sdk_version": sdk_version,
        "login_calls": login_calls,
        "query_calls": query_calls,
        "failed_calls": failed_calls,
        "session_failures": session_failures,
        "by_symbol": by_symbol,
        "request_started_at": started_at,
        "request_completed_at": _timestamp(),
        "reason": reason,
    }
