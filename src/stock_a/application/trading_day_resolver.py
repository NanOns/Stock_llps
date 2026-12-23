"""常驻动态交易日解析与 BaoStock 个股最新可用日期探测。

权威口径：
- 盘后默认时间门槛为北京时间 18:30（为 BaoStock 官方盘后数据入库留足缓冲）；
- 交易日 18:30 前时钟口径回落到上一官方交易日，18:30 后推进到当日，非交易日回落到最近官方交易日；
- 支持使用高流动性代表股（默认动态解析「工商银行」，或取库内活跃主板股）双坐标（adjustflag=3 未复权 + adjustflag=2 前复权）
  轻量探测 BaoStock 实际最新可用交易日，带短期内存缓存与超时/异常安全降级到 18:30 时钟口径。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
import io
import os
import socket
import threading
import time
from typing import Any
from zoneinfo import ZoneInfo

from stock_a.research.entry import _load_calendar

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
BAOSTOCK_READY_HOUR = 18
BAOSTOCK_READY_MINUTE = 30
BAOSTOCK_READY_TIME_TEXT = f"{BAOSTOCK_READY_HOUR:02d}:{BAOSTOCK_READY_MINUTE:02d}"
DEFAULT_PROBE_SYMBOL_NAME = "工商银行"
DEFAULT_PROBE_CACHE_TTL_SECONDS = 300.0
DEFAULT_PROBE_FAIL_TTL_SECONDS = 120.0
DEFAULT_PROBE_RISK_CONTROL_TTL_SECONDS = 1800.0
DEFAULT_PROBE_TIMEOUT_SECONDS = 8.0

_PROBE_CACHE_LOCK = threading.Lock()
_PROBE_CACHE: dict[str, dict[str, Any]] = {}
_RISK_CONTROL_BLOCK_STATE: dict[str, Any] | None = None
_BAOSTOCK_PROBE_EXEC_LOCK = threading.Lock()
_RESOLVED_PROBE_SYMBOL_LOCK = threading.Lock()
_RESOLVED_PROBE_SYMBOL_CACHE: tuple[str, str] | None = None


def _is_baostock_risk_control_10001011(error_code: Any, error_message: Any) -> bool:
    code_u = str(error_code or "").upper()
    msg = str(error_message or "")
    return "10001011" in code_u or "10001011" in msg or "黑名单" in msg


def _parse_valid_dates(raw_items: Any, valid_sessions_set: set[date]) -> set[date]:
    result: set[date] = set()
    if not isinstance(raw_items, (list, tuple, set)):
        return result
    for item in raw_items:
        parsed: date | None = None
        if isinstance(item, date) and not isinstance(item, datetime):
            parsed = item
        elif isinstance(item, str):
            try:
                parsed = date.fromisoformat(item.strip())
            except ValueError:
                parsed = None
        if parsed is not None and parsed in valid_sessions_set:
            result.add(parsed)
    return result


def resolve_probe_symbol_from_pg_or_env(
    config: Mapping[str, Any] | None = None,
    *,
    preferred_name: str = DEFAULT_PROBE_SYMBOL_NAME,
) -> tuple[str | None, str]:
    """动态解析用于 BaoStock 最新交易日探测的代表股代码与名称（严禁硬编码固定证券代码）。

    优先级：
    1. 环境变量 STOCK_A_BAOSTOCK_PROBE_SYMBOL；
    2. 从 PG stock.source_baostock_stock_basic 动态查询名称匹配 preferred_name（默认工商银行）的活跃股票；
    3. 退回 PG 中首只活跃主板股票（若尚未初始化则返回 None，由调用方按名称动态向 BaoStock 解析或回退 18:30 时钟）。
    """
    global _RESOLVED_PROBE_SYMBOL_CACHE
    env_sym = str(os.environ.get("STOCK_A_BAOSTOCK_PROBE_SYMBOL") or "").strip().upper()
    if env_sym:
        return env_sym, env_sym
    with _RESOLVED_PROBE_SYMBOL_LOCK:
        if _RESOLVED_PROBE_SYMBOL_CACHE is not None:
            return _RESOLVED_PROBE_SYMBOL_CACHE
    if isinstance(config, Mapping) and "postgresql" in config:
        try:
            from stock_a.storage.postgres import source_raw

            with source_raw._transaction(
                config, write=False, statement_timeout_ms=5000
            ) as (_c, cur, _s):
                cur.execute(
                    """SELECT source_symbol, code_name
                       FROM stock.source_baostock_stock_basic
                       WHERE code_name = %s
                       ORDER BY id DESC
                       LIMIT 1""",
                    (preferred_name,),
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        """SELECT source_symbol, code_name
                           FROM stock.source_baostock_stock_basic
                           WHERE status = '1' AND type = '1'
                             AND code_name NOT LIKE '%%ST%%'
                           ORDER BY source_symbol
                           LIMIT 1"""
                    )
                    row = cur.fetchone()
                if row and row[0]:
                    resolved = (str(row[0]).upper(), str(row[1] or preferred_name))
                    with _RESOLVED_PROBE_SYMBOL_LOCK:
                        _RESOLVED_PROBE_SYMBOL_CACHE = resolved
                    return resolved
        except Exception:  # noqa: BLE001
            pass
    return None, preferred_name


def current_shanghai_datetime() -> datetime:
    """返回当前北京时间（Asia/Shanghai）。"""
    return datetime.now(SHANGHAI_TZ)


def clear_baostock_probe_cache() -> None:
    """清空进程内个股探测缓存与风控暂停记录（供测试或显式刷新使用）。"""
    global _RISK_CONTROL_BLOCK_STATE
    with _PROBE_CACHE_LOCK:
        _PROBE_CACHE.clear()
        _RISK_CONTROL_BLOCK_STATE = None


def record_baostock_risk_control_block(
    *,
    now_shanghai: datetime | None = None,
    probe_symbol: str | None = None,
    probe_symbol_name: str | None = None,
    error_message: str | None = None,
    ttl_seconds: float | None = None,
) -> dict[str, Any]:
    """统一记录进程内 BaoStock 10001011 风控黑名单暂停态（正式生产与代表股探测共用同一口径）。"""
    global _RISK_CONTROL_BLOCK_STATE
    now_dt = now_shanghai or current_shanghai_datetime()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=SHANGHAI_TZ)
    else:
        now_dt = now_dt.astimezone(SHANGHAI_TZ)
    today_iso = now_dt.date().isoformat()
    now_mono = time.monotonic()
    ttl = (
        max(300.0, float(ttl_seconds))
        if ttl_seconds is not None
        else max(300.0, float(DEFAULT_PROBE_RISK_CONTROL_TTL_SECONDS))
    )
    msg = (
        str(error_message).strip()
        if isinstance(error_message, str) and error_message.strip()
        else "BaoStock 触发风控黑名单限制（10001011），已立即长停保护；请勿短时间重复请求，建议间隔数小时或次日再试。"
    )
    payload = {
        "status": "BLOCKED_RISK_CONTROL",
        "probe_symbol": (
            probe_symbol.upper()
            if isinstance(probe_symbol, str) and probe_symbol.strip()
            else None
        ),
        "probe_symbol_name": probe_symbol_name or DEFAULT_PROBE_SYMBOL_NAME,
        "probed_session": None,
        "raw_latest_session": None,
        "qfq_latest_session": None,
        "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
        "error_message": msg,
        "probed_at": now_dt.isoformat(),
        "cached": False,
    }
    with _PROBE_CACHE_LOCK:
        _RISK_CONTROL_BLOCK_STATE = {
            "date_iso": today_iso,
            "expires_at": now_mono + ttl,
            "payload": dict(payload),
        }
        if payload["probe_symbol"]:
            _PROBE_CACHE[f"{payload['probe_symbol']}::{today_iso}"] = {
                "expires_at": now_mono + ttl,
                "payload": dict(payload),
            }
    return payload


def _load_sessions_through(target: date) -> tuple[date, ...]:
    """加载截止到 target（含）之前的全部官方交易日（支持周末与节假日自然日）。"""
    from importlib.resources import files
    from stock_a.research.entry_context.sessions import (
        _CALENDAR_RESOURCE_PATTERN,
        _calendar_payload,
    )

    calendar_package = files("stock_a.research.calendars")
    resources: dict[int, str] = {}
    for item in calendar_package.iterdir():
        match = _CALENDAR_RESOURCE_PATTERN.fullmatch(item.name)
        if match:
            resources[int(match.group(1))] = item.name
    years = sorted(y for y in resources if y <= target.year)
    all_sessions: list[date] = []
    for yr in years:
        _payload, yr_sessions = _calendar_payload(resources[yr], yr)
        for d in yr_sessions:
            if d <= target:
                all_sessions.append(d)
    return tuple(all_sessions)


def resolve_clock_latest_session(
    *,
    now_shanghai: datetime | None = None,
    ready_hour: int = BAOSTOCK_READY_HOUR,
    ready_minute: int = BAOSTOCK_READY_MINUTE,
) -> dict[str, Any]:
    """按北京时间与官方交易日历计算 18:30 门槛下的最新可用交易日。"""
    now_dt = now_shanghai or current_shanghai_datetime()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=SHANGHAI_TZ)
    else:
        now_dt = now_dt.astimezone(SHANGHAI_TZ)
    today = now_dt.date()
    sessions = _load_sessions_through(today)
    if not sessions:
        raise ValueError(f"官方交易日历在 {today.isoformat()} 之前没有有效交易日")

    is_trading_day = sessions[-1] == today
    before_ready_cutoff = (now_dt.hour, now_dt.minute) < (ready_hour, ready_minute)

    if is_trading_day and before_ready_cutoff:
        if len(sessions) >= 2:
            clock_session = sessions[-2]
            adjusted = True
            reason = (
                f"当前为交易日 {today.isoformat()} {now_dt.strftime('%H:%M')}，"
                f"早于 BaoStock 盘后缓冲门槛 {ready_hour:02d}:{ready_minute:02d}，"
                f"默认回落至上一交易日 {clock_session.isoformat()}。"
            )
        else:
            clock_session = sessions[-1]
            adjusted = False
            reason = f"当前日历仅含单日 {clock_session.isoformat()}。"
    elif is_trading_day:
        clock_session = today
        adjusted = False
        reason = (
            f"当前为交易日 {today.isoformat()} {now_dt.strftime('%H:%M')}，"
            f"已过 {ready_hour:02d}:{ready_minute:02d} 缓冲门槛。"
        )
    else:
        clock_session = sessions[-1]
        adjusted = True
        reason = (
            f"今日 {today.isoformat()} 为非交易日（休市），"
            f"自动回落至最近官方交易日 {clock_session.isoformat()}。"
        )

    return {
        "today": today,
        "now_shanghai": now_dt,
        "is_trading_day": is_trading_day,
        "before_ready_cutoff": before_ready_cutoff,
        "clock_session": clock_session,
        "calendar_latest_session": sessions[-1],
        "intraday_cutoff_adjusted": adjusted,
        "reason": reason,
        "sessions_through_today": sessions,
    }


def resolve_qfq_observation_session(
    *,
    now_shanghai: datetime | None = None,
    ready_hour: int = BAOSTOCK_READY_HOUR,
    ready_minute: int = BAOSTOCK_READY_MINUTE,
) -> date:
    """返回前复权（QFQ2）本地缓存应锚定的观察交易日（18:30 为界）。

    周五 18:30 后至下周一 18:30 前（含整个周末与节假日）均统一锚定到最近已可用交易日，
    避免自然日跨 00:00 触发无效的 QFQ2 缓存失效。
    """
    info = resolve_clock_latest_session(
        now_shanghai=now_shanghai,
        ready_hour=ready_hour,
        ready_minute=ready_minute,
    )
    return info["clock_session"]


def _to_baostock_code(symbol: str) -> str:
    text = str(symbol or "").strip().upper()
    if "." in text:
        ex, code = text.split(".", 1)
        return f"{ex.lower()}.{code}"
    return text.lower()


def _default_baostock_symbol_probe(
    symbol: str,
    *,
    start_date: date,
    end_date: date,
    timeout_seconds: float,
    config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """经统一 BaoStock 串行锁与日配额护栏轻量查询代表股未复权（adjustflag=3）可用交易日集合（S06 已退出 adjustflag=2 探测）。"""
    if not isinstance(config, Mapping) or "postgresql" not in config:
        return {
            "ok": False,
            "error_code": "BAOSTOCK_ONLINE_GUARD_CONFIG_REQUIRED",
            "error_message": "缺少 BaoStock 预算与串行锁配置，拒绝绕过护栏直接探测。",
        }

    from stock_a.sources.baostock.client import _run_with_baostock_guard
    from stock_a.storage.postgres.baostock_quota import BaoStockQuotaError

    bs_code = _to_baostock_code(symbol)
    start_str = start_date.isoformat()
    end_str = end_date.isoformat()

    def _run_guarded_probe(request_sdk_call: Callable[..., Any]) -> dict[str, Any]:
        import baostock as bs

        old_timeout = socket.getdefaulttimeout()
        socket.setdefaulttimeout(float(timeout_seconds))
        buf = io.StringIO()
        logged_in = False
        try:

            def _do_login() -> Any:
                with redirect_stdout(buf), redirect_stderr(buf):
                    return bs.login()

            lg = request_sdk_call(_do_login, quota_counted=False)
            if getattr(lg, "error_code", None) != "0":
                return {
                    "ok": False,
                    "status": "LOGIN_FAILED",
                    "complete": False,
                    "login_attempted": True,
                    "error_code": str(getattr(lg, "error_code", "LOGIN_FAILED")),
                    "error_message": str(getattr(lg, "error_msg", "BaoStock 登录失败")),
                }
            logged_in = True

            coord_dates: dict[str, list[date]] = {}
            for coord_key, flag in (("RAW_UNADJUSTED", "3"),):

                def _do_query(adj_flag: str = flag) -> Any:
                    with redirect_stdout(buf), redirect_stderr(buf):
                        return bs.query_history_k_data_plus(
                            bs_code,
                            "date,tradestatus",
                            start_date=start_str,
                            end_date=end_str,
                            frequency="d",
                            adjustflag=adj_flag,
                        )

                rs = request_sdk_call(_do_query, quota_counted=True)
                if getattr(rs, "error_code", None) != "0":
                    return {
                        "ok": False,
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "login_attempted": True,
                        "failed_calls": 1,
                        "error_code": str(getattr(rs, "error_code", "QUERY_FAILED")),
                        "error_message": (
                            f"查询 {symbol} ({coord_key}) 失败："
                            f"{getattr(rs, 'error_msg', '未知错误')}"
                        ),
                    }
                dates_found: list[date] = []
                while rs.next():
                    row = rs.get_row_data()
                    if not row:
                        continue
                    raw_d = str(row[0] or "").strip()
                    try:
                        dates_found.append(date.fromisoformat(raw_d))
                    except ValueError:
                        continue
                coord_dates[coord_key] = sorted(set(dates_found))

            raw_dates = coord_dates.get("RAW_UNADJUSTED", [])
            factor_ready_verified = False
            factor_ready_dates: list[date] = []
            factor_ready_evidence = "NOT_PROBED"
            if end_date in raw_dates and hasattr(bs, "query_daily_adjust_factor"):

                def _do_daily_factor_probe() -> Any:
                    with redirect_stdout(buf), redirect_stderr(buf):
                        return bs.query_daily_adjust_factor(date=end_str)

                rs_f = request_sdk_call(_do_daily_factor_probe, quota_counted=True)
                f_ec = str(getattr(rs_f, "error_code", "") or "")
                f_em = str(getattr(rs_f, "error_msg", "") or "")
                if f_ec != "0":
                    return {
                        "ok": False,
                        "status": "QUERY_FAILED",
                        "complete": False,
                        "login_attempted": True,
                        "failed_calls": 1,
                        "error_code": f_ec or "FACTOR_PROBE_FAILED",
                        "error_message": f"按日复权因子探针({end_str})失败：{f_em or '未知错误'}",
                    }
                f_fields = tuple(getattr(rs_f, "fields", None) or ())
                f_rows: list[list[str]] = []
                while rs_f.next():
                    r_val = rs_f.get_row_data()
                    if r_val:
                        f_rows.append([str(c) for c in r_val])
                if f_rows:
                    from stock_a.sources.baostock.adjust_factors import (
                        BaoAdjustFactorError,
                        normalize_daily_adjust_factor_rows,
                    )

                    try:
                        parsed_probe = normalize_daily_adjust_factor_rows(
                            f_fields, f_rows, session_date=end_date
                        )
                        if int(parsed_probe.get("total_row_count") or 0) > 0:
                            factor_ready_verified = True
                            factor_ready_dates = [end_date]
                            factor_ready_evidence = "DAILY_FACTOR_NON_EMPTY_VERIFIED"
                    except BaoAdjustFactorError:
                        factor_ready_verified = False
                        factor_ready_evidence = "DAILY_FACTOR_CONTRACT_INVALID"
                else:
                    factor_ready_verified = False
                    factor_ready_evidence = "DAILY_FACTOR_EMPTY_UNPROVEN"

            return {
                "ok": True,
                "status": "RESPONSE_RECEIVED",
                "complete": True,
                "login_attempted": True,
                "raw_dates": raw_dates,
                "raw_latest_date": max(raw_dates) if raw_dates else None,
                "qfq_probe_mode": "LOCAL_FROM_RAW_AND_FACTOR",
                "factor_ready_verified": factor_ready_verified,
                "factor_ready_dates": factor_ready_dates,
                "factor_ready_evidence": factor_ready_evidence,
            }
        except BaoStockQuotaError:
            raise
        except Exception as exc:  # noqa: BLE001
            return {
                "ok": False,
                "status": "SDK_ERROR",
                "complete": False,
                "login_attempted": True,
                "error_code": type(exc).__name__,
                "error_message": str(exc),
            }
        finally:
            if logged_in:
                try:
                    with redirect_stdout(buf), redirect_stderr(buf):
                        bs.logout()
                except Exception:  # noqa: BLE001
                    pass
            socket.setdefaulttimeout(old_timeout)

    if not _BAOSTOCK_PROBE_EXEC_LOCK.acquire(blocking=False):
        return {
            "ok": False,
            "error_code": "BAOSTOCK_PROBE_CONCURRENT_BLOCKED",
            "error_message": "已有进行中的代表股探测请求，跳过并发探测以免干扰会话。",
        }
    try:
        return _run_with_baostock_guard(
            config=config,
            planned_calls=2,
            api_name="query_history_k_data_plus_probe",
            injected_transport=False,
            enforce_quota=True,
            action=_run_guarded_probe,
        )
    except BaoStockQuotaError as exc:
        return {
            "ok": False,
            "error_code": exc.code,
            "error_message": exc.message,
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False,
            "error_code": type(exc).__name__,
            "error_message": str(exc),
        }
    finally:
        _BAOSTOCK_PROBE_EXEC_LOCK.release()


def probe_baostock_latest_available_session(
    *,
    config: Mapping[str, Any] | None = None,
    probe_symbol: str | None = None,
    probe_symbol_name: str | None = None,
    now_shanghai: datetime | None = None,
    force_refresh: bool = False,
    cache_ttl_seconds: float = DEFAULT_PROBE_CACHE_TTL_SECONDS,
    fail_ttl_seconds: float = DEFAULT_PROBE_FAIL_TTL_SECONDS,
    timeout_seconds: float = DEFAULT_PROBE_TIMEOUT_SECONDS,
    sdk_probe_fn: Callable[..., Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """探测 BaoStock 上代表股（默认动态解析工商银行）双坐标均已就绪的最新官方交易日。"""
    clock = resolve_clock_latest_session(now_shanghai=now_shanghai)
    today: date = clock["today"]
    valid_sessions_set = set(clock["sessions_through_today"])
    resolved_sym = (
        probe_symbol.upper()
        if isinstance(probe_symbol, str) and probe_symbol.strip()
        else None
    )
    resolved_name = probe_symbol_name or DEFAULT_PROBE_SYMBOL_NAME
    if resolved_sym is None:
        resolved_sym, resolved_name = resolve_probe_symbol_from_pg_or_env(config)
    if resolved_sym is None:
        return {
            "status": "NO_PROBE_SYMBOL",
            "probe_symbol": None,
            "probe_symbol_name": resolved_name,
            "probed_session": None,
            "raw_latest_session": None,
            "qfq_latest_session": None,
            "error_code": "PROBE_SYMBOL_UNRESOLVED",
            "error_message": "尚未初始化主资料表，无法动态解析代表股代码，回退至 18:30 时钟口径。",
            "probed_at": clock["now_shanghai"].isoformat(),
            "cached": False,
        }
    cache_key = f"{resolved_sym}::{today.isoformat()}"
    now_mono = time.monotonic()

    if not force_refresh and sdk_probe_fn is None:
        with _PROBE_CACHE_LOCK:
            if (
                _RISK_CONTROL_BLOCK_STATE is not None
                and _RISK_CONTROL_BLOCK_STATE.get("date_iso") == today.isoformat()
                and now_mono < float(_RISK_CONTROL_BLOCK_STATE.get("expires_at", 0.0))
            ):
                result = dict(_RISK_CONTROL_BLOCK_STATE["payload"])
                result["probe_symbol"] = result.get("probe_symbol") or resolved_sym
                result["probe_symbol_name"] = (
                    result.get("probe_symbol_name") or resolved_name
                )
                result["cached"] = True
                return result
            cached = _PROBE_CACHE.get(cache_key)
            if cached is not None and now_mono < float(cached.get("expires_at", 0.0)):
                result = dict(cached["payload"])
                result["cached"] = True
                return result

    start_date = today - timedelta(days=20)
    if sdk_probe_fn is not None:
        raw_res = sdk_probe_fn(
            resolved_sym,
            start_date=start_date,
            end_date=today,
            timeout_seconds=timeout_seconds,
        )
    else:
        raw_res = _default_baostock_symbol_probe(
            resolved_sym,
            start_date=start_date,
            end_date=today,
            timeout_seconds=timeout_seconds,
            config=config,
        )
    probed_at_iso = clock["now_shanghai"].isoformat()

    if not isinstance(raw_res, Mapping) or not raw_res.get("ok"):
        err_code = (
            str(raw_res.get("error_code") or "PROBE_FAILED")
            if isinstance(raw_res, Mapping)
            else "PROBE_FAILED"
        )
        err_msg = (
            str(raw_res.get("error_message") or "BaoStock 个股探测失败")
            if isinstance(raw_res, Mapping)
            else "BaoStock 个股探测返回异常"
        )
        is_blacklist = _is_baostock_risk_control_10001011(err_code, err_msg)
        payload = {
            "status": "BLOCKED_RISK_CONTROL" if is_blacklist else "FAILED",
            "probe_symbol": resolved_sym,
            "probe_symbol_name": resolved_name,
            "probed_session": None,
            "raw_latest_session": None,
            "qfq_latest_session": None,
            "error_code": (
                "BAOSTOCK_IP_BLACKLIST_10001011" if is_blacklist else err_code
            ),
            "error_message": (
                "BaoStock 触发风控黑名单限制（10001011），已停止自动探测与下载；请勿短时间重复请求。"
                if is_blacklist
                else err_msg
            ),
            "probed_at": probed_at_iso,
            "cached": False,
        }
        if is_blacklist:
            payload = record_baostock_risk_control_block(
                now_shanghai=clock["now_shanghai"],
                probe_symbol=resolved_sym,
                probe_symbol_name=resolved_name,
                error_message="BaoStock 触发风控黑名单限制（10001011），已立即长停保护；请勿短时间重复请求，建议间隔数小时或次日再试。",
            )
            return payload
        ttl = max(10.0, float(fail_ttl_seconds))
        if sdk_probe_fn is None:
            with _PROBE_CACHE_LOCK:
                _PROBE_CACHE[cache_key] = {
                    "expires_at": now_mono + ttl,
                    "payload": dict(payload),
                }
        return payload

    has_date_sets = ("raw_dates" in raw_res) and ("qfq_dates" in raw_res)
    factor_ready_verified = True
    waiting_for_factor_ready = False
    factor_readiness_basis = "DUAL_COORDINATE_DATES"
    if has_date_sets:
        raw_set = _parse_valid_dates(raw_res.get("raw_dates"), valid_sessions_set)
        qfq_set = _parse_valid_dates(raw_res.get("qfq_dates"), valid_sessions_set)
        joint_set = raw_set & qfq_set
        raw_valid = max(raw_set) if raw_set else None
        qfq_valid = max(qfq_set) if qfq_set else None
        joint_date = max(joint_set) if joint_set else None
    elif "raw_dates" in raw_res:
        # S07-2 / S08：RAW3 就绪不等于官方复权因子与本地 QFQ 就绪！
        # - 当日（== today）若已实测证明官方因子就绪（如 18:00:32 / 18:10 实测非空合法按日清单），直接放行并标 PROVEN；
        # - 当日未实测且早于 18:30 门槛：回落至 < today 并等待，绝不凭 17:30 RAW 冒充就绪；
        # - 当日未实测但已过 18:30 门槛：按时钟估计放行，但如实标 factor_ready_verified=False（不将时钟估计伪装成实测证明）。
        raw_set = _parse_valid_dates(raw_res.get("raw_dates"), valid_sessions_set)
        raw_valid = max(raw_set) if raw_set else None
        explicit_factor_dates = _parse_valid_dates(
            raw_res.get("factor_ready_dates"), valid_sessions_set
        )
        explicit_factor_ok = bool(raw_res.get("factor_ready_verified")) or (
            today in explicit_factor_dates
        )
        if raw_valid is None:
            qfq_valid = None
            joint_date = None
            factor_ready_verified = False
            factor_readiness_basis = "NO_RAW_DATA"
        elif clock["is_trading_day"] and raw_valid == today:
            if explicit_factor_ok:
                qfq_valid = raw_valid
                joint_date = raw_valid
                factor_ready_verified = True
                factor_readiness_basis = "PROVEN_BY_OFFICIAL_FACTOR"
            elif clock["before_ready_cutoff"]:
                prior_ready = {d for d in raw_set if d < today}
                qfq_valid = max(prior_ready) if prior_ready else None
                joint_date = qfq_valid
                factor_ready_verified = False
                waiting_for_factor_ready = True
                factor_readiness_basis = "WAITING_BEFORE_CLOCK_THRESHOLD"
            else:
                qfq_valid = raw_valid
                joint_date = raw_valid
                factor_ready_verified = False
                factor_readiness_basis = "CLOCK_THRESHOLD_ESTIMATE_ONLY"
        else:
            qfq_valid = raw_valid
            joint_date = raw_valid
            factor_ready_verified = True
            factor_readiness_basis = "HISTORICAL_SESSION_STABLE"
    else:
        raw_d = raw_res.get("raw_latest_date")
        qfq_d = raw_res.get("qfq_latest_date")
        if isinstance(raw_d, str):
            try:
                raw_d = date.fromisoformat(raw_d)
            except ValueError:
                raw_d = None
        if isinstance(qfq_d, str):
            try:
                qfq_d = date.fromisoformat(qfq_d)
            except ValueError:
                qfq_d = None
        raw_valid = (
            raw_d if isinstance(raw_d, date) and raw_d in valid_sessions_set else None
        )
        if (
            qfq_d is None
            and raw_res.get("qfq_probe_mode") == "LOCAL_FROM_RAW_AND_FACTOR"
        ):
            explicit_factor_ok = bool(raw_res.get("factor_ready_verified"))
            if raw_valid is not None and clock["is_trading_day"] and raw_valid == today:
                if explicit_factor_ok:
                    qfq_valid = raw_valid
                    joint_date = raw_valid
                    factor_ready_verified = True
                    factor_readiness_basis = "PROVEN_BY_OFFICIAL_FACTOR"
                elif clock["before_ready_cutoff"]:
                    qfq_valid = None
                    joint_date = None
                    factor_ready_verified = False
                    waiting_for_factor_ready = True
                    factor_readiness_basis = "WAITING_BEFORE_CLOCK_THRESHOLD"
                else:
                    qfq_valid = raw_valid
                    joint_date = raw_valid
                    factor_ready_verified = False
                    factor_readiness_basis = "CLOCK_THRESHOLD_ESTIMATE_ONLY"
            else:
                qfq_valid = raw_valid
                joint_date = raw_valid
                factor_ready_verified = raw_valid is not None
                factor_readiness_basis = (
                    "HISTORICAL_SESSION_STABLE"
                    if raw_valid is not None
                    else "NO_RAW_DATA"
                )
        else:
            qfq_valid = (
                qfq_d
                if isinstance(qfq_d, date) and qfq_d in valid_sessions_set
                else None
            )
            # 未提供双坐标日期集合时，仅当二者最新合法日期一致方可确认实际交集，严禁以 min() 假定另一坐标存在该日。
            joint_date = (
                raw_valid
                if raw_valid is not None
                and qfq_valid is not None
                and raw_valid == qfq_valid
                else None
            )

    if joint_date is None:
        payload = {
            "status": "NO_JOINT_DATA",
            "probe_symbol": resolved_sym,
            "probe_symbol_name": resolved_name,
            "probed_session": None,
            "raw_latest_session": raw_valid.isoformat() if raw_valid else None,
            "qfq_latest_session": qfq_valid.isoformat() if qfq_valid else None,
            "factor_ready_verified": factor_ready_verified,
            "waiting_for_factor_ready": waiting_for_factor_ready,
            "factor_readiness_basis": factor_readiness_basis,
            "error_code": (
                "PROBE_FACTOR_NOT_READY_YET"
                if waiting_for_factor_ready
                else "PROBE_INCOMPLETE_COORDINATES"
            ),
            "error_message": (
                f"代表股 {today.isoformat()} 未复权 RAW3 已返回，但官方复权因子尚未实测证明就绪且早于盘后时钟门槛（{BAOSTOCK_READY_TIME_TEXT}），暂不视为完整就绪。"
                if waiting_for_factor_ready
                else "代表股近20日内未同时返回有效的未复权与前复权/因子官方交易日。"
            ),
            "probed_at": probed_at_iso,
            "cached": False,
        }
        ttl = max(10.0, float(fail_ttl_seconds))
    else:
        payload = {
            "status": "OK",
            "probe_symbol": resolved_sym,
            "probe_symbol_name": resolved_name,
            "probed_session": joint_date.isoformat(),
            "raw_latest_session": raw_valid.isoformat() if raw_valid else None,
            "qfq_latest_session": qfq_valid.isoformat() if qfq_valid else None,
            "factor_ready_verified": factor_ready_verified,
            "waiting_for_factor_ready": waiting_for_factor_ready,
            "factor_readiness_basis": factor_readiness_basis,
            "error_code": None,
            "error_message": None,
            "probed_at": probed_at_iso,
            "cached": False,
        }
        if clock["is_trading_day"] and joint_date == today:
            ttl = 8 * 3600.0
        else:
            ttl = max(30.0, float(cache_ttl_seconds))

    if sdk_probe_fn is None:
        with _PROBE_CACHE_LOCK:
            if len(_PROBE_CACHE) > 16:
                _PROBE_CACHE.clear()
            _PROBE_CACHE[cache_key] = {
                "expires_at": now_mono + ttl,
                "payload": dict(payload),
            }
    return payload


def get_probe_cache_snapshot(
    *,
    config: Mapping[str, Any] | None = None,
    probe_symbol: str | None = None,
    now_shanghai: datetime | None = None,
) -> dict[str, Any]:
    """只读读取当前进程内代表股探测缓存的真实状态与有效期（零网络 I/O）。"""
    now_dt = now_shanghai or current_shanghai_datetime()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=SHANGHAI_TZ)
    else:
        now_dt = now_dt.astimezone(SHANGHAI_TZ)
    resolved_sym = (
        probe_symbol.upper()
        if isinstance(probe_symbol, str) and probe_symbol.strip()
        else None
    )
    if resolved_sym is None:
        env_sym = (
            str(os.environ.get("STOCK_A_BAOSTOCK_PROBE_SYMBOL") or "").strip().upper()
        )
        if env_sym:
            resolved_sym = env_sym
    if resolved_sym is None:
        with _RESOLVED_PROBE_SYMBOL_LOCK:
            if _RESOLVED_PROBE_SYMBOL_CACHE is not None:
                resolved_sym = _RESOLVED_PROBE_SYMBOL_CACHE[0]
    today_iso = now_dt.date().isoformat()
    now_mono = time.monotonic()
    with _PROBE_CACHE_LOCK:
        if (
            _RISK_CONTROL_BLOCK_STATE is not None
            and _RISK_CONTROL_BLOCK_STATE.get("date_iso") == today_iso
        ):
            rc_expires = float(_RISK_CONTROL_BLOCK_STATE.get("expires_at", 0.0))
            rc_payload = _RISK_CONTROL_BLOCK_STATE.get("payload") or {}
            if now_mono < rc_expires:
                return {
                    "state": "HIT",
                    "probe_symbol": rc_payload.get("probe_symbol") or resolved_sym,
                    "status": "BLOCKED_RISK_CONTROL",
                    "probed_session": None,
                    "probed_at": rc_payload.get("probed_at"),
                    "error_code": rc_payload.get("error_code")
                    or "BAOSTOCK_IP_BLACKLIST_10001011",
                    "remaining_seconds": max(0.0, rc_expires - now_mono),
                    "payload": dict(rc_payload),
                }
    if resolved_sym is None:
        return {
            "state": "NONE",
            "probe_symbol": None,
            "status": None,
            "probed_session": None,
            "probed_at": None,
            "error_code": None,
            "remaining_seconds": 0.0,
        }
    cache_key = f"{resolved_sym}::{today_iso}"
    with _PROBE_CACHE_LOCK:
        cached = _PROBE_CACHE.get(cache_key)
        if cached is None:
            return {
                "state": "NONE",
                "probe_symbol": resolved_sym,
                "status": None,
                "probed_session": None,
                "probed_at": None,
                "error_code": None,
                "remaining_seconds": 0.0,
            }
        expires_at = float(cached.get("expires_at", 0.0))
        payload = cached.get("payload") or {}
        if now_mono >= expires_at:
            return {
                "state": "EXPIRED",
                "probe_symbol": resolved_sym,
                "status": payload.get("status"),
                "probed_session": payload.get("probed_session"),
                "probed_at": payload.get("probed_at"),
                "error_code": payload.get("error_code"),
                "remaining_seconds": 0.0,
            }
        return {
            "state": "HIT",
            "probe_symbol": resolved_sym,
            "status": payload.get("status"),
            "probed_session": payload.get("probed_session"),
            "probed_at": payload.get("probed_at"),
            "error_code": payload.get("error_code"),
            "remaining_seconds": max(0.0, expires_at - now_mono),
            "payload": dict(payload),
        }


def get_cached_probe_session(
    *,
    config: Mapping[str, Any] | None = None,
    probe_symbol: str | None = None,
    now_shanghai: datetime | None = None,
) -> date | None:
    """只读读取当前进程内尚未过期的探测结果（零网络 I/O）。"""
    snap = get_probe_cache_snapshot(
        config=config, probe_symbol=probe_symbol, now_shanghai=now_shanghai
    )
    if snap["state"] != "HIT" or snap.get("status") != "OK":
        return None
    probed_str = snap.get("probed_session")
    if isinstance(probed_str, str):
        try:
            return date.fromisoformat(probed_str)
        except ValueError:
            return None
    return None


def resolve_effective_daily_session(
    *,
    config: Mapping[str, Any] | None = None,
    pinned_cutoff: date | None = None,
    enable_probe: bool = True,
    force_probe: bool = False,
    probe_symbol: str | None = None,
    now_shanghai: datetime | None = None,
    sdk_probe_fn: Callable[..., Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """综合显式锁定日、18:30 时钟门槛与 BaoStock 个股探测，返回最终有效交易日及完整溯源。"""
    if pinned_cutoff is not None:
        return {
            "cutoff_mode": "PINNED",
            "effective_session": pinned_cutoff,
            "effective_session_iso": pinned_cutoff.isoformat(),
            "clock_session_iso": pinned_cutoff.isoformat(),
            "probe_session_iso": None,
            "resolution_source": "PINNED_CUTOFF",
            "source_ready_verified": True,
            "auto_download_blocked": False,
            "waiting_for_source_ready": False,
            "blocked_reason": None,
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": False,
            "probe": None,
            "reason": f"服务以显式锁定截止日 {pinned_cutoff.isoformat()} 运行（历史回放/冻结模式）。",
        }

    clock = resolve_clock_latest_session(now_shanghai=now_shanghai)
    clock_session: date = clock["clock_session"]

    if not enable_probe:
        snap = get_probe_cache_snapshot(
            config=config, probe_symbol=probe_symbol, now_shanghai=now_shanghai
        )
        cached_probed: date | None = None
        if snap["state"] == "HIT" and snap.get("status") == "OK":
            probed_str = snap.get("probed_session")
            if isinstance(probed_str, str):
                try:
                    cached_probed = date.fromisoformat(probed_str)
                except ValueError:
                    cached_probed = None
        if snap["state"] == "HIT" and snap.get("status") == "BLOCKED_RISK_CONTROL":
            return {
                "cutoff_mode": "DYNAMIC",
                "effective_session": clock_session,
                "effective_session_iso": clock_session.isoformat(),
                "clock_session_iso": clock_session.isoformat(),
                "probe_session_iso": None,
                "resolution_source": "BAOSTOCK_PROBE_BLOCKED_10001011",
                "source_ready_verified": False,
                "auto_download_blocked": True,
                "waiting_for_source_ready": False,
                "blocked_reason": "BAOSTOCK_IP_BLACKLIST_10001011",
                "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
                "intraday_cutoff_adjusted": clock_session
                < clock["calendar_latest_session"],
                "probe": snap.get("payload"),
                "reason": "BaoStock 近期触发风控黑名单限制（10001011），已停止自动下载，请稍后再试。",
            }
        if cached_probed is not None:
            effective = cached_probed
            source = "BAOSTOCK_PROBE_CACHED"
            verified = True
            reason = (
                f"复用代表股最近探测结果，"
                f"BaoStock 双坐标最新可用交易日为 {effective.isoformat()}。"
            )
        else:
            effective = clock_session
            source = "CLOCK_1830"
            verified = False
            reason = (
                f"{clock['reason']}（当前仅为 {BAOSTOCK_READY_TIME_TEXT} 时钟估计口径，"
                "尚未执行代表股探测验证来源就绪状态）"
            )
        return {
            "cutoff_mode": "DYNAMIC",
            "effective_session": effective,
            "effective_session_iso": effective.isoformat(),
            "clock_session_iso": clock_session.isoformat(),
            "probe_session_iso": cached_probed.isoformat() if cached_probed else None,
            "resolution_source": source,
            "source_ready_verified": verified,
            "auto_download_blocked": False,
            "waiting_for_source_ready": False,
            "blocked_reason": None,
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": effective < clock["calendar_latest_session"],
            "probe": None,
            "reason": reason,
        }

    probe_info = probe_baostock_latest_available_session(
        config=config,
        probe_symbol=probe_symbol,
        now_shanghai=now_shanghai,
        force_refresh=force_probe,
        sdk_probe_fn=sdk_probe_fn,
    )
    probed_str = probe_info.get("probed_session")
    probed_date = (
        date.fromisoformat(probed_str)
        if isinstance(probed_str, str) and probe_info.get("status") == "OK"
        else None
    )
    sym_label = probe_info.get("probe_symbol") or "代表股"

    if probed_date is not None:
        effective = probed_date
        source = "BAOSTOCK_PROBE"
        name = probe_info.get("probe_symbol_name") or sym_label
        if clock["is_trading_day"] and probed_date < clock["today"]:
            if bool(probe_info.get("waiting_for_factor_ready")):
                extra = (
                    f"（今日 {clock['today'].isoformat()} 未复权 RAW3 已返回，"
                    f"但官方复权因子尚未过盘后门槛 {BAOSTOCK_READY_TIME_TEXT} 且未实证就绪，自动等待而不误判完整）"
                )
            else:
                extra = (
                    f"（今日 {clock['today'].isoformat()} 盘后行情与复权因子尚未在 BaoStock 入库齐备，"
                    f"自动等待而不空跑）"
                )
        elif (
            clock["is_trading_day"]
            and probed_date == clock["today"]
            and clock["before_ready_cutoff"]
        ):
            extra = f"（提前于 {BAOSTOCK_READY_TIME_TEXT} 实测 RAW3 与官方按日复权因子均已就绪）"
        elif (
            clock["is_trading_day"]
            and probed_date == clock["today"]
            and probe_info.get("factor_readiness_basis")
            == "CLOCK_THRESHOLD_ESTIMATE_ONLY"
        ):
            extra = (
                f"（RAW3 已实测返回，当日官方复权因子未实测非空，当前依据 {BAOSTOCK_READY_TIME_TEXT} 盘后时钟估计推进，"
                "正式落库仍以按日与单股因子实际核验为准）"
            )
        else:
            extra = ""
        reason = (
            f"通过代表股 {name}({sym_label}) 探测 BaoStock 未复权 RAW3 与官方复权因子就绪状态，"
            f"最新可用交易日为 {effective.isoformat()}{extra}。"
        )
        return {
            "cutoff_mode": "DYNAMIC",
            "effective_session": effective,
            "effective_session_iso": effective.isoformat(),
            "clock_session_iso": clock_session.isoformat(),
            "probe_session_iso": probed_date.isoformat(),
            "resolution_source": source,
            "source_ready_verified": bool(
                probe_info.get("factor_ready_verified", True)
            ),
            "factor_readiness_basis": probe_info.get("factor_readiness_basis"),
            "auto_download_blocked": False,
            "waiting_for_source_ready": False,
            "blocked_reason": None,
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": effective < clock["calendar_latest_session"],
            "probe": probe_info,
            "reason": reason,
        }

    probe_status = str(probe_info.get("status") or "FAILED")
    err_code = str(probe_info.get("error_code") or "PROBE_FAILED")
    err_msg = str(probe_info.get("error_message") or "探测未返回有效日期")

    if probe_status == "BLOCKED_RISK_CONTROL":
        return {
            "cutoff_mode": "DYNAMIC",
            "effective_session": clock_session,
            "effective_session_iso": clock_session.isoformat(),
            "clock_session_iso": clock_session.isoformat(),
            "probe_session_iso": None,
            "resolution_source": "BAOSTOCK_PROBE_BLOCKED_10001011",
            "source_ready_verified": False,
            "auto_download_blocked": True,
            "waiting_for_source_ready": False,
            "blocked_reason": "BAOSTOCK_IP_BLACKLIST_10001011",
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": clock_session
            < clock["calendar_latest_session"],
            "probe": probe_info,
            "reason": (
                f"代表股 {sym_label} 探测命中 BaoStock 风控黑名单（10001011），"
                "已禁止回退自动下载，请稍后再试。"
            ),
        }

    if probe_status == "NO_PROBE_SYMBOL":
        return {
            "cutoff_mode": "DYNAMIC",
            "effective_session": clock_session,
            "effective_session_iso": clock_session.isoformat(),
            "clock_session_iso": clock_session.isoformat(),
            "probe_session_iso": None,
            "resolution_source": "NO_PROBE_SYMBOL_BLOCKED",
            "source_ready_verified": False,
            "auto_download_blocked": True,
            "waiting_for_source_ready": False,
            "blocked_reason": "PROBE_SYMBOL_UNRESOLVED",
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": clock_session
            < clock["calendar_latest_session"],
            "probe": probe_info,
            "reason": (
                f"尚未初始化主资料表或未解析到代表股代码，缺少 BaoStock 双坐标真实来源就绪证据；"
                f"{BAOSTOCK_READY_TIME_TEXT} 时钟估计（{clock_session.isoformat()}）"
                "不构成来源就绪证明，已阻断自动下载。"
            ),
        }

    return {
        "cutoff_mode": "DYNAMIC",
        "effective_session": clock_session,
        "effective_session_iso": clock_session.isoformat(),
        "clock_session_iso": clock_session.isoformat(),
        "probe_session_iso": None,
        "resolution_source": "WAITING_SOURCE_READY",
        "source_ready_verified": False,
        "auto_download_blocked": False,
        "waiting_for_source_ready": True,
        "blocked_reason": err_code,
        "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
        "intraday_cutoff_adjusted": clock_session < clock["calendar_latest_session"],
        "probe": probe_info,
        "reason": (
            f"代表股 {sym_label} 未获得 BaoStock 双坐标真实就绪证据（{err_msg}）；"
            f"{BAOSTOCK_READY_TIME_TEXT} 时钟估计（{clock_session.isoformat()}）"
            "不构成来源就绪证明，请等待来源就绪后再执行日更。"
        ),
    }
