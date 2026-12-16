"""BaoStock 官方复权因子获取与本地精确前复权（QFQ）统一生产协调器（S06）。

单一正式 QFQ 生产链（初始化、日更、断档、补缺、历史换基共享）：
1. 优先复用 PG 已持久化的按日因子清单与单股因子覆盖（0131 表就绪时）；
2. 其次命中合法本地原始缓存（按日因子缓存与单股历史因子缓存）；
3. 仅对真实缺口发起最小必要网络请求：按日 1 次 query_daily_adjust_factor + 必要 K 只股 query_adjust_factor；
4. 结合盘后就绪门槛与 RAW preclose 断口交叉护栏，绝不因空响应或漏项将除权股误判为 factor=1；
5. 使用 Decimal 精确乘法基于合法 RAW3 生成 QFQ2 OHLC 及 preclose，零 adjustflag=2 网络下载。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from time import perf_counter
from typing import Any

from stock_a.application.baostock_daily_planning import (
    BaoStockDailyJobError,
    BaoStockPriceWindowRecord,
    BaoStockQfqOhlc,
    _response_time,
)
from stock_a.sources.baostock.adjust_factors import (
    BAOSTOCK_ADJUST_FACTOR_MIN_START_DATE,
    LOCAL_QFQ_SOURCE_MODE,
    BaoAdjustFactorError,
    BaoAdjustFactorRow,
    BaoAdjustFactorSeries,
    compute_local_qfq_observation_from_raw,
    normalize_daily_adjust_factor_rows,
    normalize_symbol_adjust_factor_rows,
)
from stock_a.sources.baostock.daily import BaoDailyObservation
from stock_a.sources.baostock.identity import normalize_baostock_symbol


def _valid_clock_pair(
    resp: Mapping[str, Any],
) -> tuple[str, str, datetime, datetime] | None:
    raw_s = resp.get("request_started_at")
    raw_c = resp.get("request_completed_at")
    if not isinstance(raw_s, str) or not isinstance(raw_c, str):
        return None
    try:
        dt_s = _response_time(raw_s)
        dt_c = _response_time(raw_c)
    except (BaoStockDailyJobError, ValueError):
        return None
    if (
        dt_s is None
        or dt_c is None
        or dt_s.tzinfo is None
        or dt_c.tzinfo is None
        or dt_c < dt_s
    ):
        return None
    return raw_s, raw_c, dt_s, dt_c


def resolve_factor_series_for_symbols(
    *,
    symbols: Sequence[str],
    required_start_by_symbol: Mapping[str, date],
    observation_session: date,
    cutoff: date,
    official_sessions: Sequence[date] | None = None,
    config: Mapping[str, Any] | None = None,
    enforce_quota: bool = True,
    bypass_cache: bool = False,
    force_refresh_symbols: Sequence[str] = (),
    raw_preclose_gap_symbols: Sequence[str] = (),
    query_timeout_seconds: float = 30.0,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
    skip_daily_market_scan: bool = False,
    enforce_ready_clock: bool = True,
    progress_callback: Callable[[Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """统一获取目标证券在 observation_session 观察基准下的合法官方复权因子完整序列。

    设计原则：
    - 当日/期间已覆盖且无新除权且无 RAW 断口的证券直接复用 PG 覆盖（0 次单股网络请求）；
    - 未初始化、覆盖起点不足、当日/断档有除权、断口护栏命中或显式 force_refresh 的证券，
      先查单股原始缓存，未命中再同会话批量调 query_adjust_factor(code, start_date, end_date=cutoff)；
    - 严禁把失败、截断、未就绪空返回或不一致响应默认成 factor=1。
    """
    from stock_a.application.trading_day_resolver import (
        BAOSTOCK_READY_HOUR,
        BAOSTOCK_READY_MINUTE,
        SHANGHAI_TZ,
        _is_baostock_risk_control_10001011,
        _load_sessions_through,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.client import (
        query_adjust_factor_batch,
        query_daily_market_adjust_factor,
    )
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

    started = perf_counter()
    if observation_session > cutoff:
        raise BaoStockDailyJobError(
            "FACTOR_OBSERVATION_AFTER_CUTOFF",
            f"复权因子观察基准日 {observation_session.isoformat()} 不得晚于 cutoff {cutoff.isoformat()}",
        )

    norm_syms: list[str] = []
    seen_s: set[str] = set()
    for raw_s in symbols:
        norm = normalize_baostock_symbol(raw_s)
        if norm is not None and norm not in seen_s:
            seen_s.add(norm)
            norm_syms.append(norm)

    if not norm_syms:
        return {
            "status": "SKIPPED",
            "series_by_symbol": {},
            "refreshed_series_list": (),
            "advanced_no_event_symbols": (),
            "daily_factor_day_summaries": (),
            "ex_dividend_symbols": (),
            "failed_symbols": {},
            "api_calls": 0,
            "daily_factor_api_calls": 0,
            "symbol_factor_api_calls": 0,
            "login_batches": 0,
            "risk_control_blocked": False,
            "errors": (),
            "elapsed_seconds": 0.0,
        }

    force_set = {
        norm
        for s in force_refresh_symbols
        if (norm := normalize_baostock_symbol(s)) is not None
    }
    gap_set = {
        norm
        for s in raw_preclose_gap_symbols
        if (norm := normalize_baostock_symbol(s)) is not None
    }

    # 1. 优先只读加载 PG 已有单股因子覆盖（0131 未迁移时自动返回 {}，不报错）
    stored_series: dict[str, BaoAdjustFactorSeries] = {}
    if isinstance(config, Mapping) and "postgresql" in config:
        try:
            stored_series = factor_pg.read_symbol_adjust_factor_series(
                config, symbols=norm_syms
            )
        except Exception:  # noqa: BLE001
            stored_series = {}

    total_api_calls = 0
    daily_api_calls = 0
    symbol_api_calls = 0
    total_login_batches = 0
    errors: list[dict[str, Any]] = []
    daily_ex_dividend_rows: dict[tuple[str, date], BaoAdjustFactorRow] = {}
    daily_ex_dividend_syms: set[str] = set()
    daily_day_summaries: list[dict[str, Any]] = []
    daily_scan_ok = True
    verified_daily_days: set[date] = set()
    max_daily_clock: tuple[datetime, datetime] | None = None

    # 2. 按日批量因子扫描：确定已覆盖股票自其 observed_through_session 之后至 observation_session 是否发生新除权
    reusable_candidates = [
        sym
        for sym in norm_syms
        if sym in stored_series
        and sym not in force_set
        and sym not in gap_set
        and stored_series[sym].query_start_date
        <= required_start_by_symbol.get(sym, observation_session)
    ]
    need_daily_from: date | None = None
    if not skip_daily_market_scan and reusable_candidates:
        oldest_obs = min(
            stored_series[sym].observed_through_session for sym in reusable_candidates
        )
        if oldest_obs < observation_session:
            need_daily_from = oldest_obs

    cal_sessions: tuple[date, ...] = ()
    if need_daily_from is not None:
        if (
            official_sessions
            and min(official_sessions) <= need_daily_from
            and max(official_sessions) >= observation_session
        ):
            cal_sessions = tuple(sorted(set(official_sessions)))
        else:
            cal_sessions = _load_sessions_through(observation_session)
        scan_days = tuple(
            d for d in cal_sessions if need_daily_from < d <= observation_session
        )
    else:
        scan_days = ()

    if scan_days:
        pg_daily_days: dict[date, dict[str, Any]] = {}
        if isinstance(config, Mapping) and "postgresql" in config:
            try:
                pg_daily_days = factor_pg.read_daily_factor_days(
                    config, sessions=scan_days
                )
            except Exception:  # noqa: BLE001
                pg_daily_days = {}

        allowed_sym_set = frozenset(norm_syms)
        for day in scan_days:
            day_iso = day.isoformat()
            cached_adj = (
                None
                if bypass_cache
                else local_cache.read_baostock_market_day_adjust_factor_cache(
                    config, session_date=day_iso
                )
            )
            from_cache = cached_adj is not None
            if from_cache:
                res_adj = cached_adj
            else:
                res_adj = query_daily_market_adjust_factor(
                    day,
                    timeout_seconds=max(30.0, float(query_timeout_seconds)),
                    config=config,
                    enforce_quota=enforce_quota,
                    sdk_loader=sdk_loader,
                )
                c_calls = int(res_adj.get("api_calls") or 0)
                total_api_calls += c_calls
                daily_api_calls += c_calls
                total_login_batches += int(res_adj.get("login_batches") or 0)

            is_risk = bool(
                res_adj.get("risk_control_blocked")
            ) or _is_baostock_risk_control_10001011(
                res_adj.get("query_error_code"), res_adj.get("query_error_message")
            )
            if is_risk:
                errors.append(
                    {
                        "api": "query_daily_adjust_factor",
                        "session_date": day_iso,
                        "status": res_adj.get("status"),
                        "error_code": res_adj.get("query_error_code"),
                        "error_message": res_adj.get("query_error_message"),
                        "risk_control_blocked": True,
                    }
                )
                return {
                    "status": "RISK_CONTROL_BLOCKED",
                    "series_by_symbol": {},
                    "refreshed_series_list": (),
                    "advanced_no_event_symbols": (),
                    "daily_factor_day_summaries": (),
                    "ex_dividend_symbols": (),
                    "failed_symbols": {
                        sym: "BAOSTOCK_IP_BLACKLIST_10001011" for sym in norm_syms
                    },
                    "api_calls": total_api_calls,
                    "daily_factor_api_calls": daily_api_calls,
                    "symbol_factor_api_calls": symbol_api_calls,
                    "login_batches": total_login_batches,
                    "risk_control_blocked": True,
                    "errors": tuple(errors),
                    "elapsed_seconds": perf_counter() - started,
                }

            if (
                res_adj.get("complete") is not True
                or res_adj.get("status") != "RESPONSE_RECEIVED"
                or res_adj.get("query_error_code") != "0"
            ):
                errors.append(
                    {
                        "api": "query_daily_adjust_factor",
                        "session_date": day_iso,
                        "status": res_adj.get("status"),
                        "error_code": res_adj.get("query_error_code"),
                        "error_message": res_adj.get("query_error_message"),
                    }
                )
                daily_scan_ok = False
                break

            clock_pair = _valid_clock_pair(res_adj)
            if clock_pair is None:
                errors.append(
                    {
                        "api": "query_daily_adjust_factor",
                        "session_date": day_iso,
                        "status": "RESPONSE_CONTRACT_INVALID",
                        "error_code": "DAILY_FACTOR_CLOCK_INVALID",
                        "error_message": "按日复权因子响应缺少合法捕获起止时钟",
                    }
                )
                daily_scan_ok = False
                break

            _s_iso, c_iso, dt_s, dt_c = clock_pair
            if enforce_ready_clock:
                ready_dt = datetime(
                    day.year,
                    day.month,
                    day.day,
                    BAOSTOCK_READY_HOUR,
                    BAOSTOCK_READY_MINUTE,
                    tzinfo=SHANGHAI_TZ,
                )
                if dt_c.astimezone(SHANGHAI_TZ) < ready_dt:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": day_iso,
                            "status": "RESPONSE_NOT_READY",
                            "error_code": "DAILY_FACTOR_NOT_READY_YET",
                            "error_message": (
                                f"按日复权因子捕获时间 {c_iso} 早于 {day_iso} "
                                f"{BAOSTOCK_READY_HOUR:02d}:{BAOSTOCK_READY_MINUTE:02d} 盘后就绪门槛，"
                                "不得将空响应当作合法零除权证据"
                            ),
                        }
                    )
                    daily_scan_ok = False
                    break

            try:
                parsed_day = normalize_daily_adjust_factor_rows(
                    res_adj.get("response_fields") or (),
                    res_adj.get("raw_row_values") or (),
                    session_date=day,
                    allowed_symbols=allowed_sym_set,
                )
            except BaoAdjustFactorError as exc:
                errors.append(
                    {
                        "api": "query_daily_adjust_factor",
                        "session_date": day_iso,
                        "status": "RESPONSE_CONTRACT_INVALID",
                        "error_code": exc.code,
                        "error_message": exc.message,
                    }
                )
                daily_scan_ok = False
                break

            if not from_cache:
                local_cache.write_baostock_market_day_adjust_factor_cache(
                    config,
                    session_date=day_iso,
                    response=res_adj,
                    sdk_version=res_adj.get("sdk_version"),
                )

            for sym_ev, row_ev in parsed_day["stock_rows_by_symbol"].items():
                daily_ex_dividend_syms.add(sym_ev)
                daily_ex_dividend_rows[(sym_ev, day)] = row_ev

            verified_daily_days.add(day)
            if day not in pg_daily_days:
                daily_day_summaries.append(
                    {
                        "session_date": day,
                        "a_share_event_count": parsed_day["a_share_event_count"],
                        "total_row_count": parsed_day["total_row_count"],
                        "observed_started_at": dt_s,
                        "observed_completed_at": dt_c,
                    }
                )
            if max_daily_clock is None or dt_c > max_daily_clock[1]:
                max_daily_clock = (dt_s, dt_c)

    # 3. 分类：哪些可直接复用 PG 覆盖（0 次单股网络请求），哪些必须查单股 query_adjust_factor
    series_by_symbol: dict[str, BaoAdjustFactorSeries] = {}
    advanced_no_event_symbols: list[str] = []
    need_single_fetch: list[str] = []
    failed_symbols: dict[str, str] = {}

    for sym in norm_syms:
        req_start = required_start_by_symbol.get(sym, observation_session)
        existing = stored_series.get(sym)
        if (
            existing is not None
            and sym not in force_set
            and sym not in gap_set
            and sym not in daily_ex_dividend_syms
            and existing.query_start_date <= req_start
        ):
            if existing.observed_through_session >= observation_session:
                series_by_symbol[sym] = existing
                continue
            # 只要 (existing.observed_through_session, observation_session] 全部官方交易日均经按日因子核验且无该股除权
            if daily_scan_ok and scan_days:
                needed_tail = {
                    d
                    for d in scan_days
                    if existing.observed_through_session < d <= observation_session
                }
                if needed_tail.issubset(verified_daily_days):
                    adv_s = (
                        max_daily_clock[0]
                        if max_daily_clock is not None
                        else existing.observed_started_at
                    )
                    adv_c = (
                        max_daily_clock[1]
                        if max_daily_clock is not None
                        else existing.observed_completed_at
                    )
                    series_by_symbol[sym] = BaoAdjustFactorSeries(
                        source_symbol=existing.source_symbol,
                        source_code=existing.source_code,
                        query_start_date=existing.query_start_date,
                        observed_through_session=observation_session,
                        coverage_status=existing.coverage_status,
                        rows=existing.rows,
                        observed_started_at=adv_s,
                        observed_completed_at=adv_c,
                    )
                    advanced_no_event_symbols.append(sym)
                    continue
        need_single_fetch.append(sym)

    # 4. 对必要证券先查单股原始缓存，再同会话批量拉取 query_adjust_factor
    obs_ctx = observation_session.isoformat()
    end_iso = cutoff.isoformat()
    refreshed_series_list: list[BaoAdjustFactorSeries] = []
    cache_miss_syms: list[str] = []
    start_date_by_sym: dict[str, date] = {}
    cached_resp_by_sym: dict[str, dict[str, Any]] = {}

    for sym in need_single_fetch:
        req_start = min(
            BAOSTOCK_ADJUST_FACTOR_MIN_START_DATE,
            required_start_by_symbol.get(sym, BAOSTOCK_ADJUST_FACTOR_MIN_START_DATE),
        )
        start_date_by_sym[sym] = req_start
        cached = (
            None
            if bypass_cache
            else local_cache.read_baostock_adjust_factor_cache(
                config,
                symbol=sym,
                start_date=req_start.isoformat(),
                end_date=end_iso,
                observation_context=obs_ctx,
            )
        )
        if cached is not None:
            cached_resp_by_sym[sym] = cached
        else:
            cache_miss_syms.append(sym)

    net_resp_by_sym: dict[str, dict[str, Any]] = {}
    if cache_miss_syms:
        batch_size = 100
        for offset in range(0, len(cache_miss_syms), batch_size):
            chunk = cache_miss_syms[offset : offset + batch_size]
            batch_res = query_adjust_factor_batch(
                chunk,
                start_date=BAOSTOCK_ADJUST_FACTOR_MIN_START_DATE,
                end_date=cutoff,
                start_date_by_symbol={s: start_date_by_sym[s] for s in chunk},
                timeout_seconds=float(query_timeout_seconds),
                config=config,
                enforce_quota=enforce_quota,
                sdk_loader=sdk_loader,
            )
            c_calls = int(batch_res.get("api_calls") or 0)
            total_api_calls += c_calls
            symbol_api_calls += c_calls
            total_login_batches += int(batch_res.get("login_batches") or 0)
            if callable(progress_callback):
                try:
                    progress_callback(
                        {
                            "phase": "FETCHING_ADJUST_FACTORS",
                            "coordinate": "FORWARD_ADJUSTED",
                            "processed_symbols": min(
                                len(cache_miss_syms), offset + len(chunk)
                            ),
                            "total_symbols": len(cache_miss_syms),
                            "api_calls": total_api_calls,
                        }
                    )
                except Exception:  # noqa: BLE001
                    pass
            if bool(batch_res.get("risk_control_blocked")):
                errors.append(
                    {
                        "api": "query_adjust_factor",
                        "status": "RISK_CONTROL_BLOCKED",
                        "error_code": batch_res.get("error_code") or "10001011",
                        "error_message": batch_res.get("error_message")
                        or "BaoStock 复权因子查询命中风控黑名单",
                        "risk_control_blocked": True,
                    }
                )
                return {
                    "status": "RISK_CONTROL_BLOCKED",
                    "series_by_symbol": series_by_symbol,
                    "refreshed_series_list": tuple(refreshed_series_list),
                    "advanced_no_event_symbols": tuple(advanced_no_event_symbols),
                    "daily_factor_day_summaries": tuple(daily_day_summaries),
                    "ex_dividend_symbols": tuple(sorted(daily_ex_dividend_syms)),
                    "failed_symbols": {
                        **failed_symbols,
                        **{
                            s: "BAOSTOCK_IP_BLACKLIST_10001011"
                            for s in cache_miss_syms[offset:]
                        },
                    },
                    "api_calls": total_api_calls,
                    "daily_factor_api_calls": daily_api_calls,
                    "symbol_factor_api_calls": symbol_api_calls,
                    "login_batches": total_login_batches,
                    "risk_control_blocked": True,
                    "errors": tuple(errors),
                    "elapsed_seconds": perf_counter() - started,
                }
            res_map = batch_res.get("responses")
            if isinstance(res_map, Mapping):
                for s in chunk:
                    entry = res_map.get(s)
                    if isinstance(entry, dict):
                        net_resp_by_sym[s] = entry

    # 5. 逐股规范化、与按日除权清单交叉核验、写入合法原始缓存
    for sym in need_single_fetch:
        resp = cached_resp_by_sym.get(sym) or net_resp_by_sym.get(sym)
        from_cache = sym in cached_resp_by_sym
        if (
            not isinstance(resp, Mapping)
            or resp.get("complete") is not True
            or resp.get("status") != "RESPONSE_RECEIVED"
            or resp.get("query_error_code") != "0"
        ):
            failed_symbols[sym] = (
                str(
                    resp.get("query_error_code")
                    or resp.get("status")
                    or "FACTOR_QUERY_FAILED"
                )
                if isinstance(resp, Mapping)
                else "FACTOR_QUERY_NO_RESPONSE"
            )
            continue

        clock_pair = _valid_clock_pair(resp)
        if clock_pair is None:
            failed_symbols[sym] = "SYMBOL_FACTOR_CLOCK_INVALID"
            continue
        _s_iso, _c_iso, dt_s, dt_c = clock_pair
        sym_start = start_date_by_sym[sym]

        try:
            factor_rows = normalize_symbol_adjust_factor_rows(
                sym,
                resp.get("response_fields") or (),
                resp.get("raw_row_values") or (),
                start_date=sym_start,
                end_date=cutoff,
            )
        except BaoAdjustFactorError as exc:
            failed_symbols[sym] = exc.code
            continue

        # 交叉核验：若当日/期间按日清单报告了该股除权事件，单股完整序列必须包含且 foreAdjustFactor 一致
        rows_by_op = {r.divid_operate_date: r for r in factor_rows}
        cross_mismatch = False
        for (ev_sym, ev_day), ev_row in daily_ex_dividend_rows.items():
            if ev_sym != sym:
                continue
            matched = rows_by_op.get(ev_day)
            if matched is None:
                cross_mismatch = True
                break
            # 按日清单的 foreAdjustFactor 是该日基准下的值（最新事件日通常等于 1.000000）；
            # 若 ev_day 为最新事件日且数值不一致则明确拒收
            if (
                ev_day == factor_rows[-1].divid_operate_date
                and matched.fore_adjust_factor != ev_row.fore_adjust_factor
            ):
                cross_mismatch = True
                break
        if cross_mismatch:
            failed_symbols[sym] = "DAILY_AND_SYMBOL_FACTOR_MISMATCH"
            continue

        if not from_cache:
            local_cache.write_baostock_adjust_factor_cache(
                config,
                symbol=sym,
                start_date=sym_start.isoformat(),
                end_date=end_iso,
                observation_context=obs_ctx,
                response=resp,
                sdk_version=resp.get("sdk_version"),
            )

        cov_status = "COMPLETE_EVENTS" if factor_rows else "COMPLETE_NO_EVENTS"
        series_obj = BaoAdjustFactorSeries(
            source_symbol=sym,
            source_code=sym.lower(),
            query_start_date=sym_start,
            observed_through_session=observation_session,
            coverage_status=cov_status,
            rows=factor_rows,
            observed_started_at=dt_s,
            observed_completed_at=dt_c,
        )
        series_by_symbol[sym] = series_obj
        refreshed_series_list.append(series_obj)

    status_out = "COMPLETED" if not failed_symbols else "PARTIAL_FAILED"
    return {
        "status": status_out,
        "series_by_symbol": series_by_symbol,
        "refreshed_series_list": tuple(refreshed_series_list),
        "advanced_no_event_symbols": tuple(advanced_no_event_symbols),
        "daily_factor_day_summaries": tuple(daily_day_summaries),
        "ex_dividend_symbols": tuple(sorted(daily_ex_dividend_syms)),
        "failed_symbols": failed_symbols,
        "api_calls": total_api_calls,
        "daily_factor_api_calls": daily_api_calls,
        "symbol_factor_api_calls": symbol_api_calls,
        "login_batches": total_login_batches,
        "risk_control_blocked": False,
        "errors": tuple(errors),
        "elapsed_seconds": perf_counter() - started,
    }


def build_local_qfq_records_for_symbols(
    *,
    symbols: Sequence[str],
    eligible_sessions_by_symbol: Mapping[str, Sequence[date]],
    raw_observations_by_symbol: Mapping[
        str,
        Mapping[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
    ],
    factor_series_by_symbol: Mapping[str, BaoAdjustFactorSeries],
    factor_failed_symbols: Mapping[str, str],
    request_attempt_offsets: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """基于合法 RAW3 观察值与官方因子序列生成标准 BaoStockPriceWindowRecord 与尝试台账。"""
    offsets = request_attempt_offsets or {}
    qfq_ok_symbols: list[str] = []
    qfq_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    qfq_attempts: dict[str, dict[str, Any]] = {}
    failed_symbols: dict[str, str] = {}

    for sym in symbols:
        sym_sessions = tuple(eligible_sessions_by_symbol.get(sym, ()))
        if not sym_sessions:
            continue
        if sym in factor_failed_symbols or sym not in factor_series_by_symbol:
            err_code = factor_failed_symbols.get(sym, "ADJUST_FACTOR_UNAVAILABLE")
            failed_symbols[sym] = err_code
            qfq_attempts[sym] = {
                "request_started_at": None,
                "request_completed_at": None,
                "status": "RETRYABLE_FAILURE",
                "response_row_count": 0,
                "attempt_count": int(offsets.get(sym, 0) or 0) + 1,
                "local_error": err_code,
                "returned_fields": None,
                "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
            }
            continue

        raw_map = raw_observations_by_symbol.get(sym) or {}
        if not raw_map:
            failed_symbols[sym] = "RAW_BARS_UNAVAILABLE_FOR_LOCAL_QFQ"
            qfq_attempts[sym] = {
                "request_started_at": None,
                "request_completed_at": None,
                "status": "RETRYABLE_FAILURE",
                "response_row_count": 0,
                "attempt_count": int(offsets.get(sym, 0) or 0) + 1,
                "local_error": "RAW_BARS_UNAVAILABLE_FOR_LOCAL_QFQ",
                "returned_fields": None,
                "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
            }
            continue

        series = factor_series_by_symbol[sym]
        factor_started = series.observed_started_at or series.observed_completed_at
        factor_completed = series.observed_completed_at
        if factor_started is None or factor_completed is None:
            now_utc = datetime.now(timezone.utc)
            factor_started = now_utc
            factor_completed = now_utc

        sym_records: list[BaoStockPriceWindowRecord] = []
        sym_started_dt = factor_started
        sym_completed_dt = factor_completed
        sym_fields: tuple[str, ...] | None = None
        compute_err: str | None = None

        for d in sym_sessions:
            entry = raw_map.get(d)
            if entry is None:
                # 合法无 Bar 日（如确证停牌 TARGET_MISSING）保持无 qfq_observation，绝不伪造价格
                sym_records.append(
                    BaoStockPriceWindowRecord(
                        source_symbol=sym,
                        requested_source_code=sym.lower(),
                        source_code=sym.lower(),
                        session_date=d,
                        raw_observation=None,
                        qfq_ohlc=None,
                        qfq_observation=None,
                        response_fields_by_coordinate={},
                        raw_captured_at=None,
                        qfq_captured_at=None,
                        coverage_status="NO_BAR_IN_EITHER_COORDINATE_UNKNOWN",
                    )
                )
                continue
            raw_obs, f_tup, raw_cap_dt, _s_iso, _c_iso = entry
            try:
                qfq_obs, _used_factor = compute_local_qfq_observation_from_raw(
                    raw_obs, series
                )
            except BaoAdjustFactorError as exc:
                compute_err = exc.code
                break
            row_cap_dt = (
                factor_completed if factor_completed > raw_cap_dt else raw_cap_dt
            )
            if raw_cap_dt < sym_started_dt:
                sym_started_dt = raw_cap_dt
            if row_cap_dt > sym_completed_dt:
                sym_completed_dt = row_cap_dt
            sym_fields = f_tup
            sym_records.append(
                BaoStockPriceWindowRecord(
                    source_symbol=sym,
                    requested_source_code=sym.lower(),
                    source_code=qfq_obs.source_code,
                    session_date=d,
                    raw_observation=None,
                    qfq_ohlc=BaoStockQfqOhlc(
                        open=qfq_obs.open,
                        high=qfq_obs.high,
                        low=qfq_obs.low,
                        close=qfq_obs.close,
                        preclose=qfq_obs.preclose,
                    ),
                    qfq_observation=qfq_obs,
                    response_fields_by_coordinate={"FORWARD_ADJUSTED": f_tup},
                    raw_captured_at=None,
                    qfq_captured_at=row_cap_dt,
                    coverage_status="RAW_BAR_MISSING_UNKNOWN",
                )
            )

        if compute_err is not None:
            failed_symbols[sym] = compute_err
            qfq_attempts[sym] = {
                "request_started_at": None,
                "request_completed_at": None,
                "status": "PERMANENT_FAILURE"
                if compute_err == "FACTOR_ANCHOR_MISSING_BEFORE_FIRST_EVENT"
                else "RETRYABLE_FAILURE",
                "response_row_count": 0,
                "attempt_count": int(offsets.get(sym, 0) or 0) + 1,
                "local_error": compute_err,
                "returned_fields": None,
                "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
            }
            continue

        present_rows = sum(1 for r in sym_records if r.qfq_observation is not None)
        qfq_ok_symbols.append(sym)
        qfq_records_by_symbol[sym] = sym_records
        qfq_attempts[sym] = {
            "request_started_at": sym_started_dt.isoformat(),
            "request_completed_at": sym_completed_dt.isoformat(),
            "status": "RESPONSE_RECEIVED",
            "response_row_count": present_rows,
            "attempt_count": int(offsets.get(sym, 0) or 0) + 1,
            "local_error": None,
            "returned_fields": sym_fields or (),
            "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
        }

    return {
        "qfq_ok_symbols": tuple(qfq_ok_symbols),
        "qfq_records_by_symbol": qfq_records_by_symbol,
        "qfq_attempts": qfq_attempts,
        "failed_symbols": failed_symbols,
        "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
    }


def persist_factor_resolution_in_cursor(
    cursor: Any,
    *,
    factor_resolution: Mapping[str, Any] | None,
    source_capture_id: int,
    observation_session: date,
) -> dict[str, int]:
    """若 0131 因子表已应用，在当前写事务内原子持久化官方因子事件、按日清单与无事件覆盖推进。"""
    if not isinstance(factor_resolution, Mapping):
        return {"daily_days_written": 0, "symbols_written": 0, "advanced_symbols": 0}
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

    if not factor_pg.adjust_factor_tables_available(cursor):
        return {"daily_days_written": 0, "symbols_written": 0, "advanced_symbols": 0}

    daily_written = factor_pg.persist_daily_factor_days_in_cursor(
        cursor,
        day_summaries=factor_resolution.get("daily_factor_day_summaries") or (),
        source_capture_id=source_capture_id,
    )
    sym_res = factor_pg.persist_symbol_adjust_factor_series_in_cursor(
        cursor,
        series_list=factor_resolution.get("refreshed_series_list") or (),
        source_capture_id=source_capture_id,
    )
    adv_syms = factor_resolution.get("advanced_no_event_symbols") or ()
    adv_count = 0
    if adv_syms:
        series_map = factor_resolution.get("series_by_symbol") or {}
        now_utc = datetime.now(timezone.utc)
        sample_s = next(
            (series_map.get(s) for s in adv_syms if s in series_map),
            None,
        )
        obs_s = (
            sample_s.observed_started_at
            if sample_s is not None and sample_s.observed_started_at is not None
            else now_utc
        )
        obs_c = (
            sample_s.observed_completed_at
            if sample_s is not None and sample_s.observed_completed_at is not None
            else now_utc
        )
        adv_count = factor_pg.advance_no_event_factor_coverage_in_cursor(
            cursor,
            symbols=adv_syms,
            through_session=observation_session,
            source_capture_id=source_capture_id,
            observed_started_at=obs_s,
            observed_completed_at=obs_c,
        )
    return {
        "daily_days_written": daily_written,
        "symbols_written": int(sym_res.get("symbols_written") or 0),
        "factor_rows_written": int(sym_res.get("factor_rows_written") or 0),
        "advanced_symbols": adv_count,
    }


def load_stored_raw_observations_for_local_qfq(
    config: Mapping[str, Any],
    *,
    symbols: Sequence[str],
    sessions: Sequence[date],
    default_unit_contract_version: str,
) -> dict[
    str, dict[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]]
]:
    """只读加载 PG stock.source_raw_daily 中已落库的合法 RAW3 行，供本地官方因子生成 QFQ2。"""
    from fractions import Fraction
    from stock_a.domain import FieldValue
    from stock_a.storage.postgres import source_raw

    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    days = sorted({d for d in sessions if type(d) is date})
    if not norm_syms or not days:
        return {}

    def _fv(
        val: Any,
        quality: Any,
        reason: Any,
        *,
        numeric: bool = False,
        integer: bool = False,
    ) -> FieldValue:
        q = str(quality or "UNKNOWN")
        if q != "OBSERVED" or val is None:
            mapped_q = "NOT_APPLICABLE" if q == "NOT_APPLICABLE" else "UNKNOWN_DATA"
            mapped_reason = (
                str(reason).strip()
                if isinstance(reason, str) and reason.strip()
                else "STORED_RAW_FIELD_UNKNOWN"
            )
            return FieldValue(value=None, quality=mapped_q, reason=mapped_reason)
        if integer:
            parsed: Any = int(val)
        elif numeric:
            parsed = Fraction(Decimal(str(val)))
        else:
            parsed = str(val)
        return FieldValue(value=parsed, quality="OBSERVED", reason=None)

    out: dict[
        str, dict[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]]
    ] = {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _conn,
        cursor,
        _scope,
    ):
        cursor.execute(
            """
            SELECT source_symbol, source_code, session_date, bar_status,
                   raw_open, raw_open_quality, raw_open_reason,
                   raw_high, raw_high_quality, raw_high_reason,
                   raw_low, raw_low_quality, raw_low_reason,
                   raw_close, raw_close_quality, raw_close_reason,
                   raw_preclose, raw_preclose_quality, raw_preclose_reason,
                   raw_volume, volume_quality, volume_reason,
                   raw_amount, amount_quality, amount_reason,
                   raw_turn_value, raw_turn_quality, raw_turn_reason,
                   raw_tradestatus_value, raw_tradestatus_quality, raw_tradestatus_reason,
                   raw_is_st_value, raw_is_st_quality, raw_is_st_reason,
                   raw_response_fields, returned_fields,
                   raw_observed_started_at, raw_observed_completed_at,
                   observed_started_at, observed_completed_at,
                   unit_contract_version
            FROM stock.source_raw_daily
            WHERE source_symbol = ANY(%s::text[])
              AND session_date = ANY(%s::date[])
              AND bar_status = 'TARGET_PRESENT'
            ORDER BY source_symbol, session_date
            """,
            (norm_syms, days),
        )
        cols = [d[0] for d in cursor.description]
        for row_t in cursor.fetchall():
            rd = dict(zip(cols, row_t))
            sym = str(rd["source_symbol"]).upper()
            sdate = rd["session_date"]
            raw_fields = (
                rd.get("raw_response_fields")
                or rd.get("returned_fields")
                or (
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
                )
            )
            f_tup = tuple(str(f) for f in raw_fields)
            obs_s = rd.get("raw_observed_started_at") or rd.get("observed_started_at")
            obs_c = rd.get("raw_observed_completed_at") or rd.get(
                "observed_completed_at"
            )
            if obs_c is None:
                obs_c = datetime.now(timezone.utc)
            if obs_s is None:
                obs_s = obs_c
            obs = BaoDailyObservation(
                source_code=str(rd.get("source_code") or sym.lower()).lower(),
                session_date=sdate,
                adjustment_flag="3",
                price_coordinate="RAW_UNADJUSTED",
                unit_contract_version=str(
                    rd.get("unit_contract_version") or default_unit_contract_version
                ),
                open=_fv(
                    rd["raw_open"],
                    rd["raw_open_quality"],
                    rd["raw_open_reason"],
                    numeric=True,
                ),
                high=_fv(
                    rd["raw_high"],
                    rd["raw_high_quality"],
                    rd["raw_high_reason"],
                    numeric=True,
                ),
                low=_fv(
                    rd["raw_low"],
                    rd["raw_low_quality"],
                    rd["raw_low_reason"],
                    numeric=True,
                ),
                close=_fv(
                    rd["raw_close"],
                    rd["raw_close_quality"],
                    rd["raw_close_reason"],
                    numeric=True,
                ),
                preclose=_fv(
                    rd["raw_preclose"],
                    rd["raw_preclose_quality"],
                    rd["raw_preclose_reason"],
                    numeric=True,
                ),
                volume=_fv(
                    rd["raw_volume"],
                    rd["volume_quality"],
                    rd["volume_reason"],
                    integer=True,
                ),
                amount=_fv(
                    rd["raw_amount"],
                    rd["amount_quality"],
                    rd["amount_reason"],
                    numeric=True,
                ),
                turn=_fv(
                    rd["raw_turn_value"],
                    rd["raw_turn_quality"],
                    rd["raw_turn_reason"],
                    numeric=True,
                ),
                tradestatus=_fv(
                    rd["raw_tradestatus_value"],
                    rd["raw_tradestatus_quality"],
                    rd["raw_tradestatus_reason"],
                ),
                is_st=_fv(
                    rd["raw_is_st_value"],
                    rd["raw_is_st_quality"],
                    rd["raw_is_st_reason"],
                ),
                returned_fields=f_tup,
            )
            out.setdefault(sym, {})[sdate] = (
                obs,
                f_tup,
                obs_c,
                obs_s.isoformat(),
                obs_c.isoformat(),
            )
    return out
