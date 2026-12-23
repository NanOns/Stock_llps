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
from dataclasses import dataclass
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


@dataclass(frozen=True)
class RawPrecloseGapEdge:
    """真实相邻有效交易 Bar 之间的 RAW preclose 断口边（跨停牌/稀疏补缺安全）。"""

    prev_session: date | None
    current_session: date
    prev_raw_close: Decimal
    current_raw_preclose: Decimal


def verify_gap_edge_explained_by_factor_series(
    edge: RawPrecloseGapEdge,
    series: BaoAdjustFactorSeries,
) -> tuple[bool, str]:
    """核证单条真实有效 Bar RAW 断口边是否被官方因子序列合法解释且 QFQ 连续。"""
    from stock_a.sources.baostock.adjust_factors import (
        resolve_applicable_fore_adjust_factor,
    )

    if edge.prev_session is not None:
        has_event = any(
            edge.prev_session < r.divid_operate_date <= edge.current_session
            for r in series.rows
        )
    else:
        has_event = any(
            r.divid_operate_date == edge.current_session for r in series.rows
        )
    if not has_event:
        return False, "RAW_PRECLOSE_GAP_FACTOR_EVENT_MISSING"

    if edge.prev_session is not None:
        try:
            f_prev = resolve_applicable_fore_adjust_factor(series, edge.prev_session)
            f_cur = resolve_applicable_fore_adjust_factor(series, edge.current_session)
        except BaoAdjustFactorError:
            return False, "RAW_PRECLOSE_GAP_FACTOR_ANCHOR_MISSING"
        qfq_prev_close = edge.prev_raw_close * f_prev
        qfq_cur_preclose = edge.current_raw_preclose * f_cur
        if qfq_prev_close <= Decimal("0") or qfq_cur_preclose <= Decimal("0"):
            return False, "RAW_PRECLOSE_GAP_FACTOR_CONTINUITY_MISMATCH"
        abs_diff = abs(qfq_cur_preclose - qfq_prev_close)
        rel_diff = abs_diff / qfq_prev_close
        if abs_diff > Decimal("0.01") and rel_diff > Decimal("0.005"):
            return False, "RAW_PRECLOSE_GAP_FACTOR_CONTINUITY_MISMATCH"
    return True, "OK"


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
    raw_preclose_gap_dates_by_symbol: Mapping[str, Sequence[date]] | None = None,
    raw_preclose_gap_edges_by_symbol: Mapping[str, Sequence[RawPrecloseGapEdge]]
    | None = None,
    allow_confirmed_event_removal: bool = False,
    query_timeout_seconds: float = 30.0,
    max_api_calls_per_batch: int | None = None,
    max_login_batches: int | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
    skip_daily_market_scan: bool = False,
    enforce_ready_clock: bool = True,
    progress_callback: Callable[[Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """统一获取目标证券在统一后验基准（cutoff）下的合法官方复权因子完整序列。

    设计原则：
    - BaoStock query_adjust_factor 返回当前后验基准（NON_PIT），查询 end_date 与 observed_through_session
      统一对齐至 cutoff，防止历史窗口补缺（window_end < cutoff）触发 divid_operate_date > observed_through_session
      或降级覆盖；
    - 当日/期间已覆盖且无新除权且无 RAW 断口的证券直接复用 PG 覆盖（0 次单股网络请求）；
    - 严禁把失败、截断、未就绪空返回、命中 RAW 断口或已有历史事件的空返回默认成 factor=1。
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
    # S07-3：单股 query_adjust_factor 以 end_date=cutoff 查询并返回后验全历史基准，
    # 因此统一以 effective_obs = cutoff 作为观察基准与覆盖推进上界，杜绝 window_end < cutoff 错位与降级。
    effective_obs = cutoff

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
            "effective_observation_session": effective_obs,
            "series_by_symbol": {},
            "refreshed_series_list": (),
            "advanced_no_event_symbols": (),
            "ex_dividend_symbols": (),
            "ex_dividend_events_by_symbol": {},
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
    gap_edges_map: dict[str, tuple[RawPrecloseGapEdge, ...]] = {}
    if isinstance(raw_preclose_gap_edges_by_symbol, Mapping):
        for raw_k, raw_edges in raw_preclose_gap_edges_by_symbol.items():
            norm = normalize_baostock_symbol(raw_k)
            if norm is None:
                continue
            valid_edges = tuple(
                e for e in (raw_edges or ()) if isinstance(e, RawPrecloseGapEdge)
            )
            if valid_edges:
                gap_edges_map[norm] = valid_edges
    gap_dates_map: dict[str, frozenset[date]] = {}
    if isinstance(raw_preclose_gap_dates_by_symbol, Mapping):
        for raw_k, raw_ds in raw_preclose_gap_dates_by_symbol.items():
            norm = normalize_baostock_symbol(raw_k)
            if norm is None:
                continue
            ds = frozenset(d for d in (raw_ds or ()) if type(d) is date)
            if ds:
                gap_dates_map[norm] = ds
    gap_set = (
        {
            norm
            for s in raw_preclose_gap_symbols
            if (norm := normalize_baostock_symbol(s)) is not None
        }
        | set(gap_dates_map.keys())
        | set(gap_edges_map.keys())
    )

    # 1. 优先只读加载 PG 已有单股因子覆盖（0131 未迁移时自动返回 {}，绝不宽泛吞掉真实 PG 异常）
    stored_series: dict[str, BaoAdjustFactorSeries] = {}
    if isinstance(config, Mapping) and "postgresql" in config:
        try:
            stored_series = factor_pg.read_symbol_adjust_factor_series(
                config, symbols=norm_syms
            )
        except BaoAdjustFactorError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise BaoAdjustFactorError(
                "FACTOR_PG_READ_FAILED",
                f"只读加载 PG 已存官方复权因子覆盖失败，拒绝盲目降级为全池无覆盖：{exc}",
            ) from exc

    total_api_calls = 0
    daily_api_calls = 0
    symbol_api_calls = 0
    total_login_batches = 0
    errors: list[dict[str, Any]] = []
    daily_ex_dividend_rows: dict[tuple[str, date], BaoAdjustFactorRow] = {}
    daily_ex_dividend_syms: set[str] = set()
    daily_scan_ok = True
    verified_daily_days: set[date] = set()
    max_daily_clock: tuple[datetime, datetime] | None = None

    # 2. 按日批量因子扫描：
    # - 对已覆盖股票，核验 (oldest_obs, effective_obs] 是否发生新除权；
    # - S07-2：即使首次初始化/强刷无 reusable_candidates，也扫描 effective_obs 当日按日清单（仅 1 次请求），
    #   用于确认当日盘后就绪状态并与单股返回交叉核验，防止单股空响应绕过当日事件核验。
    reusable_candidates = [
        sym
        for sym in norm_syms
        if sym in stored_series
        and sym not in force_set
        and sym not in gap_set
        and stored_series[sym].query_start_date
        <= required_start_by_symbol.get(sym, effective_obs)
    ]
    need_daily_from: date | None = None
    if not skip_daily_market_scan and reusable_candidates:
        oldest_obs = min(
            stored_series[sym].observed_through_session for sym in reusable_candidates
        )
        if oldest_obs < effective_obs:
            need_daily_from = oldest_obs

    cal_sessions: tuple[date, ...] = ()
    if need_daily_from is not None:
        # S12：按日除权扫描必须基于完整权威官方日历，杜绝调用方传入非连续输出窗口导致中间交易日漏扫；
        # 仅当权威日历未覆盖该测试日期区间时才回退调用方提供的 official_sessions。
        auth_sessions = _load_sessions_through(effective_obs)
        if (
            auth_sessions
            and min(auth_sessions) <= need_daily_from
            and max(auth_sessions) >= effective_obs
        ):
            cal_sessions = tuple(sorted(set(auth_sessions)))
        elif (
            official_sessions
            and min(official_sessions) <= need_daily_from
            and max(official_sessions) >= effective_obs
        ):
            cal_sessions = tuple(sorted(set(official_sessions)))
        else:
            cal_sessions = tuple(sorted(set(auth_sessions)))
        scan_days = tuple(
            d for d in cal_sessions if need_daily_from < d <= effective_obs
        )
    elif not skip_daily_market_scan:
        # 仅当存在需首次拉取或强刷的股票时，扫描 effective_obs 当日 1 次按日清单作交叉核验
        need_any_fetch = any(
            sym not in stored_series
            or sym in force_set
            or sym in gap_set
            or stored_series[sym].observed_through_session < effective_obs
            or stored_series[sym].query_start_date
            > required_start_by_symbol.get(sym, effective_obs)
            for sym in norm_syms
        )
        scan_days = (effective_obs,) if need_any_fetch else ()
    else:
        scan_days = ()

    if scan_days:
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
                if (
                    max_login_batches is not None
                    and total_login_batches >= max_login_batches
                ):
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": day_iso,
                            "status": "NOT_ATTEMPTED_BUDGET",
                            "error_code": "MAX_LOGIN_BATCHES_EXHAUSTED",
                            "error_message": "按日复权因子扫描超出本任务剩余登录批次预算",
                        }
                    )
                    daily_scan_ok = False
                    break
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
                    "effective_observation_session": effective_obs,
                    "series_by_symbol": {},
                    "refreshed_series_list": (),
                    "advanced_no_event_symbols": (),
                    "ex_dividend_symbols": (),
                    "ex_dividend_events_by_symbol": {},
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

            # S08 就绪判定：区分「非空当日合法清单」与「空响应」
            # - 非空合法当日按日清单（所有行 dividOperateDate == day 且正数校验通过）且捕获不早于当日收盘 15:00，
            #   本身即直接证明服务端已发布当日复权因子（满足 18:00:32 / 18:10 合法就绪可用），不因 18:30 机械拒收；
            # - 空响应无法区分「真零除权」与「未发布」，仍须严格晚于 18:30 盘后就绪门槛，绝不将早于 18:30 的空响应当零除权或写缓存。
            if enforce_ready_clock:
                dt_c_bj = dt_c.astimezone(SHANGHAI_TZ)
                if int(parsed_day.get("total_row_count") or 0) > 0:
                    close_dt = datetime(
                        day.year,
                        day.month,
                        day.day,
                        15,
                        0,
                        tzinfo=SHANGHAI_TZ,
                    )
                    if dt_c_bj < close_dt:
                        errors.append(
                            {
                                "api": "query_daily_adjust_factor",
                                "session_date": day_iso,
                                "status": "RESPONSE_NOT_READY",
                                "error_code": "DAILY_FACTOR_BEFORE_MARKET_CLOSE",
                                "error_message": (
                                    f"按日复权因子捕获时间 {c_iso} 早于 {day_iso} 15:00 收盘，"
                                    "不得将盘中异常响应当作盘后完整按日因子证据"
                                ),
                            }
                        )
                        daily_scan_ok = False
                        break
                else:
                    ready_dt = datetime(
                        day.year,
                        day.month,
                        day.day,
                        BAOSTOCK_READY_HOUR,
                        BAOSTOCK_READY_MINUTE,
                        tzinfo=SHANGHAI_TZ,
                    )
                    if dt_c_bj < ready_dt:
                        errors.append(
                            {
                                "api": "query_daily_adjust_factor",
                                "session_date": day_iso,
                                "status": "RESPONSE_NOT_READY",
                                "error_code": "DAILY_FACTOR_NOT_READY_YET",
                                "error_message": (
                                    f"按日复权因子空响应捕获时间 {c_iso} 早于 {day_iso} "
                                    f"{BAOSTOCK_READY_HOUR:02d}:{BAOSTOCK_READY_MINUTE:02d} 盘后就绪门槛，"
                                    "不得将空响应当作完整零除权证据"
                                ),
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
            if max_daily_clock is None or dt_c > max_daily_clock[1]:
                max_daily_clock = (dt_s, dt_c)

    # 3. 分类：哪些可直接复用 PG 覆盖（0 次单股网络请求），哪些必须查单股 query_adjust_factor
    series_by_symbol: dict[str, BaoAdjustFactorSeries] = {}
    advanced_no_event_symbols: list[str] = []
    need_single_fetch: list[str] = []
    failed_symbols: dict[str, str] = {}

    for sym in norm_syms:
        req_start = required_start_by_symbol.get(sym, effective_obs)
        existing = stored_series.get(sym)
        if (
            existing is not None
            and sym not in force_set
            and sym not in gap_set
            and sym not in daily_ex_dividend_syms
            and existing.query_start_date <= req_start
        ):
            if existing.observed_through_session >= effective_obs:
                series_by_symbol[sym] = existing
                continue
            # 只要 (existing.observed_through_session, effective_obs] 全部官方交易日均经按日因子核验且无该股除权
            if daily_scan_ok and scan_days:
                needed_tail = {
                    d
                    for d in scan_days
                    if existing.observed_through_session < d <= effective_obs
                }
                if needed_tail and needed_tail.issubset(verified_daily_days):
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
                        observed_through_session=effective_obs,
                        coverage_status=existing.coverage_status,
                        rows=existing.rows,
                        observed_started_at=adv_s,
                        observed_completed_at=adv_c,
                        query_end_date=max(
                            effective_obs,
                            existing.query_end_date
                            or existing.observed_through_session,
                        ),
                    )
                    advanced_no_event_symbols.append(sym)
                    continue
        need_single_fetch.append(sym)

    # 4. 对必要证券先查单股原始缓存，再同会话批量拉取 query_adjust_factor
    obs_ctx = effective_obs.isoformat()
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
        cfg_batch = 100
        if isinstance(config, Mapping):
            primary_cfg = (config.get("source_policy") or {}).get("baostock_primary")
            if isinstance(primary_cfg, Mapping):
                rb_cfg = primary_cfg.get("request_budget")
                if isinstance(rb_cfg, Mapping):
                    cfg_batch = int(rb_cfg.get("max_api_calls_per_batch") or 100)
        batch_size = max(
            1,
            int(max_api_calls_per_batch)
            if max_api_calls_per_batch is not None
            else cfg_batch,
        )
        for offset in range(0, len(cache_miss_syms), batch_size):
            if (
                max_login_batches is not None
                and total_login_batches >= max_login_batches
            ):
                for rem_sym in cache_miss_syms[offset:]:
                    failed_symbols[rem_sym] = "MAX_LOGIN_BATCHES_EXHAUSTED"
                break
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
                    "effective_observation_session": effective_obs,
                    "series_by_symbol": series_by_symbol,
                    "refreshed_series_list": tuple(refreshed_series_list),
                    "advanced_no_event_symbols": tuple(advanced_no_event_symbols),
                    "ex_dividend_symbols": tuple(sorted(daily_ex_dividend_syms)),
                    "ex_dividend_events_by_symbol": {},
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

    # 5. 逐股规范化、就绪门槛、已知事件/RAW断口交叉核验、写入合法原始缓存
    daily_ex_div_by_sym: dict[str, list[tuple[date, BaoAdjustFactorRow]]] = {}
    for (ev_sym, ev_day), ev_row in daily_ex_dividend_rows.items():
        daily_ex_div_by_sym.setdefault(ev_sym, []).append((ev_day, ev_row))
    obs_ready_dt = datetime(
        effective_obs.year,
        effective_obs.month,
        effective_obs.day,
        BAOSTOCK_READY_HOUR,
        BAOSTOCK_READY_MINUTE,
        tzinfo=SHANGHAI_TZ,
    )
    for sym in need_single_fetch:
        if sym in failed_symbols:
            continue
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

        existing = stored_series.get(sym)
        rows_by_op = {r.divid_operate_date: r for r in factor_rows}

        # S07-2 / S08 护栏 1：空响应完整性与就绪校验
        if not factor_rows:
            if sym in gap_set:
                failed_symbols[sym] = "RAW_PRECLOSE_GAP_FACTOR_MISSING"
                continue
            if (
                existing is not None
                and existing.coverage_status == "COMPLETE_EVENTS"
                and not allow_confirmed_event_removal
            ):
                failed_symbols[sym] = "KNOWN_EVENTS_MISSING_IN_EMPTY_RESPONSE"
                continue
            if enforce_ready_clock and (
                dt_c.astimezone(SHANGHAI_TZ) < obs_ready_dt
                or (bool(scan_days) and not daily_scan_ok)
            ):
                failed_symbols[sym] = "SYMBOL_FACTOR_NOT_READY_YET"
                continue
        else:
            # S08 / S09-3 护栏 2：非空旧因子/截短响应/漏项完整性校验（按真实有效 Bar 边核证，支持跨停牌除权与历史已覆盖事件）
            sym_gap_edges = gap_edges_map.get(sym)
            sym_gap_dates = gap_dates_map.get(sym)
            if sym_gap_edges:
                cand_series = BaoAdjustFactorSeries(
                    source_symbol=sym,
                    source_code=sym.lower(),
                    query_start_date=sym_start,
                    observed_through_session=effective_obs,
                    coverage_status="COMPLETE_EVENTS",
                    rows=factor_rows,
                    observed_started_at=dt_s,
                    observed_completed_at=dt_c,
                    query_end_date=cutoff,
                )
                edge_fail_code: str | None = None
                for g_edge in sym_gap_edges:
                    ok_edge, reason_edge = verify_gap_edge_explained_by_factor_series(
                        g_edge, cand_series
                    )
                    if not ok_edge:
                        edge_fail_code = reason_edge
                        break
                if edge_fail_code is not None:
                    if (
                        existing is not None
                        and factor_rows == existing.rows
                        and existing.observed_through_session < effective_obs
                    ):
                        failed_symbols[sym] = "RAW_PRECLOSE_GAP_FACTOR_STALE"
                    else:
                        failed_symbols[sym] = edge_fail_code
                    continue
            elif sym_gap_dates:
                if any(g_d not in rows_by_op for g_d in sym_gap_dates):
                    if (
                        existing is not None
                        and factor_rows == existing.rows
                        and existing.observed_through_session < effective_obs
                    ):
                        failed_symbols[sym] = "RAW_PRECLOSE_GAP_FACTOR_STALE"
                    else:
                        failed_symbols[sym] = "RAW_PRECLOSE_GAP_FACTOR_EVENT_MISSING"
                    continue
            elif (
                sym in gap_set
                and existing is not None
                and factor_rows == existing.rows
                and existing.observed_through_session < effective_obs
            ):
                failed_symbols[sym] = "RAW_PRECLOSE_GAP_FACTOR_STALE"
                continue

            # (2b) 已有完整历史多事件时，新非空响应若漏掉区间内任一已知旧事件日期（如较旧截短响应或网络截断），
            #      默认拒收；若是官方对已有事件 foreAdjustFactor 数值修订或新增事件则正常放行；
            #      确证官方删除旧事件时仅可通过显式 allow_confirmed_event_removal=True 放行。
            if (
                existing is not None
                and existing.coverage_status == "COMPLETE_EVENTS"
                and not allow_confirmed_event_removal
            ):
                expected_existing_dates = {
                    r.divid_operate_date
                    for r in existing.rows
                    if sym_start <= r.divid_operate_date <= cutoff
                }
                if expected_existing_dates - set(rows_by_op.keys()):
                    failed_symbols[sym] = "KNOWN_EVENTS_MISSING_IN_RESPONSE"
                    continue

            # (2c) 18:30 前且按日清单未证明就绪（例如 17:30 RAW 已到但按日空响应被拒收），
            #      若单股仅返回旧历史非空序列（不含 effective_obs 当日事件），严禁绕过就绪冒充今日完成！
            if (
                enforce_ready_clock
                and dt_c.astimezone(SHANGHAI_TZ) < obs_ready_dt
                and bool(scan_days)
                and not daily_scan_ok
                and effective_obs not in rows_by_op
            ):
                failed_symbols[sym] = "SYMBOL_FACTOR_NOT_READY_YET"
                continue

        # 交叉核验：若当日/期间按日清单报告了该股除权事件，单股完整序列必须包含且 foreAdjustFactor 一致
        cross_mismatch = False
        for ev_day, ev_row in daily_ex_div_by_sym.get(sym, ()):
            matched = rows_by_op.get(ev_day)
            if matched is None:
                cross_mismatch = True
                break
            if (
                ev_day == factor_rows[-1].divid_operate_date
                and matched.fore_adjust_factor != ev_row.fore_adjust_factor
            ):
                cross_mismatch = True
                break
        if cross_mismatch:
            failed_symbols[sym] = "DAILY_AND_SYMBOL_FACTOR_MISMATCH"
            continue

        # 若本轮在单股完整序列中发现新增或变更的除权事件，也纳入官方除权事件集合（补齐按日清单漏项）
        if existing is not None and factor_rows != existing.rows:
            daily_ex_dividend_syms.add(sym)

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
            observed_through_session=effective_obs,
            coverage_status=cov_status,
            rows=factor_rows,
            observed_started_at=dt_s,
            observed_completed_at=dt_c,
            query_end_date=cutoff,
        )
        series_by_symbol[sym] = series_obj
        refreshed_series_list.append(series_obj)

    ex_div_events_by_sym: dict[str, tuple[date, ...]] = {
        s: tuple(sorted({d for d, _ in ev_list}))
        for s, ev_list in daily_ex_div_by_sym.items()
    }

    status_out = "COMPLETED" if not failed_symbols else "PARTIAL_FAILED"
    return {
        "status": status_out,
        "effective_observation_session": effective_obs,
        "series_by_symbol": series_by_symbol,
        "refreshed_series_list": tuple(refreshed_series_list),
        "advanced_no_event_symbols": tuple(advanced_no_event_symbols),
        "ex_dividend_symbols": tuple(sorted(daily_ex_dividend_syms)),
        "ex_dividend_events_by_symbol": ex_div_events_by_sym,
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
    verified_suspended_nobar_by_symbol: Mapping[
        str, Mapping[date, tuple[tuple[str, ...], datetime, datetime]]
    ]
    | None = None,
) -> dict[str, Any]:
    """基于合法 RAW3 观察值（含已核验确证停牌 NoBar 证据）与官方因子序列生成标准 BaoStockPriceWindowRecord 与尝试台账。"""
    offsets = request_attempt_offsets or {}
    nobar_evidence_by_sym = verified_suspended_nobar_by_symbol or {}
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
        nobar_map = nobar_evidence_by_sym.get(sym) or {}
        series = factor_series_by_symbol[sym]
        factor_started = series.observed_started_at or series.observed_completed_at
        factor_completed = series.observed_completed_at

        if not raw_map:
            # S16-1：整窗无实际 Bar 时，仅当窗口内全部有效交易日均有已核验确证停牌 NoBar 证据
            # （合法 RAW 请求 + 完整 BAOSTOCK_UNIVERSE SUSPENDED + 真实非空表头与时钟），
            # 才允许生成合法无 Bar 的本地 QFQ 占位与真实零行计数（NO_DATA）；
            # 未知缺 Bar 或缺证日必须保持失败未完成，绝不假停牌或虚构价格/时钟。
            all_verified_suspended = bool(nobar_map) and all(
                d in nobar_map for d in sym_sessions
            )
            nobar_fields: tuple[str, ...] | None = None
            nobar_started: datetime | None = factor_started
            nobar_completed: datetime | None = factor_completed
            if all_verified_suspended:
                for d in sym_sessions:
                    nf_tup, ns_dt, nc_dt = nobar_map[d]
                    if not nf_tup or ns_dt is None or nc_dt is None or nc_dt < ns_dt:
                        all_verified_suspended = False
                        break
                    if nobar_fields is None:
                        nobar_fields = tuple(str(f) for f in nf_tup)
                    if nobar_started is None or ns_dt < nobar_started:
                        nobar_started = ns_dt
                    if nobar_completed is None or nc_dt > nobar_completed:
                        nobar_completed = nc_dt
            if (
                not all_verified_suspended
                or not nobar_fields
                or nobar_started is None
                or nobar_completed is None
            ):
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
            if nobar_completed < nobar_started:
                nobar_started = nobar_completed
            sym_records = [
                BaoStockPriceWindowRecord(
                    source_symbol=sym,
                    requested_source_code=sym.lower(),
                    source_code=sym.lower(),
                    session_date=d,
                    raw_observation=None,
                    qfq_ohlc=None,
                    qfq_observation=None,
                    response_fields_by_coordinate={"FORWARD_ADJUSTED": nobar_fields},
                    raw_captured_at=None,
                    qfq_captured_at=None,
                    coverage_status="NO_BAR_IN_EITHER_COORDINATE_UNKNOWN",
                )
                for d in sym_sessions
            ]
            qfq_ok_symbols.append(sym)
            qfq_records_by_symbol[sym] = sym_records
            qfq_attempts[sym] = {
                "request_started_at": nobar_started.isoformat(),
                "request_completed_at": nobar_completed.isoformat(),
                "status": "RESPONSE_RECEIVED",
                "response_row_count": 0,
                "attempt_count": int(offsets.get(sym, 0) or 0) + 1,
                "local_error": None,
                "returned_fields": nobar_fields,
                "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
            }
            continue

        sym_records: list[BaoStockPriceWindowRecord] = []
        sym_started_dt: datetime | None = factor_started
        sym_completed_dt: datetime | None = factor_completed
        sym_fields: tuple[str, ...] | None = None
        compute_err: str | None = None

        for d in sym_sessions:
            entry = raw_map.get(d)
            if entry is None:
                # 合法无 Bar 日（如确证停牌 TARGET_MISSING）保持无 qfq_observation，绝不伪造价格
                nb_ev = nobar_map.get(d)
                if nb_ev is not None:
                    nf_tup, ns_dt, nc_dt = nb_ev
                    if sym_fields is None and nf_tup:
                        sym_fields = tuple(str(f) for f in nf_tup)
                    if ns_dt is not None and (
                        sym_started_dt is None or ns_dt < sym_started_dt
                    ):
                        sym_started_dt = ns_dt
                    if nc_dt is not None and (
                        sym_completed_dt is None or nc_dt > sym_completed_dt
                    ):
                        sym_completed_dt = nc_dt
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
                factor_completed
                if factor_completed is not None and factor_completed > raw_cap_dt
                else raw_cap_dt
            )
            if sym_started_dt is None or raw_cap_dt < sym_started_dt:
                sym_started_dt = raw_cap_dt
            if sym_completed_dt is None or row_cap_dt > sym_completed_dt:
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

        if sym_started_dt is None or sym_completed_dt is None:
            now_utc = datetime.now(timezone.utc)
            sym_started_dt = sym_started_dt or now_utc
            sym_completed_dt = sym_completed_dt or sym_started_dt
        if sym_completed_dt < sym_started_dt:
            sym_started_dt = sym_completed_dt

        present_rows = sum(1 for r in sym_records if r.qfq_observation is not None)
        if sym_fields:
            sym_records = [
                (
                    BaoStockPriceWindowRecord(
                        source_symbol=r.source_symbol,
                        requested_source_code=r.requested_source_code,
                        source_code=r.source_code,
                        session_date=r.session_date,
                        raw_observation=r.raw_observation,
                        qfq_ohlc=r.qfq_ohlc,
                        qfq_observation=r.qfq_observation,
                        response_fields_by_coordinate={"FORWARD_ADJUSTED": sym_fields},
                        raw_captured_at=r.raw_captured_at,
                        qfq_captured_at=r.qfq_captured_at,
                        coverage_status=r.coverage_status,
                        valuation=r.valuation,
                    )
                    if r.qfq_observation is None and not r.response_fields_by_coordinate
                    else r
                )
                for r in sym_records
            ]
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


def _resolve_authoritative_calendar_for_gap_check(
    cutoff: date,
    *,
    min_obs_date: date | None,
    official_sessions: Sequence[date] | None = None,
) -> tuple[date, ...]:
    """解析覆盖 [min_obs_date, cutoff] 的权威官方交易日历，供跨日内部缺 Bar 核验统一复用。"""
    from stock_a.application.trading_day_resolver import _load_sessions_through

    if official_sessions:
        cand_cal = tuple(
            sorted({d for d in official_sessions if type(d) is date and d <= cutoff})
        )
        if cand_cal and (min_obs_date is None or cand_cal[0] <= min_obs_date):
            return cand_cal
    auth_cal = tuple(
        sorted({d for d in _load_sessions_through(cutoff) if type(d) is date})
    )
    if auth_cal and (min_obs_date is None or auth_cal[0] <= min_obs_date):
        return auth_cal
    if official_sessions:
        return tuple(
            sorted({d for d in official_sessions if type(d) is date and d <= cutoff})
        )
    return auth_cal


def resolve_valid_init_left_boundary_pairs_in_cursor(
    cursor: Any,
    *,
    min_stored_day: date | None,
    candidates: Sequence[tuple[date, str]],
) -> set[tuple[date, str]]:
    """S18 P1-1：核验窗口内首次复牌无前根候选是否属于合法历史左边界。

    当且仅当权威官方交易日历完整覆盖 [min_stored_day, day] 且在闭开区间
    [min_stored_day, day) 内的每一个官方交易日，该股均具备权威解释：
    1. 双坐标确证停牌行；
    2. COMPLETE BAOSTOCK_UNIVERSE 确证停牌且无活跃冲突；
    3. 严格早于合法 ipo_date；
    4. 与 completeness_ledger / baostock_price_facts 同口径的已证 IPO 当日
       RAW TARGET_PRESENT 且 QFQ TARGET_MISSING(QFQ_BAR_NOT_RETURNED, qfq_price_quality=UNKNOWN) 合法例外；
    才认定 (day, sym) 为合法历史左边界并豁免 missing_prev。
    任一中间官方交易日缺乏权威解释时，绝不豁免（保持真实内部缺口阻断）。
    """
    from bisect import bisect_left

    if min_stored_day is None or not candidates:
        return set()
    normalized = sorted(
        {
            (d, str(sym).strip().upper())
            for d, sym in candidates
            if type(d) is date and d > min_stored_day and str(sym).strip()
        }
    )
    if not normalized:
        return set()

    max_cand_day = max(d for d, _ in normalized)
    cal_sessions = _resolve_authoritative_calendar_for_gap_check(
        max_cand_day,
        min_obs_date=min_stored_day,
    )
    if (
        not cal_sessions
        or cal_sessions[0] > min_stored_day
        or cal_sessions[-1] < max_cand_day
    ):
        return set()

    lo = bisect_left(cal_sessions, min_stored_day)
    req_days_by_cand: dict[tuple[date, str], tuple[date, ...]] = {}
    check_syms_set: set[str] = set()
    check_days_set: set[date] = set()
    for day, sym in normalized:
        hi = bisect_left(cal_sessions, day)
        req_days = tuple(cal_sessions[lo:hi])
        if not req_days:
            continue
        req_days_by_cand[(day, sym)] = req_days
        check_syms_set.add(sym)
        check_days_set.update(req_days)
    if not req_days_by_cand:
        return set()

    check_syms = sorted(check_syms_set)
    check_days = sorted(check_days_set)

    dual_suspended_pairs: set[tuple[str, date]] = set()
    active_conflict_pairs: set[tuple[str, date]] = set()
    ipo_qfq_not_returned_pairs: set[tuple[str, date]] = set()
    cursor.execute(
        """SELECT source_symbol,
                  session_date,
                  (bar_status = 'TARGET_PRESENT'
                   AND qfq_bar_status = 'TARGET_PRESENT'
                   AND raw_tradestatus_quality = 'OBSERVED'
                   AND raw_tradestatus_value::text = '0'
                   AND qfq_tradestatus_quality = 'OBSERVED'
                   AND qfq_tradestatus_value::text = '0') AS is_dual_suspended,
                  (raw_tradestatus_value::text = '1'
                   OR qfq_tradestatus_value::text = '1') AS has_active_tradestatus,
                  (bar_status = 'TARGET_PRESENT'
                   AND qfq_bar_status = 'TARGET_MISSING'
                   AND qfq_bar_reason = 'QFQ_BAR_NOT_RETURNED'
                   AND qfq_price_quality = 'UNKNOWN') AS is_ipo_qfq_not_returned_candidate
           FROM stock.source_raw_daily
           WHERE source_symbol = ANY(%s::text[])
             AND session_date = ANY(%s::date[])""",
        (check_syms, check_days),
    )
    for row in cursor.fetchall():
        if not row[0] or type(row[1]) is not date:
            continue
        pair = (str(row[0]).upper(), row[1])
        if bool(row[2]):
            dual_suspended_pairs.add(pair)
        if bool(row[3]):
            active_conflict_pairs.add(pair)
        if len(row) > 4 and bool(row[4]):
            ipo_qfq_not_returned_pairs.add(pair)

    dir_suspended_pairs: set[tuple[str, date]] = set()
    cursor.execute(
        """SELECT d.source_symbol, d.session_date
           FROM stock.source_baostock_session_directory d
           JOIN stock.source_session_completeness u
             ON u.source_domain = 'BAOSTOCK_UNIVERSE'
            AND u.session_date = d.session_date
            AND u.completeness_status = 'COMPLETE'
            AND u.scope_capture_id = d.source_capture_id
           WHERE d.source_symbol = ANY(%s::text[])
             AND d.session_date = ANY(%s::date[])
             AND d.trade_status = 'SUSPENDED'""",
        (check_syms, check_days),
    )
    for row in cursor.fetchall():
        if row[0] and type(row[1]) is date:
            dir_suspended_pairs.add((str(row[0]).upper(), row[1]))

    ipo_by_sym: dict[str, date] = {}
    cursor.execute(
        """SELECT source_symbol, min(ipo_date)
           FROM stock.source_baostock_stock_basic
           WHERE source_symbol = ANY(%s::text[])
             AND field_quality <> 'CONFLICT_QUARANTINED'
           GROUP BY source_symbol""",
        (check_syms,),
    )
    for row in cursor.fetchall():
        if row[0] and type(row[1]) is date:
            ipo_by_sym[str(row[0]).upper()] = row[1]

    valid_pairs: set[tuple[date, str]] = set()
    for (day, sym), req_days in req_days_by_cand.items():
        ipo_d = ipo_by_sym.get(sym)
        if all(
            (sym, m_d) in dual_suspended_pairs
            or (
                (sym, m_d) in dir_suspended_pairs
                and (sym, m_d) not in active_conflict_pairs
            )
            or (ipo_d is not None and m_d < ipo_d)
            or (
                ipo_d is not None
                and m_d == ipo_d
                and (sym, m_d) in ipo_qfq_not_returned_pairs
            )
            for m_d in req_days
        ):
            valid_pairs.add((day, sym))
    return valid_pairs


def _find_unexplained_mid_days_in_cursor(
    cursor: Any | None,
    *,
    edge_pairs: Sequence[tuple[str, date, date]],
    known_suspended_by_symbol: Mapping[str, set[date]],
    cutoff: date,
    official_sessions: Sequence[date] | None = None,
    check_pg_suspended_rows: bool = False,
) -> dict[tuple[str, date, date], tuple[date, ...]]:
    """S14-3 / S15-3：统一核验每条 (sym, prev_d, cur_d) 跨日边之间的官方交易日是否全有权威非交易证据。

    严格区分「确证停牌/非上市」与「真实内部缺失交易 Bar」：
    - 权威非交易证据包括：调用方已知停牌日、PG 已存停牌行（tradestatus='0'）、
      完整 BAOSTOCK_UNIVERSE 目录确证停牌（SUSPENDED）、主资料非上市区间（< ipo_date 或 > out_date）；
    - 无中间官方交易日（如相邻交易日）时零 SQL 开销直接返回空 dict；
    - 返回每条存在未解释中间官方交易日的边及其缺失日集合。
    """
    from bisect import bisect_left, bisect_right

    if not edge_pairs:
        return {}
    min_obs_date = min(prev_d for _sym, prev_d, _cur_d in edge_pairs)
    cal_sessions = _resolve_authoritative_calendar_for_gap_check(
        cutoff,
        min_obs_date=min_obs_date,
        official_sessions=official_sessions,
    )
    if not cal_sessions:
        return {}

    unexplained_mid_days_by_sym: dict[str, set[date]] = {}
    candidate_mids_by_edge: dict[tuple[str, date, date], list[date]] = {}
    all_mid_days: set[date] = set()
    for sym, prev_d, cur_d in edge_pairs:
        sym_u = sym.upper()
        lo = bisect_right(cal_sessions, prev_d)
        hi = bisect_left(cal_sessions, cur_d)
        if hi <= lo:
            continue
        susp_set = known_suspended_by_symbol.get(sym_u, set())
        mids = [m_d for m_d in cal_sessions[lo:hi] if m_d not in susp_set]
        if mids:
            candidate_mids_by_edge[(sym_u, prev_d, cur_d)] = mids
            unexplained_mid_days_by_sym.setdefault(sym_u, set()).update(mids)
            all_mid_days.update(mids)

    if not candidate_mids_by_edge:
        return {}

    pg_suspended_pairs: set[tuple[str, date]] = set()
    dir_suspended_pairs: set[tuple[str, date]] = set()
    listing_bounds_by_sym: dict[str, tuple[date | None, date | None]] = {}
    if cursor is not None and unexplained_mid_days_by_sym and all_mid_days:
        check_syms = sorted(unexplained_mid_days_by_sym.keys())
        check_days = sorted(all_mid_days)
        if check_pg_suspended_rows:
            cursor.execute(
                """
                SELECT source_symbol, session_date
                FROM stock.source_raw_daily
                WHERE source_symbol = ANY(%s::text[])
                  AND session_date = ANY(%s::date[])
                  AND bar_status = 'TARGET_PRESENT'
                  AND raw_tradestatus_quality = 'OBSERVED'
                  AND raw_tradestatus_value::text = '0'
                """,
                (check_syms, check_days),
            )
            for r in cursor.fetchall():
                if r[0] and type(r[1]) is date:
                    pg_suspended_pairs.add((str(r[0]).upper(), r[1]))
        cursor.execute(
            """
            SELECT d.source_symbol, d.session_date
            FROM stock.source_baostock_session_directory d
            JOIN stock.source_session_completeness u
              ON u.source_domain = 'BAOSTOCK_UNIVERSE'
             AND u.session_date = d.session_date
             AND u.completeness_status = 'COMPLETE'
             AND u.scope_capture_id = d.source_capture_id
            WHERE d.source_symbol = ANY(%s::text[])
              AND d.session_date = ANY(%s::date[])
              AND d.trade_status = 'SUSPENDED'
            """,
            (check_syms, check_days),
        )
        for r in cursor.fetchall():
            if r[0] and type(r[1]) is date:
                dir_suspended_pairs.add((str(r[0]).upper(), r[1]))
        cursor.execute(
            """
            SELECT source_symbol, min(ipo_date), max(out_date)
            FROM stock.source_baostock_stock_basic
            WHERE source_symbol = ANY(%s::text[])
            GROUP BY source_symbol
            """,
            (check_syms,),
        )
        for r in cursor.fetchall():
            if r[0]:
                ipo_d = r[1] if type(r[1]) is date else None
                out_d = r[2] if type(r[2]) is date else None
                listing_bounds_by_sym[str(r[0]).upper()] = (ipo_d, out_d)

    def _mid_day_legally_untraded(sym_u: str, m_d: date) -> bool:
        if (sym_u, m_d) in pg_suspended_pairs:
            return True
        if (sym_u, m_d) in dir_suspended_pairs:
            return True
        bounds = listing_bounds_by_sym.get(sym_u)
        if bounds is not None:
            ipo_d, out_d = bounds
            if ipo_d is not None and m_d < ipo_d:
                return True
            if out_d is not None and m_d > out_d:
                return True
        return False

    out: dict[tuple[str, date, date], tuple[date, ...]] = {}
    for edge_key, mids in candidate_mids_by_edge.items():
        sym_u = edge_key[0]
        missing = tuple(
            m_d for m_d in mids if not _mid_day_legally_untraded(sym_u, m_d)
        )
        if missing:
            out[edge_key] = missing
    return out


def detect_raw_preclose_gap_edges_by_symbol(
    raw_observations_by_symbol: Mapping[
        str,
        Mapping[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
    ],
    *,
    config: Mapping[str, Any] | None = None,
    official_sessions: Sequence[date] | None = None,
    internal_gap_days_out: dict[str, tuple[date, ...]] | None = None,
) -> dict[str, tuple[RawPrecloseGapEdge, ...]]:
    """S09-3 / S15-3：基于真实紧邻前序有效交易 Bar（综合本次输入与 PG 已存历史），精确检测 RAW preclose 断口边。

    - 严格区分确证停牌/非上市与未知缺 Bar：中间全为确证停牌/非上市时正常检出跨停牌除权边；
      中间存在无权威非交易证据的官方交易日（未知缺 Bar）时绝不伪造除权边，并通过 internal_gap_days_out 诚实暴露缺失日；
    - 严禁吞掉 PG 预检异常后宣称无断口。
    """
    from stock_a.sources.baostock.adjust_factors import _fraction_to_exact_decimal

    valid_bars_by_sym: dict[str, list[tuple[date, Decimal, Decimal | None]]] = {}
    mem_suspended_by_sym: dict[str, set[date]] = {}
    max_obs_date: date | None = None
    for sym, obs_map in raw_observations_by_symbol.items():
        if not obs_map:
            continue
        bars: list[tuple[date, Decimal, Decimal | None]] = []
        for d in sorted(obs_map):
            if max_obs_date is None or d > max_obs_date:
                max_obs_date = d
            obs = obs_map[d][0]
            if (
                obs.tradestatus.quality == "OBSERVED"
                and str(obs.tradestatus.value or "") == "0"
            ):
                mem_suspended_by_sym.setdefault(sym.upper(), set()).add(d)
                continue
            if obs.close.quality != "OBSERVED" or obs.close.value is None:
                continue
            cur_close = _fraction_to_exact_decimal(obs.close.value)
            if cur_close <= Decimal("0"):
                continue
            cur_preclose: Decimal | None = None
            if obs.preclose.quality == "OBSERVED" and obs.preclose.value is not None:
                pc_dec = _fraction_to_exact_decimal(obs.preclose.value)
                if pc_dec > Decimal("0"):
                    cur_preclose = pc_dec
            bars.append((d, cur_close, cur_preclose))
        if bars:
            valid_bars_by_sym[sym] = bars

    # 对所有带有效 preclose 且可能存在 PG 更近前序有效 Bar 的交易日，分批只读 LATERAL 查 PG（跳过停牌日）
    # 优化：若当前日与内存前序有效 Bar 仅差 1 个自然日，数学上 PG 绝不可能存在严格介于两者之间的交易日，无需查 PG。
    pg_prev_by_sym_day: dict[tuple[str, date], tuple[date, Decimal]] = {}
    query_syms: list[str] = []
    query_days: list[date] = []
    for sym, bars in valid_bars_by_sym.items():
        prev_mem_d: date | None = None
        for d, _cur_c, cur_pc in bars:
            if cur_pc is not None and (prev_mem_d is None or (d - prev_mem_d).days > 1):
                query_syms.append(sym)
                query_days.append(d)
            prev_mem_d = d

    has_pg = isinstance(config, Mapping) and "postgresql" in config
    candidate_edges: list[tuple[str, date, date, Decimal, Decimal]] = []
    cross_day_pairs: list[tuple[str, date, date]] = []

    def _collect_candidates() -> None:
        for sym, bars in sorted(valid_bars_by_sym.items()):
            mem_prev_day: date | None = None
            mem_prev_close: Decimal | None = None
            for d, cur_close, cur_preclose in bars:
                if cur_preclose is not None:
                    pg_prev = pg_prev_by_sym_day.get((sym.upper(), d))
                    real_prev_day: date | None = mem_prev_day
                    real_prev_close: Decimal | None = mem_prev_close
                    if pg_prev is not None:
                        pg_d, pg_c = pg_prev
                        if real_prev_day is None or pg_d > real_prev_day:
                            real_prev_day = pg_d
                            real_prev_close = pg_c
                    if real_prev_day is not None and real_prev_close is not None:
                        if (d - real_prev_day).days > 1:
                            cross_day_pairs.append((sym.upper(), real_prev_day, d))
                        if cur_preclose != real_prev_close:
                            candidate_edges.append(
                                (sym, real_prev_day, d, real_prev_close, cur_preclose)
                            )
                mem_prev_day = d
                mem_prev_close = cur_close

    unexplained_by_edge: dict[tuple[str, date, date], tuple[date, ...]] = {}
    if has_pg and (query_syms or valid_bars_by_sym):
        from stock_a.storage.postgres import source_raw

        _chunk_size = 10000
        try:
            with source_raw._transaction(
                config, write=False, statement_timeout_ms=30000
            ) as (_conn, cursor, _scope):
                for _off in range(0, len(query_syms), _chunk_size):
                    cursor.execute(
                        """
                        WITH targets AS (
                            SELECT unnest(%s::text[]) AS source_symbol,
                                   unnest(%s::date[]) AS cur_session
                        )
                        SELECT t.source_symbol, t.cur_session, prev.session_date, prev.raw_close
                        FROM targets t
                        CROSS JOIN LATERAL (
                            SELECT p.session_date, p.raw_close
                            FROM stock.source_raw_daily p
                            WHERE p.source_symbol = t.source_symbol
                              AND p.session_date < t.cur_session
                              AND p.bar_status = 'TARGET_PRESENT'
                              AND p.raw_close_quality = 'OBSERVED'
                              AND p.raw_close > 0
                              AND (
                                  p.raw_tradestatus_value IS NULL
                                  OR p.raw_tradestatus_value::text <> '0'
                              )
                            ORDER BY p.session_date DESC
                            LIMIT 1
                        ) prev
                        """,
                        (
                            query_syms[_off : _off + _chunk_size],
                            query_days[_off : _off + _chunk_size],
                        ),
                    )
                    for row in cursor.fetchall():
                        pg_prev_by_sym_day[(str(row[0]).upper(), row[1])] = (
                            row[2],
                            Decimal(str(row[3])),
                        )
                _collect_candidates()
                if cross_day_pairs and max_obs_date is not None:
                    unexplained_by_edge = _find_unexplained_mid_days_in_cursor(
                        cursor,
                        edge_pairs=cross_day_pairs,
                        known_suspended_by_symbol=mem_suspended_by_sym,
                        cutoff=max_obs_date,
                        official_sessions=official_sessions,
                        check_pg_suspended_rows=True,
                    )
        except Exception as exc:  # noqa: BLE001
            raise BaoAdjustFactorError(
                "RAW_PRECLOSE_GAP_PG_CHECK_FAILED",
                f"RAW preclose 紧邻前序有效 Bar PG 只读预检失败，拒绝假定无断口：{exc}",
            ) from exc
    else:
        _collect_candidates()
        if cross_day_pairs and max_obs_date is not None and official_sessions:
            unexplained_by_edge = _find_unexplained_mid_days_in_cursor(
                None,
                edge_pairs=cross_day_pairs,
                known_suspended_by_symbol=mem_suspended_by_sym,
                cutoff=max_obs_date,
                official_sessions=official_sessions,
                check_pg_suspended_rows=False,
            )

    if unexplained_by_edge and isinstance(internal_gap_days_out, dict):
        gap_agg: dict[str, set[date]] = {}
        for (sym_u, _pd, _cd), m_days in unexplained_by_edge.items():
            gap_agg.setdefault(sym_u, set()).update(m_days)
        for sym_u, m_set in sorted(gap_agg.items()):
            internal_gap_days_out[sym_u] = tuple(sorted(m_set))

    gap_edges_by_sym: dict[str, list[RawPrecloseGapEdge]] = {}
    for sym, real_prev_day, d, real_prev_close, cur_preclose in candidate_edges:
        if (sym.upper(), real_prev_day, d) in unexplained_by_edge:
            # S15-3：中间存在未知缺 Bar，严禁将缺行情价差伪造为除权事件
            continue
        gap_edges_by_sym.setdefault(sym, []).append(
            RawPrecloseGapEdge(
                prev_session=real_prev_day,
                current_session=d,
                prev_raw_close=real_prev_close,
                current_raw_preclose=cur_preclose,
            )
        )

    return {s: tuple(edges) for s, edges in sorted(gap_edges_by_sym.items()) if edges}


def detect_raw_preclose_gap_dates_by_symbol(
    raw_observations_by_symbol: Mapping[
        str,
        Mapping[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
    ],
    *,
    config: Mapping[str, Any] | None = None,
) -> dict[str, tuple[date, ...]]:
    """基于合法 RAW3 前收与紧邻前序有效交易 Bar 收盘价，精确检测每只证券的 RAW preclose 断口日期（含跨停牌与稀疏补缺）。"""
    edges_map = detect_raw_preclose_gap_edges_by_symbol(
        raw_observations_by_symbol, config=config
    )
    return {
        s: tuple(sorted({e.current_session for e in edges}))
        for s, edges in edges_map.items()
        if edges
    }


def detect_raw_preclose_gap_symbols(
    raw_observations_by_symbol: Mapping[
        str,
        Mapping[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
    ],
    *,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    """基于合法 RAW3 前收与紧邻前序有效交易 Bar 收盘价，检测实际 RAW preclose 断口证券（含跨停牌）。"""
    return tuple(
        sorted(
            detect_raw_preclose_gap_dates_by_symbol(
                raw_observations_by_symbol, config=config
            ).keys()
        )
    )


def slice_factor_resolution_for_symbols(
    factor_resolution: Mapping[str, Any] | None,
    symbols: Sequence[str],
) -> dict[str, Any] | None:
    """按本事务 chunk 实际合法落库的股票集合精确切片因子解析结果，防止首 chunk 写入其他未落库股覆盖。"""
    if not isinstance(factor_resolution, Mapping):
        return None
    allowed = {
        norm for s in symbols if (norm := normalize_baostock_symbol(s)) is not None
    }
    if not allowed:
        return None
    refreshed = tuple(
        s
        for s in (factor_resolution.get("refreshed_series_list") or ())
        if isinstance(s, BaoAdjustFactorSeries) and s.source_symbol in allowed
    )
    advanced = tuple(
        s
        for s in (factor_resolution.get("advanced_no_event_symbols") or ())
        if str(s).strip().upper() in allowed
    )
    if not refreshed and not advanced:
        return None
    series_map = factor_resolution.get("series_by_symbol") or {}
    return {
        "effective_observation_session": factor_resolution.get(
            "effective_observation_session"
        ),
        "series_by_symbol": {s: series_map[s] for s in allowed if s in series_map},
        "refreshed_series_list": refreshed,
        "advanced_no_event_symbols": advanced,
    }


def persist_factor_resolution_in_cursor(
    cursor: Any,
    *,
    factor_resolution: Mapping[str, Any] | None,
    source_capture_id: int,
    observation_session: date,
    allowed_symbols: Sequence[str] | None = None,
    mark_reconciled: bool = False,
) -> dict[str, Any]:
    """在当前写事务内原子持久化本批次已合法落库股票的官方因子事件与无事件覆盖推进。

    S07-1 / S08：
    - 严禁 0131 缺表时静默返回 0 丢弃已采集因子，存在待落库因子时直接抛出 ADJUST_FACTOR_MIGRATION_REQUIRED；
    - 支持按 allowed_symbols 精确绑定本事务 chunk 实际合法落库的股票；
    - 已有证券发生因子事件变更/修订且非换基事务（mark_reconciled=False）时，
      同事务写入 RECONCILE_REQUIRED 并将当日 BAOSTOCK_QFQ 台账（若已存在 CLEAN）重标为 PENDING，
      防止历史换基前中断时旧结果被误读为有效。
    """
    if not isinstance(factor_resolution, Mapping):
        return {
            "symbols_written": 0,
            "factor_rows_written": 0,
            "advanced_symbols": 0,
            "downgrade_skipped": 0,
            "changed_event_symbols": (),
            "reconcile_required_symbols": (),
        }
    scoped = (
        slice_factor_resolution_for_symbols(factor_resolution, allowed_symbols)
        if allowed_symbols is not None
        else factor_resolution
    )
    if not isinstance(scoped, Mapping):
        return {
            "symbols_written": 0,
            "factor_rows_written": 0,
            "advanced_symbols": 0,
            "downgrade_skipped": 0,
            "changed_event_symbols": (),
            "reconcile_required_symbols": (),
        }
    refreshed = tuple(scoped.get("refreshed_series_list") or ())
    adv_syms = tuple(scoped.get("advanced_no_event_symbols") or ())
    if not refreshed and not adv_syms:
        return {
            "symbols_written": 0,
            "factor_rows_written": 0,
            "advanced_symbols": 0,
            "downgrade_skipped": 0,
            "changed_event_symbols": (),
            "reconcile_required_symbols": (),
        }
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

    if not factor_pg.adjust_factor_tables_available(cursor):
        raise BaoAdjustFactorError(
            "ADJUST_FACTOR_MIGRATION_REQUIRED",
            "PG 缺少 0131 官方复权因子表，拒绝静默丢弃新因子覆盖；请先经授权应用 migrations/0131_baostock_adjust_factors.sql。",
        )

    eff_obs = scoped.get("effective_observation_session")
    through_session = eff_obs if type(eff_obs) is date else observation_session

    sym_res = factor_pg.persist_symbol_adjust_factor_series_in_cursor(
        cursor,
        series_list=refreshed,
        source_capture_id=source_capture_id,
        mark_reconciled=mark_reconciled,
    )
    changed_event_syms = tuple(sym_res.get("changed_event_symbols") or ())
    if changed_event_syms and not mark_reconciled:
        for pending_day in sorted({through_session, observation_session}):
            cursor.execute(
                """
                UPDATE stock.source_session_completeness
                SET exdiv_check_status = 'PENDING',
                    updated_at = now()
                WHERE source_domain = 'BAOSTOCK_QFQ'
                  AND session_date = %s
                  AND exdiv_check_status = 'CLEAN'
                """,
                (pending_day,),
            )
    adv_count = 0
    if adv_syms:
        series_map = scoped.get("series_by_symbol") or {}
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
            through_session=through_session,
            source_capture_id=source_capture_id,
            observed_started_at=obs_s,
            observed_completed_at=obs_c,
        )
    return {
        "symbols_written": int(sym_res.get("symbols_written") or 0),
        "factor_rows_written": int(sym_res.get("factor_rows_written") or 0),
        "advanced_symbols": adv_count,
        "downgrade_skipped": int(sym_res.get("downgrade_skipped") or 0),
        "changed_event_symbols": changed_event_syms,
        "reconcile_required_symbols": tuple(
            sym_res.get("reconcile_required_symbols") or ()
        ),
    }


def detect_factor_driven_rebase_candidates_in_cursor(
    cursor: Any,
    *,
    factor_series_by_symbol: Mapping[str, BaoAdjustFactorSeries],
    through_session: date,
    official_sessions: Sequence[date] | None = None,
    stats_out: dict[str, int] | None = None,
    reconcile_report_out: dict[str, dict[str, Any]] | None = None,
) -> dict[str, tuple[date, ...]]:
    """S07-3 / S08 / S09-2 / S15-3：对受影响证券精确比较 PG 已存 RAW3*foreAdjustFactor 与已存 QFQ2，并输出三态核证证据。

    - 严禁把零行、缺因子锚点、超因子覆盖区间、缺 QFQ、存在 > through_session 的已存行或存在真实内部缺 Bar 当成“相等”；
    - reconcile_report_out（若提供）为每只股票记录 status ∈ {'DIFF', 'VERIFIED_EQUAL', 'UNVERIFIED'} 及精确原因；
    - 仅当 status == 'VERIFIED_EQUAL' 时才允许上游将 RECONCILE_REQUIRED 关闭为 RECONCILED。
    """
    from stock_a.sources.baostock.adjust_factors import (
        compare_stored_raw_qfq_non_price_and_quality,
        resolve_applicable_fore_adjust_factor,
    )

    if not factor_series_by_symbol:
        if isinstance(stats_out, dict):
            stats_out["scanned_symbols"] = 0
            stats_out["scanned_rows"] = 0
        return {}
    syms = sorted(factor_series_by_symbol)
    select_cols = (
        "source_symbol",
        "session_date",
        "bar_status",
        "qfq_bar_status",
        "qfq_bar_reason",
        "price_quality",
        "qfq_price_quality",
        "raw_open",
        "raw_open_quality",
        "qfq_open",
        "qfq_open_quality",
        "raw_high",
        "raw_high_quality",
        "qfq_high",
        "qfq_high_quality",
        "raw_low",
        "raw_low_quality",
        "qfq_low",
        "qfq_low_quality",
        "raw_close",
        "raw_close_quality",
        "qfq_close",
        "qfq_close_quality",
        "raw_preclose",
        "raw_preclose_quality",
        "qfq_preclose",
        "qfq_preclose_quality",
        "raw_volume",
        "volume_quality",
        "volume_unit_status",
        "qfq_volume",
        "qfq_volume_quality",
        "qfq_volume_unit_status",
        "raw_amount",
        "amount_quality",
        "amount_unit_status",
        "qfq_amount",
        "qfq_amount_quality",
        "qfq_amount_unit_status",
        "raw_turn_value",
        "raw_turn_quality",
        "qfq_turn_value",
        "qfq_turn_quality",
        "raw_tradestatus_value",
        "raw_tradestatus_quality",
        "qfq_tradestatus_value",
        "qfq_tradestatus_quality",
        "raw_is_st_value",
        "raw_is_st_quality",
        "qfq_is_st_value",
        "qfq_is_st_quality",
    )
    per_sym_stats: dict[str, dict[str, Any]] = {
        sym: {
            "total_rows": 0,
            "rows_after_through": 0,
            "compared_rows": 0,
            "uncovered_range_rows": 0,
            "anchor_error_rows": 0,
            "missing_qfq_rows": 0,
            "recoverable_missing_qfq_rows": 0,
            "other_non_present_rows": 0,
            "diff_dates": [],
            "valid_bar_days": [],
            "suspended_days": set(),
            "stored_dates_le_through": [],
            "nobar_candidate_dates": [],
            "ipo_qfq_anchor_candidate_dates": [],
        }
        for sym in syms
    }

    total_scanned_rows = 0
    _sym_chunk_size = 500
    for _sym_off in range(0, len(syms), _sym_chunk_size):
        _sym_chunk = syms[_sym_off : _sym_off + _sym_chunk_size]
        cursor.execute(
            f"""
            SELECT {", ".join(select_cols)}
            FROM stock.source_raw_daily
            WHERE source_symbol = ANY(%s::text[])
            ORDER BY source_symbol, session_date
            """,
            (_sym_chunk,),
        )
        fetched_rows = cursor.fetchall()
        total_scanned_rows += len(fetched_rows)
        for row in fetched_rows:
            rd = dict(zip(select_cols, row, strict=True))
            sym = str(rd["source_symbol"]).upper()
            sdate = rd["session_date"]
            bar_status = str(rd["bar_status"] or "")
            qfq_bar_status = str(rd["qfq_bar_status"] or "")
            st = per_sym_stats.get(sym)
            series = factor_series_by_symbol.get(sym)
            if st is None or series is None:
                continue
            st["total_rows"] += 1

            if sdate > through_session:
                if bar_status == "TARGET_PRESENT" or qfq_bar_status == "TARGET_PRESENT":
                    st["rows_after_through"] += 1
                continue

            st["stored_dates_le_through"].append(sdate)
            if bar_status != "TARGET_PRESENT":
                if (
                    sdate < series.query_start_date
                    or sdate > series.observed_through_session
                ):
                    st["uncovered_range_rows"] += 1
                # 合法无 Bar（如 TARGET_MISSING）不要求虚构价格，但若 QFQ 侧却有行则视为未核证异常
                if qfq_bar_status == "TARGET_PRESENT":
                    st["missing_qfq_rows"] += 1
                elif (
                    bar_status == "TARGET_MISSING"
                    and qfq_bar_status == "TARGET_MISSING"
                    and str(rd.get("raw_tradestatus_value") or "") != "1"
                    and str(rd.get("qfq_tradestatus_value") or "") != "1"
                ):
                    st["nobar_candidate_dates"].append(sdate)
                else:
                    st["other_non_present_rows"] += 1
                continue
            if (
                rd["raw_tradestatus_quality"] == "OBSERVED"
                and str(rd["raw_tradestatus_value"] or "") == "0"
            ):
                st["suspended_days"].add(sdate)
            elif rd["raw_close_quality"] == "OBSERVED" and rd["raw_close"] is not None:
                rc_val = rd["raw_close"]
                rc_dec = rc_val if isinstance(rc_val, Decimal) else Decimal(str(rc_val))
                if rc_dec > Decimal("0"):
                    st["valid_bar_days"].append(sdate)
            if (
                sdate < series.query_start_date
                or sdate > series.observed_through_session
            ):
                st["uncovered_range_rows"] += 1
                continue
            try:
                factor = resolve_applicable_fore_adjust_factor(series, sdate)
            except BaoAdjustFactorError as factor_err:
                if (
                    factor_err.code == "FACTOR_ANCHOR_MISSING_BEFORE_FIRST_EVENT"
                    and qfq_bar_status == "TARGET_MISSING"
                    and str(rd.get("qfq_bar_reason") or "") == "QFQ_BAR_NOT_RETURNED"
                ):
                    st["ipo_qfq_anchor_candidate_dates"].append(sdate)
                else:
                    st["anchor_error_rows"] += 1
                continue
            if qfq_bar_status != "TARGET_PRESENT":
                # S12/S14-2：RAW 合法存在（含观测价或确证停牌行）且官方因子覆盖可求时，
                # 缺 QFQ 可由已存合法 RAW3 × 官方因子本地精确生成补齐，纳入 DIFF 候选，避免永久卡死 UNVERIFIED。
                st["recoverable_missing_qfq_rows"] += 1
                st["diff_dates"].append(sdate)
                continue

            # S14-2：统一复用与本地 QFQ 生成同源的比较原语，先核对五价质量、聚合价格质量与活动/制度/单位字段，
            # 无论该日为交易日还是停牌日，防止 RAW 活动/制度/质量修订或变 UNKNOWN 后漏检。
            non_price_ok, _mismatches = compare_stored_raw_qfq_non_price_and_quality(rd)
            changed = not non_price_ok
            if not changed:
                pairs = (
                    (rd["raw_open"], rd["raw_open_quality"], rd["qfq_open"]),
                    (rd["raw_high"], rd["raw_high_quality"], rd["qfq_high"]),
                    (rd["raw_low"], rd["raw_low_quality"], rd["qfq_low"]),
                    (rd["raw_close"], rd["raw_close_quality"], rd["qfq_close"]),
                    (
                        rd["raw_preclose"],
                        rd["raw_preclose_quality"],
                        rd["qfq_preclose"],
                    ),
                )
                for raw_val, raw_q, stored_qfq in pairs:
                    if raw_q != "OBSERVED" or raw_val is None:
                        continue
                    raw_dec = (
                        raw_val
                        if isinstance(raw_val, Decimal)
                        else Decimal(str(raw_val))
                    )
                    expected_qfq = raw_dec * factor
                    if stored_qfq is None:
                        changed = True
                        break
                    stored_dec = (
                        stored_qfq
                        if isinstance(stored_qfq, Decimal)
                        else Decimal(str(stored_qfq))
                    )
                    if stored_dec != expected_qfq:
                        changed = True
                        break
            st["compared_rows"] += 1
            if changed:
                st["diff_dates"].append(sdate)

    if isinstance(stats_out, dict):
        stats_out["scanned_symbols"] = len(syms)
        stats_out["scanned_rows"] = total_scanned_rows

    # 核验 IPO 首日 QFQ_BAR_NOT_RETURNED 合法锚点例外（与 completeness_ledger 同口径）：
    # 仅当 source_baostock_stock_basic 权威确证 sdate == ipo_date 时豁免，否则仍严格计入 anchor_error_rows。
    ipo_anchor_syms = [
        sym for sym in syms if per_sym_stats[sym]["ipo_qfq_anchor_candidate_dates"]
    ]
    if ipo_anchor_syms:
        confirmed_ipo_by_sym: dict[str, set[date]] = {}
        cursor.execute(
            """SELECT source_symbol, ipo_date
               FROM stock.source_baostock_stock_basic
               WHERE source_symbol = ANY(%s::text[])
                 AND ipo_date IS NOT NULL
                 AND field_quality <> 'CONFLICT_QUARANTINED'""",
            (ipo_anchor_syms,),
        )
        for r in cursor.fetchall():
            if r[0] and type(r[1]) is date:
                confirmed_ipo_by_sym.setdefault(str(r[0]).upper(), set()).add(r[1])
        for sym in ipo_anchor_syms:
            st = per_sym_stats[sym]
            valid_ipos = confirmed_ipo_by_sym.get(sym, set())
            for cand_d in st["ipo_qfq_anchor_candidate_dates"]:
                if cand_d not in valid_ipos:
                    st["anchor_error_rows"] += 1

    # S15-3：仅对本批待对账证券核验已存有效观测区间内是否存在真实内部缺 Bar（复用权威官方日历与停牌/非上市证据），
    # 防止首次因子承接因内部缺 Bar 保留的 RECONCILE_REQUIRED 在下游对账时被 VERIFIED_EQUAL 错误关闭。
    reconcile_edge_pairs: list[tuple[str, date, date]] = []
    known_susp_map: dict[str, set[date]] = {}
    for sym in syms:
        st = per_sym_stats[sym]
        known_susp_map[sym] = st["suspended_days"]
        vdays = st["valid_bar_days"]
        for idx in range(1, len(vdays)):
            if (vdays[idx] - vdays[idx - 1]).days > 1:
                reconcile_edge_pairs.append((sym, vdays[idx - 1], vdays[idx]))
    internal_gaps_by_sym: dict[str, set[date]] = {}
    if reconcile_edge_pairs:
        unexp_edges = _find_unexplained_mid_days_in_cursor(
            cursor,
            edge_pairs=reconcile_edge_pairs,
            known_suspended_by_symbol=known_susp_map,
            cutoff=through_session,
            official_sessions=official_sessions,
            check_pg_suspended_rows=False,
        )
        for (g_sym, _pd, _cd), m_days in unexp_edges.items():
            internal_gaps_by_sym.setdefault(g_sym, set()).update(m_days)

    # S19 P1-2：仅当某股确有存量有效范围、无待补实际交易 Bar、因子覆盖完整、
    # 权威日历完整覆盖 [min_d, max_d]、范围内每条已存行均为双坐标经核证合法停牌 NoBar
    # 且区间内无未解释缺日、后续无待补 TRADING 日时，才认定无需历史价格换基（VERIFIED_EQUAL）。
    # 绝不放行零存量/空表、未知缺 Bar、因子覆盖不足或非停牌缺失，也不伪造价格/因子/计数。
    full_window_nobar_candidates: list[str] = []
    for sym in syms:
        st = per_sym_stats[sym]
        if (
            not st["diff_dates"]
            and st["compared_rows"] == 0
            and st["total_rows"] > 0
            and st["rows_after_through"] == 0
            and st["uncovered_range_rows"] == 0
            and st["anchor_error_rows"] == 0
            and st["missing_qfq_rows"] == 0
            and st["recoverable_missing_qfq_rows"] == 0
            and st["other_non_present_rows"] == 0
            and st["nobar_candidate_dates"]
            and len(st["nobar_candidate_dates"]) == len(st["stored_dates_le_through"])
            and not internal_gaps_by_sym.get(sym)
        ):
            full_window_nobar_candidates.append(sym)

    verified_full_window_nobar_syms: set[str] = set()
    if full_window_nobar_candidates:
        from stock_a.storage.postgres import completeness_ledger

        cand_days_all = sorted(
            {
                d
                for sym in full_window_nobar_candidates
                for d in per_sym_stats[sym]["nobar_candidate_dates"]
            }
        )
        raw_nobar_pairs = (
            completeness_ledger.read_verified_suspended_nobar_pairs_in_cursor(
                cursor,
                coordinate="RAW_UNADJUSTED",
                sessions=cand_days_all,
                symbols=full_window_nobar_candidates,
            )
        )
        qfq_nobar_pairs = (
            completeness_ledger.read_verified_suspended_nobar_pairs_in_cursor(
                cursor,
                coordinate="FORWARD_ADJUSTED",
                sessions=cand_days_all,
                symbols=full_window_nobar_candidates,
            )
        )
        dual_nobar_pairs = raw_nobar_pairs & qfq_nobar_pairs

        listing_bounds_nobar: dict[str, tuple[date | None, date | None]] = {}
        cursor.execute(
            """SELECT source_symbol, min(ipo_date), max(out_date)
               FROM stock.source_baostock_stock_basic
               WHERE source_symbol = ANY(%s::text[])
                 AND field_quality <> 'CONFLICT_QUARANTINED'
               GROUP BY source_symbol""",
            (full_window_nobar_candidates,),
        )
        for r in cursor.fetchall():
            if r[0]:
                ipo_d = r[1] if type(r[1]) is date else None
                out_d = r[2] if type(r[2]) is date else None
                listing_bounds_nobar[str(r[0]).upper()] = (ipo_d, out_d)

        min_cand_d = cand_days_all[0]
        dir_trading_days_by_sym: dict[str, set[date]] = {}
        cursor.execute(
            """SELECT d.source_symbol, d.session_date
               FROM stock.source_baostock_session_directory d
               JOIN stock.source_session_completeness u
                 ON u.source_domain = 'BAOSTOCK_UNIVERSE'
                AND u.session_date = d.session_date
                AND u.completeness_status = 'COMPLETE'
                AND u.scope_capture_id = d.source_capture_id
               WHERE d.source_symbol = ANY(%s::text[])
                 AND d.session_date >= %s
                 AND d.session_date <= %s
                 AND d.trade_status = 'TRADING'""",
            (full_window_nobar_candidates, min_cand_d, through_session),
        )
        for r in cursor.fetchall():
            if r[0] and type(r[1]) is date:
                dir_trading_days_by_sym.setdefault(str(r[0]).upper(), set()).add(r[1])

        cal_sessions_nobar = _resolve_authoritative_calendar_for_gap_check(
            through_session,
            min_obs_date=min_cand_d,
            official_sessions=official_sessions,
        )
        cal_set_nobar = set(cal_sessions_nobar)
        for sym in full_window_nobar_candidates:
            stored_set = set(per_sym_stats[sym]["stored_dates_le_through"])
            sym_min_d = min(stored_set)
            sym_max_d = max(stored_set)
            series = factor_series_by_symbol[sym]
            if (
                not cal_sessions_nobar
                or cal_sessions_nobar[0] > sym_min_d
                or cal_sessions_nobar[-1] < sym_max_d
                or not stored_set.issubset(cal_set_nobar)
            ):
                continue
            if (
                series.query_start_date > sym_min_d
                or series.observed_through_session < sym_max_d
            ):
                continue
            if not all((sym, d) in dual_nobar_pairs for d in stored_set):
                continue
            if any(
                d >= sym_min_d and d <= through_session and d not in stored_set
                for d in dir_trading_days_by_sym.get(sym, ())
            ):
                continue
            ipo_d, out_d = listing_bounds_nobar.get(sym, (None, None))
            expected_span = [
                d for d in cal_sessions_nobar if sym_min_d <= d <= sym_max_d
            ]
            span_ok = True
            for d in expected_span:
                if d in stored_set:
                    continue
                if not (
                    (ipo_d is not None and d < ipo_d)
                    or (out_d is not None and d > out_d)
                ):
                    span_ok = False
                    break
            if span_ok:
                verified_full_window_nobar_syms.add(sym)

    out: dict[str, tuple[date, ...]] = {}
    for sym in syms:
        st = per_sym_stats[sym]
        series = factor_series_by_symbol[sym]
        ch_days: list[date] = st["diff_dates"]
        sym_internal_gaps = tuple(sorted(internal_gaps_by_sym.get(sym, ())))
        if ch_days:
            min_ch = min(ch_days)
            ev_days = tuple(
                r.divid_operate_date
                for r in series.rows
                if min_ch < r.divid_operate_date <= through_session
            )
            out[sym] = ev_days if ev_days else (min_ch,)
            sym_status = "DIFF"
            sym_reasons: tuple[str, ...] = (
                ("INTERNAL_RAW_GAP_UNVERIFIED",) if sym_internal_gaps else ()
            )
        else:
            reasons_list: list[str] = []
            if st["total_rows"] == 0:
                reasons_list.append("ZERO_STORED_ROWS")
            if st["rows_after_through"] > 0:
                reasons_list.append("STORED_ROWS_AFTER_THROUGH_SESSION")
            if st["uncovered_range_rows"] > 0:
                reasons_list.append("FACTOR_RANGE_NOT_COVERING_STORED_HISTORY")
            if st["anchor_error_rows"] > 0:
                reasons_list.append("FACTOR_ANCHOR_MISSING")
            if st["missing_qfq_rows"] > 0:
                reasons_list.append("MISSING_QFQ_FOR_PRESENT_RAW")
            if st["compared_rows"] == 0 and sym not in verified_full_window_nobar_syms:
                reasons_list.append("ZERO_COMPARED_PRICE_ROWS")
            if sym_internal_gaps:
                reasons_list.append("INTERNAL_RAW_GAP_UNVERIFIED")
            if reasons_list:
                sym_status = "UNVERIFIED"
                sym_reasons = tuple(reasons_list)
            else:
                sym_status = "VERIFIED_EQUAL"
                sym_reasons = ()
        if isinstance(reconcile_report_out, dict):
            reconcile_report_out[sym] = {
                "status": sym_status,
                "reasons": sym_reasons,
                "total_rows": st["total_rows"],
                "compared_rows": st["compared_rows"],
                "verified_suspended_nobar_rows": (
                    len(st["nobar_candidate_dates"])
                    if sym in verified_full_window_nobar_syms
                    else 0
                ),
                "rows_after_through": st["rows_after_through"],
                "uncovered_range_rows": st["uncovered_range_rows"],
                "anchor_error_rows": st["anchor_error_rows"],
                "missing_qfq_rows": st["missing_qfq_rows"],
                "recoverable_missing_qfq_rows": st["recoverable_missing_qfq_rows"],
                "diff_count": len(ch_days),
                "internal_gap_days": tuple(d.isoformat() for d in sym_internal_gaps),
            }
    return out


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


def load_verified_suspended_nobar_raw_evidence_for_local_qfq(
    config: Mapping[str, Any],
    *,
    symbols: Sequence[str],
    sessions: Sequence[date],
) -> dict[str, dict[date, tuple[tuple[str, ...], datetime, datetime]]]:
    """S16-1：严格复用 completeness_ledger 核心合法覆盖谓词，只读加载已核验确证停牌无 Bar RAW 证据。

    仅返回同时满足：
    1) source_captures 与 source_capture_requests 全部完整性/时钟/坐标/窗口约束；
    2) 完整 BAOSTOCK_UNIVERSE 会话目录确证 d.trade_status = 'SUSPENDED'；
    3) p.bar_status = 'TARGET_MISSING' AND p.price_quality = 'UNKNOWN'；
    4) 具备真实已存非空响应表头与合法先后顺序的来源捕获时钟（绝不虚构）。
    未知缺 Bar 绝不会出现在返回结果中。
    """
    from stock_a.storage.postgres import completeness_ledger, source_raw

    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    days = sorted({d for d in sessions if type(d) is date})
    if not norm_syms or not days:
        return {}

    verified_join_sql, verified_where_sql = (
        completeness_ledger._build_verified_price_join_and_where_sql(
            raw=True, day_expr="p.session_date"
        )
    )
    out: dict[str, dict[date, tuple[tuple[str, ...], datetime, datetime]]] = {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=60000) as (
        _conn,
        cursor,
        _scope,
    ):
        for _d_off in range(0, len(days), 60):
            _day_chunk = days[_d_off : _d_off + 60]
            cursor.execute(
                f"""
                WITH p AS MATERIALIZED (
                    SELECT source_symbol,
                           source_code,
                           session_date,
                           raw_source_capture_id,
                           qfq_source_capture_id,
                           bar_status,
                           bar_reason,
                           qfq_bar_status,
                           qfq_bar_reason,
                           price_quality,
                           qfq_price_quality,
                           raw_tradestatus_quality,
                           raw_tradestatus_value,
                           qfq_tradestatus_quality,
                           qfq_tradestatus_value,
                           raw_response_fields,
                           returned_fields,
                           raw_observed_started_at,
                           raw_observed_completed_at,
                           observed_started_at,
                           observed_completed_at
                    FROM stock.source_raw_daily
                    WHERE source_symbol = ANY(%s::text[])
                      AND session_date = ANY(%s::date[])
                      AND bar_status = 'TARGET_MISSING'
                      AND price_quality = 'UNKNOWN'
                )
                SELECT p.source_symbol,
                       p.session_date,
                       p.raw_response_fields,
                       p.returned_fields,
                       r.returned_fields AS req_returned_fields,
                       p.raw_observed_started_at,
                       p.raw_observed_completed_at,
                       r.last_attempt_started_at,
                       r.last_attempt_completed_at,
                       p.observed_started_at,
                       p.observed_completed_at
                FROM p
                {verified_join_sql}
                WHERE {verified_where_sql}
                ORDER BY p.source_symbol, p.session_date
                """,
                (norm_syms, _day_chunk, "RAW_UNADJUSTED", "3"),
            )
            for row in cursor.fetchall():
                (
                    sym_v,
                    sdate_v,
                    raw_fields,
                    row_fields,
                    req_fields,
                    raw_s,
                    raw_c,
                    req_s,
                    req_c,
                    obs_s,
                    obs_c,
                ) = row
                if not sym_v or type(sdate_v) is not date:
                    continue
                fields_src = raw_fields or row_fields or req_fields
                if not fields_src:
                    continue
                f_tup = tuple(
                    str(f) for f in fields_src if isinstance(f, str) and f.strip()
                )
                if not f_tup:
                    continue
                started_dt = raw_s or req_s or obs_s
                completed_dt = raw_c or req_c or obs_c
                if (
                    not isinstance(started_dt, datetime)
                    or not isinstance(completed_dt, datetime)
                    or completed_dt < started_dt
                ):
                    continue
                out.setdefault(str(sym_v).upper(), {})[sdate_v] = (
                    f_tup,
                    started_dt,
                    completed_dt,
                )
    return out


def detect_stored_raw_preclose_gap_edges_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str],
    cutoff: date,
    official_sessions: Sequence[date] | None = None,
    internal_gap_days_out: dict[str, tuple[date, ...]] | None = None,
) -> dict[str, tuple[RawPrecloseGapEdge, ...]]:
    """S13-3 / S14-3：只读扫描指定证券在 PG stock.source_raw_daily（<=cutoff）中已存合法 RAW 的相邻前收断口边。

    严格区分「确证停牌/非上市」与「内部真实缺失交易 Bar」：
    - 若两条有效交易 Bar 之间不存在中间官方交易日，或全部中间官方交易日均有权威证据证明停牌/非上市，
      则视为真实相邻有效交易 Bar，preclose != prev_close 时产出 RawPrecloseGapEdge；
    - 若中间存在无确证停牌/非上市证据的官方交易日（真实缺失交易 Bar），绝不把缺行情价差误判为除权事件，
      同时将缺失中间日记录到 internal_gap_days_out，供上游诚实标记未核并引导补缺，绝不把缺口当无事发生。
    """
    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not norm_syms or type(cutoff) is not date:
        return {}
    valid_bars_by_sym: dict[str, list[tuple[date, Decimal, Decimal | None]]] = {}
    suspended_days_by_sym: dict[str, set[date]] = {}
    min_obs_date: date | None = None
    for _gap_off in range(0, len(norm_syms), 500):
        _gap_syms = norm_syms[_gap_off : _gap_off + 500]
        cursor.execute(
            """
            SELECT source_symbol,
                   session_date,
                   bar_status,
                   raw_close,
                   raw_close_quality,
                   raw_preclose,
                   raw_preclose_quality,
                   raw_tradestatus_value,
                   raw_tradestatus_quality
            FROM stock.source_raw_daily
            WHERE source_symbol = ANY(%s::text[])
              AND session_date <= %s
              AND bar_status = 'TARGET_PRESENT'
            ORDER BY source_symbol, session_date ASC
            """,
            (_gap_syms, cutoff),
        )
        for row in cursor.fetchall():
            sym = str(row[0]).upper()
            sdate = row[1]
            if type(sdate) is not date:
                continue
            if min_obs_date is None or sdate < min_obs_date:
                min_obs_date = sdate
            if row[8] == "OBSERVED" and str(row[7] or "") == "0":
                suspended_days_by_sym.setdefault(sym, set()).add(sdate)
                continue
            if row[4] != "OBSERVED" or row[3] is None:
                continue
            cur_close = row[3] if isinstance(row[3], Decimal) else Decimal(str(row[3]))
            if cur_close <= Decimal("0"):
                continue
            cur_preclose: Decimal | None = None
            if row[6] == "OBSERVED" and row[5] is not None:
                pc_val = row[5] if isinstance(row[5], Decimal) else Decimal(str(row[5]))
                if pc_val > Decimal("0"):
                    cur_preclose = pc_val
            valid_bars_by_sym.setdefault(sym, []).append(
                (sdate, cur_close, cur_preclose)
            )

    if not valid_bars_by_sym:
        return {}

    stored_edge_pairs: list[tuple[str, date, date]] = []
    for sym, bars in valid_bars_by_sym.items():
        for idx in range(1, len(bars)):
            prev_d = bars[idx - 1][0]
            cur_d = bars[idx][0]
            if (cur_d - prev_d).days > 1:
                stored_edge_pairs.append((sym, prev_d, cur_d))

    unexplained_by_edge = _find_unexplained_mid_days_in_cursor(
        cursor,
        edge_pairs=stored_edge_pairs,
        known_suspended_by_symbol=suspended_days_by_sym,
        cutoff=cutoff,
        official_sessions=official_sessions,
        check_pg_suspended_rows=False,
    )

    edges_by_sym: dict[str, list[RawPrecloseGapEdge]] = {}
    for sym, bars in sorted(valid_bars_by_sym.items()):
        sym_missing_mid: set[date] = set()
        for idx in range(1, len(bars)):
            prev_d, prev_c, _ = bars[idx - 1]
            cur_d, _cur_c, cur_pc = bars[idx]
            missing_mid = unexplained_by_edge.get((sym, prev_d, cur_d))
            if missing_mid:
                sym_missing_mid.update(missing_mid)
                # 中间存在真实缺失交易 Bar：严禁把缺行情产生的价差误判为除权事件
                continue
            if cur_pc is not None and cur_pc != prev_c:
                edges_by_sym.setdefault(sym, []).append(
                    RawPrecloseGapEdge(
                        prev_session=prev_d,
                        current_session=cur_d,
                        prev_raw_close=prev_c,
                        current_raw_preclose=cur_pc,
                    )
                )
        if sym_missing_mid and isinstance(internal_gap_days_out, dict):
            internal_gap_days_out[sym] = tuple(sorted(sym_missing_mid))
    return {sym: tuple(edges) for sym, edges in edges_by_sym.items() if edges}


def adopt_legacy_qfq_adjust_factors(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    batch_size: int = 100,
    max_symbols: int | None = None,
    symbols_filter: Sequence[str] | None = None,
    include_historical_only: bool = True,
    enforce_quota: bool = True,
    official_sessions: Sequence[date] | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """S12/S13-3：存量合法 RAW/QFQ 首次官方复权因子有界可恢复承接（覆盖活跃股与仅历史存量股，0 次 RAW 下载）。

    严格复用现役统一因子生产者 resolve_factor_series_for_symbols 与同事务持久化，不新建 Runner：
    - 缺 0131 迁移表立即抛 ADJUST_FACTOR_MIGRATION_REQUIRED；
    - 按真实历史覆盖区间 [min_d, max_d] 核对 source_raw_daily 与 source_baostock_adjust_factor_coverage 差集；
    - 强制执行每日清单与已存 RAW 前收断口边核证（不跳过 daily scan），拒收过时/漏事件序列；
    - 为本次官方因子承接建立真实独立的 source_captures 记录与真实时钟，绝不借用任意旧 RAW capture；
    - 分别报告覆盖完成与对账完成计数，绝不用 ALREADY_ADOPTED 掩盖待核或失败。
    """
    from uuid import uuid4

    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg
    from stock_a.storage.postgres import baostock_price_facts
    from stock_a.storage.postgres import source_raw
    from stock_a.storage.postgres.baostock_price_facts import (
        QFQ_COORDINATE,
        RAW_COORDINATE,
    )

    if type(cutoff) is not date:
        raise BaoAdjustFactorError(
            "ADOPTION_CUTOFF_INVALID", "首次因子承接截止日 cutoff 必须为 date"
        )
    eff_batch_size = max(1, int(batch_size))
    factor_pg.require_adjust_factor_tables_available(config)

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _conn,
        cursor,
        _scope,
    ):
        if symbols_filter is not None:
            cand_syms = sorted(
                {
                    str(s).strip().upper()
                    for s in symbols_filter
                    if isinstance(s, str) and s.strip()
                }
            )
            if cand_syms:
                cursor.execute(
                    """
                    SELECT source_symbol,
                           min(session_date) AS min_d,
                           max(session_date) AS max_d
                    FROM stock.source_raw_daily
                    WHERE session_date <= %s
                      AND source_symbol = ANY(%s::text[])
                    GROUP BY source_symbol
                    ORDER BY source_symbol
                    """,
                    (cutoff, cand_syms),
                )
            else:
                cursor.execute("SELECT NULL, NULL, NULL WHERE FALSE")
        else:
            cursor.execute(
                """
                SELECT source_symbol,
                       min(session_date) AS min_d,
                       max(session_date) AS max_d
                FROM stock.source_raw_daily
                WHERE session_date <= %s
                GROUP BY source_symbol
                ORDER BY source_symbol
                """,
                (cutoff,),
            )
        stored_meta = {
            str(r[0]).upper(): (r[1], r[2])
            for r in cursor.fetchall()
            if r[0] is not None and type(r[1]) is date and type(r[2]) is date
        }
        all_stored_syms = sorted(stored_meta)
        if not all_stored_syms:
            return {
                "status": "NO_STORED_SYMBOLS",
                "cutoff": cutoff.isoformat(),
                "total_stored_symbols": 0,
                "pending_symbols_before": 0,
                "processed_symbols": 0,
                "adopted_symbols": (),
                "reconciled_no_diff_symbols": (),
                "reconcile_required_symbols": (),
                "failed_symbols": {},
                "coverage_completed_count": 0,
                "remaining_uncovered_symbols": 0,
                "reconciled_count": 0,
                "reconcile_required_count": 0,
                "coverage_complete": True,
                "reconcile_complete": True,
                "capture_ids": (),
                "risk_control_blocked": False,
                "api_calls": 0,
                "dry_run": bool(dry_run),
            }
        max_stored_day = max(meta[1] for meta in stored_meta.values())
        if not include_historical_only:
            all_stored_syms = [
                s for s in all_stored_syms if stored_meta[s][1] == max_stored_day
            ]
        cursor.execute(
            """
            SELECT source_symbol,
                   query_start_date,
                   observed_through_session,
                   history_reconcile_status
            FROM stock.source_baostock_adjust_factor_coverage
            WHERE source_symbol = ANY(%s::text[])
            """,
            (all_stored_syms,),
        )
        cov_meta = {
            str(r[0]).upper(): (r[1], r[2], str(r[3] or "RECONCILE_REQUIRED"))
            for r in cursor.fetchall()
            if r[0] is not None
        }

    # 覆盖完整度必须核对 [min_d, max_d]，不能只看证券是否存在于覆盖表
    covered_complete_syms = {
        s
        for s in all_stored_syms
        if s in cov_meta
        and type(cov_meta[s][0]) is date
        and type(cov_meta[s][1]) is date
        and cov_meta[s][0] <= stored_meta[s][0]
        and cov_meta[s][1] >= stored_meta[s][1]
    }
    pending_syms = [s for s in all_stored_syms if s not in covered_complete_syms]
    existing_reconciled_cnt = sum(
        1 for s in covered_complete_syms if cov_meta[s][2] == "RECONCILED"
    )
    existing_reconcile_req_cnt = sum(
        1 for s in covered_complete_syms if cov_meta[s][2] != "RECONCILED"
    )
    target_batch_syms = (
        pending_syms[: max(0, int(max_symbols))]
        if max_symbols is not None
        else list(pending_syms)
    )
    if dry_run or not target_batch_syms:
        cov_complete = len(pending_syms) == 0
        rec_complete = cov_complete and existing_reconcile_req_cnt == 0
        if dry_run:
            st_val = "DRY_RUN"
        elif rec_complete:
            st_val = "ALREADY_ADOPTED"
        else:
            st_val = "COVERAGE_COMPLETE_RECONCILE_REQUIRED"
        return {
            "status": st_val,
            "cutoff": cutoff.isoformat(),
            "total_stored_symbols": len(all_stored_syms),
            "pending_symbols_before": len(pending_syms),
            "planned_symbols": tuple(target_batch_syms),
            "processed_symbols": 0,
            "adopted_symbols": (),
            "reconciled_no_diff_symbols": (),
            "reconcile_required_symbols": (),
            "failed_symbols": {},
            "coverage_completed_count": len(covered_complete_syms),
            "remaining_uncovered_symbols": len(pending_syms),
            "reconciled_count": existing_reconciled_cnt,
            "reconcile_required_count": existing_reconcile_req_cnt,
            "coverage_complete": cov_complete,
            "reconcile_complete": rec_complete,
            "capture_ids": (),
            "risk_control_blocked": False,
            "api_calls": 0,
            "dry_run": bool(dry_run),
        }

    adopted_syms: list[str] = []
    reconciled_no_diff_syms: list[str] = []
    reconcile_req_syms: list[str] = []
    internal_raw_gap_days_by_sym: dict[str, tuple[str, ...]] = {}
    failed_syms: dict[str, str] = {}
    capture_ids: list[int] = []
    risk_control_blocked = False
    total_api_calls = 0

    for offset in range(0, len(target_batch_syms), eff_batch_size):
        chunk = target_batch_syms[offset : offset + eff_batch_size]
        req_start_map = {s: stored_meta[s][0] for s in chunk}
        batch_started_at = datetime.now(timezone.utc)
        # S13-3 / S14-3：只读提取本批证券在 PG 已存合法 RAW 的真实相邻前收断口边（严格区分确证停牌与内部缺失 Bar）
        chunk_internal_gaps: dict[str, tuple[date, ...]] = {}
        with source_raw._transaction(
            config, write=False, statement_timeout_ms=30000
        ) as (_conn_g, cur_g, _scope_g):
            chunk_gap_edges = detect_stored_raw_preclose_gap_edges_in_cursor(
                cur_g,
                symbols=chunk,
                cutoff=cutoff,
                official_sessions=official_sessions,
                internal_gap_days_out=chunk_internal_gaps,
            )
        for g_sym, g_days in chunk_internal_gaps.items():
            internal_raw_gap_days_by_sym[g_sym] = tuple(d.isoformat() for d in g_days)
        factor_res = resolve_factor_series_for_symbols(
            symbols=chunk,
            required_start_by_symbol=req_start_map,
            observation_session=cutoff,
            cutoff=cutoff,
            official_sessions=official_sessions,
            config=config,
            enforce_quota=enforce_quota,
            bypass_cache=False,
            raw_preclose_gap_symbols=tuple(sorted(chunk_gap_edges.keys())),
            raw_preclose_gap_edges_by_symbol=chunk_gap_edges,
            skip_daily_market_scan=False,
            sdk_loader=sdk_loader,
        )
        total_api_calls += int(factor_res.get("api_calls") or 0)
        for f_sym, f_reason in (factor_res.get("failed_symbols") or {}).items():
            failed_syms[str(f_sym).upper()] = str(f_reason)
        if bool(factor_res.get("risk_control_blocked")):
            risk_control_blocked = True
            for rem_s in chunk:
                failed_syms.setdefault(rem_s, "BAOSTOCK_IP_BLACKLIST_10001011")
            break
        ok_series = {
            s: factor_res["series_by_symbol"][s]
            for s in chunk
            if s in (factor_res.get("series_by_symbol") or {})
        }
        if not ok_series:
            continue
        # S13-3：为本次官方因子观察创建真实独立的 source_captures 记录与真实时钟，
        # 绝不借用任意旧 RAW capture 冒充本次官方因子来源，也不改动任何已有 RAW 行。
        chunk_range_start = min(stored_meta[s][0] for s in ok_series)
        chunk_range_end = max(max(stored_meta[s][1] for s in ok_series), cutoff)
        if chunk_range_start > chunk_range_end:
            chunk_range_start = chunk_range_end
        adoption_cap_id = baostock_price_facts.begin_baostock_price_capture(
            dict(config),
            capture_uuid=uuid4(),
            range_start_session=chunk_range_start,
            range_end_session=chunk_range_end,
            price_coordinates=(RAW_COORDINATE, QFQ_COORDINATE),
            requested_symbol_count=len(ok_series),
            started_at=batch_started_at,
            parser_contract="STOCK_A_BAOSTOCK_ADJUST_FACTOR_ADOPTION_R1",
            unit_contract=documented_units,
        )
        capture_ids.append(int(adoption_cap_id))
        with source_raw._transaction(
            config, write=True, statement_timeout_ms=60000
        ) as (
            _conn_w,
            cur_w,
            _scope_w,
        ):
            persist_factor_resolution_in_cursor(
                cur_w,
                factor_resolution=factor_res,
                source_capture_id=adoption_cap_id,
                observation_session=cutoff,
                allowed_symbols=sorted(ok_series),
                mark_reconciled=False,
            )
            rec_rep: dict[str, dict[str, Any]] = {}
            diff_ev = detect_factor_driven_rebase_candidates_in_cursor(
                cur_w,
                factor_series_by_symbol=ok_series,
                through_session=cutoff,
                official_sessions=official_sessions,
                reconcile_report_out=rec_rep,
            )
            verified_equal_map = {
                s: ok_series[s]
                for s in ok_series
                if s not in diff_ev
                and s not in chunk_internal_gaps
                and isinstance(rec_rep.get(s), Mapping)
                and rec_rep[s].get("status") == "VERIFIED_EQUAL"
            }
            if verified_equal_map:
                factor_pg.mark_adjust_factor_history_reconciled_in_cursor(
                    cur_w, series_by_symbol=verified_equal_map
                )
            for s in sorted(ok_series):
                adopted_syms.append(s)
                if s in verified_equal_map:
                    reconciled_no_diff_syms.append(s)
                else:
                    reconcile_req_syms.append(s)

    remaining_cnt = max(0, len(pending_syms) - len(adopted_syms))
    cov_completed_total = len(covered_complete_syms) + len(adopted_syms)
    reconciled_total = existing_reconciled_cnt + len(reconciled_no_diff_syms)
    reconcile_req_total = existing_reconcile_req_cnt + len(reconcile_req_syms)
    cov_complete = not failed_syms and remaining_cnt == 0 and not risk_control_blocked
    rec_complete = cov_complete and reconcile_req_total == 0
    if not cov_complete:
        status = "PARTIAL"
    elif rec_complete:
        status = "COMPLETED"
    else:
        status = "COVERAGE_COMPLETE_RECONCILE_REQUIRED"
    return {
        "status": status,
        "cutoff": cutoff.isoformat(),
        "total_stored_symbols": len(all_stored_syms),
        "pending_symbols_before": len(pending_syms),
        "processed_symbols": len(adopted_syms) + len(failed_syms),
        "adopted_symbols": tuple(adopted_syms),
        "reconciled_no_diff_symbols": tuple(reconciled_no_diff_syms),
        "reconcile_required_symbols": tuple(reconcile_req_syms),
        "internal_raw_gap_symbols": tuple(sorted(internal_raw_gap_days_by_sym.keys())),
        "internal_raw_gap_days_by_symbol": internal_raw_gap_days_by_sym,
        "failed_symbols": failed_syms,
        "coverage_completed_count": cov_completed_total,
        "remaining_uncovered_symbols": remaining_cnt,
        "reconciled_count": reconciled_total,
        "reconcile_required_count": reconcile_req_total,
        "coverage_complete": cov_complete,
        "reconcile_complete": rec_complete,
        "capture_ids": tuple(capture_ids),
        "risk_control_blocked": risk_control_blocked,
        "api_calls": total_api_calls,
        "dry_run": False,
    }
