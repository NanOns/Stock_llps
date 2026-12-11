"""BaoStock 全市场单日快路径采集（K线与复权因子）与规范结果构造（M03）。

从 application/baostock_daily_jobs.py 按真实职责迁出，复用唯一规划/错误原语与缓存读写。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from time import perf_counter
from typing import Any

from stock_a.application.baostock_daily_planning import (
    BaoStockDailyJobError,
    BaoStockDailyValuation,
    BaoStockPriceWindowRecord,
    BaoStockQfqOhlc,
    _read_raw_valuations,
    _FIELD_MAP,
    _MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
    _normalize_daily_response_rows,
    _request_budget,
    _response_time,
    _valid_sessions,
)
from stock_a.application.data_jobs_errors import (
    classify_baostock_batch_exception as _classify_baostock_batch_exception,
    sanitize_error_text as _sanitize_error_text,
)
from stock_a.domain import ContractError, FieldValue
from stock_a.sources.baostock.daily import (
    BaoDailyObservation,
    BaoStockResponseContractError,
    BaoUnitContract,
    normalize_daily_row,
)
from stock_a.sources.baostock.identity import normalize_baostock_symbol


def fetch_baostock_market_day_window(
    *,
    sessions: Sequence[date],
    pending_raw_symbols: Sequence[str],
    pending_qfq_symbols: Sequence[str],
    eligible_sessions_by_symbol: Mapping[str, Sequence[date]],
    cutoff: date,
    units: BaoUnitContract,
    config: Mapping[str, Any] | None = None,
    official_sessions: Sequence[date] | None = None,
    query_timeout_seconds: float = 60.0,
    enforce_quota: bool = True,
    bypass_cache: bool = False,
    request_attempt_offsets: Mapping[str, Mapping[str, int]] | None = None,
    progress_callback: Callable[[Mapping[str, Any]], None] | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """按官方交易日调用 BaoStock query_daily_history_k_AStock 与 query_daily_adjust_factor：
    - 未复权（adjustflag=3）：每天仅 1 次请求覆盖全市场全部股票并严格规范化；
    - 前复权（adjustflag=2）：仅在满足合法盘后基准且完整连续官方日历的每日复权因子全部校验通过时，
      对窗口内及至基准日无除权除息的股票按数学等价闭合，有除权股或无完整证据时交由调用方走
      query_history_k_data_plus(adjustflag=2) 官方逐股路径。
    """
    from dataclasses import replace as _dc_replace
    from stock_a.application.trading_day_resolver import (
        BAOSTOCK_READY_HOUR,
        BAOSTOCK_READY_MINUTE,
        SHANGHAI_TZ,
        _is_baostock_risk_control_10001011,
        _load_sessions_through,
        resolve_clock_latest_session,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.client import (
        query_daily_market_adjust_factor,
        query_daily_market_k_astock,
    )

    started = perf_counter()
    ordered_sessions = tuple(sorted(set(sessions)))
    raw_syms = tuple(dict.fromkeys(str(s) for s in pending_raw_symbols))
    qfq_syms = tuple(dict.fromkeys(str(s) for s in pending_qfq_symbols))
    if not ordered_sessions or (not raw_syms and not qfq_syms):
        return {
            "status": "SKIPPED",
            "api_calls": 0,
            "login_batches": 0,
            "raw_symbols": (),
            "raw_records_by_symbol": {},
            "raw_attempts": {},
            "raw_failed_symbols": (),
            "raw_missing_symbols": (),
            "qfq_direct_symbols": (),
            "qfq_direct_records_by_symbol": {},
            "qfq_direct_attempts": {},
            "qfq_ex_dividend_symbols": (),
            "qfq_source_mode": None,
            "qfq_factor_window": None,
            "qfq_factor_completed_at": None,
            "ex_dividend_symbols": (),
            "errors": (),
            "elapsed_seconds": 0.0,
        }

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

    def _early_abort(status_val: str) -> dict[str, Any]:
        return {
            "status": status_val,
            "api_calls": total_api_calls,
            "login_batches": total_login_batches,
            "raw_symbols": (),
            "raw_records_by_symbol": {},
            "raw_attempts": {},
            "raw_failed_symbols": (),
            "raw_missing_symbols": (),
            "qfq_direct_symbols": (),
            "qfq_direct_records_by_symbol": {},
            "qfq_direct_attempts": {},
            "qfq_ex_dividend_symbols": (),
            "qfq_source_mode": None,
            "qfq_factor_window": None,
            "qfq_factor_completed_at": None,
            "ex_dividend_symbols": (),
            "errors": tuple(errors),
            "elapsed_seconds": perf_counter() - started,
        }

    required_k_fields = frozenset(
        ("date", "code", "open", "high", "low", "close", "preclose", "adjustflag")
    )
    required_adj_fields = frozenset(("code", "dividOperateDate"))

    timeout_s = max(60.0, float(query_timeout_seconds))
    total_api_calls = 0
    total_login_batches = 0
    errors: list[dict[str, Any]] = []
    # 按日缓存已规范化的全市场未复权行（去冗余 raw_dict 降内存）：
    # {session: {symbol: (BaoDailyObservation, fields_tuple, captured_at, started_iso, completed_iso)}}
    market_day_rows_by_session: dict[
        date,
        dict[
            str,
            tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str],
        ],
    ] = {}
    day_meta: dict[date, tuple[tuple[str, ...], str, str, datetime, datetime]] = {}
    raw_contract_failed_symbols: set[str] = set()
    raw_missing_symbols: set[str] = set()

    for day_idx, day in enumerate(ordered_sessions, start=1):
        day_iso = day.isoformat()
        cached_k = (
            None
            if bypass_cache
            else local_cache.read_baostock_market_day_k_cache(
                config, session_date=day_iso
            )
        )
        from_cache_k = cached_k is not None
        if from_cache_k:
            res_k = cached_k
        else:
            res_k = query_daily_market_k_astock(
                day,
                timeout_seconds=timeout_s,
                config=config,
                enforce_quota=enforce_quota,
                sdk_loader=sdk_loader,
            )
            total_api_calls += int(res_k.get("api_calls") or 0)
            total_login_batches += int(res_k.get("login_batches") or 0)

        is_k_risk_blocked = bool(
            res_k.get("risk_control_blocked")
        ) or _is_baostock_risk_control_10001011(
            res_k.get("query_error_code"), res_k.get("query_error_message")
        )
        if is_k_risk_blocked:
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": res_k.get("status"),
                    "error_code": res_k.get("query_error_code"),
                    "error_message": res_k.get("query_error_message"),
                    "risk_control_blocked": True,
                }
            )
            return _early_abort("RISK_CONTROL_BLOCKED")

        if (
            res_k.get("complete") is not True
            or res_k.get("status") != "RESPONSE_RECEIVED"
            or res_k.get("query_error_code") != "0"
            or not res_k.get("raw_row_values")
        ):
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": res_k.get("status"),
                    "error_code": res_k.get("query_error_code"),
                    "error_message": res_k.get("query_error_message"),
                }
            )
            return _early_abort("INCOMPLETE")

        clock_k = _valid_clock_pair(res_k)
        fields_k = tuple(str(f) for f in (res_k.get("response_fields") or ()))
        if (
            clock_k is None
            or not fields_k
            or len(fields_k) != len(set(fields_k))
            or not required_k_fields.issubset(fields_k)
        ):
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": "RESPONSE_CONTRACT_INVALID",
                    "error_code": "MARKET_DAY_K_HEADER_OR_CLOCK_INVALID",
                    "error_message": "按日全市场 K 线响应表头缺字段或捕获时钟缺失/非法",
                }
            )
            return _early_abort("INCOMPLETE")

        started_iso, completed_iso, started_dt, captured_dt = clock_k
        field_count = len(fields_k)
        date_idx = fields_k.index("date")
        code_idx = fields_k.index("code")
        adj_idx = fields_k.index("adjustflag")

        day_map: dict[
            str,
            tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str],
        ] = {}
        seen_raw_codes: dict[str, list[str]] = {}
        struct_error: str | None = None
        for raw_vals in res_k.get("raw_row_values") or ():
            if not isinstance(raw_vals, (list, tuple)) or len(raw_vals) != field_count:
                struct_error = "行长度与表头字段数不一致"
                break
            vals_list = [str(v) for v in raw_vals]
            if vals_list[date_idx] != day_iso:
                struct_error = (
                    f"行交易日 {vals_list[date_idx]} 与目标日 {day_iso} 不一致"
                )
                break
            if vals_list[adj_idx] != "3":
                struct_error = f"未复权响应出现非法坐标 adjustflag={vals_list[adj_idx]}"
                break
            code_key = vals_list[code_idx].strip().lower()
            if not code_key:
                struct_error = "存在空证券代码行"
                break
            prev_vals = seen_raw_codes.get(code_key)
            if prev_vals is not None:
                if prev_vals != vals_list:
                    struct_error = f"同日同证券 {code_key} 存在内容冲突重复行"
                    break
                continue
            seen_raw_codes[code_key] = vals_list
            norm_sym = normalize_baostock_symbol(vals_list[code_idx])
            if norm_sym is None:
                continue
            row_dict = dict(zip(fields_k, vals_list, strict=True))
            try:
                obs = normalize_daily_row(
                    row_dict,
                    returned_fields=fields_k,
                    field_map=_FIELD_MAP,
                    units=units,
                    adjustflag="3",
                )
            except (BaoStockResponseContractError, ContractError):
                raw_contract_failed_symbols.add(norm_sym)
                continue
            if obs.session_date != day:
                struct_error = f"规范化日期 {obs.session_date} 与目标日 {day} 不一致"
                break
            day_map[norm_sym] = (
                obs,
                fields_k,
                captured_dt,
                started_iso,
                completed_iso,
            )

        if struct_error is not None or not day_map:
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": "RESPONSE_CONTRACT_INVALID",
                    "error_code": "MARKET_DAY_K_BODY_INVALID",
                    "error_message": struct_error or "按日全市场 K 线有效规范化行为空",
                }
            )
            return _early_abort("INCOMPLETE")

        if not from_cache_k:
            local_cache.write_baostock_market_day_k_cache(
                config,
                session_date=day_iso,
                response=res_k,
                sdk_version=res_k.get("sdk_version"),
            )

        day_meta[day] = (fields_k, started_iso, completed_iso, started_dt, captured_dt)
        market_day_rows_by_session[day] = day_map

        if callable(progress_callback):
            try:
                progress_callback(
                    {
                        "phase": "FETCHING",
                        "coordinate": "RAW_UNADJUSTED",
                        "batch_index": day_idx,
                        "total_batches": len(ordered_sessions),
                        "processed_symbols": len(raw_syms)
                        if day_idx == len(ordered_sessions)
                        else int(len(raw_syms) * day_idx / len(ordered_sessions)),
                        "total_symbols": max(len(raw_syms), len(qfq_syms)),
                        "succeeded_symbols": len(day_map),
                        "batch_failed": 0,
                        "retry_count": 0,
                        "api_calls": total_api_calls,
                    }
                )
            except Exception:  # noqa: BLE001
                pass

    # 构造未复权（RAW_UNADJUSTED）同构记录与请求尝试台账：
    # 合同失败股与全市场接口未返回的合法总体成员均留给现役逐股路径核实，绝不冒充逐股成功无数据。
    raw_offsets = (
        request_attempt_offsets.get("RAW_UNADJUSTED", {})
        if isinstance(request_attempt_offsets, Mapping)
        else {}
    )
    raw_ok_syms: list[str] = []
    raw_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    raw_attempts: dict[str, dict[str, Any]] = {}
    for sym in raw_syms:
        if sym in raw_contract_failed_symbols:
            continue
        sym_eligible = tuple(
            d
            for d in eligible_sessions_by_symbol.get(sym, ())
            if d in market_day_rows_by_session
        )
        if not sym_eligible:
            continue
        if any(market_day_rows_by_session[d].get(sym) is None for d in sym_eligible):
            raw_missing_symbols.add(sym)
            continue
        sym_records: list[BaoStockPriceWindowRecord] = []
        sym_row_cnt = 0
        sym_started_pairs: list[tuple[datetime, str]] = []
        sym_completed_pairs: list[tuple[datetime, str]] = []
        sym_fields: tuple[str, ...] | None = None
        for d in sym_eligible:
            entry = market_day_rows_by_session[d][sym]
            meta_fields, meta_start, meta_end, meta_start_dt, meta_dt = day_meta[d]
            sym_started_pairs.append((meta_start_dt, meta_start))
            sym_completed_pairs.append((meta_dt, meta_end))
            obs, f_tup, cap_dt, _s_iso, _c_iso = entry
            sym_row_cnt += 1
            sym_fields = f_tup
            sym_records.append(
                BaoStockPriceWindowRecord(
                    source_symbol=sym,
                    requested_source_code=sym.lower(),
                    source_code=obs.source_code,
                    session_date=d,
                    raw_observation=obs,
                    qfq_ohlc=None,
                    qfq_observation=None,
                    response_fields_by_coordinate={"RAW_UNADJUSTED": f_tup},
                    raw_captured_at=cap_dt,
                    qfq_captured_at=None,
                    coverage_status="QFQ_BAR_MISSING_UNKNOWN",
                )
            )
        raw_ok_syms.append(sym)
        raw_records_by_symbol[sym] = sym_records
        raw_attempts[sym] = {
            "request_started_at": min(sym_started_pairs, key=lambda x: x[0])[1],
            "request_completed_at": max(sym_completed_pairs, key=lambda x: x[0])[1],
            "status": "RESPONSE_RECEIVED",
            "response_row_count": sym_row_cnt,
            "attempt_count": int(raw_offsets.get(sym, 0) or 0) + 1,
            "local_error": None,
            "returned_fields": sym_fields or (),
            "raw_source_mode": "MARKET_DAY_ASTOCK",
        }

    # 检查复权因子：必须覆盖从 earliest session 到合法已发布基准（clock_session 且 <= cutoff）的完整连续官方日历
    qfq_direct_symbols: list[str] = []
    qfq_ex_dividend_symbols: list[str] = []
    qfq_direct_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    qfq_direct_attempts: dict[str, dict[str, Any]] = {}
    ex_dividend_set: set[str] = set()
    max_factor_completed: tuple[datetime, str] | None = None
    verified_factor_window: tuple[str, str] | None = None

    if qfq_syms:
        clock_info = resolve_clock_latest_session()
        clock_session = clock_info["clock_session"]
        # 授权与盘后就绪边界：
        # 1) cutoff < clock_session：真实官方前复权基准已超过授权 cutoff，绝不越过 cutoff 发起请求，回退官方逐股 QFQ；
        # 2) ordered_sessions[-1] > clock_session：存在盘后尚未就绪的交易日，不得把未发布空响应伪装为零除权，回退官方逐股 QFQ。
        factor_check_ok = (
            cutoff >= clock_session and ordered_sessions[-1] <= clock_session
        )
        factor_days: tuple[date, ...] = ()
        if factor_check_ok:
            factor_end = min(cutoff, clock_session)
            cal_source: tuple[date, ...]
            if (
                official_sessions
                and min(official_sessions) <= ordered_sessions[0]
                and max(official_sessions) >= factor_end
            ):
                cal_source = tuple(sorted(set(official_sessions)))
            else:
                cal_source = _load_sessions_through(factor_end)
            factor_days = tuple(
                d for d in cal_source if ordered_sessions[0] <= d <= factor_end
            )
            tail_count = sum(1 for d in factor_days if d > ordered_sessions[-1])
            if (
                not factor_days
                or not set(ordered_sessions).issubset(factor_days)
                or tail_count > 30
            ):
                factor_check_ok = False

        if factor_check_ok:
            for fd in factor_days:
                fd_iso = fd.isoformat()
                cached_adj = (
                    None
                    if bypass_cache
                    else local_cache.read_baostock_market_day_adjust_factor_cache(
                        config, session_date=fd_iso
                    )
                )
                from_cache_adj = cached_adj is not None
                if from_cache_adj:
                    res_adj = cached_adj
                else:
                    res_adj = query_daily_market_adjust_factor(
                        fd,
                        timeout_seconds=timeout_s,
                        config=config,
                        enforce_quota=enforce_quota,
                        sdk_loader=sdk_loader,
                    )
                    total_api_calls += int(res_adj.get("api_calls") or 0)
                    total_login_batches += int(res_adj.get("login_batches") or 0)

                is_adj_risk_blocked = bool(
                    res_adj.get("risk_control_blocked")
                ) or _is_baostock_risk_control_10001011(
                    res_adj.get("query_error_code"),
                    res_adj.get("query_error_message"),
                )
                if is_adj_risk_blocked:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": res_adj.get("status"),
                            "error_code": res_adj.get("query_error_code"),
                            "error_message": res_adj.get("query_error_message"),
                            "risk_control_blocked": True,
                        }
                    )
                    return _early_abort("RISK_CONTROL_BLOCKED")

                if (
                    res_adj.get("complete") is not True
                    or res_adj.get("status") != "RESPONSE_RECEIVED"
                    or res_adj.get("query_error_code") != "0"
                ):
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": res_adj.get("status"),
                            "error_code": res_adj.get("query_error_code"),
                            "error_message": res_adj.get("query_error_message"),
                        }
                    )
                    factor_check_ok = False
                    break

                clock_adj = _valid_clock_pair(res_adj)
                adj_fields = tuple(
                    str(f) for f in (res_adj.get("response_fields") or ())
                )
                if (
                    clock_adj is None
                    or not adj_fields
                    or len(adj_fields) != len(set(adj_fields))
                    or not required_adj_fields.issubset(adj_fields)
                ):
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_CONTRACT_INVALID",
                            "error_code": "MARKET_DAY_ADJ_HEADER_OR_CLOCK_INVALID",
                            "error_message": "按日复权因子响应表头缺字段或捕获时钟缺失/非法",
                        }
                    )
                    factor_check_ok = False
                    break

                adj_ready_dt = datetime(
                    fd.year,
                    fd.month,
                    fd.day,
                    BAOSTOCK_READY_HOUR,
                    BAOSTOCK_READY_MINUTE,
                    tzinfo=SHANGHAI_TZ,
                )
                if clock_adj[3].astimezone(SHANGHAI_TZ) < adj_ready_dt:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_NOT_READY",
                            "error_code": "MARKET_DAY_ADJ_NOT_READY_YET",
                            "error_message": (
                                f"复权因子捕获完成时刻 {clock_adj[1]} 早于 {fd_iso} "
                                f"{BAOSTOCK_READY_HOUR:02d}:{BAOSTOCK_READY_MINUTE:02d} 盘后就绪门槛，"
                                "不得将未成熟响应当作合法零除权证据"
                            ),
                        }
                    )
                    factor_check_ok = False
                    break

                adj_field_count = len(adj_fields)
                code_idx = adj_fields.index("code")
                div_date_idx = adj_fields.index("dividOperateDate")
                day_ex_syms: set[str] = set()
                adj_body_ok = True
                for adj_vals in res_adj.get("raw_row_values") or ():
                    if (
                        not isinstance(adj_vals, (list, tuple))
                        or len(adj_vals) != adj_field_count
                    ):
                        adj_body_ok = False
                        break
                    code_cell = str(adj_vals[code_idx]).strip()
                    norm_ex = normalize_baostock_symbol(code_cell)
                    if not code_cell or norm_ex is None:
                        adj_body_ok = False
                        break
                    div_date_cell = str(adj_vals[div_date_idx]).strip()
                    if not div_date_cell or div_date_cell != fd_iso:
                        adj_body_ok = False
                        break
                    try:
                        date.fromisoformat(div_date_cell)
                    except ValueError:
                        adj_body_ok = False
                        break
                    day_ex_syms.add(norm_ex)

                if not adj_body_ok:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_CONTRACT_INVALID",
                            "error_code": "MARKET_DAY_ADJ_BODY_INVALID",
                            "error_message": "按日复权因子响应存在非法行长、非法证券代码、缺失或不匹配的除权日期",
                        }
                    )
                    factor_check_ok = False
                    break

                if not from_cache_adj:
                    local_cache.write_baostock_market_day_adjust_factor_cache(
                        config,
                        session_date=fd_iso,
                        response=res_adj,
                        sdk_version=res_adj.get("sdk_version"),
                    )
                ex_dividend_set.update(day_ex_syms)
                if (
                    max_factor_completed is None
                    or clock_adj[3] > max_factor_completed[0]
                ):
                    max_factor_completed = (clock_adj[3], clock_adj[1])

        if not factor_check_ok or max_factor_completed is None:
            # 复权因子检查不可用、未就绪或受历史 cutoff 限制时，保守退回全量逐股官方前复权
            qfq_ex_dividend_symbols = list(qfq_syms)
        else:
            verified_factor_window = (
                factor_days[0].isoformat(),
                factor_days[-1].isoformat(),
            )
            max_factor_dt, max_factor_iso = max_factor_completed
            qfq_offsets = (
                request_attempt_offsets.get("FORWARD_ADJUSTED", {})
                if isinstance(request_attempt_offsets, Mapping)
                else {}
            )
            for sym in qfq_syms:
                if (
                    sym in ex_dividend_set
                    or sym in raw_contract_failed_symbols
                    or sym in raw_missing_symbols
                ):
                    qfq_ex_dividend_symbols.append(sym)
                    continue
                sym_eligible = tuple(
                    d
                    for d in eligible_sessions_by_symbol.get(sym, ())
                    if d in market_day_rows_by_session
                )
                if not sym_eligible:
                    continue
                if any(
                    market_day_rows_by_session[d].get(sym) is None for d in sym_eligible
                ):
                    raw_missing_symbols.add(sym)
                    qfq_ex_dividend_symbols.append(sym)
                    continue
                sym_qfq_records: list[BaoStockPriceWindowRecord] = []
                sym_row_cnt = 0
                sym_started_pairs: list[tuple[datetime, str]] = []
                sym_completed_pairs: list[tuple[datetime, str]] = []
                sym_fields: tuple[str, ...] | None = None
                for d in sym_eligible:
                    entry = market_day_rows_by_session[d][sym]
                    meta_fields, meta_start, meta_end, meta_start_dt, meta_dt = (
                        day_meta[d]
                    )
                    sym_started_pairs.append((meta_start_dt, meta_start))
                    sym_completed_pairs.append((meta_dt, meta_end))
                    raw_obs, f_tup, cap_dt, _s_iso, _c_iso = entry
                    qfq_obs = _dc_replace(
                        raw_obs,
                        adjustment_flag="2",
                        price_coordinate="FORWARD_ADJUSTED",
                    )
                    # 逐行 QFQ 证据完成时间必须覆盖该日 RAW 与全部必要复权因子的最晚获得时间（带时区 datetime 比较）
                    row_qfq_captured_dt = (
                        max_factor_dt if max_factor_dt > cap_dt else cap_dt
                    )
                    sym_row_cnt += 1
                    sym_fields = f_tup
                    sym_qfq_records.append(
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
                            qfq_captured_at=row_qfq_captured_dt,
                            coverage_status="RAW_BAR_MISSING_UNKNOWN",
                        )
                    )
                sym_completed_pairs.append((max_factor_dt, max_factor_iso))
                qfq_direct_symbols.append(sym)
                qfq_direct_records_by_symbol[sym] = sym_qfq_records
                qfq_direct_attempts[sym] = {
                    "request_started_at": min(sym_started_pairs, key=lambda x: x[0])[1],
                    "request_completed_at": max(
                        sym_completed_pairs, key=lambda x: x[0]
                    )[1],
                    "status": "RESPONSE_RECEIVED",
                    "response_row_count": sym_row_cnt,
                    "attempt_count": int(qfq_offsets.get(sym, 0) or 0) + 1,
                    "local_error": None,
                    "returned_fields": sym_fields or (),
                    "qfq_source_mode": "MARKET_DAY_RAW_FACTOR_EQUIVALENT",
                    "factor_window": verified_factor_window,
                    "factor_completed_at": max_factor_iso,
                }

    return {
        "status": "COMPLETED",
        "api_calls": total_api_calls,
        "login_batches": total_login_batches,
        "raw_symbols": tuple(raw_ok_syms),
        "raw_records_by_symbol": raw_records_by_symbol,
        "raw_attempts": raw_attempts,
        "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
        "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
        "qfq_direct_symbols": tuple(qfq_direct_symbols),
        "qfq_direct_records_by_symbol": qfq_direct_records_by_symbol,
        "qfq_direct_attempts": qfq_direct_attempts,
        "qfq_ex_dividend_symbols": tuple(qfq_ex_dividend_symbols),
        "qfq_source_mode": (
            "MARKET_DAY_RAW_FACTOR_EQUIVALENT" if qfq_direct_symbols else None
        ),
        "qfq_factor_window": verified_factor_window,
        "qfq_factor_completed_at": (
            max_factor_completed[1] if max_factor_completed is not None else None
        ),
        "ex_dividend_symbols": tuple(sorted(ex_dividend_set)),
        "errors": tuple(errors),
        "elapsed_seconds": perf_counter() - started,
    }
