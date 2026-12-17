"""BaoStock 全市场单日快路径采集（K线与复权因子）与规范结果构造（M03）。

从 application/baostock_daily_jobs.py 按真实职责迁出，复用唯一规划/错误原语与缓存读写。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from time import perf_counter
from typing import Any

from stock_a.application.baostock_daily_planning import (
    BaoStockDailyJobError,
    BaoStockPriceWindowRecord,
    _FIELD_MAP,
    _response_time,
)
from stock_a.domain import ContractError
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
    raw_fetch_sessions: Sequence[date] | None = None,
    raw_missing_days_by_symbol: Mapping[str, Sequence[date]] | None = None,
    query_timeout_seconds: float = 60.0,
    enforce_quota: bool = True,
    bypass_cache: bool = False,
    request_attempt_offsets: Mapping[str, Mapping[str, int]] | None = None,
    progress_callback: Callable[[Mapping[str, Any]], None] | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """按官方交易日调用 BaoStock query_daily_history_k_AStock 批量获取未复权 RAW3，
    并统一通过官方复权因子（query_daily_adjust_factor + 必要单股 query_adjust_factor）本地精确生成 QFQ2。
    正式路径彻底退出 BaoStock adjustflag=2 行情下载，不保留旧下载回退。
    """
    from stock_a.application.baostock_local_qfq import (
        build_local_qfq_records_for_symbols,
        detect_raw_preclose_gap_edges_by_symbol,
        load_stored_raw_observations_for_local_qfq,
        load_verified_suspended_nobar_raw_evidence_for_local_qfq,
        resolve_factor_series_for_symbols,
    )
    from stock_a.application.trading_day_resolver import (
        _is_baostock_risk_control_10001011,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.adjust_factors import LOCAL_QFQ_SOURCE_MODE
    from stock_a.sources.baostock.client import query_daily_market_k_astock

    started = perf_counter()
    ordered_sessions = tuple(sorted(set(sessions)))
    ordered_raw_fetch_sessions = (
        tuple(sorted(set(raw_fetch_sessions) & set(ordered_sessions)))
        if raw_fetch_sessions is not None
        else ordered_sessions
    )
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

    def _build_raw_outputs() -> tuple[
        list[str],
        dict[str, list[BaoStockPriceWindowRecord]],
        dict[str, dict[str, Any]],
        tuple[date, ...],
        dict[str, set[date]],
    ]:
        raw_offsets = (
            request_attempt_offsets.get("RAW_UNADJUSTED", {})
            if isinstance(request_attempt_offsets, Mapping)
            else {}
        )
        ok_syms: list[str] = []
        recs_by_sym: dict[str, list[BaoStockPriceWindowRecord]] = {}
        atts_by_sym: dict[str, dict[str, Any]] = {}
        written_days_by_sym: dict[str, set[date]] = {}
        succ_days = tuple(sorted(market_day_rows_by_session.keys()))
        if not succ_days or not raw_syms:
            return ok_syms, recs_by_sym, atts_by_sym, succ_days, written_days_by_sym
        for sym in raw_syms:
            if sym in raw_contract_failed_symbols:
                continue
            sym_missing_set: set[date] | None = None
            if isinstance(raw_missing_days_by_symbol, Mapping):
                sym_missing_set = {
                    d
                    for d in (raw_missing_days_by_symbol.get(sym) or ())
                    if type(d) is date
                }
            sym_eligible = tuple(
                d
                for d in eligible_sessions_by_symbol.get(sym, ())
                if d in market_day_rows_by_session
                and (sym_missing_set is None or d in sym_missing_set)
            )
            if not sym_eligible:
                continue
            if any(
                market_day_rows_by_session[d].get(sym) is None for d in sym_eligible
            ):
                raw_missing_symbols.add(sym)
                continue
            sym_records: list[BaoStockPriceWindowRecord] = []
            sym_row_cnt = 0
            sym_started_pairs: list[tuple[datetime, str]] = []
            sym_completed_pairs: list[tuple[datetime, str]] = []
            sym_fields: tuple[str, ...] | None = None
            for d in sym_eligible:
                entry = market_day_rows_by_session[d][sym]
                _mf, meta_start, meta_end, meta_start_dt, meta_dt = day_meta[d]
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
            ok_syms.append(sym)
            recs_by_sym[sym] = sym_records
            written_days_by_sym[sym] = set(sym_eligible)
            atts_by_sym[sym] = {
                "request_started_at": min(sym_started_pairs, key=lambda x: x[0])[1],
                "request_completed_at": max(sym_completed_pairs, key=lambda x: x[0])[1],
                "status": "RESPONSE_RECEIVED",
                "response_row_count": sym_row_cnt,
                "attempt_count": int(raw_offsets.get(sym, 0) or 0) + 1,
                "local_error": None,
                "returned_fields": sym_fields or (),
                "raw_source_mode": "MARKET_DAY_ASTOCK",
            }
        return ok_syms, recs_by_sym, atts_by_sym, succ_days, written_days_by_sym

    def _early_abort(
        status_val: str, *, failed_day: date | None = None
    ) -> dict[str, Any]:
        # S12/S13-2：多日断档中途失败时，保留前序已合法解析交易日的 RAW3 载荷交由外层独立提交，
        # 严禁静默丢弃已取得的合法 RAW3，同时明确区分 succeeded_sessions、failed_trigger_session 与 unattempted_sessions。
        partial_ok_syms, partial_recs, partial_atts, succ_days, _partial_written = (
            _build_raw_outputs()
        )
        failed_days = tuple(
            d for d in ordered_raw_fetch_sessions if d not in market_day_rows_by_session
        )
        unattempted_days = tuple(
            d for d in failed_days if failed_day is not None and d > failed_day
        )
        return {
            "status": status_val,
            "api_calls": total_api_calls,
            "login_batches": total_login_batches,
            "raw_symbols": tuple(partial_ok_syms),
            "raw_records_by_symbol": partial_recs,
            "raw_attempts": partial_atts,
            "succeeded_sessions": succ_days,
            "failed_sessions": failed_days,
            "failed_trigger_session": failed_day,
            "unattempted_sessions": unattempted_days,
            "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
            "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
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

    # S12/S13-2：仅对实际缺 RAW 的交易日 ordered_raw_fetch_sessions 调用按日全市场 RAW 接口；
    # 若仅补 QFQ（raw_syms 为空）或某日 RAW 已在 PG 合法完整，零重复 RAW 网络请求，直接从 PG 读取已存合法 RAW3。
    for day_idx, day in enumerate(
        ordered_raw_fetch_sessions if raw_syms else (), start=1
    ):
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
            return _early_abort("RISK_CONTROL_BLOCKED", failed_day=day)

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
            return _early_abort("INCOMPLETE", failed_day=day)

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
            return _early_abort("INCOMPLETE", failed_day=day)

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
            return _early_abort("INCOMPLETE", failed_day=day)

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
                        "total_batches": max(1, len(ordered_raw_fetch_sessions)),
                        "processed_symbols": len(raw_syms)
                        if day_idx == len(ordered_raw_fetch_sessions)
                        else int(
                            len(raw_syms)
                            * day_idx
                            / max(1, len(ordered_raw_fetch_sessions))
                        ),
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
    (
        raw_ok_syms,
        raw_records_by_symbol,
        raw_attempts,
        succeeded_sessions,
        written_raw_days_by_sym,
    ) = _build_raw_outputs()
    raw_ok_set = set(raw_ok_syms)
    raw_syms_set = set(raw_syms)

    # 使用统一本地官方因子引擎生成全部可计算证券的 QFQ2（零 adjustflag=2 网络下载）
    qfq_direct_symbols: list[str] = []
    qfq_ex_dividend_symbols: list[str] = []
    qfq_direct_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    qfq_direct_attempts: dict[str, dict[str, Any]] = {}
    ex_dividend_set: set[str] = set()
    max_factor_completed: tuple[datetime, str] | None = None
    verified_factor_window: tuple[str, str] | None = None
    factor_resolution: dict[str, Any] | None = None

    if qfq_syms:
        raw_obs_by_sym: dict[
            str,
            dict[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
        ] = {}
        eligible_qfq_syms: list[str] = []
        req_start_by_sym: dict[str, date] = {}
        # S12/S13-2/S14-1：本地 QFQ 严格使用最终将被保存或已保存在 PG 的合法 RAW3：
        # 1) 仅补 QFQ 证券（sym not in raw_syms_set）全部日期从 PG 读取；
        # 2) 待补 RAW 证券（sym in raw_syms_set）仅对本轮实际将写入的新缺口日（written_raw_days_by_sym[sym]）
        #    使用本轮网络回包，其余全部已存日（含因同批他股缺口顺带拉到回包的日期）必须从 PG 读取已存合法 RAW3，
        #    严禁使用未实际采用的新网络回包计算 QFQ。
        qfq_only_syms = [sym for sym in qfq_syms if sym not in raw_syms_set]
        partial_qfq_syms = [s for s in qfq_syms if s in raw_ok_set]
        pg_needed_days_for_partial = tuple(
            sorted(
                {
                    d
                    for s in partial_qfq_syms
                    for d in eligible_sessions_by_symbol.get(s, ())
                    if d in ordered_sessions
                    and d not in written_raw_days_by_sym.get(s, ())
                }
            )
        )
        stored_raw_for_qfq_only: dict[
            str,
            dict[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
        ] = {}
        stored_raw_for_partial_days: dict[
            str,
            dict[date, tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str]],
        ] = {}
        stored_nobar_for_qfq_only: dict[
            str, dict[date, tuple[tuple[str, ...], datetime, datetime]]
        ] = {}
        stored_nobar_for_partial_days: dict[
            str, dict[date, tuple[tuple[str, ...], datetime, datetime]]
        ] = {}
        verified_nobar_by_sym: dict[
            str, dict[date, tuple[tuple[str, ...], datetime, datetime]]
        ] = {}
        if isinstance(config, Mapping) and "postgresql" in config:
            has_pg_identity = isinstance(config.get("application_identity"), Mapping)
            if qfq_only_syms:
                stored_raw_for_qfq_only = load_stored_raw_observations_for_local_qfq(
                    config,
                    symbols=qfq_only_syms,
                    sessions=ordered_sessions,
                    default_unit_contract_version=units.version,
                )
                qfq_only_missing_syms = [
                    s
                    for s in qfq_only_syms
                    if any(
                        d not in (stored_raw_for_qfq_only.get(s) or {})
                        for d in eligible_sessions_by_symbol.get(s, ())
                        if d in ordered_sessions
                    )
                ]
                if has_pg_identity and qfq_only_missing_syms:
                    stored_nobar_for_qfq_only = (
                        load_verified_suspended_nobar_raw_evidence_for_local_qfq(
                            config,
                            symbols=qfq_only_missing_syms,
                            sessions=ordered_sessions,
                        )
                    )
            if pg_needed_days_for_partial and partial_qfq_syms:
                stored_raw_for_partial_days = (
                    load_stored_raw_observations_for_local_qfq(
                        config,
                        symbols=partial_qfq_syms,
                        sessions=pg_needed_days_for_partial,
                        default_unit_contract_version=units.version,
                    )
                )
                partial_missing_syms = [
                    s
                    for s in partial_qfq_syms
                    if any(
                        d not in (stored_raw_for_partial_days.get(s) or {})
                        for d in eligible_sessions_by_symbol.get(s, ())
                        if d in pg_needed_days_for_partial
                        and d not in written_raw_days_by_sym.get(s, ())
                    )
                ]
                if has_pg_identity and partial_missing_syms:
                    stored_nobar_for_partial_days = (
                        load_verified_suspended_nobar_raw_evidence_for_local_qfq(
                            config,
                            symbols=partial_missing_syms,
                            sessions=pg_needed_days_for_partial,
                        )
                    )
        for sym in qfq_syms:
            if sym in raw_syms_set:
                if sym not in raw_ok_set:
                    continue
                sym_eligible = tuple(
                    d
                    for d in eligible_sessions_by_symbol.get(sym, ())
                    if d in ordered_sessions
                )
                if not sym_eligible:
                    continue
                sym_written_days = written_raw_days_by_sym.get(sym, ())
                pg_partial_map = stored_raw_for_partial_days.get(sym) or {}
                pg_partial_nobar = stored_nobar_for_partial_days.get(sym) or {}
                merged_sym_raw: dict[
                    date,
                    tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str],
                ] = {}
                merged_sym_nobar: dict[
                    date, tuple[tuple[str, ...], datetime, datetime]
                ] = {}
                missing_any_day = False
                for d in sym_eligible:
                    if d in sym_written_days:
                        entry = market_day_rows_by_session[d].get(sym)
                        if entry is None:
                            raw_missing_symbols.add(sym)
                            missing_any_day = True
                            break
                        merged_sym_raw[d] = entry
                    elif d in pg_partial_map:
                        merged_sym_raw[d] = pg_partial_map[d]
                    elif d in pg_partial_nobar:
                        merged_sym_nobar[d] = pg_partial_nobar[d]
                    else:
                        missing_any_day = True
                        break
                if missing_any_day:
                    continue
                raw_obs_by_sym[sym] = merged_sym_raw
                if merged_sym_nobar:
                    verified_nobar_by_sym[sym] = merged_sym_nobar
                req_start_by_sym[sym] = sym_eligible[0]
                eligible_qfq_syms.append(sym)
            else:
                sym_eligible = tuple(
                    d
                    for d in eligible_sessions_by_symbol.get(sym, ())
                    if d in ordered_sessions
                )
                pg_sym_map = stored_raw_for_qfq_only.get(sym) or {}
                pg_sym_nobar = stored_nobar_for_qfq_only.get(sym) or {}
                if not sym_eligible or any(
                    (d not in pg_sym_map and d not in pg_sym_nobar)
                    for d in sym_eligible
                ):
                    continue
                raw_obs_by_sym[sym] = {
                    d: pg_sym_map[d] for d in sym_eligible if d in pg_sym_map
                }
                sym_nobar = {
                    d: pg_sym_nobar[d]
                    for d in sym_eligible
                    if d not in pg_sym_map and d in pg_sym_nobar
                }
                if sym_nobar:
                    verified_nobar_by_sym[sym] = sym_nobar
                req_start_by_sym[sym] = sym_eligible[0]
                eligible_qfq_syms.append(sym)

        if eligible_qfq_syms:
            # S07-2 / S08 / S09-3 / S12：断口检测或因子解析抛出异常时保留已合法取得的 RAW3 载荷，
            # 由外层先独立提交合法 RAW3 再透传因子异常，杜绝因后续因子异常丢弃合法 RAW。
            try:
                raw_gap_edges_map = detect_raw_preclose_gap_edges_by_symbol(
                    raw_obs_by_sym,
                    config=config,
                    official_sessions=official_sessions,
                )
                factor_resolution = resolve_factor_series_for_symbols(
                    symbols=eligible_qfq_syms,
                    required_start_by_symbol=req_start_by_sym,
                    observation_session=cutoff,
                    cutoff=cutoff,
                    official_sessions=official_sessions,
                    config=config,
                    enforce_quota=enforce_quota,
                    bypass_cache=bypass_cache,
                    raw_preclose_gap_symbols=tuple(sorted(raw_gap_edges_map.keys())),
                    raw_preclose_gap_edges_by_symbol=raw_gap_edges_map,
                    query_timeout_seconds=timeout_s,
                    sdk_loader=sdk_loader,
                    progress_callback=progress_callback,
                )
            except Exception as factor_exc:  # noqa: BLE001
                err_code = str(
                    getattr(factor_exc, "code", None) or type(factor_exc).__name__
                )
                err_msg = str(factor_exc)
                errors.append(
                    {
                        "api": "resolve_factor_series_for_symbols",
                        "status": "FACTOR_ERROR",
                        "error_code": err_code,
                        "error_message": err_msg,
                    }
                )
                return {
                    "status": "FACTOR_ERROR",
                    "api_calls": total_api_calls,
                    "login_batches": total_login_batches,
                    "raw_symbols": tuple(raw_ok_syms),
                    "raw_records_by_symbol": raw_records_by_symbol,
                    "raw_attempts": raw_attempts,
                    "succeeded_sessions": succeeded_sessions,
                    "failed_sessions": (),
                    "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
                    "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
                    "qfq_direct_symbols": (),
                    "qfq_direct_records_by_symbol": {},
                    "qfq_direct_attempts": {},
                    "qfq_ex_dividend_symbols": (),
                    "qfq_source_mode": None,
                    "qfq_factor_window": None,
                    "qfq_factor_completed_at": None,
                    "factor_resolution": None,
                    "factor_error_code": err_code,
                    "factor_error_message": err_msg,
                    "ex_dividend_symbols": (),
                    "errors": tuple(errors),
                    "elapsed_seconds": perf_counter() - started,
                }
            total_api_calls += int(factor_resolution.get("api_calls") or 0)
            total_login_batches += int(factor_resolution.get("login_batches") or 0)
            errors.extend(factor_resolution.get("errors") or ())
            if bool(factor_resolution.get("risk_control_blocked")):
                # S07-2：保留已合法获取的 RAW3 载荷交由外层独立提交，绝不因后续因子风控丢失正确 RAW！
                return {
                    "status": "RISK_CONTROL_BLOCKED",
                    "api_calls": total_api_calls,
                    "login_batches": total_login_batches,
                    "raw_symbols": tuple(raw_ok_syms),
                    "raw_records_by_symbol": raw_records_by_symbol,
                    "raw_attempts": raw_attempts,
                    "succeeded_sessions": succeeded_sessions,
                    "failed_sessions": (),
                    "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
                    "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
                    "qfq_direct_symbols": (),
                    "qfq_direct_records_by_symbol": {},
                    "qfq_direct_attempts": {},
                    "qfq_ex_dividend_symbols": (),
                    "qfq_source_mode": None,
                    "qfq_factor_window": None,
                    "qfq_factor_completed_at": None,
                    "factor_resolution": factor_resolution,
                    "ex_dividend_symbols": (),
                    "errors": tuple(errors),
                    "elapsed_seconds": perf_counter() - started,
                }
            ex_dividend_set.update(factor_resolution.get("ex_dividend_symbols") or ())
            qfq_offsets = (
                request_attempt_offsets.get("FORWARD_ADJUSTED", {})
                if isinstance(request_attempt_offsets, Mapping)
                else {}
            )
            local_qfq = build_local_qfq_records_for_symbols(
                symbols=eligible_qfq_syms,
                eligible_sessions_by_symbol=eligible_sessions_by_symbol,
                raw_observations_by_symbol=raw_obs_by_sym,
                factor_series_by_symbol=factor_resolution.get("series_by_symbol") or {},
                factor_failed_symbols=factor_resolution.get("failed_symbols") or {},
                request_attempt_offsets=qfq_offsets,
                verified_suspended_nobar_by_symbol=verified_nobar_by_sym,
            )
            qfq_direct_symbols = list(local_qfq["qfq_ok_symbols"])
            qfq_direct_records_by_symbol = local_qfq["qfq_records_by_symbol"]
            qfq_direct_attempts = local_qfq["qfq_attempts"]
            qfq_ex_dividend_symbols = sorted(ex_dividend_set)
            verified_factor_window = (
                ordered_sessions[0].isoformat(),
                min(cutoff, ordered_sessions[-1]).isoformat(),
            )
            for s_obj in (factor_resolution.get("series_by_symbol") or {}).values():
                if s_obj.observed_completed_at is not None:
                    if (
                        max_factor_completed is None
                        or s_obj.observed_completed_at > max_factor_completed[0]
                    ):
                        max_factor_completed = (
                            s_obj.observed_completed_at,
                            s_obj.observed_completed_at.isoformat(),
                        )

    return {
        "status": "COMPLETED",
        "api_calls": total_api_calls,
        "login_batches": total_login_batches,
        "raw_symbols": tuple(raw_ok_syms),
        "raw_records_by_symbol": raw_records_by_symbol,
        "raw_attempts": raw_attempts,
        "succeeded_sessions": succeeded_sessions,
        "failed_sessions": (),
        "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
        "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
        "qfq_direct_symbols": tuple(qfq_direct_symbols),
        "qfq_direct_records_by_symbol": qfq_direct_records_by_symbol,
        "qfq_direct_attempts": qfq_direct_attempts,
        "qfq_ex_dividend_symbols": tuple(qfq_ex_dividend_symbols),
        "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE if qfq_direct_symbols else None,
        "qfq_factor_window": verified_factor_window,
        "qfq_factor_completed_at": (
            max_factor_completed[1] if max_factor_completed is not None else None
        ),
        "factor_resolution": factor_resolution,
        "ex_dividend_symbols": tuple(sorted(ex_dividend_set)),
        "errors": tuple(errors),
        "elapsed_seconds": perf_counter() - started,
    }
