"""BaoStock 双坐标股票日线价格窗口完整度检查与主采集阶段（M01/S07）。

从 application/data_jobs.py 按真实职责迁出，保持唯一实现：
1. _check_baostock_prices_window_complete：独立核验双坐标价格窗口完整性；
2. _execute_baostock_source_stage：按 S07 复用 completeness_ledger.read_verified_price_symbol_days
   同口径核验逐证券日坐标合法覆盖，保留分段递归、事务失效回调与除权换基衔接。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any
from uuid import UUID, uuid4

from stock_a.application.data_jobs_errors import (
    DataJobError,
    _STAGE_LABELS,
)
from stock_a.application.data_jobs_sources import (
    _baostock_universe_from_identity,
    _basic_cache_rows_valid,
    _directory_cache_rows_valid,
    _query_identity_reference_with_retry,
)
from stock_a.storage.postgres import data_jobs as data_job_pg


def _check_baostock_prices_window_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date,
    preloaded_price_versions: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """复用read_baostock_price_catalog（或已读入coverage中的price_coordinate_versions）按真实日期×坐标覆盖核验股票价格完整性。"""
    from stock_a.storage.postgres import baostock_price_facts

    ordered_sessions = tuple(sorted(set(sessions)))
    if not ordered_sessions:
        return {
            "complete": False,
            "window_status": "PAIRED_CAPTURE_INCOMPLETE",
            "endpoint_capture_ids_by_session_coordinate": {
                "RAW_UNADJUSTED": {},
                "FORWARD_ADJUSTED": {},
            },
            "endpoint_capture_ids_by_session": {},
            "price_capture_inputs": [],
            "target_capture_id": None,
            "coordinate_complete": {
                "RAW_UNADJUSTED": False,
                "FORWARD_ADJUSTED": False,
            },
            "session_complete_by_day": {},
            "session_row_count_by_day": {},
            "incomplete_reasons": ["EMPTY_SESSION_WINDOW"],
        }
    if preloaded_price_versions is not None:
        raw_versions = preloaded_price_versions
    else:
        catalog = baostock_price_facts.read_baostock_price_catalog(
            config,
            cutoff=cutoff,
            source_capture_id=None,
        )
        raw_versions = catalog.get("price_coordinate_versions", ())
    by_session_coord: dict[tuple[str, str], Mapping[str, Any]] = {}
    for item in raw_versions:
        if isinstance(item, Mapping):
            by_session_coord[
                (str(item.get("session_date")), str(item.get("price_coordinate")))
            ] = item
    endpoint_by_coord: dict[str, dict[str, int]] = {
        "RAW_UNADJUSTED": {},
        "FORWARD_ADJUSTED": {},
    }
    endpoint_by_session: dict[str, int] = {}
    price_capture_inputs: list[dict[str, Any]] = []
    coordinate_complete: dict[str, bool] = {
        "RAW_UNADJUSTED": True,
        "FORWARD_ADJUSTED": True,
    }
    session_complete_by_day: dict[str, bool] = {}
    session_row_count_by_day: dict[str, int] = {}
    incomplete_reasons: list[str] = []
    complete = True
    for day in ordered_sessions:
        day_text = day.isoformat()
        day_ok = True
        coord_row_counts: list[int] = []
        for coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            ver = by_session_coord.get((day_text, coord))
            cap_id = ver.get("source_capture_id") if isinstance(ver, Mapping) else None
            cap_count = (
                int(ver.get("capture_count") or 0) if isinstance(ver, Mapping) else 0
            )
            # 单日多捕获（如单股除权换基产生的新 QFQ capture）只要业务键覆盖完整闭合即合法放行；
            # 仅在未完整闭合或缺少代表捕获ID时判为不完整/冲突。
            coord_closed = (
                isinstance(ver, Mapping)
                and ver.get("coverage_status") == "COMPLETE"
                and (
                    (
                        preloaded_price_versions is not None
                        and ver.get("scope_capture_id") is not None
                    )
                    or (cap_count >= 1 and type(cap_id) is int and cap_id > 0)
                )
            )
            if not coord_closed:
                complete = False
                day_ok = False
                coordinate_complete[coord] = False
                if not isinstance(ver, Mapping):
                    incomplete_reasons.append(f"{day_text}:{coord}:MISSING")
                elif ver.get("coverage_status") in ("STALE", "UNVERIFIED_AT_CUTOFF"):
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:{ver.get('coverage_status')}(rows={ver.get('row_count')}/{ver.get('expected_row_count')})"
                    )
                elif cap_count != 1 and ver.get("coverage_status") != "COMPLETE":
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:CAPTURE_CONFLICT(caps={cap_count})"
                    )
                else:
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:INCOMPLETE(rows={ver.get('row_count')}/{ver.get('expected_row_count')})"
                    )
            else:
                coord_row_counts.append(int(ver.get("row_count", 0)))
            if (
                isinstance(ver, Mapping)
                and (cap_count == 1 or ver.get("coverage_status") == "COMPLETE")
                and type(cap_id) is int
                and cap_id > 0
            ):
                endpoint_by_coord[coord][day_text] = cap_id
                price_capture_inputs.append(
                    {
                        "session_date": day_text,
                        "source_capture_id": cap_id,
                        "price_coordinate": coord,
                    }
                )
        session_complete_by_day[day_text] = day_ok
        session_row_count_by_day[day_text] = (
            min(coord_row_counts) if len(coord_row_counts) == 2 else 0
        )
        qfq_cap = endpoint_by_coord["FORWARD_ADJUSTED"].get(day_text)
        if qfq_cap is not None:
            endpoint_by_session[day_text] = qfq_cap
    unique_caps = {
        item["source_capture_id"]
        for item in price_capture_inputs
        if type(item.get("source_capture_id")) is int
    }
    if not complete:
        window_status = (
            "NO_CAPTURE_YET"
            if not price_capture_inputs
            else "PAIRED_CAPTURE_INCOMPLETE"
        )
    elif not unique_caps:
        window_status = "COVERAGE_VERIFIED_CAPTURE_DEFERRED"
    elif len(unique_caps) == 1:
        window_status = "PAIRED_CAPTURE_ID_AVAILABLE"
    else:
        window_status = "PER_SESSION_COORDINATE_CAPTURES"
    target_day_text = ordered_sessions[-1].isoformat()
    target_cap = endpoint_by_session.get(target_day_text) or endpoint_by_coord[
        "RAW_UNADJUSTED"
    ].get(target_day_text)
    return {
        "complete": complete,
        "window_status": window_status,
        "endpoint_capture_ids_by_session_coordinate": endpoint_by_coord,
        "endpoint_capture_ids_by_session": endpoint_by_session,
        "price_capture_inputs": price_capture_inputs,
        "target_capture_id": target_cap,
        "coordinate_complete": coordinate_complete,
        "session_complete_by_day": session_complete_by_day,
        "session_row_count_by_day": session_row_count_by_day,
        "incomplete_reasons": incomplete_reasons,
    }


def _execute_baostock_source_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """创建单一paired捕获并持久化全市场RAW/QFQ价格请求与事实。"""
    from datetime import datetime, timezone

    from stock_a.application.baostock_daily_jobs import (
        BaoStockPriceWindowRecord,
        _cacheable_daily_response,
        _split_sessions_for_daily_range_query,
        fetch_baostock_price_window,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.client import query_identity_reference
    from stock_a.sources.baostock.daily import RETRYABLE_INVALID_RESPONSE_CODES
    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.storage.postgres import baostock_price_facts
    from stock_a.storage.postgres.baostock_price_facts import (
        RAW_COORDINATE,
        QFQ_COORDINATE,
    )

    from stock_a.application.data_jobs_exdiv import (
        execute_pending_exdiv_rebase_on_complete_prices,
    )

    selected_sources = set(plan.get("source_modules", ()))
    if "BAOSTOCK_PRICES" not in selected_sources:
        return None
    raw_target_list = (
        plan.get("baostock_price_output_sessions")
        if plan.get("baostock_price_output_sessions") is not None
        else plan.get("raw_history_sessions", ())
    )
    sessions = tuple(date.fromisoformat(day) for day in raw_target_list)
    cutoff = date.fromisoformat(plan["research_cutoff"])
    if not sessions and plan.get("operation") == "FILL_MISSING":
        raw_needed = tuple(
            date.fromisoformat(day) for day in plan.get("raw_history_sessions", ())
        )
        px_check = (
            _check_baostock_prices_window_complete(
                config, sessions=raw_needed, cutoff=cutoff
            )
            if raw_needed
            else None
        )
        if px_check is not None and not px_check.get("complete"):
            raise DataJobError(
                "BAOSTOCK_PRICE_WINDOW_INCOMPLETE",
                f"BaoStock价格预热或必要会话窗口未完整（{px_check.get('incomplete_reasons', [])[:5]}）；不能判为已完成。",
                status=409,
            )
        return execute_pending_exdiv_rebase_on_complete_prices(
            config=config,
            job_id=job_id,
            plan=plan,
            scan_sessions=raw_needed,
            official_sessions=official_sessions,
            cutoff=cutoff,
            px_check=px_check,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
        )
    if (
        not sessions
        or tuple(sorted(set(sessions))) != sessions
        or any(day not in official_sessions or day > cutoff for day in sessions)
    ):
        raise DataJobError(
            "BAOSTOCK_SOURCE_WINDOW_INVALID",
            "BaoStock来源范围不是截止内官方窗口。",
            status=409,
        )
    prepared = plan.get("_prepared_baostock_reset_inputs")
    pending_price_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not isinstance(prepared, Mapping) and not bool(
        plan.get("_baostock_price_subsegment")
    ):
        session_segments = _split_sessions_for_daily_range_query(sessions)
        if len(session_segments) > 1:
            combined_batches: list[dict[str, Any]] = []
            combined_eligible: dict[str, set[date]] = {}
            combined_universe: set[str] = set()
            last_seg_res: dict[str, Any] = {}
            parent_recompute = (
                plan.get("_price_revision_invalidation_recompute")
                if isinstance(plan, dict)
                else None
            )
            merged_recompute: dict[str, set[str]] = {}
            if isinstance(parent_recompute, Mapping):
                for tbl_k, d_vals in parent_recompute.items():
                    if d_vals:
                        merged_recompute.setdefault(str(tbl_k), set()).update(
                            str(d) for d in d_vals if d
                        )
            merged_hist_days: set[date] = set()
            if isinstance(plan, dict):
                for hd in (
                    plan.get("_cumulative_invalidation_deleted_hist_sessions") or ()
                ):
                    if type(hd) is date:
                        merged_hist_days.add(hd)
            merged_factor_series: dict[str, Any] = {}
            merged_official_exdiv_syms: set[str] = set()
            merged_official_exdiv_events: dict[str, set[date]] = {}
            if isinstance(plan, dict):
                if isinstance(plan.get("_resolved_factor_series_by_symbol"), Mapping):
                    merged_factor_series.update(
                        plan["_resolved_factor_series_by_symbol"]
                    )
                for es in plan.get("_resolved_official_exdiv_symbols") or ():
                    if isinstance(es, str) and es.strip():
                        merged_official_exdiv_syms.add(es.strip().upper())
                if isinstance(
                    plan.get("_resolved_official_exdiv_events_by_symbol"), Mapping
                ):
                    for es, eds in plan[
                        "_resolved_official_exdiv_events_by_symbol"
                    ].items():
                        if isinstance(es, str) and es.strip():
                            merged_official_exdiv_events.setdefault(
                                es.strip().upper(), set()
                            ).update(d for d in (eds or ()) if type(d) is date)

            def _sync_sub_invalidation_to_parent(sub_p: Mapping[str, Any]) -> None:
                sub_rec = sub_p.get("_price_revision_invalidation_recompute")
                if isinstance(sub_rec, Mapping):
                    for tbl_k, d_vals in sub_rec.items():
                        if d_vals:
                            merged_recompute.setdefault(str(tbl_k), set()).update(
                                str(d) for d in d_vals if d
                            )
                for hd in (
                    sub_p.get("_cumulative_invalidation_deleted_hist_sessions") or ()
                ):
                    if type(hd) is date:
                        merged_hist_days.add(hd)
                # S08：同步分段子 plan 解析出的官方因子与除权事件至父 plan（并由 PG RECONCILE_REQUIRED 做持久化兜底）
                sub_fs = sub_p.get("_resolved_factor_series_by_symbol")
                if isinstance(sub_fs, Mapping):
                    merged_factor_series.update(sub_fs)
                for es in sub_p.get("_resolved_official_exdiv_symbols") or ():
                    if isinstance(es, str) and es.strip():
                        merged_official_exdiv_syms.add(es.strip().upper())
                sub_ev = sub_p.get("_resolved_official_exdiv_events_by_symbol")
                if isinstance(sub_ev, Mapping):
                    for es, eds in sub_ev.items():
                        if isinstance(es, str) and es.strip():
                            merged_official_exdiv_events.setdefault(
                                es.strip().upper(), set()
                            ).update(d for d in (eds or ()) if type(d) is date)
                if isinstance(plan, dict):
                    if merged_recompute:
                        plan["_price_revision_invalidation_recompute"] = {
                            k: set(v) for k, v in merged_recompute.items() if v
                        }
                    if merged_hist_days:
                        plan["_cumulative_invalidation_deleted_hist_sessions"] = set(
                            merged_hist_days
                        )
                    if merged_factor_series:
                        plan["_resolved_factor_series_by_symbol"] = dict(
                            merged_factor_series
                        )
                    if merged_official_exdiv_syms:
                        plan["_resolved_official_exdiv_symbols"] = tuple(
                            sorted(merged_official_exdiv_syms)
                        )
                    if merged_official_exdiv_events:
                        plan["_resolved_official_exdiv_events_by_symbol"] = {
                            k: tuple(sorted(v))
                            for k, v in merged_official_exdiv_events.items()
                            if v
                        }

            for seg in session_segments:
                seg_set = set(seg)
                sub_plan = dict(plan)
                sub_plan["baostock_price_output_sessions"] = [
                    d.isoformat() for d in seg
                ]
                sub_plan["stage_units"] = [
                    u
                    for u in plan.get("stage_units", ())
                    if u.get("stage_code") != "SOURCE_BAOSTOCK_PRICES"
                    or u.get("target_session") in seg_set
                ]
                sub_plan["_baostock_price_subsegment"] = True
                sub_plan["_skip_exdiv_rebase_in_subsegment"] = True
                sub_plan["_price_revision_invalidation_recompute"] = {}
                sub_plan["_cumulative_invalidation_deleted_hist_sessions"] = set(
                    merged_hist_days
                )
                try:
                    seg_res = _execute_baostock_source_stage(
                        config=config,
                        job_id=job_id,
                        plan=sub_plan,
                        official_sessions=official_sessions,
                        progress_callback=progress_callback,
                        begin_callback=begin_callback,
                    )
                finally:
                    _sync_sub_invalidation_to_parent(sub_plan)
                if not isinstance(seg_res, Mapping) or seg_res.get("status") not in {
                    "COMPLETED",
                    "ALREADY_COMPLETE",
                }:
                    return dict(seg_res) if isinstance(seg_res, Mapping) else seg_res
                last_seg_res = dict(seg_res)
                if isinstance(seg_res.get("batch_results"), list):
                    combined_batches.extend(seg_res["batch_results"])
                for s_sym in sub_plan.get("_source_symbols") or ():
                    combined_universe.add(str(s_sym))
                for s_sym, s_days in (
                    sub_plan.get("_eligible_sessions_by_symbol") or {}
                ).items():
                    combined_eligible.setdefault(str(s_sym), set()).update(s_days)
            final_px_check = _check_baostock_prices_window_complete(
                config, sessions=sessions, cutoff=cutoff
            )
            resolved_target_capture = final_px_check.get("target_capture_id")
            from stock_a.application.data_jobs_exdiv import (
                run_ex_dividend_rebase_in_source_stage,
            )

            (
                ex_div_backfill,
                final_px_check,
                resolved_target_capture,
                ex_div_failure_code,
                ex_div_failure_detail,
            ) = run_ex_dividend_rebase_in_source_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                sessions=sessions,
                official_sessions=official_sessions,
                cutoff=cutoff,
                batch_results=combined_batches,
                final_px_check=final_px_check,
                resolved_target_capture=resolved_target_capture,
            )
            if isinstance(plan, dict):
                plan["_paired_source_capture_id"] = resolved_target_capture
                if (
                    final_px_check.get("complete")
                    and last_seg_res.get("capture_uuid")
                    and resolved_target_capture is not None
                ):
                    plan["_paired_capture_uuid"] = str(last_seg_res["capture_uuid"])
                if combined_universe:
                    plan["_source_symbols"] = tuple(sorted(combined_universe))
                if combined_eligible:
                    plan["_eligible_sessions_by_symbol"] = {
                        k: tuple(sorted(v))
                        for k, v in sorted(combined_eligible.items())
                    }
                if ex_div_backfill is not None:
                    plan["_ex_dividend_qfq_backfill"] = ex_div_backfill
            if ex_div_failure_code is not None:
                for sess_fail in sessions:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="SOURCE_BAOSTOCK_PRICES",
                        target_session=sess_fail,
                        business_table="stock.source_raw_daily",
                        status="INCOMPLETE",
                        error_code=ex_div_failure_code,
                        error_message=str(
                            ex_div_failure_detail or "分段除权对账/换基未完成"
                        ),
                        source_capture_id=(
                            int(resolved_target_capture)
                            if isinstance(resolved_target_capture, int)
                            and resolved_target_capture > 0
                            else None
                        ),
                    )
                return {
                    "status": "INCOMPLETE",
                    "source_capture_id": resolved_target_capture,
                    "capture_uuid": last_seg_res.get("capture_uuid"),
                    "universe_count": len(combined_universe)
                    or int(last_seg_res.get("universe_count") or 0),
                    "identity_scope": last_seg_res.get("identity_scope"),
                    "batch_results": combined_batches,
                    "names_result": last_seg_res.get("names_result"),
                    "price_window_state": final_px_check,
                    "ex_dividend_qfq_backfill": ex_div_backfill,
                    "reason_code": ex_div_failure_code,
                    "reason_detail": ex_div_failure_detail,
                }
            if not isinstance(final_px_check, Mapping) or not final_px_check.get(
                "complete"
            ):
                incomplete_reasons = (
                    list(final_px_check.get("incomplete_reasons") or ())
                    if isinstance(final_px_check, Mapping)
                    else ["PRICE_WINDOW_CHECK_MISSING"]
                )
                return {
                    "status": "INCOMPLETE",
                    "source_capture_id": resolved_target_capture,
                    "capture_uuid": None,
                    "universe_count": len(combined_universe)
                    or int(last_seg_res.get("universe_count") or 0),
                    "identity_scope": last_seg_res.get("identity_scope"),
                    "batch_results": combined_batches,
                    "names_result": last_seg_res.get("names_result"),
                    "price_window_state": final_px_check,
                    "ex_dividend_qfq_backfill": ex_div_backfill,
                    "reason_code": "BAOSTOCK_PRICE_WINDOW_INCOMPLETE",
                    "reason_detail": (
                        f"分段采集完成后最终双坐标窗口复核未完整（{incomplete_reasons[:5]}）；不能判为已完成。"
                    ),
                }
            return {
                "status": "COMPLETED",
                "source_capture_id": resolved_target_capture,
                "capture_uuid": last_seg_res.get("capture_uuid")
                if resolved_target_capture is not None
                else None,
                "universe_count": len(combined_universe)
                or int(last_seg_res.get("universe_count") or 0),
                "identity_scope": last_seg_res.get("identity_scope"),
                "batch_results": combined_batches,
                "names_result": last_seg_res.get("names_result"),
                "price_window_state": final_px_check,
                "ex_dividend_qfq_backfill": ex_div_backfill,
            }

    if not isinstance(prepared, Mapping) and (
        not pending_price_units or bool(plan.get("_pending_exdiv_rebase_only"))
    ):
        px_check = _check_baostock_prices_window_complete(
            config,
            sessions=sessions,
            cutoff=cutoff,
        )
        if px_check["complete"]:
            return execute_pending_exdiv_rebase_on_complete_prices(
                config=config,
                job_id=job_id,
                plan=plan,
                scan_sessions=sessions,
                official_sessions=official_sessions,
                cutoff=cutoff,
                px_check=px_check,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
    source_policy = config.get("source_policy", {})
    primary = (
        source_policy.get("baostock_primary")
        if isinstance(source_policy, Mapping)
        else None
    )
    budget = primary.get("request_budget") if isinstance(primary, Mapping) else None
    if not isinstance(budget, Mapping):
        raise DataJobError(
            "BAOSTOCK_PRIMARY_POLICY_INVALID", "BaoStock来源预算缺失。", status=409
        )
    max_api = int(budget["max_api_calls_per_batch"])
    max_login_batches = int(budget["max_login_batches"])
    query_timeout = float(budget["query_timeout_seconds"])
    history_limit = int(budget["max_history_session_count"])
    # 每个DataJob attempt对每个证券/价格坐标最多发起一次外部请求。
    retry_attempts = 0
    backoff = float(budget["retry_backoff_seconds"])
    if len(sessions) > history_limit:
        raise DataJobError(
            "BAOSTOCK_SOURCE_WINDOW_OVER_BUDGET",
            "BaoStock来源窗口超过runtime.defaults中明确登记的历史会话预算。",
            status=409,
        )
    identity_scope: Mapping[str, Any] = {}
    if isinstance(prepared, Mapping):
        universe = tuple(prepared.get("source_symbols", ()))
        eligible_sessions_by_symbol = prepared.get("eligible_sessions_by_symbol", {})
        basic_names = tuple(prepared.get("basic_names", ()))
        identity_scope = prepared.get("identity_scope", {})
        identity = prepared.get("identity_snapshot")
        preflight = prepared.get("price_preflight")
        preflight_logins = int(prepared.get("preflight_login_batches", 0))
        identity_preflight_valid = (
            isinstance(preflight, Mapping)
            and preflight.get("mode") == "IDENTITY_AND_PRICE_PROBE"
            and preflight.get("completion_status")
            == "IDENTITY_AND_PRICE_PROBE_COMPLETE"
            and preflight.get("source_network_called") is True
            and preflight.get("identity_requests_performed") is True
            and preflight.get("price_requests_performed") is True
            and preflight_logins > 0
        )
        persisted_resume_valid = (
            isinstance(preflight, Mapping)
            and preflight.get("mode") == "PERSISTED_CAPTURE_RESUME"
            and preflight.get("completion_status") == "PERSISTED_CAPTURE_COMPLETE"
            and preflight.get("source_network_called") is False
            and preflight.get("identity_requests_performed") is False
            and preflight.get("price_requests_performed") is False
            and preflight.get("capture_reused") is True
            and preflight_logins == 0
        )
        if (
            not isinstance(preflight, Mapping)
            or not (identity_preflight_valid or persisted_resume_valid)
            or preflight.get("full_capture_deferred_until_after_clear") is not True
            or preflight.get("target_sessions")
            != [session.isoformat() for session in sessions]
            or tuple(prepared.get("price_preflight_sessions", ())) != sessions
            or tuple(prepared.get("price_preflight_symbols", ())) != tuple(universe)
        ):
            raise DataJobError(
                "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_INCOMPLETE",
                "清理前身份/预算预检与当前全量来源范围不一致，拒绝清理。",
                status=409,
            )
    else:
        from stock_a.sources import local_cache

        target_text = sessions[-1].isoformat()
        initial_bypass_cache = plan.get("operation") == "RECOMPUTE"
        identity = _query_identity_reference_with_retry(
            query_identity_reference,
            target_text,
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            live_progress_callback=plan.get("_live_progress_callback"),
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            stage_label="BaoStock 证券主资料与逐日名录",
            timeout_seconds=query_timeout,
            max_total_seconds=float(budget["max_identity_total_seconds"]),
            transport=plan.get("_baostock_transport"),
            config=config,
            enforce_quota=True,
            bypass_cache=initial_bypass_cache,
            basic_rows_valid=_basic_cache_rows_valid,
            directory_rows_valid=_directory_cache_rows_valid,
        )
        try:
            resolved = _baostock_universe_from_identity(identity, sessions)
        except DataJobError as mismatch_error:
            if mismatch_error.code != "BAOSTOCK_TARGET_BASIC_MISMATCH":
                raise
            local_cache.invalidate_baostock_stock_basic_cache(
                config, target_symbol=None
            )
            basic_from_cache = bool(
                isinstance(identity, Mapping)
                and (
                    identity.get("from_local_cache") is True
                    or (
                        isinstance(identity.get("calls"), Mapping)
                        and isinstance(identity["calls"].get("stock_basic"), Mapping)
                        and identity["calls"]["stock_basic"].get("from_local_cache")
                        is True
                    )
                )
            )
            if initial_bypass_cache or not basic_from_cache:
                raise
            identity = _query_identity_reference_with_retry(
                query_identity_reference,
                target_text,
                max_retry_attempts=int(budget["max_retry_attempts"]),
                retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
                live_progress_callback=plan.get("_live_progress_callback"),
                stage_code="SOURCE_BAOSTOCK_UNIVERSE",
                stage_label="BaoStock 证券主资料与逐日名录（缓存失效后回源刷新）",
                timeout_seconds=query_timeout,
                max_total_seconds=float(budget["max_identity_total_seconds"]),
                transport=plan.get("_baostock_transport"),
                config=config,
                enforce_quota=True,
                bypass_cache=True,
                basic_rows_valid=_basic_cache_rows_valid,
                directory_rows_valid=_directory_cache_rows_valid,
            )
            try:
                resolved = _baostock_universe_from_identity(identity, sessions)
            except DataJobError as retry_mismatch_error:
                if retry_mismatch_error.code == "BAOSTOCK_TARGET_BASIC_MISMATCH":
                    local_cache.invalidate_baostock_stock_basic_cache(
                        config, target_symbol=None
                    )
                raise
        universe = resolved["source_symbols"]
        eligible_sessions_by_symbol = resolved["eligible_sessions_by_symbol"]
        basic_names = resolved["basic_names"]
        identity_scope = resolved["identity_scope"]
        preflight = None
        preflight_logins = 0
    if (
        not universe
        or not isinstance(eligible_sessions_by_symbol, Mapping)
        or set(eligible_sessions_by_symbol) != set(universe)
    ):
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_INVALID",
            "BaoStock动态证券池或逐代码窗口未闭合。",
            status=409,
        )
    identity_logins = (
        int(identity.get("login_attempted") is True)
        if isinstance(identity, Mapping)
        else 0
    )
    login_used = identity_logins + preflight_logins
    capture_uuid = baostock_price_facts.paired_baostock_capture_uuid(
        sessions[0], sessions[-1], universe
    )
    if isinstance(prepared, Mapping) and prepared.get("capture_uuid") != capture_uuid:
        raise DataJobError(
            "RESET_CAPTURE_UUID_MISMATCH",
            "清理前预算核验的paired capture身份与正式来源阶段不一致。",
            status=409,
        )
    captured_at = datetime.fromisoformat(identity["request_completed_at"])
    if captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise DataJobError(
            "BAOSTOCK_IDENTITY_CLOCK_INVALID", "BaoStock身份响应缺少时区。", status=503
        )
    source_capture_id = baostock_price_facts.begin_baostock_price_capture(
        dict(config),
        capture_uuid=capture_uuid,
        range_start_session=sessions[0],
        range_end_session=sessions[-1],
        price_coordinates=(RAW_COORDINATE, QFQ_COORDINATE),
        requested_symbol_count=len(universe),
        started_at=datetime.now(timezone.utc),
        parser_contract="STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2",
        unit_contract=documented_units,
    )
    roster = baostock_price_facts.read_baostock_capture_roster(
        dict(config), source_capture_id=source_capture_id, cutoff=cutoff
    )
    if roster.get("status") not in {"AVAILABLE", "EMPTY"} and not (
        roster.get("status") == "INCOMPLETE"
        and roster.get("registration_complete") is False
    ):
        raise DataJobError(
            "BAOSTOCK_CAPTURE_ROSTER_UNAVAILABLE",
            "无法读取paired capture证券×坐标断点，拒绝重取成功请求。",
            status=409,
        )
    if roster.get("status") in {"AVAILABLE", "INCOMPLETE"}:
        if (
            roster.get("range_start_session") != sessions[0].isoformat()
            or roster.get("range_end_session") != sessions[-1].isoformat()
            or roster.get("requested_symbol_count") != len(universe)
            or roster.get("source_capture_unit_contract_version")
            != documented_units.version
        ):
            raise DataJobError(
                "BAOSTOCK_CAPTURE_ROSTER_SCOPE_MISMATCH",
                "paired capture范围或单位合同与当前全市场总体不一致。",
                status=409,
            )
    roster_by_symbol = {
        str(item.get("source_symbol")): item
        for item in roster.get("symbols", ())
        if isinstance(item, Mapping) and isinstance(item.get("source_symbol"), str)
    }
    if set(roster_by_symbol) - set(universe):
        raise DataJobError(
            "BAOSTOCK_CAPTURE_ROSTER_UNIVERSE_MISMATCH",
            "paired capture已存请求代码不属于当前BaoStock动态总体。",
            status=409,
        )
    roster_window_changed_symbols: set[str] = set()
    for symbol, roster_item in roster_by_symbol.items():
        eligible = tuple(eligible_sessions_by_symbol[symbol])
        if (
            roster_item.get("eligible_windows_match") is not True
            or roster_item.get("eligible_start_session") != eligible[0].isoformat()
            or roster_item.get("eligible_end_session") != eligible[-1].isoformat()
        ):
            # S07：主资料合法更新上市/退市边界后，不因旧 roster 窗口元数据直接 409 死锁续跑；
            # 仅标记该股需按最新有效窗重核实际 PG 覆盖，绝不误拒其他正常股票。
            roster_window_changed_symbols.add(symbol)
    # S09：任务头 source_capture_id 仅作有限展示参考，不再充当跨段/续跑单捕获阻断门槛。
    data_job_pg.set_job_source_capture(
        config, job_id=job_id, source_capture_id=source_capture_id
    )
    names_result = baostock_price_facts.persist_baostock_basic_names(
        dict(config),
        source_capture_id=source_capture_id,
        names=basic_names,
        captured_at=captured_at,
        preserve_covering_snapshot=True,
    )
    source_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
    ]
    begin_callback(job_id=job_id, units=source_units)
    batch_results: list[dict[str, Any]] = []
    explicit_recompute = bool(
        plan.get("operation") == "RECOMPUTE"
        or (
            bool(plan.get("allow_revision", False))
            and plan.get("operation") != "FILL_MISSING"
        )
    )
    recompute_failed_symbols: dict[str, set[str]] = {
        "RAW_UNADJUSTED": set(),
        "FORWARD_ADJUSTED": set(),
    }
    quality_regression_failed_symbols: dict[str, set[str]] = {
        "RAW_UNADJUSTED": set(),
        "FORWARD_ADJUSTED": set(),
    }
    raw_revised_qfq_refresh_symbols: set[str] = set()
    missing_raw_days_by_symbol: dict[str, set[date]] = {}
    if explicit_recompute:
        # 显式 RECOMPUTE 必须按授权范围重新请求来源，不得沿旧请求断点或 pre_coord_complete 跳过。
        request_complete_symbols: dict[str, set[str]] = {
            "RAW_UNADJUSTED": set(),
            "FORWARD_ADJUSTED": set(),
        }
    else:
        request_complete_symbols = {
            coordinate: {
                symbol
                for symbol, row in roster_by_symbol.items()
                if isinstance(row.get("coordinates", {}).get(coordinate), Mapping)
                and row["coordinates"][coordinate].get("request_status")
                in {"COMPLETED", "NO_DATA"}
            }
            for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
        }
        # 核实各坐标在当前窗口是否已完整，以及已存坐标行是否丢失或存在异捕获缺行冲突：
        # 1) 全窗口已完整且唯一捕获的坐标直接保留不动（零重复查询）；
        # 2) 旧 request_status='COMPLETED' 但事实行丢失不得阻止补缺；
        # 3) 若某日该坐标缺失且同日其他股位于不同捕获，则需重取该坐标窗口以闭合单一捕获。
        pre_px_check = _check_baostock_prices_window_complete(
            config,
            sessions=sessions,
            cutoff=cutoff,
        )
        pre_coord_complete = pre_px_check.get("coordinate_complete", {})
        for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            if pre_coord_complete.get(coordinate) is True:
                request_complete_symbols[coordinate] = set(universe)

        incomplete_coords = [
            coord
            for coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            if pre_coord_complete.get(coord) is not True
        ]
        # S07：PG 完整优先且严格复用 completeness_ledger 同口径合法覆盖判据（捕获/请求/Bar质量/确证停牌/IPO QFQ例外），
        # 绝不以 capture_id/quality 非 NULL 或旧 NO_DATA 请求跳过未证缺 Bar、坏质量或失败请求占位。
        if incomplete_coords:
            from stock_a.storage.postgres import completeness_ledger as _px_ledger

            for coordinate in incomplete_coords:
                verified_days_by_sym = _px_ledger.read_verified_price_symbol_days(
                    config,
                    coordinate=coordinate,
                    sessions=sessions,
                    symbols=universe,
                )
                for symbol in universe:
                    needed_days = set(eligible_sessions_by_symbol.get(symbol, ()))
                    if not needed_days:
                        request_complete_symbols[coordinate].add(symbol)
                        continue
                    actual_days = verified_days_by_sym.get(symbol, set())
                    missing = needed_days - actual_days
                    if not missing:
                        # 该股在本段全部应有交易日均通过 completeness_ledger 同口径合法核验，跳过外采与缓存读
                        request_complete_symbols[coordinate].add(symbol)
                        continue
                    request_complete_symbols[coordinate].discard(symbol)
                    if coordinate == "RAW_UNADJUSTED":
                        missing_raw_days_by_symbol[symbol] = set(missing)
    persisted_attempts: dict[str, dict[str, Mapping[str, Any]]] = {
        "RAW_UNADJUSTED": {},
        "FORWARD_ADJUSTED": {},
    }
    for symbol, roster_item in roster_by_symbol.items():
        coordinates_for_symbol = roster_item.get("coordinates", {})
        for coordinate in persisted_attempts:
            prior_row = (
                coordinates_for_symbol.get(coordinate)
                if isinstance(coordinates_for_symbol, Mapping)
                else None
            )
            if isinstance(prior_row, Mapping):
                persisted_attempts[coordinate][symbol] = {
                    "request_started_at": prior_row.get("last_attempt_started_at"),
                    "request_completed_at": prior_row.get("last_attempt_completed_at"),
                    "status": prior_row.get("request_status", "NOT_ATTEMPTED"),
                    "response_row_count": int(
                        prior_row.get("response_row_count", 0) or 0
                    ),
                    "attempt_count": int(prior_row.get("attempt_count", 0) or 0),
                    "local_error": prior_row.get("last_error_code"),
                    "returned_fields": tuple(prior_row.get("returned_fields", ())),
                }

    def persist_outcome(
        symbols: Sequence[str],
        outcome: Mapping[str, Any],
        *,
        count_login_batches: bool = True,
        defer_invalidation_bucket: dict[str, set[Any]] | None = None,
        factor_resolution: Mapping[str, Any] | None = None,
        allow_revision_override: bool | None = None,
        capture_id_override: int | None = None,
        eligible_override: Mapping[str, Sequence[date]] | None = None,
    ) -> None:
        nonlocal login_used
        eff_capture_id = (
            capture_id_override
            if capture_id_override is not None
            else source_capture_id
        )
        is_sub_capture = (
            capture_id_override is not None and capture_id_override != source_capture_id
        )
        eff_allow_revision = (
            bool(allow_revision_override)
            if allow_revision_override is not None
            else explicit_recompute
        )
        src_eligible = (
            eligible_override
            if isinstance(eligible_override, Mapping)
            else eligible_sessions_by_symbol
        )
        eligible = {
            symbol: tuple(src_eligible[symbol])
            for symbol in symbols
            if symbol in src_eligible and tuple(src_eligible[symbol])
        }
        records = tuple(
            record
            for record in outcome.get("records", ())
            if isinstance(record, BaoStockPriceWindowRecord)
            and record.source_symbol in eligible
            and record.session_date in eligible[record.source_symbol]
        )
        attempts_by_coordinate = outcome.get("request_attempts", {})
        request_attempts: dict[str, dict[str, Any]] = {}
        for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            coordinate_outcome = (
                attempts_by_coordinate.get(coordinate, {})
                if isinstance(attempts_by_coordinate, Mapping)
                else {}
            )
            coordinate_attempts: dict[str, Any] = {}
            for symbol in symbols:
                attempt = (
                    coordinate_outcome.get(symbol)
                    if isinstance(coordinate_outcome, Mapping)
                    else None
                )
                if isinstance(attempt, Mapping):
                    # S13-2：独立子 capture（如部分成功交易日独立提交）严禁污染父窗口 persisted_attempts
                    # 或把子窗口成功冒充为父窗口 request_complete_symbols。
                    if not is_sub_capture:
                        persisted_attempts[coordinate][symbol] = attempt
                    coordinate_attempts[symbol] = attempt
                    if (
                        not is_sub_capture
                        and attempt.get("status") == "RESPONSE_RECEIVED"
                        and type(attempt.get("attempt_count")) is int
                        and attempt.get("attempt_count", 0) > 0
                    ):
                        request_complete_symbols[coordinate].add(symbol)
                        recompute_failed_symbols[coordinate].discard(symbol)
                    elif not is_sub_capture and explicit_recompute:
                        recompute_failed_symbols[coordinate].add(symbol)
                    continue
                prior_attempt = (
                    None
                    if is_sub_capture
                    else persisted_attempts[coordinate].get(symbol)
                )
                if prior_attempt is not None:
                    coordinate_attempts[symbol] = prior_attempt
                else:
                    coordinate_attempts[symbol] = {
                        "request_started_at": None,
                        "request_completed_at": None,
                        "status": "NOT_ATTEMPTED_BUDGET",
                        "response_row_count": 0,
                        "attempt_count": 0,
                        "local_error": "REQUEST_NOT_ATTEMPTED",
                        "returned_fields": None,
                    }
            request_attempts[coordinate] = coordinate_attempts
        clocks = [
            datetime.fromisoformat(value)
            for coordinate_rows in request_attempts.values()
            for attempt in coordinate_rows.values()
            for value in (
                attempt.get("request_started_at"),
                attempt.get("request_completed_at"),
            )
            if isinstance(value, str)
        ]
        batch_started = min(clocks) if clocks else datetime.now(timezone.utc)
        batch_completed = max(clocks) if clocks else batch_started
        if batch_started.tzinfo is None or batch_completed.tzinfo is None:
            raise DataJobError(
                "BAOSTOCK_REQUEST_CLOCK_INVALID",
                "BaoStock逐请求时钟缺少时区。",
                status=409,
            )

        def _invalidate_in_tx(cursor: Any, persisted_result: Mapping[str, Any]) -> Any:
            changed_by_day = persisted_result.get(
                "price_rows_business_changed_by_session", {}
            )
            raw_changed_by_day = persisted_result.get(
                "raw_business_changed_by_session", {}
            )
            changed_syms = persisted_result.get("business_changed_symbols", ())
            limit_qfq_keys = persisted_result.get("_limit_revised_qfq_keys") or ()
            limit_raw_keys = persisted_result.get("_limit_revised_birth_raw_keys") or ()
            limit_act_keys = (
                persisted_result.get("_limit_revised_activity_raw_keys") or ()
            )
            has_core_changed = isinstance(changed_by_day, Mapping) and any(
                int(v) > 0 for v in changed_by_day.values()
            )
            inv_res: Any = None
            if has_core_changed:
                changed_dates = [
                    date.fromisoformat(str(d))
                    for d, v in changed_by_day.items()
                    if int(v) > 0
                ]
                raw_changed_dates = [
                    date.fromisoformat(str(d))
                    for d, v in raw_changed_by_day.items()
                    if isinstance(raw_changed_by_day, Mapping) and int(v) > 0
                ]
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    LargeInvalidationConfirmationRequiredError,
                )

                guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
                confirmed_fp = (
                    plan.get("_large_invalidation_fingerprint")
                    if isinstance(plan.get("_large_invalidation_fingerprint"), str)
                    else None
                )
                prior_hist = (
                    set(
                        plan.get("_cumulative_invalidation_deleted_hist_sessions") or ()
                    )
                    if isinstance(plan, Mapping)
                    else set()
                )
                try:
                    inv_res = (
                        data_job_pg.invalidate_derived_for_raw_price_changes_in_cursor(
                            cursor,
                            changed_sessions=changed_dates,
                            raw_changed_sessions=raw_changed_dates,
                            changed_symbols=changed_syms,
                            cutoff=cutoff,
                            current_job_id=job_id,
                            max_unconfirmed_invalidation_days=guard_days,
                            confirmed_invalidation_fingerprint=confirmed_fp,
                            prior_deleted_sessions=prior_hist or None,
                            limit_qfq_changed_keys=limit_qfq_keys or None,
                            limit_raw_changed_keys=limit_raw_keys or None,
                            limit_activity_changed_keys=limit_act_keys or None,
                        )
                    )
                    if isinstance(inv_res, Mapping):
                        pending_tx_inv["res"] = inv_res
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
            elif limit_qfq_keys or limit_raw_keys or limit_act_keys:
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    LargeInvalidationConfirmationRequiredError,
                    finalize_limit_invalidation_in_cursor,
                )
                from stock_a.storage.postgres.limit_research import (
                    invalidate_limit_price_revisions,
                )

                guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
                confirmed_fp = (
                    plan.get("_large_invalidation_fingerprint")
                    if isinstance(plan.get("_large_invalidation_fingerprint"), str)
                    else None
                )
                prior_hist = (
                    set(
                        plan.get("_cumulative_invalidation_deleted_hist_sessions") or ()
                    )
                    if isinstance(plan, Mapping)
                    else set()
                )
                try:
                    limit_rep = invalidate_limit_price_revisions(
                        cursor,
                        changed=limit_qfq_keys,
                        raw_changed=limit_raw_keys,
                        activity_changed=limit_act_keys,
                    )
                    inv_res = finalize_limit_invalidation_in_cursor(
                        cursor,
                        limit_reports=(limit_rep,),
                        cutoff=cutoff,
                        current_job_id=job_id,
                        changed_symbols=sorted(
                            {
                                sym
                                for sym, _ in (
                                    *limit_qfq_keys,
                                    *limit_raw_keys,
                                    *limit_act_keys,
                                )
                                if sym
                            }
                        ),
                        max_unconfirmed_invalidation_days=guard_days,
                        confirmed_invalidation_fingerprint=confirmed_fp,
                        prior_deleted_sessions=prior_hist or None,
                        reason_message="股票日线价格或活跃度发生业务变化，涨停专题派生结果已失效。",
                        require_source_anchor=True,
                    )
                    if isinstance(inv_res, Mapping):
                        pending_tx_inv["res"] = inv_res
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err

            # S07-1：无论正常新增/修订、仅涨停变化还是无变化三分支，均在同一事务内按本批合法落库股持久化官方因子；
            # 任一步抛异常（含 0131 缺表/约束/派生失效异常）均整体回滚，杜绝行情落库但因子缺失。
            if factor_resolution is not None and sessions:
                from stock_a.application.baostock_local_qfq import (
                    persist_factor_resolution_in_cursor,
                )

                qfq_reg_blocked = {
                    str(s).strip().upper()
                    for s in (
                        (
                            persisted_result.get(
                                "quality_regression_blocked_by_coordinate"
                            )
                            or {}
                        ).get("FORWARD_ADJUSTED")
                        or ()
                    )
                    if s
                }
                qfq_ok_in_batch = tuple(
                    sym
                    for sym, att in (
                        request_attempts.get("FORWARD_ADJUSTED") or {}
                    ).items()
                    if isinstance(att, Mapping)
                    and att.get("status") == "RESPONSE_RECEIVED"
                    and str(sym).strip().upper() not in qfq_reg_blocked
                )
                if qfq_ok_in_batch:
                    persist_factor_resolution_in_cursor(
                        cursor,
                        factor_resolution=factor_resolution,
                        source_capture_id=eff_capture_id,
                        observation_session=cutoff,
                        allowed_symbols=qfq_ok_in_batch,
                    )
            return inv_res

        pending_tx_inv: dict[str, Any] = {}
        persisted = baostock_price_facts.persist_baostock_price_batch(
            dict(config),
            source_capture_id=eff_capture_id,
            records=records,
            request_attempts=request_attempts,
            eligible_sessions_by_symbol=eligible,
            unit_contract=documented_units,
            batch_started_at=batch_started,
            batch_completed_at=batch_completed,
            on_persisted_in_tx=_invalidate_in_tx,
            allow_revision=eff_allow_revision,
        )
        # S17：若 Writer 拦截了旧合法坐标降质覆写（如未知无 Bar 或低质量响应），
        # 绝不能因保留旧合法物理事实而将本次失败的重算/局部刷新冒充成功。
        reg_by_coord = persisted.get("quality_regression_blocked_by_coordinate") or {}
        if isinstance(reg_by_coord, Mapping):
            for reg_coord, reg_syms in reg_by_coord.items():
                if reg_coord not in quality_regression_failed_symbols:
                    continue
                for reg_sym in reg_syms or ():
                    reg_u = str(reg_sym).strip().upper()
                    if not reg_u:
                        continue
                    request_complete_symbols[reg_coord].discard(reg_u)
                    quality_regression_failed_symbols[reg_coord].add(reg_u)
                    if explicit_recompute:
                        recompute_failed_symbols[reg_coord].add(reg_u)
        # S12：只要本批 RAW 发生实际业务变化（含单补 RAW 缺失或 RAW 字段如 high 修订且 close 不变）
        # 且本批未同步写入该股 FORWARD_ADJUSTED，立即将其移出 QFQ 完成集合，
        # 强制由后续本地官方因子链基于 PG 最终合法 RAW 重新生成 QFQ，保证 RAW × factor == QFQ 精确同源。
        qfq_in_this_outcome = (
            attempts_by_coordinate.get("FORWARD_ADJUSTED", {})
            if isinstance(attempts_by_coordinate, Mapping)
            else {}
        )
        for raw_ch_sym in persisted.get("raw_business_changed_symbols") or ():
            ch_u = str(raw_ch_sym).strip().upper()
            if not ch_u:
                continue
            qfq_att_now = (
                qfq_in_this_outcome.get(ch_u)
                if isinstance(qfq_in_this_outcome, Mapping)
                else None
            )
            if not (
                isinstance(qfq_att_now, Mapping)
                and qfq_att_now.get("status") == "RESPONSE_RECEIVED"
            ):
                request_complete_symbols["FORWARD_ADJUSTED"].discard(ch_u)
                raw_revised_qfq_refresh_symbols.add(ch_u)
        # 仅在 PG 事务真正提交成功后才累加实际失效日期，防止回滚批次污染计划
        committed_inv = pending_tx_inv.get("res")
        if isinstance(committed_inv, Mapping) and isinstance(plan, dict):
            rec_tbls = committed_inv.get("recompute_sessions_by_table")
            if isinstance(rec_tbls, Mapping):
                acc_rec = plan.setdefault("_price_revision_invalidation_recompute", {})
                for tbl_k, d_vals in rec_tbls.items():
                    if d_vals:
                        acc_rec.setdefault(str(tbl_k), set()).update(
                            str(d) for d in d_vals if d
                        )
            inv_sessions = committed_inv.get("actual_deleted_historical_sessions") or ()
            if inv_sessions:
                acc_hist = plan.setdefault(
                    "_cumulative_invalidation_deleted_hist_sessions", set()
                )
                for s_item in inv_sessions:
                    try:
                        d_item = (
                            s_item
                            if type(s_item) is date
                            else date.fromisoformat(str(s_item))
                        )
                    except ValueError:
                        continue
                    if d_item != cutoff:
                        acc_hist.add(d_item)
        if count_login_batches:
            login_used += int(
                outcome.get("login_budget_batches", outcome.get("login_batches", 0))
                or 0
            )
        batch_results.append(
            {
                "source_symbols": list(symbols),
                "api_calls": int(outcome.get("api_calls", 0) or 0),
                "login_batches": int(outcome.get("login_batches", 0) or 0),
                **persisted,
            }
        )

    def legacy_invalid_cache_recoverable(symbol: str, coordinate: str) -> bool:
        """旧的笼统合同错误只有存在可核验的缓存时才能安全恢复。"""
        rejected = False
        adjustflag = "3" if coordinate == RAW_COORDINATE else "2"

        def validate(response: Mapping[str, Any]) -> bool:
            nonlocal rejected
            valid = _cacheable_daily_response(
                symbol,
                response,
                sessions=sessions,
                cutoff=cutoff,
                units=documented_units,
                adjustflag=adjustflag,
            )
            rejected = rejected or not valid
            return valid

        # 这只是旧错误归因核验，不计入实际请求的缓存命中/缺失统计。
        with local_cache.bind_source_cache_tracker():
            usable = local_cache.read_baostock_daily_cache(
                config,
                symbol=symbol,
                start_date=sessions[0].isoformat(),
                end_date=sessions[-1].isoformat(),
                adjustflag=adjustflag,
                required_fields=("date", "code", "adjustflag"),
                response_valid=validate,
            )
        return rejected or usable is not None

    def _pending_symbols_for_coord(coord_name: str) -> list[str]:
        return [
            symbol
            for symbol in universe
            if symbol not in request_complete_symbols[coord_name]
            and (
                explicit_recompute
                or persisted_attempts[coord_name].get(symbol, {}).get("status")
                != "PERMANENT_FAILURE"
                or persisted_attempts[coord_name].get(symbol, {}).get("local_error")
                in RETRYABLE_INVALID_RESPONSE_CODES
                or (
                    persisted_attempts[coord_name].get(symbol, {}).get("local_error")
                    == "ROW_CONTRACT_INVALID"
                    and legacy_invalid_cache_recoverable(symbol, coord_name)
                )
            )
        ]

    # S07-1：进入新因子/本地 QFQ 生产写入前做早期 0131 迁移前置阻断，
    # 严禁缺表时先大量外采单股因子后再静默丢弃或失败。
    pending_raw_initial = _pending_symbols_for_coord("RAW_UNADJUSTED")
    pending_qfq_initial = _pending_symbols_for_coord("FORWARD_ADJUSTED")
    if pending_qfq_initial and sessions:
        from stock_a.sources.baostock.adjust_factors import BaoAdjustFactorError
        from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

        try:
            factor_pg.require_adjust_factor_tables_available(config)
        except BaoAdjustFactorError as mig_err:
            raise DataJobError(
                mig_err.code,
                mig_err.message,
                status=409,
            ) from mig_err

    # 记录本轮已合法解析的官方因子与除权事件，供后续换基阶段复用（消除同日重复拉取）
    resolved_factor_series_cache: dict[str, Any] = {}
    resolved_official_exdiv_syms: set[str] = set()
    resolved_official_exdiv_events: dict[str, set[date]] = {}

    def _merge_factor_resolution_into_plan(f_res: Mapping[str, Any] | None) -> None:
        if not isinstance(f_res, Mapping):
            return
        # S08：仅将本轮实际新获取/更新（refreshed_series_list）与除权事件股合入内存缓存，
        # 不把无事件推进且已 RECONCILED 的全市场股票塞入换基扫描，避免普通日更无谓全池对账。
        for s_obj in f_res.get("refreshed_series_list") or ():
            sym_s = getattr(s_obj, "source_symbol", None)
            if isinstance(sym_s, str) and sym_s.strip():
                resolved_factor_series_cache[sym_s.strip().upper()] = s_obj
        s_map = f_res.get("series_by_symbol")
        for ev_s in f_res.get("ex_dividend_symbols") or ():
            if isinstance(ev_s, str) and ev_s.strip():
                ev_u = ev_s.strip().upper()
                resolved_official_exdiv_syms.add(ev_u)
                if isinstance(s_map, Mapping) and ev_u in s_map:
                    resolved_factor_series_cache[ev_u] = s_map[ev_u]
        ev_map = f_res.get("ex_dividend_events_by_symbol")
        if isinstance(ev_map, Mapping):
            for ev_s, ev_ds in ev_map.items():
                if not isinstance(ev_s, str) or not ev_s.strip():
                    continue
                ev_u = ev_s.strip().upper()
                bucket = resolved_official_exdiv_events.setdefault(ev_u, set())
                for ev_d in ev_ds or ():
                    if type(ev_d) is date:
                        bucket.add(ev_d)
                if isinstance(s_map, Mapping) and ev_u in s_map:
                    resolved_factor_series_cache[ev_u] = s_map[ev_u]

    def _split_contiguous_session_segments(
        target_days: Sequence[date],
        ordered_window: Sequence[date],
    ) -> tuple[tuple[date, ...], ...]:
        """将某只证券的实际待写日期按窗口官方交易日顺序拆分为若干连续会话段，保证每个子 capture 范围与请求计数语义自洽。"""
        target_set = {d for d in target_days if type(d) is date}
        if not target_set:
            return ()
        segments: list[tuple[date, ...]] = []
        current: list[date] = []
        for d in ordered_window:
            if d in target_set:
                current.append(d)
            elif current:
                segments.append(tuple(current))
                current = []
        if current:
            segments.append(tuple(current))
        return tuple(segments)

    def _persist_raw_by_missing_segments(
        *,
        target_symbols: Sequence[str],
        records_by_symbol: Mapping[str, Sequence[BaoStockPriceWindowRecord]],
        attempts_by_symbol: Mapping[str, Mapping[str, Any]],
        api_calls_total: int,
        login_batches_total: int,
        chunk_size: int,
        live_callback: Any = None,
        count_login_batches_once: bool = True,
    ) -> bool:
        """S14-1 / S15-1 / S15-2：按逐股真实待写连续交易日段组织子 capture 持久化 RAW。

        - 仅当所有待写股的本次实际记录日都完整覆盖各自 eligible_sessions_by_symbol 时，才直接走父 source_capture_id；
          显式 RECOMPUTE 多日部分成功（如按日快路径第 N 日失败/风控仅返回前序合法日）绝不走父窗口，
          而是按实际成功子范围独立提交合法 RAW，保留后段原有合法事实且不掩盖原始错误；
        - 分段请求计数严格按该段内实际存在 raw_observation 的真实接口返回行数统计（绝不等于 len(seg)），
          保证 0 行空响应归一化为 NO_DATA、>0 行归一化为 COMPLETED，不虚构行情记录。
        返回是否已消耗一次 budget 记账。
        """
        nonlocal login_used
        if not target_symbols:
            return False
        all_full_window = all(
            bool(eligible_sessions_by_symbol.get(s))
            and {
                r.session_date
                for r in (records_by_symbol.get(s) or ())
                if isinstance(r, BaoStockPriceWindowRecord)
            }
            == set(eligible_sessions_by_symbol.get(s, ()))
            for s in target_symbols
        )
        budget_done = False
        if all_full_window:
            for chunk_off in range(0, len(target_symbols), chunk_size):
                chunk_syms = target_symbols[chunk_off : chunk_off + chunk_size]
                chunk_records = tuple(
                    rec for s in chunk_syms for rec in (records_by_symbol.get(s) or ())
                )
                count_now = not budget_done
                chunk_outcome = {
                    "status": "COMPLETED",
                    "completion_status": "COMPLETED",
                    "api_calls": api_calls_total if count_now else 0,
                    "login_batches": login_batches_total if count_now else 0,
                    "records": chunk_records,
                    "request_attempts": {
                        "RAW_UNADJUSTED": {s: attempts_by_symbol[s] for s in chunk_syms}
                    },
                }
                if callable(live_callback):
                    live_callback(
                        {
                            "stage_code": "SOURCE_BAOSTOCK_PRICES",
                            "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                            "phase": "PERSISTING",
                            "coordinate": "RAW_UNADJUSTED",
                            "processed_symbols": min(
                                len(target_symbols), chunk_off + len(chunk_syms)
                            ),
                            "total_symbols": len(target_symbols),
                            "universe_symbols": len(universe),
                        }
                    )
                persist_outcome(
                    chunk_syms,
                    chunk_outcome,
                    count_login_batches=count_now and count_login_batches_once,
                )
                budget_done = True
            return budget_done

        # 按每只股真实缺失日 ∩ 本轮合法取得记录日 拆分为连续交易日段
        syms_by_segment: dict[tuple[date, ...], list[str]] = {}
        recs_by_sym_day: dict[tuple[str, date], BaoStockPriceWindowRecord] = {}
        for s in target_symbols:
            sym_allowed = (
                set(missing_raw_days_by_symbol.get(s, ()))
                if not explicit_recompute
                else set(eligible_sessions_by_symbol.get(s, ()))
            )
            sym_present_days: set[date] = set()
            for rec in records_by_symbol.get(s) or ():
                if (
                    isinstance(rec, BaoStockPriceWindowRecord)
                    and rec.session_date in sym_allowed
                    and rec.session_date in eligible_sessions_by_symbol.get(s, ())
                ):
                    recs_by_sym_day[(s, rec.session_date)] = rec
                    sym_present_days.add(rec.session_date)
            for seg in _split_contiguous_session_segments(
                sorted(sym_present_days), sessions
            ):
                syms_by_segment.setdefault(seg, []).append(s)

        persisted_days_by_sym: dict[str, set[date]] = {}
        for seg in sorted(syms_by_segment.keys()):
            seg_syms = tuple(syms_by_segment[seg])
            seg_is_full = seg == sessions
            seg_cap_id: int | None = None
            seg_eligible: dict[str, tuple[date, ...]] | None = None
            if not seg_is_full:
                seg_uuid = baostock_price_facts.paired_baostock_capture_uuid(
                    seg[0], seg[-1], universe
                )
                seg_cap_id = baostock_price_facts.begin_baostock_price_capture(
                    dict(config),
                    capture_uuid=seg_uuid,
                    range_start_session=seg[0],
                    range_end_session=seg[-1],
                    price_coordinates=(RAW_COORDINATE, QFQ_COORDINATE),
                    requested_symbol_count=len(universe),
                    started_at=datetime.now(timezone.utc),
                    parser_contract="STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2",
                    unit_contract=documented_units,
                )
                seg_eligible = {s: seg for s in seg_syms}
            for chunk_off in range(0, len(seg_syms), chunk_size):
                chunk_syms = seg_syms[chunk_off : chunk_off + chunk_size]
                chunk_records = tuple(
                    recs_by_sym_day[(s, d)] for s in chunk_syms for d in seg
                )
                chunk_raw_attempts: dict[str, Any] = {}
                for s in chunk_syms:
                    base_att = dict(attempts_by_symbol[s])
                    seg_obs_count = sum(
                        1
                        for d in seg
                        if recs_by_sym_day[(s, d)].raw_observation is not None
                    )
                    att_status = str(base_att.get("status") or "")
                    if att_status in {"RESPONSE_RECEIVED", "COMPLETED", "NO_DATA"}:
                        base_att["response_row_count"] = seg_obs_count
                        if att_status in {"COMPLETED", "NO_DATA"}:
                            base_att["status"] = (
                                "NO_DATA" if seg_obs_count == 0 else "COMPLETED"
                            )
                    chunk_raw_attempts[s] = base_att
                count_now = not budget_done
                chunk_outcome = {
                    "status": "COMPLETED",
                    "completion_status": "COMPLETED",
                    "api_calls": api_calls_total if count_now else 0,
                    "login_batches": login_batches_total if count_now else 0,
                    "records": chunk_records,
                    "request_attempts": {"RAW_UNADJUSTED": chunk_raw_attempts},
                }
                if callable(live_callback):
                    live_callback(
                        {
                            "stage_code": "SOURCE_BAOSTOCK_PRICES",
                            "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                            "phase": "PERSISTING",
                            "coordinate": "RAW_UNADJUSTED",
                            "processed_symbols": min(
                                len(seg_syms), chunk_off + len(chunk_syms)
                            ),
                            "total_symbols": len(seg_syms),
                            "universe_symbols": len(universe),
                        }
                    )
                persist_outcome(
                    chunk_syms,
                    chunk_outcome,
                    count_login_batches=count_now and count_login_batches_once,
                    capture_id_override=seg_cap_id,
                    eligible_override=seg_eligible,
                )
                budget_done = True
                for s in chunk_syms:
                    persisted_days_by_sym.setdefault(s, set()).update(seg)

        for s, done_days in persisted_days_by_sym.items():
            rem = missing_raw_days_by_symbol.get(s)
            if rem is not None:
                rem.difference_update(done_days)
                if not rem:
                    missing_raw_days_by_symbol.pop(s, None)
                    request_complete_symbols["RAW_UNADJUSTED"].add(s)
                else:
                    request_complete_symbols["RAW_UNADJUSTED"].discard(s)
        return budget_done

    # 按日全市场快路径：真实 BaoStock 在线采集且存在待补 RAW 证券、且待拉股数高于按日全市场请求数时，
    # 优先使用 query_daily_history_k_AStock 获取 RAW3，并通过统一官方因子本地精确生成 QFQ2；
    # S12：若 pending_raw_initial 为空（仅补 QFQ），零 RAW 网络请求，直接走下方 PG RAW3 本地 QFQ 链；
    # 快路径仅对同批待写新 RAW 的证券内联算 QFQ，只缺 QFQ 的证券统一从 PG 已存合法 RAW3 读取计算。
    pending_raw_initial_set = set(pending_raw_initial)
    pending_qfq_with_raw_initial = [
        sym for sym in pending_qfq_initial if sym in pending_raw_initial_set
    ]
    raw_missing_sessions = tuple(
        sorted(
            {
                d
                for sym in pending_raw_initial
                for d in missing_raw_days_by_symbol.get(sym, ())
                if type(d) is date
            }
        )
    )
    md_raw_fetch_sessions = (
        raw_missing_sessions
        if (not explicit_recompute and raw_missing_sessions)
        else sessions
    )
    skip_per_symbol_raw_fallback = False
    md_partial_failure_info: dict[str, Any] | None = None
    if (
        plan.get("_baostock_transport") is None
        and sessions
        and bool(pending_raw_initial)
        and (max_login_batches - login_used) >= 1
        and (len(pending_raw_initial) + len(pending_qfq_with_raw_initial))
        > len(md_raw_fetch_sessions) * 2
    ):
        from stock_a.application.baostock_daily_jobs import (
            fetch_baostock_market_day_window,
        )

        market_day_offsets = {
            req_coord: {
                sym: int(
                    persisted_attempts[req_coord].get(sym, {}).get("attempt_count", 0)
                    or 0
                )
                for sym in (
                    pending_raw_initial
                    if req_coord == "RAW_UNADJUSTED"
                    else pending_qfq_with_raw_initial
                )
            }
            for req_coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
        }
        live_cb_md = plan.get("_live_progress_callback")

        def _on_market_day_progress(event: Mapping[str, Any]) -> None:
            if callable(live_cb_md):
                live_cb_md(
                    {
                        "stage_code": "SOURCE_BAOSTOCK_PRICES",
                        "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                        "phase": event.get("phase", "FETCHING"),
                        "coordinate": event.get("coordinate", "RAW_UNADJUSTED"),
                        "processed_symbols": int(event.get("processed_symbols") or 0),
                        "total_symbols": int(
                            event.get("total_symbols") or len(universe)
                        ),
                        "universe_symbols": len(universe),
                        "batch_index": int(event.get("batch_index") or 1),
                        "total_batches": int(event.get("total_batches") or 1),
                        "succeeded_symbols": int(event.get("succeeded_symbols") or 0),
                        "failed_symbols": int(event.get("batch_failed") or 0),
                        "retry_count": int(event.get("retry_count") or 0),
                        "api_calls": int(event.get("api_calls") or 0),
                    }
                )

        md_result = fetch_baostock_market_day_window(
            sessions=sessions,
            pending_raw_symbols=pending_raw_initial,
            pending_qfq_symbols=pending_qfq_with_raw_initial,
            eligible_sessions_by_symbol=eligible_sessions_by_symbol,
            cutoff=cutoff,
            units=documented_units,
            config=config,
            official_sessions=official_sessions,
            raw_fetch_sessions=md_raw_fetch_sessions,
            raw_missing_days_by_symbol=(
                missing_raw_days_by_symbol if not explicit_recompute else None
            ),
            query_timeout_seconds=max(60.0, float(query_timeout)),
            enforce_quota=True,
            bypass_cache=explicit_recompute,
            request_attempt_offsets=market_day_offsets,
            progress_callback=_on_market_day_progress,
        )
        persist_chunk_size = 500
        # S07-2 / S12 / S14-1：只要快路径已取得合法 RAW3，无论后续多日中途失败、风控还是因子异常，
        # 必须先按逐股真实缺失的连续交易日段独立提交合法 RAW3，保护已存合法 RAW 及其原始捕获证据，
        # 确保重试基于 PG 真实缺口零重复请求已成功日，且失败日不冒充完成。
        budget_accounted = False
        md_raw_syms = tuple(md_result.get("raw_symbols") or ())
        md_raw_recs = md_result.get("raw_records_by_symbol") or {}
        md_raw_att = md_result.get("raw_attempts") or {}
        md_succ_sessions = tuple(
            sorted(
                d
                for d in (md_result.get("succeeded_sessions") or ())
                if type(d) is date
            )
        )
        if md_raw_syms:
            budget_accounted = _persist_raw_by_missing_segments(
                target_symbols=md_raw_syms,
                records_by_symbol=md_raw_recs,
                attempts_by_symbol=md_raw_att,
                api_calls_total=int(md_result.get("api_calls") or 0),
                login_batches_total=int(md_result.get("login_batches") or 0),
                chunk_size=persist_chunk_size,
                live_callback=live_cb_md,
            )

        if md_result.get("status") == "COMPLETED":
            _merge_factor_resolution_into_plan(md_result.get("factor_resolution"))
            md_qfq_syms = tuple(md_result.get("qfq_direct_symbols") or ())
            md_qfq_recs = md_result.get("qfq_direct_records_by_symbol") or {}
            md_qfq_att = md_result.get("qfq_direct_attempts") or {}
            md_factor_res = md_result.get("factor_resolution")
            for chunk_off in range(0, len(md_qfq_syms), persist_chunk_size):
                chunk_syms = md_qfq_syms[chunk_off : chunk_off + persist_chunk_size]
                chunk_records = tuple(
                    rec for s in chunk_syms for rec in md_qfq_recs.get(s, ())
                )
                count_now = not budget_accounted
                chunk_outcome = {
                    "status": "COMPLETED",
                    "completion_status": "COMPLETED",
                    "api_calls": int(md_result.get("api_calls") or 0)
                    if count_now
                    else 0,
                    "login_batches": int(md_result.get("login_batches") or 0)
                    if count_now
                    else 0,
                    "records": chunk_records,
                    "request_attempts": {
                        "FORWARD_ADJUSTED": {s: md_qfq_att[s] for s in chunk_syms}
                    },
                }
                if callable(live_cb_md):
                    live_cb_md(
                        {
                            "stage_code": "SOURCE_BAOSTOCK_PRICES",
                            "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                            "phase": "PERSISTING",
                            "coordinate": "FORWARD_ADJUSTED",
                            "processed_symbols": min(
                                len(md_qfq_syms), chunk_off + len(chunk_syms)
                            ),
                            "total_symbols": len(md_qfq_syms),
                            "universe_symbols": len(universe),
                        }
                    )
                # S07-1：每个 chunk 均按本 chunk 实际合法落库股绑定持久化对应因子，绝不首 chunk 写全池
                persist_outcome(
                    chunk_syms,
                    chunk_outcome,
                    count_login_batches=count_now,
                    factor_resolution=md_factor_res,
                )
                budget_accounted = True
            if not budget_accounted:
                login_used += int(md_result.get("login_batches") or 0)
        else:
            from stock_a.application.trading_day_resolver import (
                _is_baostock_risk_control_10001011,
                record_baostock_risk_control_block,
            )

            if not budget_accounted:
                login_used += int(md_result.get("login_batches") or 0)
            md_errors = tuple(
                err
                for err in (md_result.get("errors") or ())
                if isinstance(err, Mapping)
            )
            md_risk_err = next(
                (
                    err
                    for err in md_errors
                    if bool(err.get("risk_control_blocked"))
                    or _is_baostock_risk_control_10001011(
                        err.get("error_code"), err.get("error_message")
                    )
                ),
                None,
            )
            if (
                md_result.get("status") == "RISK_CONTROL_BLOCKED"
                or md_risk_err is not None
            ):
                raw_err_code = (
                    str(md_risk_err.get("error_code") or "10001011")
                    if md_risk_err is not None
                    else "10001011"
                )
                raw_err_msg = (
                    str(md_risk_err.get("error_message") or "")
                    if md_risk_err is not None
                    else ""
                )
                block_msg = (
                    f"BaoStock 按日全市场采集命中风控黑名单（{raw_err_code}）：{raw_err_msg}"
                    if raw_err_msg
                    else f"BaoStock 按日全市场采集命中风控黑名单（{raw_err_code}），已立即长停保护。"
                )
                record_baostock_risk_control_block(error_message=block_msg)
                raise DataJobError(
                    "BAOSTOCK_IP_BLACKLIST_10001011",
                    block_msg,
                    status=503,
                )
            if md_result.get("status") == "FACTOR_ERROR":
                f_code = str(
                    md_result.get("factor_error_code")
                    or "BAOSTOCK_FACTOR_RESOLVE_FAILED"
                )
                f_msg = str(
                    md_result.get("factor_error_message")
                    or "官方复权因子解析异常，已取得的合法 RAW3 已独立提交。"
                )
                raise DataJobError(f_code, f_msg, status=503)
            if md_result.get("status") == "INCOMPLETE" and md_result.get(
                "failed_sessions"
            ):
                # S13-2：按日全市场 RAW 快路径遇到非风控普通失败时，已成功日期的合法 RAW3 已独立提交；
                # 严禁继续落入全市场逐股循环重拉整个 sessions，直接由本轮如实返回 INCOMPLETE，
                # 下次正常补缺按 PG 真实缺口仅外采剩余失败/未尝试日。
                skip_per_symbol_raw_fallback = True
                md_partial_failure_info = {
                    "succeeded_sessions": [d.isoformat() for d in md_succ_sessions],
                    "failed_trigger_session": (
                        md_result["failed_trigger_session"].isoformat()
                        if type(md_result.get("failed_trigger_session")) is date
                        else None
                    ),
                    "unattempted_sessions": [
                        d.isoformat()
                        for d in (md_result.get("unattempted_sessions") or ())
                        if type(d) is date
                    ],
                    "failed_sessions": [
                        d.isoformat()
                        for d in (md_result.get("failed_sessions") or ())
                        if type(d) is date
                    ],
                }

    # S06/S13-2：逐股网络下载循环仅允许 RAW_UNADJUSTED 补缺；彻底退出 FORWARD_ADJUSTED 网络行情下载。
    # 若按日全市场快路径已因普通失败中止并独立提交了前序合法日，跳过全池逐股重拉，保留精确缺口供下次补缺。
    for coordinate in () if skip_per_symbol_raw_fallback else ("RAW_UNADJUSTED",):
        pending_symbols = _pending_symbols_for_coord(coordinate)
        for offset in range(0, len(pending_symbols), max_api):
            symbols = tuple(pending_symbols[offset : offset + max_api])
            remaining_logins = max_login_batches - login_used
            if remaining_logins < 1:
                placeholder_records = []
                for symbol in symbols:
                    prior_fields = {
                        prior_coordinate: tuple(
                            persisted_attempts[prior_coordinate]
                            .get(symbol, {})
                            .get("returned_fields", ())
                        )
                        for prior_coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
                        if persisted_attempts[prior_coordinate]
                        .get(symbol, {})
                        .get("returned_fields")
                    }
                    for session in eligible_sessions_by_symbol[symbol]:
                        placeholder_records.append(
                            BaoStockPriceWindowRecord(
                                source_symbol=symbol,
                                requested_source_code=symbol.lower(),
                                source_code=symbol.lower(),
                                session_date=session,
                                raw_observation=None,
                                qfq_ohlc=None,
                                qfq_observation=None,
                                response_fields_by_coordinate=prior_fields,
                                raw_captured_at=None,
                                qfq_captured_at=None,
                                coverage_status="NO_BAR_IN_EITHER_COORDINATE_UNKNOWN",
                            )
                        )
                outcome = {
                    "status": "INCOMPLETE",
                    "completion_status": "INCOMPLETE",
                    "login_batches": 0,
                    "records": tuple(placeholder_records),
                    "request_attempts": {
                        coordinate: {
                            symbol: {
                                "request_started_at": None,
                                "request_completed_at": None,
                                "status": "NOT_ATTEMPTED_BUDGET",
                                "response_row_count": 0,
                                "attempt_count": 0,
                                "local_error": "MAX_LOGIN_BATCHES_EXHAUSTED",
                                "returned_fields": None,
                            }
                            for symbol in symbols
                        }
                    },
                }
            else:
                request_attempt_offsets = {
                    request_coordinate: {
                        symbol: int(
                            persisted_attempts[request_coordinate]
                            .get(symbol, {})
                            .get("attempt_count", 0)
                            or 0
                        )
                        for symbol in symbols
                    }
                    for request_coordinate in (
                        "RAW_UNADJUSTED",
                        "FORWARD_ADJUSTED",
                    )
                }
                live_cb = plan.get("_live_progress_callback")

                def _on_fetch_progress(
                    event: Mapping[str, Any],
                    _coord: str = coordinate,
                    _offset: int = offset,
                    _total_pending: int = len(pending_symbols),
                    _universe_total: int = len(universe),
                ) -> None:
                    if callable(live_cb):
                        live_cb(
                            {
                                "stage_code": "SOURCE_BAOSTOCK_PRICES",
                                "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                                "phase": event.get("phase", "FETCHING"),
                                "coordinate": _coord,
                                "processed_symbols": _offset
                                + int(event.get("processed_symbols") or 0),
                                "total_symbols": _total_pending,
                                "universe_symbols": _universe_total,
                                "batch_index": (_offset // max_api) + 1,
                                "total_batches": max(
                                    1, (_total_pending + max_api - 1) // max_api
                                ),
                                "succeeded_symbols": len(
                                    request_complete_symbols[_coord]
                                )
                                + int(event.get("succeeded_symbols") or 0),
                                "failed_symbols": int(event.get("batch_failed") or 0),
                                "retry_count": int(event.get("retry_count") or 0),
                                "api_calls": int(event.get("api_calls") or 0),
                            }
                        )

                batch_fetch_sessions = sessions
                if not explicit_recompute:
                    batch_missing_days = sorted(
                        {
                            d
                            for sym in symbols
                            for d in missing_raw_days_by_symbol.get(sym, ())
                            if type(d) is date
                        }
                    )
                    if batch_missing_days:
                        narrowed = tuple(
                            d
                            for d in sessions
                            if batch_missing_days[0] <= d <= batch_missing_days[-1]
                        )
                        if narrowed:
                            batch_fetch_sessions = narrowed

                outcome = fetch_baostock_price_window(
                    symbols,
                    batch_fetch_sessions,
                    cutoff=cutoff,
                    units=documented_units,
                    max_api_calls_per_batch=max_api,
                    max_login_batches=remaining_logins,
                    query_timeout_seconds=query_timeout,
                    max_history_session_count=history_limit,
                    max_retry_attempts=retry_attempts,
                    retry_backoff_seconds=backoff,
                    coordinates=(coordinate,),
                    transport=plan.get("_baostock_transport"),
                    request_attempt_offsets=request_attempt_offsets,
                    config=config,
                    progress_callback=_on_fetch_progress,
                    enforce_quota=True,
                    bypass_cache=explicit_recompute,
                )
            if callable(plan.get("_live_progress_callback")):
                plan["_live_progress_callback"](
                    {
                        "stage_code": "SOURCE_BAOSTOCK_PRICES",
                        "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                        "phase": "PERSISTING",
                        "coordinate": coordinate,
                        "processed_symbols": min(
                            len(pending_symbols), offset + len(symbols)
                        ),
                        "total_symbols": len(pending_symbols),
                        "universe_symbols": len(universe),
                    }
                )
            raw_att_map = (
                outcome.get("request_attempts", {}).get(coordinate, {})
                if isinstance(outcome.get("request_attempts"), Mapping)
                else {}
            )
            use_segmented_persist = (
                not explicit_recompute
                and remaining_logins >= 1
                and coordinate == "RAW_UNADJUSTED"
                and any(
                    bool(missing_raw_days_by_symbol.get(s))
                    and set(missing_raw_days_by_symbol.get(s, ()))
                    != set(eligible_sessions_by_symbol.get(s, ()))
                    for s in symbols
                )
            )
            if use_segmented_persist:
                ok_batch_syms = tuple(
                    s
                    for s in symbols
                    if isinstance(raw_att_map.get(s), Mapping)
                    and raw_att_map[s].get("status") == "RESPONSE_RECEIVED"
                )
                failed_batch_syms = tuple(
                    s for s in symbols if s not in set(ok_batch_syms)
                )
                recs_grouped: dict[str, list[BaoStockPriceWindowRecord]] = {}
                for rec in outcome.get("records", ()):
                    if isinstance(rec, BaoStockPriceWindowRecord):
                        recs_grouped.setdefault(rec.source_symbol, []).append(rec)
                seg_budget_done = False
                if ok_batch_syms:
                    seg_budget_done = _persist_raw_by_missing_segments(
                        target_symbols=ok_batch_syms,
                        records_by_symbol=recs_grouped,
                        attempts_by_symbol=raw_att_map,
                        api_calls_total=int(outcome.get("api_calls", 0) or 0),
                        login_batches_total=int(
                            outcome.get(
                                "login_budget_batches", outcome.get("login_batches", 0)
                            )
                            or 0
                        ),
                        chunk_size=max_api,
                        live_callback=plan.get("_live_progress_callback"),
                    )
                if failed_batch_syms:
                    fail_outcome = {
                        **outcome,
                        "api_calls": 0
                        if seg_budget_done
                        else outcome.get("api_calls", 0),
                        "login_batches": (
                            0 if seg_budget_done else outcome.get("login_batches", 0)
                        ),
                        "records": tuple(
                            rec
                            for s in failed_batch_syms
                            for rec in recs_grouped.get(s, ())
                        ),
                        "request_attempts": {
                            coordinate: {
                                s: raw_att_map[s]
                                for s in failed_batch_syms
                                if s in raw_att_map
                            }
                        },
                    }
                    persist_outcome(
                        failed_batch_syms,
                        fail_outcome,
                        count_login_batches=not seg_budget_done,
                    )
                elif not seg_budget_done:
                    login_used += int(
                        outcome.get(
                            "login_budget_batches", outcome.get("login_batches", 0)
                        )
                        or 0
                    )
            else:
                persist_outcome(symbols, outcome)

    # S06/S07/S13-2：统一本地官方因子前复权生成（覆盖逐股补齐 RAW、仅补 QFQ、断档补缺与历史重算，零 adjustflag=2 下载）；
    # 若按日全市场 RAW 快路径因普通失败中止，跳过本轮全窗 QFQ 生成，先如实返回 INCOMPLETE 待下次补齐剩余 RAW 后统一计算。
    pending_qfq_remaining = (
        []
        if skip_per_symbol_raw_fallback
        else _pending_symbols_for_coord("FORWARD_ADJUSTED")
    )
    if pending_qfq_remaining and sessions:
        from stock_a.application.baostock_local_qfq import (
            build_local_qfq_records_for_symbols,
            detect_raw_preclose_gap_edges_by_symbol,
            load_stored_raw_observations_for_local_qfq,
            load_verified_suspended_nobar_raw_evidence_for_local_qfq,
            resolve_factor_series_for_symbols,
        )
        from stock_a.application.trading_day_resolver import (
            record_baostock_risk_control_block,
        )

        raw_obs_from_pg = load_stored_raw_observations_for_local_qfq(
            config,
            symbols=pending_qfq_remaining,
            sessions=sessions,
            default_unit_contract_version=documented_units.version,
        )
        nobar_cand_syms_rem = [
            s
            for s in pending_qfq_remaining
            if any(
                d not in (raw_obs_from_pg.get(s) or {})
                for d in eligible_sessions_by_symbol.get(s, ())
            )
        ]
        verified_nobar_from_pg: dict[
            str, dict[date, tuple[tuple[str, ...], datetime, datetime]]
        ] = {}
        if (
            nobar_cand_syms_rem
            and isinstance(config, Mapping)
            and isinstance(config.get("postgresql"), Mapping)
            and isinstance(config.get("application_identity"), Mapping)
        ):
            verified_nobar_from_pg = (
                load_verified_suspended_nobar_raw_evidence_for_local_qfq(
                    config,
                    symbols=nobar_cand_syms_rem,
                    sessions=sessions,
                )
            )
        raw_gap_edges_rem = detect_raw_preclose_gap_edges_by_symbol(
            raw_obs_from_pg,
            config=config,
            official_sessions=official_sessions,
        )
        req_start_map = {
            sym: min(eligible_sessions_by_symbol[sym])
            for sym in pending_qfq_remaining
            if eligible_sessions_by_symbol.get(sym)
        }
        qfq_factor_res = resolve_factor_series_for_symbols(
            symbols=pending_qfq_remaining,
            required_start_by_symbol=req_start_map,
            observation_session=cutoff,
            cutoff=cutoff,
            official_sessions=official_sessions,
            config=config,
            enforce_quota=True,
            bypass_cache=explicit_recompute,
            raw_preclose_gap_symbols=tuple(sorted(raw_gap_edges_rem.keys())),
            raw_preclose_gap_edges_by_symbol=raw_gap_edges_rem,
            query_timeout_seconds=float(query_timeout),
            max_api_calls_per_batch=max_api,
            max_login_batches=max(0, max_login_batches - login_used),
            sdk_loader=plan.get("_baostock_sdk_loader"),
        )
        _merge_factor_resolution_into_plan(qfq_factor_res)
        if bool(qfq_factor_res.get("risk_control_blocked")):
            record_baostock_risk_control_block(
                error_message="BaoStock 官方复权因子查询命中风控黑名单（10001011），已立即长停保护。"
            )
            raise DataJobError(
                "BAOSTOCK_IP_BLACKLIST_10001011",
                "BaoStock 官方复权因子查询命中风控黑名单（10001011），已立即长停保护。",
                status=503,
            )
        qfq_offsets_rem = {
            sym: int(
                persisted_attempts["FORWARD_ADJUSTED"]
                .get(sym, {})
                .get("attempt_count", 0)
                or 0
            )
            for sym in pending_qfq_remaining
        }
        local_qfq_rem = build_local_qfq_records_for_symbols(
            symbols=pending_qfq_remaining,
            eligible_sessions_by_symbol=eligible_sessions_by_symbol,
            raw_observations_by_symbol=raw_obs_from_pg,
            factor_series_by_symbol=qfq_factor_res.get("series_by_symbol") or {},
            factor_failed_symbols=qfq_factor_res.get("failed_symbols") or {},
            request_attempt_offsets=qfq_offsets_rem,
            verified_suspended_nobar_by_symbol=verified_nobar_from_pg,
        )
        rem_chunk_size = 500
        rem_budget_counted = False
        for chunk_off in range(0, len(pending_qfq_remaining), rem_chunk_size):
            chunk_syms = tuple(
                pending_qfq_remaining[chunk_off : chunk_off + rem_chunk_size]
            )
            chunk_recs = tuple(
                rec
                for s in chunk_syms
                for rec in local_qfq_rem["qfq_records_by_symbol"].get(s, ())
            )
            chunk_att = {
                s: local_qfq_rem["qfq_attempts"][s]
                for s in chunk_syms
                if s in local_qfq_rem["qfq_attempts"]
            }
            count_now = not rem_budget_counted
            chunk_outcome = {
                "status": (
                    "COMPLETED" if not local_qfq_rem["failed_symbols"] else "INCOMPLETE"
                ),
                "completion_status": (
                    "COMPLETED" if not local_qfq_rem["failed_symbols"] else "INCOMPLETE"
                ),
                "api_calls": int(qfq_factor_res.get("api_calls") or 0)
                if count_now
                else 0,
                "login_batches": int(qfq_factor_res.get("login_batches") or 0)
                if count_now
                else 0,
                "records": chunk_recs,
                "request_attempts": {"FORWARD_ADJUSTED": chunk_att},
            }
            if callable(plan.get("_live_progress_callback")):
                plan["_live_progress_callback"](
                    {
                        "stage_code": "SOURCE_BAOSTOCK_PRICES",
                        "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                        "phase": "PERSISTING",
                        "coordinate": "FORWARD_ADJUSTED",
                        "processed_symbols": min(
                            len(pending_qfq_remaining), chunk_off + len(chunk_syms)
                        ),
                        "total_symbols": len(pending_qfq_remaining),
                        "universe_symbols": len(universe),
                    }
                )
            # S07-1 / S12 / S17：每个 chunk 均传入 qfq_factor_res，由 _invalidate_in_tx 按本 chunk 实际合法落库股切片持久化；
            # 非显式重算场景下，仅对实际命中 raw_revised_qfq_refresh_symbols 的证券授予 allow_revision_override=True，
            # 严禁借 chunk 将修订授权扩大到同批无关证券。
            if explicit_recompute:
                sub_batches = ((chunk_syms, True),)
            else:
                rev_syms = tuple(
                    s for s in chunk_syms if s in raw_revised_qfq_refresh_symbols
                )
                normal_syms = tuple(
                    s for s in chunk_syms if s not in raw_revised_qfq_refresh_symbols
                )
                sub_batches = tuple(
                    (syms_part, allow_rev_flag)
                    for syms_part, allow_rev_flag in (
                        (rev_syms, True),
                        (normal_syms, False),
                    )
                    if syms_part
                )
            for part_syms, part_allow_rev in sub_batches:
                part_recs = tuple(
                    rec
                    for s in part_syms
                    for rec in local_qfq_rem["qfq_records_by_symbol"].get(s, ())
                )
                part_att = {
                    s: local_qfq_rem["qfq_attempts"][s]
                    for s in part_syms
                    if s in local_qfq_rem["qfq_attempts"]
                }
                count_now = not rem_budget_counted
                part_outcome = {
                    **chunk_outcome,
                    "api_calls": int(qfq_factor_res.get("api_calls") or 0)
                    if count_now
                    else 0,
                    "login_batches": int(qfq_factor_res.get("login_batches") or 0)
                    if count_now
                    else 0,
                    "records": part_recs,
                    "request_attempts": {"FORWARD_ADJUSTED": part_att},
                }
                persist_outcome(
                    part_syms,
                    part_outcome,
                    count_login_batches=count_now,
                    factor_resolution=qfq_factor_res,
                    allow_revision_override=part_allow_rev,
                )
                rem_budget_counted = True

    if isinstance(plan, dict) and (
        resolved_factor_series_cache or resolved_official_exdiv_syms
    ):
        plan["_resolved_factor_series_by_symbol"] = resolved_factor_series_cache
        plan["_resolved_official_exdiv_symbols"] = tuple(
            sorted(resolved_official_exdiv_syms)
        )
        plan["_resolved_official_exdiv_events_by_symbol"] = {
            s: tuple(sorted(ds)) for s, ds in resolved_official_exdiv_events.items()
        }

    expected_by_session = {
        session: sum(
            session in tuple(eligible_sessions_by_symbol[symbol]) for symbol in universe
        )
        for session in sessions
    }
    # 复用统一现役价格目录完整性核验（按真实日期×双坐标覆盖与唯一捕获判断），
    # 不再以单一通用 d.source_capture_id 计数否定合法独立坐标，也不放行不完整或捕获冲突窗口。
    final_px_check = _check_baostock_prices_window_complete(
        config,
        sessions=sessions,
        cutoff=cutoff,
    )
    all_session_rows_complete = True
    business_inserted_by_session: dict[str, int] = {}
    business_updated_by_session: dict[str, int] = {}
    for batch_result in batch_results:
        inserted_by_day = batch_result.get("price_rows_inserted_by_session", {})
        updated_by_day = batch_result.get("price_rows_updated_business_by_session", {})
        if isinstance(inserted_by_day, Mapping):
            for day_text, count in inserted_by_day.items():
                business_inserted_by_session[str(day_text)] = (
                    business_inserted_by_session.get(str(day_text), 0) + int(count)
                )
        if isinstance(updated_by_day, Mapping):
            for day_text, count in updated_by_day.items():
                business_updated_by_session[str(day_text)] = (
                    business_updated_by_session.get(str(day_text), 0) + int(count)
                )
    ep_by_session = final_px_check.get("endpoint_capture_ids_by_session", {})
    ep_raw_by_session = final_px_check.get(
        "endpoint_capture_ids_by_session_coordinate", {}
    ).get("RAW_UNADJUSTED", {})
    day_complete_map = final_px_check.get("session_complete_by_day", {})
    day_row_count_map = final_px_check.get("session_row_count_by_day", {})
    has_quality_regression_failures = any(quality_regression_failed_symbols.values())
    has_recompute_failures = (
        explicit_recompute
        and (
            any(recompute_failed_symbols.values())
            or md_partial_failure_info is not None
        )
    ) or has_quality_regression_failures
    window_complete = (
        bool(final_px_check.get("complete"))
        and not has_recompute_failures
        and md_partial_failure_info is None
    )
    for unit in source_units:
        session = unit["target_session"]
        session_text = session.isoformat()
        expected_rows = expected_by_session[session]
        day_capture_id = (
            ep_by_session.get(session_text)
            or ep_raw_by_session.get(session_text)
            or source_capture_id
        )
        actual_rows = int(day_row_count_map.get(session_text, 0))
        complete = (
            window_complete
            and day_complete_map.get(session_text) is True
            and actual_rows == expected_rows
        )
        all_session_rows_complete = all_session_rows_complete and complete
        if complete:
            inserted_count_for_session = business_inserted_by_session.get(
                session_text, 0
            )
            updated_count_for_session = business_updated_by_session.get(session_text, 0)
            progress_callback(
                job_id=job_id,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                target_session=session,
                business_table="stock.source_raw_daily",
                source_capture_id=int(day_capture_id),
                profile_history_session_count=None,
                d1_history_session_count=None,
                expected_rows=expected_rows,
                inserted_rows=inserted_count_for_session,
                updated_rows=updated_count_for_session,
                quality_status="COMPLETE_RAW_AND_QFQ_REQUESTS",
                no_change=(
                    inserted_count_for_session == 0 and updated_count_for_session == 0
                ),
                producer_version="STOCK_A_BAOSTOCK_SOURCE_CAPTURE_R2",
            )
        else:
            day_reasons = [
                r
                for r in final_px_check.get("incomplete_reasons", ())
                if str(r).startswith(f"{session_text}:")
            ]
            if has_recompute_failures:
                merged_failed: dict[str, set[str]] = {
                    coord: set(recompute_failed_symbols.get(coord) or ())
                    | set(quality_regression_failed_symbols.get(coord) or ())
                    for coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
                }
                failed_desc = "; ".join(
                    f"{coord}:{','.join(sorted(syms))}"
                    for coord, syms in merged_failed.items()
                    if syms
                )
                if not failed_desc and md_partial_failure_info is not None:
                    md_failed_days = ",".join(
                        str(d)
                        for d in (md_partial_failure_info.get("failed_sessions") or ())
                    )
                    failed_desc = (
                        f"RAW_UNADJUSTED:{md_failed_days or 'PARTIAL_FAILURE'}"
                    )
                if has_quality_regression_failures:
                    reason_code = "BAOSTOCK_RECOMPUTE_QUALITY_REGRESSION_BLOCKED"
                    reason_detail = (
                        f"重算或局部刷新响应存在未核证空值/质量退化（{failed_desc}）；"
                        "已保护既有合法价格与来源证据，本次重算未完成"
                    )
                else:
                    reason_code = "BAOSTOCK_RECOMPUTE_FETCH_FAILED"
                    reason_detail = f"显式来源重取存在未成功响应（{failed_desc}）；既有合法价格已保留"
            else:
                reason_code = "BAOSTOCK_CAPTURE_COVERAGE_INCOMPLETE"
                reason_detail = (
                    "; ".join(day_reasons)
                    if day_reasons
                    else (
                        "; ".join(
                            str(r) for r in final_px_check.get("incomplete_reasons", ())
                        )
                        or "全预热窗口双坐标覆盖不完整或存在捕获冲突"
                    )
                )
            data_job_pg.mark_progress_unavailable(
                config,
                job_id=job_id,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                target_session=session,
                business_table="stock.source_raw_daily",
                status="INCOMPLETE",
                error_code=reason_code,
                error_message=(
                    f"会话 {session_text} 双坐标独立读回 {actual_rows}/{expected_rows} 行，"
                    f"完整性核验未通过：{reason_detail}。"
                ),
                source_capture_id=int(day_capture_id),
            )
    if not window_complete or not all_session_rows_complete:
        return {
            "status": "INCOMPLETE",
            "source_capture_id": final_px_check.get("target_capture_id")
            or source_capture_id,
            "capture_uuid": str(capture_uuid),
            "universe_count": len(universe),
            "identity_scope": identity_scope,
            "batch_results": batch_results,
            "names_result": names_result,
            "price_window_state": final_px_check,
            "reason_code": (
                "BAOSTOCK_RECOMPUTE_QUALITY_REGRESSION_BLOCKED"
                if has_quality_regression_failures
                else (
                    "BAOSTOCK_RECOMPUTE_FETCH_FAILED"
                    if has_recompute_failures
                    else (
                        "BAOSTOCK_MARKET_DAY_FETCH_INCOMPLETE"
                        if md_partial_failure_info is not None
                        else "BAOSTOCK_CAPTURE_COVERAGE_INCOMPLETE"
                    )
                )
            ),
            **(
                {"market_day_partial_failure": md_partial_failure_info}
                if md_partial_failure_info is not None
                else {}
            ),
        }
    resolved_target_capture = (
        final_px_check.get("target_capture_id") or source_capture_id
    )
    if bool(plan.get("_skip_exdiv_rebase_in_subsegment")):
        ex_div_backfill = None
        ex_div_failure_code = None
        ex_div_failure_detail = None
    else:
        from stock_a.application.data_jobs_exdiv import (
            run_ex_dividend_rebase_in_source_stage,
        )

        (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            ex_div_failure_code,
            ex_div_failure_detail,
        ) = run_ex_dividend_rebase_in_source_stage(
            config=config,
            job_id=job_id,
            plan=plan,
            sessions=sessions,
            official_sessions=official_sessions,
            cutoff=cutoff,
            batch_results=batch_results,
            final_px_check=final_px_check,
            resolved_target_capture=resolved_target_capture,
        )
    if isinstance(plan, dict):
        plan["_paired_source_capture_id"] = resolved_target_capture
        plan["_paired_capture_uuid"] = str(capture_uuid)
        plan["_source_symbols"] = tuple(universe)
        plan["_eligible_sessions_by_symbol"] = eligible_sessions_by_symbol
        if ex_div_backfill is not None:
            plan["_ex_dividend_qfq_backfill"] = ex_div_backfill

    if ex_div_failure_code is not None:
        for unit in source_units:
            sess_fail = unit["target_session"]
            data_job_pg.mark_progress_unavailable(
                config,
                job_id=job_id,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                target_session=sess_fail,
                business_table="stock.source_raw_daily",
                status="INCOMPLETE",
                error_code=ex_div_failure_code,
                error_message=str(
                    ex_div_failure_detail or "来源阶段除权对账/换基未完成"
                ),
                source_capture_id=(
                    int(resolved_target_capture)
                    if isinstance(resolved_target_capture, int)
                    and resolved_target_capture > 0
                    else None
                ),
                allow_from_completed=True,
            )
        return {
            "status": "INCOMPLETE",
            "source_capture_id": resolved_target_capture,
            "capture_uuid": str(capture_uuid),
            "universe_count": len(universe),
            "identity_scope": identity_scope,
            "batch_results": batch_results,
            "names_result": names_result,
            "price_window_state": final_px_check,
            "ex_dividend_qfq_backfill": ex_div_backfill,
            "reason_code": ex_div_failure_code,
            "reason_detail": ex_div_failure_detail,
        }

    return {
        "status": "COMPLETED",
        "source_capture_id": resolved_target_capture,
        "capture_uuid": str(capture_uuid),
        "universe_count": len(universe),
        "identity_scope": identity_scope,
        "batch_results": batch_results,
        "names_result": names_result,
        "price_window_state": final_px_check,
        "ex_dividend_qfq_backfill": ex_div_backfill,
    }
