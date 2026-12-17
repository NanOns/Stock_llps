"""除权换基来源阶段衔接、同事务失效回调与动态工作单元登记（TASK_EXDIV_R2 E03/E04/E05）。

从 application/data_jobs.py 按真实职责拆出，保持唯一 Coordinator 与薄入口：
1. run_ex_dividend_rebase_in_source_stage：
   - 收集本次普通 RAW 批次中严格早于 target_day 的历史 RAW 变更股；
   - 在换基写事务开始前只读捕获历史已完成 R03 TDX 快照绑定；
   - 通过 on_rebased_in_tx 在换基写事务内原子执行 invalidate_derived_for_raw_price_changes_in_cursor；
   - 严格区分 NO_EX_DIVIDEND_SYMBOLS / BACKFILLED / PARTIAL_BACKFILLED / FAILED_NO_HISTORY_OVERWRITTEN
     与换基后窗口复核失败，绝不把部分失败或窗口不完整误报为 COMPLETED。
2. register_ex_dividend_dynamic_recompute_units：
   - 在来源独立提交成功后、宽 try 之外执行动态工作单元登记与历史 R03 快照绑定；
   - 此阶段任何异常按真实阶段编码透传，绝不反污已提交的 BAOSTOCK_PRICES 来源阶段。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any
from uuid import UUID


def _collect_historical_raw_changed_symbols(
    batch_results: Sequence[Mapping[str, Any]],
    *,
    target_day: date,
) -> tuple[str, ...]:
    """从本次普通价格批次结果中提取严格早于 target_day 发生 RAW3 变化的股票代码。"""
    target_iso = target_day.isoformat()
    changed_syms: set[str] = set()
    for batch in batch_results:
        if not isinstance(batch, Mapping):
            continue
        raw_by_day = batch.get("raw_business_changed_by_session")
        if not isinstance(raw_by_day, Mapping):
            continue
        has_hist_raw_change = any(
            int(cnt or 0) > 0 and str(day_s) < target_iso
            for day_s, cnt in raw_by_day.items()
        )
        if not has_hist_raw_change:
            continue
        syms = (
            batch.get("business_changed_symbols") or batch.get("source_symbols") or ()
        )
        for s in syms:
            if isinstance(s, str) and s.strip():
                changed_syms.add(s.strip().upper())
    return tuple(sorted(changed_syms))


def _register_invalidation_recompute_to_plan(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    plan: dict[str, Any],
    cutoff: date,
    recompute_sessions_by_table: Mapping[str, Sequence[str]],
    base_modules: set[str] | None = None,
    research_modules: set[str] | None = None,
    pre_inv_r03_bindings: Mapping[str, Any] | None = None,
    pre_inv_r03_binding_errors: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[date], dict[tuple[str, str, str], set[str]]]:
    """统一复用现役动态重算接线：合并模块集合、登记PG进度、补齐价格捕获/画像窗口/历史R03快照绑定。"""
    if not (
        isinstance(recompute_sessions_by_table, Mapping) and recompute_sessions_by_table
    ):
        return [], [], {}

    from stock_a.application.data_jobs import (
        DataJobError,
        _R03_TABLE_BY_MODULE,
        _apply_dynamic_historical_r03_snapshot_bindings,
        _check_baostock_prices_window_complete,
        _load_official_sessions,
    )
    from stock_a.application.data_jobs_planning import recent_official_sessions
    from stock_a.application.data_jobs_recovery import (
        _apply_dynamic_recompute_units_to_plan,
    )
    from stock_a.storage.postgres import data_jobs as data_job_pg

    eff_base_modules = (
        base_modules
        if isinstance(base_modules, set)
        else set(plan.get("base_modules") or ())
    )
    eff_research_modules = (
        research_modules
        if isinstance(research_modules, set)
        else set(plan.get("research_modules") or ())
    )
    (
        dyn_units_to_register,
        all_dyn_days,
        extra_days_by_stage_mod,
    ) = _apply_dynamic_recompute_units_to_plan(
        plan,
        recompute_sessions_by_table=recompute_sessions_by_table,
        base_modules=eff_base_modules,
        research_modules=eff_research_modules,
    )
    plan["base_modules"] = sorted(eff_base_modules)
    plan["research_modules"] = sorted(eff_research_modules)

    if dyn_units_to_register:
        data_job_pg.register_dynamic_progress_units(
            config,
            job_id=job_id,
            units=dyn_units_to_register,
        )
    if all_dyn_days:
        dyn_px = _check_baostock_prices_window_complete(
            config,
            sessions=all_dyn_days,
            cutoff=cutoff,
        )
        for ck, smap in dyn_px["endpoint_capture_ids_by_session_coordinate"].items():
            plan.setdefault(
                "endpoint_capture_ids_by_session_coordinate",
                {},
            ).setdefault(ck, {}).update(smap)
        plan.setdefault("endpoint_capture_ids_by_session", {}).update(
            dyn_px["endpoint_capture_ids_by_session"]
        )
        # 为动态回溯的历史 CORE_PROFILE/D0 日按官方日历实际可用会话数收窄窗口，
        # 防止较早动态历史日沿用最新日的大窗口触发 UNKNOWN_CALENDAR；
        # 同时为 D1/FOCUS_FORMAL 补齐窗口（不收窄 D1 原算法窗口语义）。
        _c_id, _c_rev, _off_sess = _load_official_sessions(cutoff)
        eligible_official = tuple(s for s in _off_sess if s <= cutoff)
        base_prof_win = int(plan.get("profile_history_session_count") or 1)
        prof_win_map = plan.setdefault("profile_history_session_counts_by_session", {})
        d0_win_map = plan.setdefault("d0_profile_history_session_counts_by_session", {})
        for d_obj in all_dyn_days:
            d_iso = d_obj.isoformat()
            avail_cal = sum(1 for s in eligible_official if s <= d_obj)
            if avail_cal > 0:
                eff_win = min(base_prof_win, avail_cal)
                if d_iso not in prof_win_map:
                    prof_win_map[d_iso] = eff_win
                if d_iso not in d0_win_map:
                    d0_win_map[d_iso] = eff_win
        raw_d1_win = plan.get("d1_calculation_session_count")
        base_d1_win = (
            max(2, raw_d1_win) if type(raw_d1_win) is int and raw_d1_win > 0 else 0
        )
        if base_d1_win > 0:
            dyn_d1_isos = set(
                extra_days_by_stage_mod.get(("D0_D1", "D1", "RESEARCH"), ())
            ) | set(
                extra_days_by_stage_mod.get(
                    ("FOCUS_FORMAL", "FOCUS_FORMAL", "RESEARCH"), ()
                )
            )
            if dyn_d1_isos:
                d1_win_map = plan.setdefault("d1_history_session_counts_by_session", {})
                for d_iso in sorted(dyn_d1_isos):
                    if d_iso in d1_win_map:
                        continue
                    try:
                        d1_sess = recent_official_sessions(
                            eligible_official,
                            through=date.fromisoformat(d_iso),
                            count=base_d1_win,
                        )
                    except DataJobError:
                        continue
                    d1_win_map[d_iso] = len(d1_sess)
    dyn_r03_days = sorted(
        {
            date.fromisoformat(d_iso)
            for (st_c, _m_c, _l_c), d_set in extra_days_by_stage_mod.items()
            if st_c in _R03_TABLE_BY_MODULE
            for d_iso in d_set
        }
    )
    if dyn_r03_days:
        _apply_dynamic_historical_r03_snapshot_bindings(
            plan,
            dynamic_r03_days=dyn_r03_days,
            historical_completed_bindings=(
                pre_inv_r03_bindings
                if isinstance(pre_inv_r03_bindings, Mapping)
                else {}
            ),
            historical_binding_errors=(
                pre_inv_r03_binding_errors
                if isinstance(pre_inv_r03_binding_errors, Mapping)
                else None
            ),
        )
    return dyn_units_to_register, all_dyn_days, extra_days_by_stage_mod


def invalidate_profile_drift_and_register_recompute(
    config: Mapping[str, Any],
    *,
    plan: dict[str, Any] | Mapping[str, Any],
    job_id: UUID,
    cutoff: date,
    drift_result: Mapping[str, Any],
    base_modules: set[str] | None = None,
    research_modules: set[str] | None = None,
) -> dict[str, Any] | None:
    """画像精准刷新检出非纯比例实质变化时，按现役非比例失效机制触发标准失效与动态重算登记。"""
    drifted_sessions_raw = drift_result.get("drifted_sessions") or ()
    drifted_symbols_raw = drift_result.get("drifted_symbols") or ()
    drifted_sessions = sorted(
        {
            d if type(d) is date else date.fromisoformat(str(d))
            for d in drifted_sessions_raw
            if d
        }
    )
    drifted_symbols = sorted(
        {str(s).strip().upper() for s in drifted_symbols_raw if str(s).strip()}
    )
    if not drifted_sessions or not drifted_symbols:
        return None

    from stock_a.application.data_jobs import (
        DataJobError,
        _read_completed_r03_historical_snapshot_bindings,
    )
    from stock_a.storage.postgres import data_jobs as data_job_pg
    from stock_a.storage.postgres import source_raw as _sr_drift
    from stock_a.storage.postgres.data_jobs_invalidation import (
        LargeInvalidationConfirmationRequiredError,
    )

    # 必须在失效写事务修改 data_job_progress 前，只读捕获历史研究日已完成的原绑定 TDX 快照
    pre_inv_r03_bindings = (
        plan.get("_pre_exdiv_r03_bindings") if isinstance(plan, Mapping) else None
    )
    pre_inv_r03_binding_errors = (
        plan.get("_pre_exdiv_r03_binding_errors") if isinstance(plan, Mapping) else None
    )
    if not isinstance(pre_inv_r03_bindings, Mapping):
        pre_inv_r03_bindings, pre_inv_r03_binding_errors = (
            _read_completed_r03_historical_snapshot_bindings(
                config,
                cutoff=cutoff,
                exclude_job_id=job_id,
            )
        )

    # S04-P0：若 refresh_rebased_symbol_price_profiles 已在逐日写事务内原子完成漂移失效，
    # 此处严禁再开第二事务重复失效，仅聚合已提交的同事务失效报告并登记动态重算单元。
    in_tx_reports = [
        r
        for r in (drift_result.get("drift_invalidation_reports") or ())
        if isinstance(r, Mapping)
    ]
    if in_tx_reports:
        merged_recompute: dict[str, set[str]] = {}
        merged_deleted_hist: set[str] = set()
        min_ev_bound: date | None = None
        for rep in in_tx_reports:
            for tbl, day_list in (rep.get("recompute_sessions_by_table") or {}).items():
                if day_list:
                    merged_recompute.setdefault(str(tbl), set()).update(
                        str(x) for x in day_list if x
                    )
            for s_item in rep.get("actual_deleted_historical_sessions") or ():
                if s_item:
                    merged_deleted_hist.add(str(s_item))
            ev_raw = rep.get("preserve_frozen_evidence_before")
            if ev_raw:
                try:
                    ev_d = (
                        ev_raw
                        if type(ev_raw) is date
                        else date.fromisoformat(str(ev_raw))
                    )
                    if min_ev_bound is None or ev_d < min_ev_bound:
                        min_ev_bound = ev_d
                except ValueError:
                    pass
        inv_report = {
            "in_tx_committed": True,
            "report_count": len(in_tx_reports),
            "recompute_sessions_by_table": {
                tbl: sorted(days) for tbl, days in sorted(merged_recompute.items())
            },
            "actual_deleted_historical_sessions": sorted(merged_deleted_hist),
            "preserve_frozen_evidence_before": (
                min_ev_bound.isoformat() if min_ev_bound is not None else None
            ),
        }
    else:
        limit_qfq_keys_set: set[tuple[str, date]] = set()
        for entry in drift_result.get("drifted_entries") or ():
            if not isinstance(entry, Mapping):
                continue
            sym_raw = str(entry.get("source_symbol") or "").strip().upper()
            sess_raw = entry.get("target_session")
            if not sym_raw or not sess_raw:
                continue
            sess_d = (
                sess_raw
                if type(sess_raw) is date
                else date.fromisoformat(str(sess_raw))
            )
            limit_qfq_keys_set.add((sym_raw, sess_d))

        guard_days = (
            15
            if (isinstance(plan, Mapping) and plan.get("mode") == "MANUAL_DAILY")
            else None
        )
        confirmed_fp = (
            plan.get("_large_invalidation_fingerprint")
            if isinstance(plan, Mapping)
            and isinstance(plan.get("_large_invalidation_fingerprint"), str)
            else None
        )
        prior_hist = (
            set(plan.get("_cumulative_invalidation_deleted_hist_sessions") or ())
            if isinstance(plan, Mapping)
            else set()
        )
        with _sr_drift._transaction(config, write=True, statement_timeout_ms=60000) as (
            _conn,
            cursor,
            _scope,
        ):
            try:
                inv_report = (
                    data_job_pg.invalidate_derived_for_raw_price_changes_in_cursor(
                        cursor,
                        changed_sessions=drifted_sessions,
                        raw_changed_sessions=(),
                        changed_symbols=drifted_symbols,
                        cutoff=cutoff,
                        current_job_id=job_id,
                        preserve_frozen_t0_before=None,
                        preserve_frozen_evidence_before=min(drifted_sessions),
                        pure_proportional_ex_div_events_by_symbol=None,
                        non_proportional_symbols=drifted_symbols,
                        true_non_proportional_symbols=drifted_symbols,
                        non_proportional_changed_sessions=drifted_sessions,
                        max_unconfirmed_invalidation_days=guard_days,
                        confirmed_invalidation_fingerprint=confirmed_fp,
                        prior_deleted_sessions=prior_hist or None,
                        limit_qfq_changed_keys=sorted(limit_qfq_keys_set) or None,
                    )
                )
            except LargeInvalidationConfirmationRequiredError as guard_err:
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
    data_job_pg.clear_watermark_caches()
    if isinstance(plan, dict):
        plan["_profile_drift_invalidation_report"] = inv_report
        ev_bound = inv_report.get("preserve_frozen_evidence_before")
        if ev_bound and not plan.get("_ex_dividend_preserve_frozen_evidence_before"):
            plan["_ex_dividend_preserve_frozen_evidence_before"] = ev_bound
        inv_days = inv_report.get("actual_deleted_historical_sessions") or ()
        if inv_days:
            acc_hist = plan.setdefault(
                "_cumulative_invalidation_deleted_hist_sessions", set()
            )
            for s_item in inv_days:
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
        recompute_map = inv_report.get("recompute_sessions_by_table") or {}
        if recompute_map:
            dyn_units, all_dyn_days, _ = _register_invalidation_recompute_to_plan(
                config,
                job_id=job_id,
                plan=plan,
                cutoff=cutoff,
                recompute_sessions_by_table=recompute_map,
                base_modules=base_modules,
                research_modules=research_modules,
                pre_inv_r03_bindings=pre_inv_r03_bindings,
                pre_inv_r03_binding_errors=pre_inv_r03_binding_errors,
            )
            inv_report = dict(inv_report)
            inv_report["registered_dynamic_unit_count"] = len(dyn_units)
            inv_report["dynamic_recompute_sessions"] = [
                d.isoformat() for d in all_dyn_days
            ]
    return inv_report


def run_ex_dividend_rebase_in_source_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: dict[str, Any],
    sessions: Sequence[date],
    official_sessions: Sequence[date],
    cutoff: date,
    batch_results: Sequence[Mapping[str, Any]],
    final_px_check: dict[str, Any],
    resolved_target_capture: int | None,
    anchor_target_session: date | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any], int | None, str | None, str | None]:
    """在 MANUAL_DAILY 来源阶段执行除权换基（含同事务派生失效与窗口复核）。

    返回 (ex_div_backfill, updated_final_px_check, updated_target_capture, failure_code, failure_detail)。
    """
    from stock_a.application.baostock_daily_jobs import (
        backfill_ex_dividend_qfq_history,
    )
    from stock_a.application.data_jobs import (
        _check_baostock_prices_window_complete,
        _read_completed_r03_historical_snapshot_bindings,
    )
    from stock_a.storage.postgres import data_jobs as data_job_pg

    if not sessions:
        return None, final_px_check, resolved_target_capture, None, None

    # S13-3：在现役 Coordinator 真实来源阶段接通首次官方复权因子承接（覆盖全部存量证券，含仅历史存量股）。
    # 0131 未迁移或全池已覆盖时零开销跳过；首次承接有剩余/失败时如实返回 INCOMPLETE，绝不掩盖。
    from stock_a.storage.postgres import baostock_adjust_factors as _stage_factor_pg

    if _stage_factor_pg.has_unadopted_legacy_adjust_factors(config, cutoff=cutoff):
        from stock_a.application.baostock_local_qfq import (
            adopt_legacy_qfq_adjust_factors,
        )

        adoption_res = adopt_legacy_qfq_adjust_factors(
            config,
            cutoff=cutoff,
            official_sessions=official_sessions,
            sdk_loader=(
                plan.get("_baostock_sdk_loader") if isinstance(plan, Mapping) else None
            ),
            enforce_quota=True,
        )
        if isinstance(plan, dict):
            plan["_legacy_factor_adoption"] = adoption_res
        if bool(adoption_res.get("risk_control_blocked")):
            from stock_a.application.trading_day_resolver import (
                record_baostock_risk_control_block,
            )

            record_baostock_risk_control_block(
                error_message="首次官方复权因子承接命中 BaoStock 风控黑名单（10001011），已立即长停保护。"
            )
            return (
                {"status": "LEGACY_FACTOR_ADOPTION_BLOCKED", "adoption": adoption_res},
                final_px_check,
                resolved_target_capture,
                "BAOSTOCK_IP_BLACKLIST_10001011",
                "首次官方复权因子承接命中 BaoStock 风控黑名单（10001011），已保存已完成批次并停止。",
            )
        if not bool(adoption_res.get("coverage_complete")):
            return (
                {
                    "status": "LEGACY_FACTOR_ADOPTION_INCOMPLETE",
                    "adoption": adoption_res,
                },
                final_px_check,
                resolved_target_capture,
                "LEGACY_FACTOR_ADOPTION_INCOMPLETE",
                (
                    f"首次官方复权因子承接未完成（剩余未覆盖={adoption_res.get('remaining_uncovered_symbols', 0)}，"
                    f"失败={len(adoption_res.get('failed_symbols') or {})}），已落库批次已保留，可正常重试断点续跑。"
                ),
            )

    target_day = (
        anchor_target_session
        if (
            type(anchor_target_session) is date
            and anchor_target_session <= cutoff
            and anchor_target_session >= sessions[-1]
        )
        else sessions[-1]
    )
    check_sessions = tuple(sorted({*sessions, target_day}))
    # S08：精准确定除权扫描会话集合：
    # 1. 本次合法待处理日期 check_sessions 及其紧邻后继已存交易日（防稀疏补缺日与后继有效日之间漏检断口）；
    # 2. 台账中已证 REBASE_REQUIRED 且存在已存 QFQ 行的未闭合脏边日；
    # 3. 台账中 PENDING 且存在已存 QFQ 行、且属于本次计划/关注范围的脏边日；
    # 不再把历史全局无数据或无关 PENDING 日机械并入每次扫描。
    from stock_a.storage.postgres import completeness_ledger as _exdiv_ledger

    _valid_official = [d for d in official_sessions if type(d) is date and d <= cutoff]
    _pending_ledger_rows = _exdiv_ledger.read_source_session_completeness(
        config,
        source_domain="BAOSTOCK_QFQ",
        sessions=_valid_official,
    )
    _existing_qfq_days = sorted(
        d
        for d, row in _pending_ledger_rows.items()
        if type(d) is date and int(row.get("actual_entity_count") or 0) > 0
    )
    _adjacent_next_sessions: set[date] = set()
    if _existing_qfq_days:
        from bisect import bisect_right

        for d in check_sessions:
            nxt_idx = bisect_right(_existing_qfq_days, d)
            if nxt_idx < len(_existing_qfq_days):
                _adjacent_next_sessions.add(_existing_qfq_days[nxt_idx])
    _planned_pending_days: set[date] = set()
    if isinstance(plan, Mapping):
        for raw_d in plan.get("pending_exdiv_sessions") or ():
            if type(raw_d) is date and raw_d <= cutoff:
                _planned_pending_days.add(raw_d)
            elif isinstance(raw_d, str) and raw_d:
                try:
                    parsed_d = date.fromisoformat(raw_d)
                    if parsed_d <= cutoff:
                        _planned_pending_days.add(parsed_d)
                except ValueError:
                    pass
    _batch_dirty_pending_sessions: set[date] = set()
    for batch_item in batch_results or ():
        if not isinstance(batch_item, Mapping):
            continue
        for raw_d in batch_item.get("qfq_exdiv_marked_pending_sessions") or ():
            if type(raw_d) is date and raw_d <= cutoff:
                _batch_dirty_pending_sessions.add(raw_d)
            elif isinstance(raw_d, str) and raw_d:
                try:
                    parsed_d = date.fromisoformat(raw_d)
                    if parsed_d <= cutoff:
                        _batch_dirty_pending_sessions.add(parsed_d)
                except ValueError:
                    pass
    _dirty_exdiv_sessions = tuple(
        sorted(
            d
            for d, row in _pending_ledger_rows.items()
            if type(d) is date
            and d <= cutoff
            and int(row.get("actual_entity_count") or 0) > 0
            and (
                str(row.get("exdiv_check_status") or "") == "REBASE_REQUIRED"
                or (
                    str(row.get("exdiv_check_status") or "") == "PENDING"
                    and (
                        d in check_sessions
                        or d in _adjacent_next_sessions
                        or d in _planned_pending_days
                        or d in _batch_dirty_pending_sessions
                    )
                )
            )
        )
    )
    exdiv_scan_sessions = tuple(
        sorted(
            {
                *check_sessions,
                *_adjacent_next_sessions,
                *_dirty_exdiv_sessions,
                *_batch_dirty_pending_sessions,
            }
        )
    )
    prev_day: date | None = None
    if target_day in official_sessions:
        t_idx = official_sessions.index(target_day)
        if t_idx > 0:
            prev_day = official_sessions[t_idx - 1]

    # E03：必须在换基写事务失效 data_job_progress 前，只读捕获历史研究日已完成的原绑定 TDX 快照
    pre_inv_r03_bindings, pre_inv_r03_binding_errors = (
        _read_completed_r03_historical_snapshot_bindings(
            config,
            cutoff=cutoff,
            exclude_job_id=job_id,
        )
    )
    if isinstance(plan, dict):
        plan["_pre_exdiv_r03_bindings"] = pre_inv_r03_bindings
        plan["_pre_exdiv_r03_binding_errors"] = pre_inv_r03_binding_errors

    hist_raw_changed_syms = _collect_historical_raw_changed_symbols(
        batch_results, target_day=target_day
    )
    pure_events_for_refresh: dict[str, date] = {}

    def _on_rebased_in_tx(
        cursor: Any, rebase_tx_summary: Mapping[str, Any]
    ) -> dict[str, Any]:
        rebased_syms = tuple(rebase_tx_summary.get("symbols") or ())
        affected_dates = tuple(rebase_tx_summary.get("affected_sessions") or ())
        if not rebased_syms or not affected_dates:
            return {
                "deleted_by_table": {},
                "invalidated_tables": [],
                "invalidated_sessions": [],
                "recompute_sessions_by_table": {},
                "ex_dividend_targeted": False,
            }
        pure_events = rebase_tx_summary.get("pure_proportional_events_by_symbol") or {}
        rounding_syms = {
            str(s).strip().upper()
            for s in (rebase_tx_summary.get("rounding_compatible_symbols") or ())
            if s
        }
        non_pure_syms = tuple(rebase_tx_summary.get("non_proportional_symbols") or ())
        actual_changed_by_sym = (
            rebase_tx_summary.get("actual_changed_dates_by_symbol") or {}
        )
        non_strict_changed_by_sym = (
            rebase_tx_summary.get("non_strict_changed_dates_by_symbol") or {}
        )
        strict_breakpoints_by_sym = (
            rebase_tx_summary.get("strict_scale_breakpoints_by_symbol") or {}
        )
        strict_scaled_by_sym = (
            rebase_tx_summary.get("strict_scaled_changed_dates_by_symbol") or {}
        )
        aff_by_sym = rebase_tx_summary.get("affected_sessions_by_symbol") or {}

        # TASK-06 要求 7/8（R5 保守有效性策略）+ 分段精确零误差收敛：
        # 1) 全历史单一比例（仅 1 个事件边界）的 STRICT_PROPORTIONAL 股走原有全历史纯比例收敛；
        # 2) 多段各自严格但 k 不同（>=2 个边界）的 STRICT_PROPORTIONAL 股，以及早段舍入/非比例但
        #    近段经逐日五价实证严格零误差（e=0）的股，统一走分段精确零误差收敛：
        #    仅非严格日 ∪ 比例跳变边界日进入 non_pure_changed，严禁把旧分红边界设为全局 preserve_t0_before
        #    导致半年历史全量标脏，同时绝不放宽半 ULP 误差界。
        convergent_pure_events: dict[str, tuple[date, ...]] = {}
        multi_seg_strict_syms: set[str] = set()
        if isinstance(pure_events, Mapping):
            for raw_sym, raw_evs in pure_events.items():
                sym_u = str(raw_sym).strip().upper()
                if not sym_u:
                    continue
                evs = tuple(
                    sorted(
                        {d for d in (raw_evs or ()) if type(d) is date and d <= cutoff}
                    )
                )
                if not evs:
                    continue
                if len(evs) == 1:
                    merged_evs = set(convergent_pure_events.get(sym_u, ())) | set(evs)
                    convergent_pure_events[sym_u] = tuple(sorted(merged_evs))
                else:
                    multi_seg_strict_syms.add(sym_u)

        true_non_prop_syms = tuple(
            sorted(
                {
                    str(s).strip().upper()
                    for s in (*non_pure_syms, *rounding_syms, *multi_seg_strict_syms)
                    if str(s).strip()
                }
            )
        )
        for sym_u, evs in convergent_pure_events.items():
            if evs:
                prev_min = pure_events_for_refresh.get(sym_u)
                cur_min = min(evs)
                pure_events_for_refresh[sym_u] = (
                    cur_min if prev_min is None else min(prev_min, cur_min)
                )

        all_convergent_pure = bool(convergent_pure_events) and not true_non_prop_syms
        convergent_ev_days = [d for evs in convergent_pure_events.values() for d in evs]
        preserve_t0_before = (
            (min(convergent_ev_days) if convergent_ev_days else target_day)
            if all_convergent_pure
            else None
        )
        preserve_frozen_evidence_before = (
            min(convergent_ev_days)
            if convergent_ev_days
            else (target_day if true_non_prop_syms else None)
        )
        # 按分段零误差证据拆解非单段纯比例股的变化日：
        # - 具备已证严格零误差分段（e=0）且通过全部整股硬门禁（最新段严格 k=1、无 RAW/状态/量额/质量变化）的股：
        #   仅非严格日 ∪ 比例跳变边界日进入 non_pure_changed，严格零误差段内同侧缩放日进入 seg_strict_scaled_by_sym；
        # - 无严格分段证据的非纯比例股：保持全量实际变化日进入 non_pure_changed。
        seg_strict_scaled_by_sym: dict[str, tuple[date, ...]] = {}
        seg_strict_breakpoints_by_sym: dict[str, tuple[date, ...]] = {}
        non_strict_changed_by_sym_out: dict[str, tuple[date, ...]] = {}
        for sym_u, bp_raw in strict_breakpoints_by_sym.items():
            bps = tuple(
                sorted({d for d in (bp_raw or ()) if type(d) is date and d <= cutoff})
            )
            if bps:
                seg_strict_breakpoints_by_sym[str(sym_u).strip().upper()] = bps

        non_pure_changed_set: set[date] = set()
        for s in true_non_prop_syms:
            s_scaled = tuple(
                sorted(
                    {
                        d
                        for d in (strict_scaled_by_sym.get(s) or ())
                        if type(d) is date and d <= cutoff
                    }
                )
            )
            s_bps = seg_strict_breakpoints_by_sym.get(s, ())
            s_non_strict = tuple(
                sorted(
                    {
                        d
                        for d in (non_strict_changed_by_sym.get(s) or ())
                        if type(d) is date and d <= cutoff
                    }
                )
            )
            if s_scaled and s_bps:
                seg_strict_scaled_by_sym[s] = s_scaled
                if s_non_strict:
                    non_strict_changed_by_sym_out[s] = s_non_strict
                refresh_bound = max(
                    max(s_bps),
                    date.fromordinal(max(s_scaled).toordinal() + 1),
                )
                prev_rb = pure_events_for_refresh.get(s)
                pure_events_for_refresh[s] = (
                    refresh_bound if prev_rb is None else max(prev_rb, refresh_bound)
                )
                for d in (*s_non_strict, *s_bps):
                    non_pure_changed_set.add(d)
            else:
                s_all = tuple(
                    sorted(
                        {
                            d
                            for d in (
                                actual_changed_by_sym.get(s) or aff_by_sym.get(s) or ()
                            )
                            if type(d) is date and d <= cutoff
                        }
                    )
                )
                if s_all:
                    non_strict_changed_by_sym_out[s] = s_all
                    non_pure_changed_set.update(s_all)
        non_pure_changed = sorted(non_pure_changed_set)
        live_cb = (
            plan.get("_live_progress_callback") if isinstance(plan, Mapping) else None
        )
        if callable(live_cb):
            live_cb(
                {
                    "stage_code": "SOURCE_BAOSTOCK_PRICES",
                    "stage_label": "BaoStock股票日线价格",
                    "phase": "INVALIDATING_DOWNSTREAM",
                }
            )
        from stock_a.application.data_jobs import DataJobError
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError,
        )

        guard_days = (
            15
            if (isinstance(plan, Mapping) and plan.get("mode") == "MANUAL_DAILY")
            else None
        )
        confirmed_fp = (
            plan.get("_large_invalidation_fingerprint")
            if isinstance(plan, Mapping)
            and isinstance(plan.get("_large_invalidation_fingerprint"), str)
            else None
        )
        # 构造涨停专题精确 QFQ 变更键（绝不以全股票×全日期笛卡尔积扩大删除）：
        # - 单段严格纯比例股：
        #   1) limit_qfq_changed_keys_set：仅事件日 ev 及 >= ev 的实际变化日（保护 < ev 同侧纯比例收益）；
        #   2) limit_profile_qfq_changed_keys_set：< earliest_ev 侧真实改价日（N07：仅刷新 pre_highest_close20）；
        # - 分段严格零误差股：
        #   1) limit_qfq_changed_keys_set：非严格变化日 ∪ 比例跳变边界日（跨段与非严格精准重算）；
        #   2) limit_profile_qfq_changed_keys_set：严格零误差段内同侧缩放日（N07：仅刷新 pre_highest_close20）；
        # - 无严格分段证据的非纯比例股：该股全部实际变化日期。
        limit_qfq_changed_keys_set: set[tuple[str, date]] = set()
        limit_profile_qfq_changed_keys_set: set[tuple[str, date]] = set()
        for sym_u, evs in convergent_pure_events.items():
            if not evs:
                continue
            earliest_ev = min(evs)
            for ev_d in evs:
                limit_qfq_changed_keys_set.add((sym_u, ev_d))
            for ch_d in actual_changed_by_sym.get(sym_u) or ():
                if type(ch_d) is date:
                    if ch_d >= earliest_ev:
                        limit_qfq_changed_keys_set.add((sym_u, ch_d))
                    else:
                        limit_profile_qfq_changed_keys_set.add((sym_u, ch_d))
        for sym_u in true_non_prop_syms:
            if sym_u in seg_strict_scaled_by_sym:
                for ch_d in (
                    *(non_strict_changed_by_sym_out.get(sym_u) or ()),
                    *(seg_strict_breakpoints_by_sym.get(sym_u) or ()),
                ):
                    if type(ch_d) is date:
                        limit_qfq_changed_keys_set.add((sym_u, ch_d))
                for ch_d in seg_strict_scaled_by_sym.get(sym_u) or ():
                    if type(ch_d) is date:
                        limit_profile_qfq_changed_keys_set.add((sym_u, ch_d))
            else:
                for ch_d in (
                    actual_changed_by_sym.get(sym_u) or aff_by_sym.get(sym_u) or ()
                ):
                    if type(ch_d) is date:
                        limit_qfq_changed_keys_set.add((sym_u, ch_d))
        prior_hist = (
            set(plan.get("_cumulative_invalidation_deleted_hist_sessions") or ())
            if isinstance(plan, Mapping)
            else set()
        )
        pure_early_changed_by_sym: dict[str, tuple[date, ...]] = {}
        for sym_u, evs in convergent_pure_events.items():
            if not evs:
                continue
            earliest_ev = min(evs)
            sym_early = sorted(
                {
                    d
                    for d in (
                        actual_changed_by_sym.get(sym_u) or aff_by_sym.get(sym_u) or ()
                    )
                    if type(d) is date and d < earliest_ev
                }
            )
            if sym_early:
                pure_early_changed_by_sym[sym_u] = tuple(sym_early)
        try:
            return data_job_pg.invalidate_derived_for_raw_price_changes_in_cursor(
                cursor,
                changed_sessions=affected_dates,
                raw_changed_sessions=(),
                changed_symbols=rebased_syms,
                cutoff=cutoff,
                current_job_id=job_id,
                preserve_frozen_t0_before=preserve_t0_before,
                preserve_frozen_evidence_before=preserve_frozen_evidence_before,
                pure_proportional_ex_div_events_by_symbol=convergent_pure_events,
                pure_proportional_actual_changed_dates_by_symbol=pure_early_changed_by_sym
                or None,
                segment_strict_scaled_dates_by_symbol=seg_strict_scaled_by_sym or None,
                segment_strict_breakpoints_by_symbol=seg_strict_breakpoints_by_sym
                or None,
                non_strict_changed_sessions_by_symbol=non_strict_changed_by_sym_out
                or None,
                non_proportional_symbols=true_non_prop_syms,
                true_non_proportional_symbols=true_non_prop_syms or None,
                non_proportional_changed_sessions=non_pure_changed or None,
                max_unconfirmed_invalidation_days=guard_days,
                confirmed_invalidation_fingerprint=confirmed_fp,
                prior_deleted_sessions=prior_hist or None,
                limit_qfq_changed_keys=sorted(limit_qfq_changed_keys_set) or None,
                limit_profile_qfq_changed_keys=sorted(
                    limit_profile_qfq_changed_keys_set
                )
                or None,
            )
        except LargeInvalidationConfirmationRequiredError as guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(guard_err),
                status=409,
            ) from guard_err

    ex_div_backfill = backfill_ex_dividend_qfq_history(
        config,
        target_session=target_day,
        prev_session=prev_day,
        cutoff=cutoff,
        target_sessions=exdiv_scan_sessions,
        official_sessions=official_sessions,
        transport=plan.get("_baostock_transport"),
        enforce_quota=True,
        raw_changed_symbols=hist_raw_changed_syms,
        on_rebased_in_tx=_on_rebased_in_tx,
        sdk_loader=plan.get("_baostock_sdk_loader")
        if isinstance(plan, Mapping)
        else None,
        known_factor_series_by_symbol=(
            plan.get("_resolved_factor_series_by_symbol")
            if isinstance(plan, Mapping)
            else None
        ),
        official_ex_dividend_symbols=(
            plan.get("_resolved_official_exdiv_symbols")
            if isinstance(plan, Mapping)
            else None
        ),
        official_ex_dividend_events_by_symbol=(
            plan.get("_resolved_official_exdiv_events_by_symbol")
            if isinstance(plan, Mapping)
            else None
        ),
    )

    status = str(ex_div_backfill.get("status") or "")
    # S01-5：仅累加实际物理删除的历史日（不把非破坏性台账 STALE 日计入累计物理删除熔断）。
    tx_inv_report = ex_div_backfill.get("in_tx_invalidation_report")
    if (
        status in {"BACKFILLED", "PARTIAL_BACKFILLED"}
        and isinstance(tx_inv_report, Mapping)
        and isinstance(plan, dict)
    ):
        inv_days = tx_inv_report.get("actual_deleted_historical_sessions") or ()
        if inv_days:
            acc_hist = plan.setdefault(
                "_cumulative_invalidation_deleted_hist_sessions", set()
            )
            for s_item in inv_days:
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
    if ex_div_backfill.get("symbols"):
        # S04-P0/P1：来源阶段仅完成合法 RAW/QFQ 写入、同事务标脏与价格目录/除权连续性复核，
        # 彻底与派生画像刷新解耦；派生画像刷新、漂移失效与动态登记统一在来源独立提交完成后的
        # 业务阶段执行，确保任何画像/派生异常绝不反污已合法提交的 BAOSTOCK_PRICES 来源状态。
        data_job_pg.clear_watermark_caches()
        if pure_events_for_refresh and isinstance(ex_div_backfill, dict):
            ex_div_backfill["pure_events_for_profile_refresh"] = {
                sym_u: ev_d.isoformat()
                for sym_u, ev_d in sorted(pure_events_for_refresh.items())
            }
        final_px_check = _check_baostock_prices_window_complete(
            config, sessions=check_sessions, cutoff=cutoff
        )
        resolved_target_capture = (
            final_px_check.get("target_capture_id") or resolved_target_capture
        )

    def _build_post_verify_sessions(
        extra_dirty_days: Sequence[date] = (),
    ) -> tuple[date, ...]:
        """S18 P1-2：收敛本轮精确复核日期集（本轮目标日 ∪ 本轮标脏/待检且双坐标已 COMPLETE 的后继/受影响日）。

        严格遵守授权 cutoff，绝不扫描无关已 CLEAN 历史日，也不把尚未采完整的外部历史日误卷入阻断或强标 CLEAN。
        """
        from stock_a.storage.postgres import completeness_ledger as _post_ledger

        base_set = {d for d in sessions if type(d) is date and d <= cutoff}
        extra_candidates = {
            d
            for d in (
                *_batch_dirty_pending_sessions,
                *(d for d in extra_dirty_days if type(d) is date and d <= cutoff),
                *(
                    d
                    for d in exdiv_scan_sessions
                    if type(d) is date
                    and d <= cutoff
                    and str(
                        _pending_ledger_rows.get(d, {}).get("exdiv_check_status") or ""
                    )
                    != "CLEAN"
                ),
            )
            if d not in base_set
        }
        if not extra_candidates:
            return tuple(sorted(base_set))
        cand_sorted = sorted(extra_candidates)
        raw_ledger = _post_ledger.read_source_session_completeness(
            config, source_domain="BAOSTOCK_RAW", sessions=cand_sorted
        )
        qfq_ledger = _post_ledger.read_source_session_completeness(
            config, source_domain="BAOSTOCK_QFQ", sessions=cand_sorted
        )
        verifiable_extra = {
            d
            for d in cand_sorted
            if raw_ledger.get(d, {}).get("completeness_status") == "COMPLETE"
            and raw_ledger.get(d, {}).get("input_through_session") is not None
            and qfq_ledger.get(d, {}).get("completeness_status") == "COMPLETE"
            and qfq_ledger.get(d, {}).get("input_through_session") is not None
            and str(qfq_ledger.get(d, {}).get("exdiv_check_status") or "") != "CLEAN"
        }
        return tuple(sorted(base_set | verifiable_extra))

    # E05 + TASK-02：显式分流无换基需求、完整成功、部分失败、整批失败与换基后窗口/除权状态复核未通过
    if status == "NO_EX_DIVIDEND_SYMBOLS":
        from stock_a.storage.postgres import completeness_ledger

        verify_res = completeness_ledger.verify_and_mark_qfq_exdiv_sessions(
            config,
            target_sessions=_build_post_verify_sessions(),
            job_id=job_id,
            cutoff=cutoff,
        )
        ex_div_backfill["post_verify_exdiv_status"] = verify_res
        if verify_res.get("rebase_required_sessions"):
            return (
                ex_div_backfill,
                final_px_check,
                resolved_target_capture,
                "EX_DIVIDEND_POST_VERIFY_REBASE_REQUIRED",
                (
                    "除权复核仍检出未对齐断口日："
                    + ",".join(verify_res["rebase_required_sessions"])
                ),
            )
        if verify_res.get("pending_sessions"):
            return (
                ex_div_backfill,
                final_px_check,
                resolved_target_capture,
                "EX_DIVIDEND_POST_VERIFY_PENDING",
                (
                    "除权复核存在缺必要输入或覆盖未完整日，拒绝宣称完整："
                    + ",".join(verify_res["pending_sessions"])
                ),
            )
        return ex_div_backfill, final_px_check, resolved_target_capture, None, None

    if status == "PARTIAL_BACKFILLED":
        from stock_a.storage.postgres import completeness_ledger

        verify_res = completeness_ledger.verify_and_mark_qfq_exdiv_sessions(
            config,
            target_sessions=_build_post_verify_sessions(),
            job_id=job_id,
            cutoff=cutoff,
        )
        ex_div_backfill["post_verify_exdiv_status"] = verify_res
        failed_map = ex_div_backfill.get("failed_symbols") or {}
        sample = "; ".join(f"{k}:{v}" for k, v in list(failed_map.items())[:5])
        return (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            "EX_DIVIDEND_QFQ_PARTIAL_FAILED",
            (
                f"除权换基部分失败（成功 {len(ex_div_backfill.get('symbols') or ())} 股，"
                f"失败 {len(failed_map)} 股：{sample}）；已成功股票已独立提交，未对齐股票阻断依赖研究。"
            ),
        )

    if status != "BACKFILLED":
        failed_map = ex_div_backfill.get("failed_symbols") or {}
        sample = "; ".join(f"{k}:{v}" for k, v in list(failed_map.items())[:5])
        return (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            "EX_DIVIDEND_QFQ_BACKFILL_FAILED",
            f"除权换基未完成（status={status}，失败={sample or '无详情'}），历史未被覆盖。",
        )

    if not final_px_check.get("complete"):
        reasons = "; ".join(
            str(r) for r in (final_px_check.get("incomplete_reasons") or ())
        )
        return (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            "EX_DIVIDEND_QFQ_POST_REBASE_WINDOW_INCOMPLETE",
            f"除权换基后双坐标价格窗口复核未通过：{reasons or '存在覆盖不完整或捕获冲突'}。",
        )

    from stock_a.storage.postgres import completeness_ledger

    # S17/S18：换基写入时已将受影响历史日及跨停牌后继有效 Bar 日标为 EXDIV_REBASE_WRITTEN(PENDING)，
    # 换基完成后必须同步复核这些受影响日及本轮标脏后继日并闭环标回 CLEAN，避免后续重复日更误扫历史 PENDING 日。
    rebased_affected_days: list[date] = []
    for raw_d in (
        *(ex_div_backfill.get("affected_sessions") or ()),
        *(ex_div_backfill.get("exdiv_marked_pending_sessions") or ()),
    ):
        if type(raw_d) is date and raw_d <= cutoff:
            rebased_affected_days.append(raw_d)
        elif isinstance(raw_d, str) and raw_d:
            try:
                parsed_d = date.fromisoformat(raw_d)
                if parsed_d <= cutoff:
                    rebased_affected_days.append(parsed_d)
            except ValueError:
                pass
    post_verify_sessions = _build_post_verify_sessions(rebased_affected_days)
    verify_res = completeness_ledger.verify_and_mark_qfq_exdiv_sessions(
        config, target_sessions=post_verify_sessions, job_id=job_id, cutoff=cutoff
    )
    ex_div_backfill["post_verify_exdiv_status"] = verify_res
    if verify_res.get("rebase_required_sessions"):
        return (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            "EX_DIVIDEND_POST_VERIFY_REBASE_REQUIRED",
            (
                "除权换基后复核仍检出需换基日期："
                + ",".join(verify_res["rebase_required_sessions"])
            ),
        )
    if verify_res.get("pending_sessions"):
        return (
            ex_div_backfill,
            final_px_check,
            resolved_target_capture,
            "EX_DIVIDEND_POST_VERIFY_PENDING",
            (
                "除权换基后复核仍有待检/缺输入日期，拒绝宣称完整："
                + ",".join(verify_res["pending_sessions"])
            ),
        )
    return ex_div_backfill, final_px_check, resolved_target_capture, None, None


def execute_pending_exdiv_rebase_on_complete_prices(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: dict[str, Any],
    scan_sessions: Sequence[date],
    official_sessions: Sequence[date],
    cutoff: date,
    px_check: dict[str, Any] | None,
    progress_callback: Any | None = None,
    begin_callback: Any | None = None,
) -> dict[str, Any]:
    """C02/F01：双坐标价格目录已完整但存在或可能存在未对齐除权股时，先执行换基核验/定向重试再返回。

    无未对齐股时直接返回 ALREADY_COMPLETE（零外采当天 RAW/QFQ）；
    有未对齐股时仅定向重试未对齐股票，按普通来源进度回调签名经 _record_verified_unit 独立读回核验后才更新状态。
    """
    from stock_a.application.data_jobs import _check_baostock_prices_window_complete

    if px_check is None:
        px_check = {
            "complete": True,
            "window_status": "NO_PRICE_SESSION_REQUIRED",
            "endpoint_capture_ids_by_session_coordinate": {
                "RAW_UNADJUSTED": {},
                "FORWARD_ADJUSTED": {},
            },
            "endpoint_capture_ids_by_session": {},
            "price_capture_inputs": [],
            "target_capture_id": None,
        }

    target_cap = px_check.get("target_capture_id")
    if isinstance(plan, dict) and target_cap is not None:
        plan["_paired_source_capture_id"] = target_cap

    effective_sessions = tuple(
        sorted({d for d in scan_sessions if type(d) is date and d <= cutoff})
    )
    should_check_exdiv = False
    if effective_sessions:
        if plan.get("mode") == "MANUAL_DAILY" or bool(
            plan.get("_pending_exdiv_rebase_only")
        ):
            should_check_exdiv = True
        else:
            pending_days, _ = detect_pending_exdiv_sessions_for_scope(
                config, sessions=effective_sessions
            )
            should_check_exdiv = bool(pending_days)
    if not should_check_exdiv:
        return {
            "status": "ALREADY_COMPLETE",
            "skipped_no_change": True,
            "source_capture_id": target_cap,
            "price_window_state": px_check,
        }

    # F01：待补除权日早于当前已授权合法最新会话时，锚定到已完整覆盖的最新合法会话（<=cutoff），
    # 避免机械将旧断口日当作最新坐标锚导致后续已存会话脱节，同时绝不新采未授权会话。
    anchor_target_day = effective_sessions[-1]
    raw_hist_dates = sorted(
        {
            date.fromisoformat(s) if isinstance(s, str) else s
            for s in (plan.get("raw_history_sessions") or ())
            if (isinstance(s, str) and s) or type(s) is date
        }
    )
    raw_hist_dates = [d for d in raw_hist_dates if type(d) is date and d <= cutoff]
    if raw_hist_dates and raw_hist_dates[-1] > anchor_target_day:
        cand_anchor = raw_hist_dates[-1]
        cand_check = _check_baostock_prices_window_complete(
            config, sessions=(cand_anchor,), cutoff=cutoff
        )
        if cand_check.get("complete"):
            anchor_target_day = cand_anchor

    pending_units = [
        u
        for u in plan.get("stage_units", ())
        if u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
        and u.get("status") == "NOT_STARTED"
    ]
    if pending_units and begin_callback is not None:
        begin_callback(job_id=job_id, units=pending_units)

    (
        ex_div_backfill,
        updated_px_check,
        updated_cap,
        ex_div_failure_code,
        ex_div_failure_detail,
    ) = run_ex_dividend_rebase_in_source_stage(
        config=config,
        job_id=job_id,
        plan=plan,
        sessions=effective_sessions,
        official_sessions=official_sessions,
        cutoff=cutoff,
        batch_results=(),
        final_px_check=dict(px_check),
        resolved_target_capture=target_cap,
        anchor_target_session=anchor_target_day,
    )
    if isinstance(plan, dict):
        if updated_cap is not None:
            plan["_paired_source_capture_id"] = updated_cap
        if ex_div_backfill is not None:
            plan["_ex_dividend_qfq_backfill"] = ex_div_backfill
    if ex_div_failure_code is not None:
        return {
            "status": "INCOMPLETE",
            "source_capture_id": updated_cap,
            "price_window_state": updated_px_check,
            "ex_dividend_qfq_backfill": ex_div_backfill,
            "reason_code": ex_div_failure_code,
            "reason_detail": ex_div_failure_detail,
        }
    rebased_done = bool(ex_div_backfill and ex_div_backfill.get("symbols"))
    if pending_units:
        ep_by_sess = updated_px_check.get("endpoint_capture_ids_by_session", {})
        ep_raw_by_sess = updated_px_check.get(
            "endpoint_capture_ids_by_session_coordinate", {}
        ).get("RAW_UNADJUSTED", {})
        day_complete_map = updated_px_check.get("session_complete_by_day", {})
        row_cnt_by_sess = updated_px_check.get("session_row_count_by_day", {})
        updated_by_sess = (
            ex_div_backfill.get("updated_rows_by_session")
            if isinstance(ex_div_backfill, Mapping)
            and isinstance(ex_div_backfill.get("updated_rows_by_session"), Mapping)
            else {}
        )
        for unit in pending_units:
            sess = unit.get("target_session")
            if not isinstance(sess, date):
                continue
            sess_iso = sess.isoformat()
            day_capture_id = (
                ep_by_sess.get(sess_iso) or ep_raw_by_sess.get(sess_iso) or updated_cap
            )
            if (
                day_complete_map.get(sess_iso) is not True
                or not isinstance(day_capture_id, int)
                or day_capture_id <= 0
            ):
                return {
                    "status": "INCOMPLETE",
                    "source_capture_id": updated_cap,
                    "price_window_state": updated_px_check,
                    "ex_dividend_qfq_backfill": ex_div_backfill,
                    "reason_code": "EX_DIVIDEND_QFQ_POST_REBASE_WINDOW_INCOMPLETE",
                    "reason_detail": f"会话 {sess_iso} 除权换基后双坐标目录复核未闭合或缺少捕获标识，拒绝登记完成。",
                }
            expected_rows = int(row_cnt_by_sess.get(sess_iso, 0))
            updated_count_for_session = (
                int(updated_by_sess.get(sess_iso, 0)) if rebased_done else 0
            )
            is_no_change = updated_count_for_session == 0
            if progress_callback is not None:
                progress_callback(
                    job_id=job_id,
                    stage_code="SOURCE_BAOSTOCK_PRICES",
                    target_session=sess,
                    business_table=str(
                        unit.get("business_table") or "stock.source_raw_daily"
                    ),
                    source_capture_id=int(day_capture_id),
                    profile_history_session_count=None,
                    d1_history_session_count=None,
                    expected_rows=expected_rows,
                    inserted_rows=0,
                    updated_rows=updated_count_for_session,
                    quality_status="COMPLETE_RAW_AND_QFQ_REQUESTS",
                    no_change=is_no_change,
                    producer_version="STOCK_A_BAOSTOCK_SOURCE_CAPTURE_R2",
                )
            # 仅在 _record_verified_unit 独立读回与落盘核验通过后才解除 pending
            unit["status"] = "NO_CHANGE" if is_no_change else "COMPLETED"
    if rebased_done:
        return {
            "status": "COMPLETED",
            "skipped_no_change": False,
            "source_capture_id": updated_cap,
            "price_window_state": updated_px_check,
            "ex_dividend_qfq_backfill": ex_div_backfill,
        }
    return {
        "status": "ALREADY_COMPLETE",
        "skipped_no_change": True,
        "source_capture_id": updated_cap,
        "price_window_state": updated_px_check,
        "ex_dividend_qfq_backfill": ex_div_backfill,
    }


def register_ex_dividend_dynamic_recompute_units(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: dict[str, Any],
    base_modules: set[str],
    research_modules: set[str],
) -> None:
    """将除权换基同事务已产出的失效报告动态登记到 plan 与 PG 进度表（独立于来源阶段）。

    C02：严禁在事务外作为正常旁路再次执行非原子派生失效；缺失同事务报告时显式抛错阻断。
    """
    from stock_a.application.data_jobs import (
        DataJobError,
        _read_completed_r03_historical_snapshot_bindings,
    )

    ex_div_info = plan.get("_ex_dividend_qfq_backfill")
    if not isinstance(ex_div_info, Mapping) or not ex_div_info.get("symbols"):
        return

    affected_dates = [
        date.fromisoformat(s)
        for s in (ex_div_info.get("affected_sessions") or ())
        if isinstance(s, str)
    ]
    if not affected_dates:
        return

    cutoff_d_ex = date.fromisoformat(plan["research_cutoff"])
    pre_inv_r03_bindings = plan.get("_pre_exdiv_r03_bindings")
    pre_inv_r03_binding_errors = plan.get("_pre_exdiv_r03_binding_errors")
    if not isinstance(pre_inv_r03_bindings, Mapping):
        pre_inv_r03_bindings, pre_inv_r03_binding_errors = (
            _read_completed_r03_historical_snapshot_bindings(
                config,
                cutoff=cutoff_d_ex,
                exclude_job_id=job_id,
            )
        )

    ex_inv_report = ex_div_info.get("in_tx_invalidation_report")
    if not isinstance(ex_inv_report, Mapping):
        raise DataJobError(
            "EX_DIVIDEND_IN_TX_INVALIDATION_MISSING",
            "除权换基缺少同事务派生失效报告，拒绝走事务外非原子补失效旁路。",
            status=409,
        )

    plan["_ex_dividend_invalidation_report"] = ex_inv_report
    plan["_ex_dividend_preserve_frozen_t0_before"] = ex_inv_report.get(
        "preserve_frozen_t0_before"
    )
    plan["_ex_dividend_preserve_frozen_evidence_before"] = ex_inv_report.get(
        "preserve_frozen_evidence_before"
    )
    recompute_by_tbl = ex_inv_report.get("recompute_sessions_by_table")
    if isinstance(recompute_by_tbl, Mapping) and recompute_by_tbl:
        _register_invalidation_recompute_to_plan(
            config,
            job_id=job_id,
            plan=plan,
            cutoff=cutoff_d_ex,
            recompute_sessions_by_table=recompute_by_tbl,
            base_modules=base_modules,
            research_modules=research_modules,
            pre_inv_r03_bindings=pre_inv_r03_bindings,
            pre_inv_r03_binding_errors=pre_inv_r03_binding_errors,
        )


def resolve_r03_upstream_cascade_preserve_bounds(
    cursor: Any,
    *,
    plan: Mapping[str, Any],
    from_session: date,
    cutoff: date,
) -> tuple[date | None, date | None]:
    """解析上游重算触发 R03 级联失效时的双分离边界 (preserve_frozen_t0_before, preserve_frozen_evidence_before)。

    G03：
    - preserve_frozen_t0_before：仅在全批严格纯比例换基时有值，混合批次必须保持 None，
      绝不因统一截断遗漏非比例真实修订旧日期的 R03 日事实/日状态重算；
    - preserve_frozen_evidence_before：保护早于事件日的冻结 R03 Episode 与固定轮动篮子成员；
      优先读取本任务 plan 中的分离边界；若异常中断后在普通 FILL_MISSING 中无进程内旧 plan，
      则直接依据 PG 既有已提交 BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1 捕获事实判定，零新表/账本依赖。
    """

    def _parse_opt_date(raw: Any) -> date | None:
        if type(raw) is date:
            return raw
        if isinstance(raw, str) and raw.strip():
            return date.fromisoformat(raw.strip())
        return None

    preserve_t0 = _parse_opt_date(plan.get("_ex_dividend_preserve_frozen_t0_before"))
    preserve_ev = _parse_opt_date(
        plan.get("_ex_dividend_preserve_frozen_evidence_before")
    )
    if preserve_ev is None:
        if preserve_t0 is not None:
            preserve_ev = preserve_t0
        elif str(plan.get("mode") or "") in {"MANUAL_DAILY", "FILL_MISSING"}:
            # 仅当 from_session 的有效 QFQ 行情确实关联该除权换基捕获，且存在未闭合的
            # 换基保留 Episode 或 UPSTREAM_SOURCE_CHANGED 业务缺口时才推断边界，
            # 严禁因历史上已完结的无关换基捕获误冻结后续普通补缺。
            cursor.execute(
                """SELECT MIN(COALESCE(c.target_session, c.range_end_session))
                   FROM stock.source_captures c
                   WHERE c.parser_contract = 'BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'
                     AND c.unit_contract_version IS NOT NULL
                     AND c.unit_contract_version <> ''
                     AND COALESCE(c.target_session, c.range_end_session) > %s
                     AND COALESCE(c.target_session, c.range_end_session) <= %s
                     AND EXISTS (
                         SELECT 1
                         FROM stock.source_raw_daily b
                         WHERE b.session_date = %s
                           AND b.qfq_source_capture_id = c.capture_id
                     )
                     AND (
                         EXISTS (
                             SELECT 1
                             FROM stock.r03_sector_rotation_episodes e
                             WHERE e.t0_session >= %s
                               AND e.t0_session < COALESCE(c.target_session, c.range_end_session)
                               AND NOT EXISTS (
                                   SELECT 1
                                   FROM stock.r03_sector_rotation_day_states s
                                   WHERE s.episode_id = e.id
                               )
                         )
                         OR EXISTS (
                             SELECT 1
                             FROM stock.data_job_progress p
                             WHERE p.target_session = %s
                               AND p.business_table IN (
                                   'stock.source_symbol_price_profiles',
                                   'stock.source_cross_section_day_facts',
                                   'stock.r03_sector_rotation_day_states',
                                   'stock.r03_sector_rotation_episodes'
                               )
                               AND p.error_code = 'UPSTREAM_SOURCE_CHANGED'
                               AND p.status IN ('NOT_COMPUTED', 'INCOMPLETE')
                               AND NOT EXISTS (
                                   SELECT 1
                                   FROM stock.data_job_progress p2
                                   WHERE p2.target_session = p.target_session
                                     AND p2.business_table = p.business_table
                                     AND p2.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                                     AND p2.completed_at IS NOT NULL
                                     AND COALESCE(p2.updated_at, p2.completed_at)
                                         >= COALESCE(p.updated_at, p.started_at)
                               )
                         )
                     )""",
                (from_session, cutoff, from_session, from_session, from_session),
            )
            row = cursor.fetchone()
            if row and type(row[0]) is date:
                preserve_ev = row[0]
    return preserve_t0, preserve_ev


def find_raw_price_limit_gap_sessions(
    config: Mapping[str, Any],
    *,
    session_isos: Sequence[str] | set[str],
    research_cutoff: date | None = None,
) -> tuple[set[str], set[str]]:
    """批量独立核验给定日期集上的权威 RAW3 证券总体 vs 限价/连板事实表键集同构性（E09/C04/F03）。

    - 复用 price_limits.verify_authoritative_raw3_universe_in_cursor 严格核验权威逐日名录完成进度与
      RAW3 请求闭合，严禁以 max(capture_id) 或非空名录自证；
    - 缺权威名录或权威总体存在未闭合 RAW3 时均标记为缺口，绝不假报完成；
    - 纯 QFQ 缺口或纯比例换基不触发 RAW 缺口，真正新增历史股仍精准触发补缺。
    """
    from stock_a.storage.postgres import source_raw
    from stock_a.storage.postgres.price_limits import (
        verify_authoritative_raw3_universe_in_cursor,
    )

    target_dates = sorted(
        {date.fromisoformat(s) if isinstance(s, str) else s for s in session_isos if s}
    )
    if not target_dates:
        return set(), set()
    eff_cutoff = research_cutoff if type(research_cutoff) is date else max(target_dates)

    pl_gap_days: set[str] = set()
    streak_gap_days: set[str] = set()
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        # TASK-07：优先消费第一层 BAOSTOCK_RAW 与第二层 PRICE_LIMITS/LIMIT_UP_LADDER 台账；
        # STALE / INCOMPLETE 直接判缺口不回退读旧物理表，已双端 COMPLETE 直接跳过大表扫描。
        from stock_a.storage.postgres import completeness_ledger

        raw_ledger = completeness_ledger.read_source_session_completeness_in_cursor(
            cursor, source_domain="BAOSTOCK_RAW", sessions=target_dates
        )
        pl_ledger = completeness_ledger.read_module_session_completeness_in_cursor(
            cursor,
            module_code="PRICE_LIMITS",
            sessions=target_dates,
            scope_key="DEFAULT",
        )
        st_ledger = completeness_ledger.read_module_session_completeness_in_cursor(
            cursor,
            module_code="LIMIT_UP_LADDER",
            sessions=target_dates,
            scope_key="DEFAULT",
        )
        fallback_dates: list[date] = []
        for d in target_dates:
            d_iso = d.isoformat()
            raw_rec = raw_ledger.get(d)
            pl_rec = pl_ledger.get(("DEFAULT", d))
            st_rec = st_ledger.get(("DEFAULT", d))
            if (
                raw_rec is not None
                and raw_rec["expected_entity_count"] is not None
                and (
                    raw_rec["completeness_status"] != "COMPLETE"
                    or raw_rec["input_through_session"] is None
                    or raw_rec["input_through_session"] > eff_cutoff
                )
            ):
                pl_gap_days.add(d_iso)
                streak_gap_days.add(d_iso)
                continue
            pl_resolved = False
            st_resolved = False
            if (
                raw_rec is not None
                and raw_rec["completeness_status"] == "COMPLETE"
                and raw_rec["input_through_session"] is not None
            ):
                if pl_rec is not None:
                    pl_resolved = True
                    if pl_rec.get("completeness_status") != "COMPLETE":
                        pl_gap_days.add(d_iso)
                if st_rec is not None:
                    st_resolved = True
                    if st_rec.get("completeness_status") != "COMPLETE":
                        streak_gap_days.add(d_iso)
            if not (pl_resolved and st_resolved):
                fallback_dates.append(d)

        if not fallback_dates:
            return pl_gap_days, streak_gap_days

        univ_by_day = verify_authoritative_raw3_universe_in_cursor(
            cursor,
            target_sessions=fallback_dates,
            research_cutoff=eff_cutoff,
        )
        pl_syms_by_day: dict[date, set[str]] = {d: set() for d in fallback_dates}
        cursor.execute(
            """SELECT target_session, source_symbol
               FROM stock.source_price_limit_day_facts
               WHERE target_session = ANY(%s::date[])""",
            (fallback_dates,),
        )
        for sess_d, sym in cursor.fetchall():
            if sess_d in pl_syms_by_day and sym:
                pl_syms_by_day[sess_d].add(str(sym))

        st_syms_by_day: dict[date, set[str]] = {d: set() for d in fallback_dates}
        cursor.execute(
            """SELECT target_session, source_symbol
               FROM stock.source_limit_up_streak_day_facts
               WHERE target_session = ANY(%s::date[])""",
            (fallback_dates,),
        )
        for sess_d, sym in cursor.fetchall():
            if sess_d in st_syms_by_day and sym:
                st_syms_by_day[sess_d].add(str(sym))

        for d in fallback_dates:
            d_iso = d.isoformat()
            u = univ_by_day[d]
            verified_raw = u["verified_raw_symbols"]
            if (
                not u["raw_universe_complete"]
                or not verified_raw
                or verified_raw != u["stored_raw_symbols"]
            ):
                pl_gap_days.add(d_iso)
                streak_gap_days.add(d_iso)
                continue
            if pl_syms_by_day[d] != verified_raw:
                pl_gap_days.add(d_iso)
            if st_syms_by_day[d] != verified_raw:
                streak_gap_days.add(d_iso)
    return pl_gap_days, streak_gap_days


_REUSABLE_STAGE_TO_MOD_MAP: dict[str, str] = {
    "CORE_PROFILE": "CORE_PROFILE",
    "CROSS_SECTION": "CROSS_SECTION",
    "PRICE_LIMITS": "PRICE_LIMITS",
    "LIMIT_UP_LADDER": "LIMIT_UP_LADDER",
    "MARKET_BREADTH": "MARKET_BREADTH",
    "MARKET_PARTICIPATION": "MARKET_PARTICIPATION",
    "FOCUS_FORMAL": "FOCUS_FORMAL",
    "FOCUS_RESEARCH_CONTEXT": "FOCUS_RESEARCH_CONTEXT",
}


def mark_completed_history_units_no_change(
    units: list[dict[str, Any]],
    *,
    operation: str,
    source_will_fill_prices: bool,
    fillable_price_sessions: set[str],
    replace_known_incomplete_observation_successors: bool,
    module_completed_fn: Any,
    auto_daily_scope: Mapping[str, Any] | None = None,
) -> None:
    """在 FILL_MISSING 模式下对不受本次新采集影响且已完成的历史业务单元标为 NO_CHANGE。

    修复盘后新增 1 天（如 12-07 -> 12-08）时因 source_will_fill_prices=True 一刀切跳过
    历史已完成日复用的缺陷；同时在自动日更模式下严守 _compute_auto_daily_scope 明确排入
    重算的日期（如 R03/市场环境依赖级联或 FEP 强制补缺），绝不误改回 NO_CHANGE。
    """
    if operation != "FILL_MISSING" or replace_known_incomplete_observation_successors:
        return
    earliest_fillable = (
        min(fillable_price_sessions)
        if (source_will_fill_prices and fillable_price_sessions)
        else None
    )
    forced_map = (
        auto_daily_scope.get("fep_upstream_recompute_by_module")
        if isinstance(auto_daily_scope, Mapping)
        else None
    ) or {}
    auto_sched_map = (
        auto_daily_scope.get("module_sessions")
        if isinstance(auto_daily_scope, Mapping)
        else None
    ) or {}
    for unit in units:
        if unit.get("status") != "NOT_STARTED":
            continue
        target_sess = unit.get("target_session")
        if not isinstance(target_sess, date):
            continue
        day_iso = target_sess.isoformat()
        if earliest_fillable is not None and day_iso >= earliest_fillable:
            continue
        stage = str(unit["stage_code"])
        tbl = str(unit["business_table"])
        if stage in _REUSABLE_STAGE_TO_MOD_MAP:
            state_key = _REUSABLE_STAGE_TO_MOD_MAP[stage]
        elif stage == "STATIC_RESEARCH":
            state_key = "SEED" if tbl == "stock.source_pool_seed_day_facts" else "D0"
        elif stage == "D0_D1":
            state_key = (
                "D1"
                if tbl
                in {
                    "stock.source_d1_structure_day_facts",
                    "stock.source_d1_material_anchor_day_facts",
                    "stock.source_d1_anchor_day_observations",
                }
                else "D0"
            )
        else:
            continue
        if day_iso in (forced_map.get(state_key) or ()) or day_iso in (
            auto_sched_map.get(state_key) or ()
        ):
            continue
        if module_completed_fn(state_key, target_sess):
            unit["status"] = "NO_CHANGE"


_DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD: dict[str, tuple[str, str, str]] = {
    "stock.limit_research_event": (
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_research_coverage_day": (
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_research_coverage_board_day": (
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_RESEARCH_EVENTS",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_tracking_day": (
        "LIMIT_RESEARCH_DAY",
        "LIMIT_RESEARCH_DAY",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_event_observation": (
        "LIMIT_RESEARCH_DAY",
        "LIMIT_RESEARCH_DAY",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_stock_day": (
        "LIMIT_RESEARCH_DAY",
        "LIMIT_RESEARCH_DAY",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_stock_board_change": (
        "LIMIT_RESEARCH_DAY",
        "LIMIT_RESEARCH_DAY",
        "LIMIT_SPECIALTY",
    ),
    "stock.limit_research_outcome": (
        "LIMIT_RESEARCH_OUTCOME",
        "LIMIT_RESEARCH_OUTCOME",
        "LIMIT_SPECIALTY",
    ),
    "stock.source_price_limit_day_facts": ("PRICE_LIMITS", "PRICE_LIMITS", "BASE"),
    "stock.source_limit_up_streak_day_facts": (
        "LIMIT_UP_LADDER",
        "LIMIT_UP_LADDER",
        "BASE",
    ),
    "stock.source_symbol_price_profiles": ("CORE_PROFILE", "CORE_PROFILE", "BASE"),
    "stock.source_cross_section_day_facts": ("CROSS_SECTION", "CROSS_SECTION", "BASE"),
    "stock.source_cross_section_endpoints": ("CROSS_SECTION", "CROSS_SECTION", "BASE"),
    "stock.source_market_breadth_days": ("MARKET_BREADTH", "MARKET_BREADTH", "BASE"),
    "stock.source_market_breadth_symbols": ("MARKET_BREADTH", "MARKET_BREADTH", "BASE"),
    "stock.source_market_breadth_change_days": (
        "MARKET_BREADTH",
        "MARKET_BREADTH",
        "BASE",
    ),
    "stock.r03_formal_market_breadth_facts": (
        "MARKET_BREADTH",
        "MARKET_BREADTH",
        "BASE",
    ),
    "stock.source_market_participation_days": (
        "MARKET_PARTICIPATION",
        "MARKET_PARTICIPATION",
        "BASE",
    ),
    "stock.source_market_participation_unknown_reasons": (
        "MARKET_PARTICIPATION",
        "MARKET_PARTICIPATION",
        "BASE",
    ),
    "stock.source_market_environment_day_facts": (
        "MARKET_INDICES_ENV",
        "MARKET_INDICES_ENV",
        "BASE",
    ),
    "stock.source_d0_scenario_day_facts": ("STATIC_RESEARCH", "D0", "RESEARCH"),
    "stock.source_pool_seed_day_facts": ("STATIC_RESEARCH", "D0", "RESEARCH"),
    "stock.source_d0_launch_day_facts": ("D0_D1", "D0", "RESEARCH"),
    "stock.source_research_enrollments": ("D0_D1", "D0", "RESEARCH"),
    "stock.source_d1_structure_day_facts": ("D0_D1", "D1", "RESEARCH"),
    "stock.source_d1_material_anchor_day_facts": ("D0_D1", "D1", "RESEARCH"),
    "stock.source_d1_anchor_day_observations": ("D0_D1", "D1", "RESEARCH"),
    "stock.source_d0_formal_admission_day_facts": (
        "FOCUS_FORMAL",
        "FOCUS_FORMAL",
        "RESEARCH",
    ),
    "stock.source_sector_cross_period_pulse_facts": (
        "SECTOR_PULSE",
        "SECTOR_PULSE",
        "RESEARCH",
    ),
    "stock.source_sector_pulse_adjacent_transitions": (
        "SECTOR_TRANSITION",
        "SECTOR_TRANSITION",
        "RESEARCH",
    ),
    "stock.source_sector_pulse_followup_facts": (
        "SECTOR_FOLLOWUP",
        "SECTOR_FOLLOWUP",
        "RESEARCH",
    ),
    "stock.source_sector_pulse_cohort_group_facts": (
        "SECTOR_FOLLOWUP",
        "SECTOR_FOLLOWUP",
        "RESEARCH",
    ),
    "stock.source_sector_pulse_cohort_reason_facts": (
        "SECTOR_FOLLOWUP",
        "SECTOR_FOLLOWUP",
        "RESEARCH",
    ),
    "stock.source_rule_evaluations": (
        "FOCUS_RESEARCH_CONTEXT",
        "FOCUS_FORMAL",
        "RESEARCH",
    ),
    "stock.source_t0_early_observation_facts": (
        "FOCUS_RESEARCH_CONTEXT",
        "FOCUS_FORMAL",
        "RESEARCH",
    ),
    "stock.source_research_observation_segment_days": (
        "OBSERVATION_SEGMENTS",
        "OBSERVATION_SEGMENTS",
        "RESEARCH",
    ),
    "stock.r03_sector_native_day_facts": (
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_NATIVE",
        "RESEARCH",
    ),
    "stock.r03_sector_rotation_board_day_facts": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_ROTATION",
        "RESEARCH",
    ),
    "stock.r03_sector_rotation_day_states": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_ROTATION",
        "RESEARCH",
    ),
    "stock.r03_sector_rotation_basket_members": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_ROTATION",
        "RESEARCH",
    ),
    "stock.r03_sector_rotation_episodes": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_ROTATION",
        "RESEARCH",
    ),
    "stock.r03_sector_overlap_clusters": (
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_OVERLAP",
        "RESEARCH",
    ),
    "stock.r03_sector_overlap_board_facts": (
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_OVERLAP",
        "RESEARCH",
    ),
    "stock.r03_sector_overlap_pair_facts": (
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_OVERLAP",
        "RESEARCH",
    ),
    "stock.r03_sector_loo_support_facts": (
        "R03_SECTOR_LOO",
        "R03_SECTOR_LOO",
        "RESEARCH",
    ),
    "stock.r03_sector_loo_candidate_facts": (
        "R03_SECTOR_LOO",
        "R03_SECTOR_LOO",
        "RESEARCH",
    ),
    "stock.d2_episode_day_states": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.d2_primary_episode_day_facts": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.stock_risk_day_facts": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.stock_priority_day_facts": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.stock_radar_day_events": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.stock_near_miss_day_facts": ("D2_LIFECYCLE", "D2_LIFECYCLE", "RESEARCH"),
    "stock.d0_parent_scenario_detail_facts": (
        "D2_LIFECYCLE",
        "D2_LIFECYCLE",
        "RESEARCH",
    ),
    "stock.formal_focus_episode_day_facts": (
        "FORMAL_FOCUS",
        "FORMAL_FOCUS",
        "RESEARCH",
    ),
    "stock.source_forward_path_facts": ("FORWARD_PATH", "FORWARD_PATH", "RESEARCH"),
    "stock.source_cohort_group_stats": ("COHORT_STATS", "COHORT_STATS", "RESEARCH"),
    "stock.source_rps_pulse_t0_change_facts": (
        "RPS_PULSE_GROUPS",
        "RPS_PULSE_GROUPS",
        "RESEARCH",
    ),
    "stock.formal_cohort_evaluations": ("FORMAL_COHORT", "FORMAL_COHORT", "RESEARCH"),
    "stock.formal_cohort_event_subrows": ("FORMAL_COHORT", "FORMAL_COHORT", "RESEARCH"),
    "stock.formal_research_observations": (
        "FORMAL_COHORT",
        "FORMAL_COHORT",
        "RESEARCH",
    ),
    "stock.formal_forward_benchmark_members": (
        "FORMAL_BENCHMARK_M5",
        "FORMAL_BENCHMARK_M5",
        "RESEARCH",
    ),
    "stock.formal_forward_target_outcomes": (
        "FORMAL_BENCHMARK_M5",
        "FORMAL_BENCHMARK_M5",
        "RESEARCH",
    ),
    "stock.formal_forward_benchmarks": (
        "FORMAL_BENCHMARK_M5",
        "FORMAL_BENCHMARK_M5",
        "RESEARCH",
    ),
    "stock.formal_m5_matched_controls": (
        "FORMAL_BENCHMARK_M5",
        "FORMAL_BENCHMARK_M5",
        "RESEARCH",
    ),
    "stock.formal_m5_control_outcomes": (
        "FORMAL_BENCHMARK_M5",
        "FORMAL_BENCHMARK_M5",
        "RESEARCH",
    ),
    "stock.formal_structure_first_events": (
        "FORMAL_STRUCTURE_EVENTS",
        "FORMAL_STRUCTURE_EVENTS",
        "RESEARCH",
    ),
}


def detect_pending_exdiv_sessions_for_scope(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> tuple[list[str], list[str]]:
    """TASK-02 要求 9：普通 plan 只读取台账待检状态（零历史大表扫描），实际除权检测在执行阶段进行。"""
    from stock_a.storage.postgres import completeness_ledger

    ordered = sorted({d for d in sessions if type(d) is date})
    if not ordered:
        return [], []
    ledger_rows = completeness_ledger.read_source_session_completeness(
        config, source_domain="BAOSTOCK_QFQ", sessions=ordered
    )
    # 仅读取日级待检状态（PENDING / REBASE_REQUIRED 或台账尚未覆盖的日期），不在 plan 阶段扫 source_raw_daily
    pending_days = [
        d.isoformat()
        for d in ordered
        if (d not in ledger_rows) or ledger_rows[d].get("exdiv_check_status") != "CLEAN"
    ]
    # S08/S13-3：若 PG 官方因子覆盖表存在未完成历史对账/换基（RECONCILE_REQUIRED）
    # 或 0131 已迁移但尚有存量证券未完成首次官方因子承接，即使台账看似已 CLEAN 且无新增交易日，
    # 也必须将窗口最新日纳入待检，确保正常 FILL/恢复入口自动接管并闭合。
    if not pending_days and ordered:
        from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

        if factor_pg.has_unreconciled_adjust_factors(
            config
        ) or factor_pg.has_unadopted_legacy_adjust_factors(config, cutoff=ordered[-1]):
            pending_days = [ordered[-1].isoformat()]
    return pending_days, []


def apply_dynamic_historical_r03_snapshot_bindings_impl(
    plan: dict[str, Any],
    *,
    dynamic_r03_days: Sequence[date],
    historical_completed_bindings: Mapping[str, Mapping[str, int]],
    historical_binding_errors: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """仅针对动态历史 R03 补算路径写入已验证原绑定，并明确标记缺证日。"""
    from stock_a.application.data_jobs import _valid_snapshot_pair_ids

    target_raw = plan.get("target_session")
    job_target_day: date | None = (
        target_raw
        if isinstance(target_raw, date)
        else (
            date.fromisoformat(target_raw)
            if isinstance(target_raw, str) and target_raw
            else None
        )
    )
    dyn_hist_days = sorted(
        {
            d
            for d in dynamic_r03_days
            if isinstance(d, date) and (job_target_day is None or d < job_target_day)
        }
    )
    if not dyn_hist_days:
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }

    protected_days: set[str] = set(
        str(x) for x in (plan.get("_dynamic_historical_r03_sessions") or ()) if x
    )
    verified_map: dict[str, dict[str, int]] = {
        str(k): dict(v)
        for k, v in (
            plan.get("_dynamic_historical_r03_verified_snapshots") or {}
        ).items()
        if isinstance(v, Mapping)
    }
    error_map: dict[str, str] = {
        str(k): str(v)
        for k, v in (plan.get("_dynamic_historical_r03_snapshot_errors") or {}).items()
        if v
    }
    raw_snap_by_day = plan.get("sector_snapshot_ids_by_session")
    snap_by_day_map: dict[str, dict[str, int]] | None = (
        raw_snap_by_day
        if isinstance(raw_snap_by_day, dict)
        else (dict(raw_snap_by_day) if isinstance(raw_snap_by_day, Mapping) else None)
    )
    if snap_by_day_map is not None:
        plan["sector_snapshot_ids_by_session"] = snap_by_day_map
    err_src = historical_binding_errors or {}

    for day_iso, pair in historical_completed_bindings.items():
        if job_target_day is not None and day_iso >= job_target_day.isoformat():
            continue
        valid_pair = _valid_snapshot_pair_ids(pair)
        if valid_pair is not None:
            verified_map[day_iso] = valid_pair

    verified_dyn_sessions: list[str] = []
    missing_dyn_sessions: dict[str, str] = {}
    for d in dyn_hist_days:
        day_iso = d.isoformat()
        protected_days.add(day_iso)
        valid_pair = _valid_snapshot_pair_ids(
            historical_completed_bindings.get(day_iso)
        )
        if valid_pair is None and day_iso not in err_src:
            valid_pair = _valid_snapshot_pair_ids(verified_map.get(day_iso))
        if valid_pair is not None:
            verified_map[day_iso] = dict(valid_pair)
            if snap_by_day_map is not None:
                snap_by_day_map[day_iso] = dict(valid_pair)
            error_map.pop(day_iso, None)
            verified_dyn_sessions.append(day_iso)
        else:
            verified_map.pop(day_iso, None)
            if snap_by_day_map is not None:
                snap_by_day_map.pop(day_iso, None)
            reason = (
                str(err_src.get(day_iso))
                if err_src.get(day_iso)
                else "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
            )
            error_map[day_iso] = reason
            missing_dyn_sessions[day_iso] = reason

    plan["_dynamic_historical_r03_sessions"] = sorted(protected_days)
    plan["_dynamic_historical_r03_verified_snapshots"] = verified_map
    plan["_dynamic_historical_r03_snapshot_errors"] = error_map
    return {
        "protected_sessions": sorted(protected_days),
        "verified_sessions": verified_dyn_sessions,
        "missing_sessions": missing_dyn_sessions,
    }
