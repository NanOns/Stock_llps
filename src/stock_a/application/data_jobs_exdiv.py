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

    if plan.get("mode") != "MANUAL_DAILY" or not sessions:
        return None, final_px_check, resolved_target_capture, None, None

    target_day = sessions[-1]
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
        ev_by_sym = rebase_tx_summary.get("ex_dividend_events_by_symbol") or {}
        all_ev_days = [
            d
            for evs in ev_by_sym.values()
            for d in (evs or ())
            if type(d) is date and d <= cutoff
        ]
        preserve_before = min(all_ev_days) if all_ev_days else target_day
        pure_events = rebase_tx_summary.get("pure_proportional_events_by_symbol") or {}
        non_pure_syms = tuple(rebase_tx_summary.get("non_proportional_symbols") or ())
        aff_by_sym = rebase_tx_summary.get("affected_sessions_by_symbol") or {}
        non_pure_changed = sorted(
            {
                d
                for s in non_pure_syms
                for d in (aff_by_sym.get(s) or ())
                if type(d) is date and d <= cutoff
            }
        )
        return data_job_pg.invalidate_derived_for_raw_price_changes_in_cursor(
            cursor,
            changed_sessions=affected_dates,
            raw_changed_sessions=(),
            changed_symbols=rebased_syms,
            cutoff=cutoff,
            current_job_id=job_id,
            preserve_frozen_t0_before=preserve_before,
            pure_proportional_ex_div_events_by_symbol=pure_events,
            non_proportional_symbols=non_pure_syms,
            non_proportional_changed_sessions=non_pure_changed or None,
        )

    ex_div_backfill = backfill_ex_dividend_qfq_history(
        config,
        target_session=target_day,
        prev_session=prev_day,
        cutoff=cutoff,
        target_sessions=sessions,
        official_sessions=official_sessions,
        transport=plan.get("_baostock_transport"),
        enforce_quota=True,
        raw_changed_symbols=hist_raw_changed_syms,
        on_rebased_in_tx=_on_rebased_in_tx,
    )

    status = str(ex_div_backfill.get("status") or "")
    if ex_div_backfill.get("symbols"):
        # 同事务提交成功后清除水位缓存并重核价格窗口覆盖状态
        data_job_pg.clear_watermark_caches()
        final_px_check = _check_baostock_prices_window_complete(
            config, sessions=sessions, cutoff=cutoff
        )
        resolved_target_capture = (
            final_px_check.get("target_capture_id") or resolved_target_capture
        )

    # E05：显式分流无换基需求、完整成功、部分失败、整批失败与换基后窗口复核未通过
    if status == "NO_EX_DIVIDEND_SYMBOLS":
        return ex_div_backfill, final_px_check, resolved_target_capture, None, None

    if status == "PARTIAL_BACKFILLED":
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

    return ex_div_backfill, final_px_check, resolved_target_capture, None, None


def register_ex_dividend_dynamic_recompute_units(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: dict[str, Any],
    base_modules: set[str],
    research_modules: set[str],
) -> None:
    """将除权换基同事务已产出的失效报告动态登记到 plan 与 PG 进度表（独立于来源阶段）。

    若调用方跳过同事务回调（兼容旧测试路径），仍按实证分类参数执行派生失效。
    """
    from stock_a.application.data_jobs import (
        _R03_TABLE_BY_MODULE,
        _apply_dynamic_historical_r03_snapshot_bindings,
        _apply_dynamic_recompute_units_to_plan,
        _check_baostock_prices_window_complete,
        _read_completed_r03_historical_snapshot_bindings,
    )
    from stock_a.storage.postgres import data_jobs as data_job_pg

    ex_div_info = plan.get("_ex_dividend_qfq_backfill")
    if not isinstance(ex_div_info, Mapping) or not ex_div_info.get("symbols"):
        return

    rebased_symbols = tuple(str(s) for s in ex_div_info.get("symbols", ()) if s)
    affected_dates = [
        date.fromisoformat(s)
        for s in (ex_div_info.get("affected_sessions") or ())
        if isinstance(s, str)
    ]
    ex_div_day_map = ex_div_info.get("ex_dividend_sessions_by_symbol")
    ex_div_days = [
        date.fromisoformat(v)
        for v in (
            ex_div_day_map.values() if isinstance(ex_div_day_map, Mapping) else ()
        )
        if isinstance(v, str)
    ]
    preserve_before = (
        min(ex_div_days)
        if ex_div_days
        else (
            date.fromisoformat(str(ex_div_info["target_session"]))
            if ex_div_info.get("target_session")
            else None
        )
    )
    if preserve_before is not None:
        plan["_ex_dividend_preserve_frozen_t0_before"] = preserve_before.isoformat()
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
        # 兼容未启用同事务回调的旧路径：仍严格传入纯比例实证分类参数
        raw_pure_evs = ex_div_info.get("pure_proportional_events_by_symbol") or {}
        pure_evs_parsed = {
            str(sym).upper(): tuple(
                date.fromisoformat(d_s)
                for d_s in (d_list or ())
                if isinstance(d_s, str)
            )
            for sym, d_list in raw_pure_evs.items()
            if isinstance(raw_pure_evs, Mapping)
        }
        non_pure_syms = tuple(
            str(s).upper()
            for s in (ex_div_info.get("non_proportional_symbols") or ())
            if s
        )
        ex_inv_report = data_job_pg.invalidate_derived_for_raw_price_changes(
            config,
            changed_sessions=affected_dates,
            raw_changed_sessions=(),
            changed_symbols=rebased_symbols,
            cutoff=cutoff_d_ex,
            current_job_id=job_id,
            preserve_frozen_t0_before=preserve_before,
            pure_proportional_ex_div_events_by_symbol=pure_evs_parsed or None,
            non_proportional_symbols=non_pure_syms or None,
        )

    plan["_ex_dividend_invalidation_report"] = ex_inv_report
    recompute_by_tbl = ex_inv_report.get("recompute_sessions_by_table")
    if not (isinstance(recompute_by_tbl, Mapping) and recompute_by_tbl):
        return

    (
        dyn_units_to_register,
        all_dyn_days,
        extra_days_by_stage_mod,
    ) = _apply_dynamic_recompute_units_to_plan(
        plan,
        recompute_sessions_by_table=recompute_by_tbl,
        base_modules=base_modules,
        research_modules=research_modules,
    )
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
            cutoff=cutoff_d_ex,
        )
        for ck, smap in dyn_px["endpoint_capture_ids_by_session_coordinate"].items():
            plan.setdefault(
                "endpoint_capture_ids_by_session_coordinate",
                {},
            ).setdefault(ck, {}).update(smap)
        plan.setdefault("endpoint_capture_ids_by_session", {}).update(
            dyn_px["endpoint_capture_ids_by_session"]
        )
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
            historical_completed_bindings=pre_inv_r03_bindings,
            historical_binding_errors=(
                pre_inv_r03_binding_errors
                if isinstance(pre_inv_r03_binding_errors, Mapping)
                else None
            ),
        )


def find_raw_price_limit_gap_sessions(
    config: Mapping[str, Any],
    *,
    session_isos: Sequence[str] | set[str],
) -> tuple[set[str], set[str]]:
    """独立核验给定日期集上是否存在真实 RAW3 证券总体 vs 限价/连板事实表键集缺口（E09）。

    纯 QFQ 缺口或纯比例换基绝不视为 RAW 缺口；仅当当日合法 RAW3 总体键集合与
    stock.source_price_limit_day_facts / stock.source_limit_up_streak_day_facts
    存在真实集合差异（如新增历史合法股 302132）时返回受影响日期。
    """
    from stock_a.storage.postgres import source_raw

    target_dates = sorted(
        {date.fromisoformat(s) if isinstance(s, str) else s for s in session_isos if s}
    )
    if not target_dates:
        return set(), set()

    pl_gap_days: set[str] = set()
    streak_gap_days: set[str] = set()
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        cursor.execute(
            """WITH raw_u AS MATERIALIZED (
                   SELECT session_date, source_symbol
                   FROM stock.source_raw_daily
                   WHERE session_date = ANY(%s::date[])
                     AND raw_source_capture_id IS NOT NULL
               ),
               raw_cnt AS (
                   SELECT session_date, count(*)::bigint AS exp_cnt
                   FROM raw_u
                   GROUP BY session_date
               ),
               pl_agg AS (
                   SELECT f.target_session AS session_date,
                          count(*)::bigint AS tot_cnt,
                          count(*) FILTER (WHERE r.source_symbol IS NOT NULL)::bigint AS match_cnt
                   FROM stock.source_price_limit_day_facts f
                   LEFT JOIN raw_u r
                     ON r.session_date = f.target_session
                    AND r.source_symbol = f.source_symbol
                   WHERE f.target_session = ANY(%s::date[])
                   GROUP BY f.target_session
               ),
               st_agg AS (
                   SELECT f.target_session AS session_date,
                          count(*)::bigint AS tot_cnt,
                          count(*) FILTER (WHERE r.source_symbol IS NOT NULL)::bigint AS match_cnt
                   FROM stock.source_limit_up_streak_day_facts f
                   LEFT JOIN raw_u r
                     ON r.session_date = f.target_session
                    AND r.source_symbol = f.source_symbol
                   WHERE f.target_session = ANY(%s::date[])
                   GROUP BY f.target_session
               )
               SELECT rc.session_date,
                      rc.exp_cnt,
                      COALESCE(pl.tot_cnt, 0)::bigint,
                      COALESCE(pl.match_cnt, 0)::bigint,
                      COALESCE(st.tot_cnt, 0)::bigint,
                      COALESCE(st.match_cnt, 0)::bigint
               FROM raw_cnt rc
               LEFT JOIN pl_agg pl ON pl.session_date = rc.session_date
               LEFT JOIN st_agg st ON st.session_date = rc.session_date""",
            (target_dates, target_dates, target_dates),
        )
        seen_dates: set[date] = set()
        for sess_d, exp_c, pl_tot, pl_m, st_tot, st_m in cursor.fetchall():
            seen_dates.add(sess_d)
            d_iso = sess_d.isoformat()
            exp_i = int(exp_c or 0)
            if exp_i <= 0 or int(pl_tot) != exp_i or int(pl_m) != exp_i:
                pl_gap_days.add(d_iso)
            if exp_i <= 0 or int(st_tot) != exp_i or int(st_m) != exp_i:
                streak_gap_days.add(d_iso)
        for d in target_dates:
            if d not in seen_dates:
                d_iso = d.isoformat()
                pl_gap_days.add(d_iso)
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
