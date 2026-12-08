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

    if (
        plan.get("mode") != "MANUAL_DAILY"
        and not bool(plan.get("_pending_exdiv_rebase_only"))
    ) or not sessions:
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
        pure_events = rebase_tx_summary.get("pure_proportional_events_by_symbol") or {}
        rounding_syms = {
            str(s).strip().upper()
            for s in (rebase_tx_summary.get("rounding_compatible_symbols") or ())
            if s
        }
        rounding_events = (
            rebase_tx_summary.get("rounding_compatible_events_by_symbol") or {}
        )
        non_pure_syms = tuple(rebase_tx_summary.get("non_proportional_symbols") or ())
        actual_changed_by_sym = (
            rebase_tx_summary.get("actual_changed_dates_by_symbol") or {}
        )
        aff_by_sym = rebase_tx_summary.get("affected_sessions_by_symbol") or {}

        # C01：区分严格纯比例、误差区间相容与真实非比例修订；
        # 绝不将全批最早除权日传给非比例修订用于截断非冻结历史失效
        all_strict_pure = bool(pure_events) and not non_pure_syms
        pure_ev_days = [
            d
            for evs in pure_events.values()
            for d in (evs or ())
            if type(d) is date and d <= cutoff
        ]
        preserve_t0_before = (
            (min(pure_ev_days) if pure_ev_days else target_day)
            if all_strict_pure
            else None
        )
        # 若全部非严格股均为误差区间相容（无真实非比例修订/缺证），仅保护早于事件日的冻结出生原证据
        all_non_strict_are_rounding = bool(non_pure_syms) and all(
            str(s).strip().upper() in rounding_syms for s in non_pure_syms
        )
        rounding_ev_days = [
            d
            for evs in rounding_events.values()
            for d in (evs or ())
            if type(d) is date and d <= cutoff
        ]
        preserve_frozen_evidence_before = (
            min(pure_ev_days + rounding_ev_days)
            if (all_non_strict_are_rounding and (pure_ev_days or rounding_ev_days))
            else None
        )
        # 非纯比例股按实际变化日期集合失效（不用全批写入日期并集）
        non_pure_changed = sorted(
            {
                d
                for s in non_pure_syms
                for d in (actual_changed_by_sym.get(s) or aff_by_sym.get(s) or ())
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
            preserve_frozen_t0_before=preserve_t0_before,
            preserve_frozen_evidence_before=preserve_frozen_evidence_before,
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


def execute_pending_exdiv_rebase_on_complete_prices(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: dict[str, Any],
    scan_sessions: Sequence[date],
    official_sessions: Sequence[date],
    cutoff: date,
    px_check: dict[str, Any],
    progress_callback: Any | None = None,
) -> dict[str, Any]:
    """C02：双坐标价格目录已完整但存在或可能存在未对齐除权股时，先执行换基核验/定向重试再返回。

    无未对齐股时直接返回 ALREADY_COMPLETE（零外采当天 RAW/QFQ）；
    有未对齐股时仅定向重试未对齐股票，按同事务失效与五态结果分流返回 COMPLETED 或 INCOMPLETE。
    """
    target_cap = px_check.get("target_capture_id")
    if isinstance(plan, dict) and target_cap is not None:
        plan["_paired_source_capture_id"] = target_cap

    effective_sessions = tuple(
        sorted({d for d in scan_sessions if type(d) is date and d <= cutoff})
    )
    should_check_exdiv = (
        plan.get("mode") == "MANUAL_DAILY"
        or bool(plan.get("_pending_exdiv_rebase_only"))
    ) and bool(effective_sessions)
    if not should_check_exdiv:
        return {
            "status": "ALREADY_COMPLETE",
            "skipped_no_change": True,
            "source_capture_id": target_cap,
            "price_window_state": px_check,
        }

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
    pending_units = [
        u
        for u in plan.get("stage_units", ())
        if u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
        and u.get("status") == "NOT_STARTED"
    ]
    if pending_units:
        ep_by_sess = updated_px_check.get("endpoint_capture_ids_by_session", {})
        row_cnt_by_sess = updated_px_check.get("session_row_count_by_day", {})
        final_st = "COMPLETED" if rebased_done else "ALREADY_COMPLETE"
        for unit in pending_units:
            sess = unit.get("target_session")
            sess_iso = sess.isoformat() if isinstance(sess, date) else str(sess or "")
            unit["status"] = final_st
            if progress_callback is not None and isinstance(sess, date):
                cnt = int(row_cnt_by_sess.get(sess_iso) or 0)
                cap_id = ep_by_sess.get(sess_iso) or updated_cap
                progress_callback(
                    stage_code="SOURCE_BAOSTOCK_PRICES",
                    target_session=sess,
                    business_table=str(
                        unit.get("business_table") or "stock.source_raw_daily"
                    ),
                    status=final_st,
                    expected_rows=cnt,
                    verified_rows=cnt,
                    updated_rows=int(ex_div_backfill.get("updated_rows") or 0)
                    if rebased_done
                    else 0,
                    quality_status="COMPLETE",
                    source_capture_id=int(cap_id) if cap_id is not None else None,
                )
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
    research_cutoff: date | None = None,
) -> tuple[set[str], set[str]]:
    """批量独立核验给定日期集上的权威 RAW3 证券总体 vs 限价/连板事实表键集同构性（E09 & C04）。

    - 严禁仅凭 raw_source_capture_id IS NOT NULL 自证合法总体；
    - 联合核验 source_captures（provider='BAOSTOCK', range_end_session<=cutoff）、
      source_capture_requests（adjustment_flag='3', COMPLETED/NO_DATA）及逐日权威名录
      source_baostock_session_directory（主板/创业板/科创板/北交所，排除上市前/退市后）；
    - 缺合法名录或权威总体存在缺失 RAW3 时，均标记为缺口，绝不假报完成；
    - 纯 QFQ 缺口或纯比例换基不触发 RAW 缺口，真正新增历史股仍精准触发补缺。
    """
    from stock_a.storage.postgres import source_raw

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
        cursor.execute(
            """WITH raw_u AS MATERIALIZED (
                   SELECT d.session_date, d.source_symbol
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c
                     ON c.capture_id = d.raw_source_capture_id
                   JOIN stock.source_capture_requests req
                     ON req.capture_id = d.raw_source_capture_id
                    AND req.source_code = d.source_code
                    AND req.adjustment_flag = '3'
                   WHERE d.session_date = ANY(%s::date[])
                     AND d.raw_source_capture_id IS NOT NULL
                     AND c.provider = 'BAOSTOCK'
                     AND c.range_end_session <= %s
                     AND req.request_status IN ('COMPLETED', 'NO_DATA')
                     AND (
                         req.request_status = 'NO_DATA'
                         OR req.completed_through_session >= req.range_end_session
                     )
               ),
               latest_dir_cap AS (
                   SELECT d.session_date, max(d.source_capture_id) AS cap_id
                   FROM stock.source_baostock_session_directory d
                   JOIN stock.source_captures c ON c.capture_id = d.source_capture_id
                   WHERE d.session_date = ANY(%s::date[])
                     AND c.provider = 'BAOSTOCK'
                     AND c.range_end_session <= %s
                   GROUP BY d.session_date
               ),
               basic_life AS (
                   SELECT DISTINCT ON (b.source_symbol)
                          b.source_symbol, b.ipo_date, b.out_date
                   FROM stock.source_baostock_stock_basic b
                   JOIN stock.source_captures bc ON bc.capture_id = b.source_capture_id
                   WHERE bc.range_end_session <= %s
                     AND b.field_quality <> 'CONFLICT_QUARANTINED'
                   ORDER BY b.source_symbol, b.source_capture_id DESC
               ),
               dir_u AS MATERIALIZED (
                   SELECT d.session_date, d.source_symbol
                   FROM stock.source_baostock_session_directory d
                   JOIN latest_dir_cap lc
                     ON lc.session_date = d.session_date
                    AND lc.cap_id = d.source_capture_id
                   LEFT JOIN basic_life bl ON bl.source_symbol = d.source_symbol
                   WHERE d.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD', 'BEIJING_BOARD')
                     AND (bl.ipo_date IS NULL OR d.session_date >= bl.ipo_date)
                     AND (bl.out_date IS NULL OR d.session_date < bl.out_date)
               ),
               dir_chk AS (
                   SELECT du.session_date,
                          count(*)::bigint AS dir_cnt,
                          count(*) FILTER (WHERE r.source_symbol IS NULL)::bigint AS dir_missing_raw_cnt
                   FROM dir_u du
                   LEFT JOIN raw_u r
                     ON r.session_date = du.session_date
                    AND r.source_symbol = du.source_symbol
                   GROUP BY du.session_date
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
                      COALESCE(dc.dir_cnt, 0)::bigint,
                      COALESCE(dc.dir_missing_raw_cnt, 0)::bigint,
                      COALESCE(pl.tot_cnt, 0)::bigint,
                      COALESCE(pl.match_cnt, 0)::bigint,
                      COALESCE(st.tot_cnt, 0)::bigint,
                      COALESCE(st.match_cnt, 0)::bigint
               FROM raw_cnt rc
               LEFT JOIN dir_chk dc ON dc.session_date = rc.session_date
               LEFT JOIN pl_agg pl ON pl.session_date = rc.session_date
               LEFT JOIN st_agg st ON st.session_date = rc.session_date""",
            (
                target_dates,
                eff_cutoff,
                target_dates,
                eff_cutoff,
                eff_cutoff,
                target_dates,
                target_dates,
            ),
        )
        seen_dates: set[date] = set()
        for (
            sess_d,
            exp_c,
            dir_c,
            dir_miss_c,
            pl_tot,
            pl_m,
            st_tot,
            st_m,
        ) in cursor.fetchall():
            seen_dates.add(sess_d)
            d_iso = sess_d.isoformat()
            exp_i = int(exp_c or 0)
            dir_ok = int(dir_c or 0) > 0 and int(dir_miss_c or 0) == 0
            if not dir_ok or exp_i <= 0 or int(pl_tot) != exp_i or int(pl_m) != exp_i:
                pl_gap_days.add(d_iso)
            if not dir_ok or exp_i <= 0 or int(st_tot) != exp_i or int(st_m) != exp_i:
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
    """C02：有界检测已存双坐标价格会话中尚未换基对齐的除权断口日期与股票列表（只读，不扫无关200日）。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_events_for_sessions,
    )

    ordered = sorted({d for d in sessions if type(d) is date})
    if not ordered:
        return [], []
    events_by_sym = detect_ex_dividend_events_for_sessions(
        config, target_sessions=ordered
    )
    if not events_by_sym:
        return [], []
    pending_days = sorted(
        {
            d.isoformat()
            for evs in events_by_sym.values()
            for d in evs
            if type(d) is date
        }
    )
    return pending_days, sorted(events_by_sym.keys())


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
