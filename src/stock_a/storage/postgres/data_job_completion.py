"""第一层来源覆盖度与模块完成度水位读取、缓存与 D2 闭合核验（M02）。

从 storage/postgres/data_jobs.py 按真实职责迁出，保持唯一实现、唯一 DataJobPgError 与唯一
_WATERMARK_REQUEST_CACHE 缓存上下文对象。
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date
from typing import Any
from uuid import UUID

from . import source_raw


def clear_watermark_caches() -> None:
    """清除当前请求内的派生读取缓存。"""
    cache = _WATERMARK_REQUEST_CACHE.get()
    if cache is not None:
        cache.clear()


def clear_raw_coverage_caches() -> None:
    clear_watermark_caches()


_WATERMARK_REQUEST_CACHE: ContextVar[dict[tuple[Any, ...], dict[str, Any]] | None] = (
    ContextVar("_WATERMARK_REQUEST_CACHE", default=None)
)


@contextmanager
def readonly_watermark_cache(
    config: Mapping[str, Any] | None = None,
) -> Iterator[None]:
    """仅在单次 capabilities/plan 只读请求内复用同参水位查询与只读连接，请求结束立即失效。"""
    token = _WATERMARK_REQUEST_CACHE.set({})
    try:
        if config is not None:
            with (
                source_raw.readonly_request_connection(),
                source_raw._transaction(
                    config,
                    write=False,
                    statement_timeout_ms=90000,
                ),
            ):
                yield
        else:
            with source_raw.readonly_request_connection():
                yield
    finally:
        _WATERMARK_REQUEST_CACHE.reset(token)


class DataJobPgError(Exception):
    """数据任务状态读写错误。"""

    preserve_transaction_error = True

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


_TERMINAL_JOB_STATUSES = {
    "COMPLETED",
    "NO_CHANGE",
    "INCOMPLETE",
    "BLOCKED",
    "FAILED",
    "INTERRUPTED",
}
_COMPLETE_PROGRESS_STATUSES = {
    "COMPLETED",
    "ALREADY_COMPLETE",
    "NO_CHANGE",
}
_SECTOR_SNAPSHOT_PROGRESS_TABLES = frozenset(
    {
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    }
)

_MODULE_PROGRESS_TABLES = {
    "BAOSTOCK_PRICES": frozenset({"stock.source_raw_daily"}),
    "BAOSTOCK_UNIVERSE": frozenset(
        {
            "stock.source_baostock_stock_basic",
            "stock.source_baostock_session_directory",
        }
    ),
    "BAOSTOCK_MARKET_INDICES": frozenset({"stock.source_market_index_daily"}),
    "TDX_SECTOR_MEMBERS": frozenset(
        {
            "stock.tdx_sector_source_snapshots",
            "stock.tdx_sector_catalog",
            "stock.tdx_sector_members",
        }
    ),
    "CORE_PROFILE": frozenset({"stock.source_symbol_price_profiles"}),
    "MARKET_BREADTH": frozenset(
        {
            "stock.source_market_breadth_days",
            "stock.source_market_breadth_symbols",
            "stock.source_market_breadth_change_days",
            "stock.r03_formal_market_breadth_facts",
        }
    ),
    "MARKET_PARTICIPATION": frozenset(
        {
            "stock.source_market_participation_days",
            "stock.source_market_participation_unknown_reasons",
        }
    ),
    "SEED": frozenset({"stock.source_pool_seed_day_facts"}),
    "D0": frozenset(
        {
            "stock.source_d0_scenario_day_facts",
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_launch_day_facts",
            "stock.source_research_enrollments",
        }
    ),
    "D1": frozenset(
        {
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
        }
    ),
    "FOCUS_FORMAL": frozenset({"stock.source_d0_formal_admission_day_facts"}),
    "FOCUS_RESEARCH_CONTEXT": frozenset(
        {
            "stock.source_rule_evaluations",
            "stock.source_t0_early_observation_facts",
        }
    ),
    "SECTOR_PULSE": frozenset(
        {
            "stock.source_sector_cross_period_pulse_facts",
        }
    ),
    "SECTOR_TRANSITION": frozenset({"stock.source_sector_pulse_adjacent_transitions"}),
    "SECTOR_FOLLOWUP": frozenset(
        {
            "stock.source_sector_pulse_followup_facts",
            "stock.source_sector_pulse_cohort_group_facts",
            "stock.source_sector_pulse_cohort_reason_facts",
        }
    ),
    "R03_SECTOR_NATIVE": frozenset({"stock.r03_sector_native_day_facts"}),
    "R03_SECTOR_ROTATION": frozenset({"stock.r03_sector_rotation_board_day_facts"}),
    "R03_SECTOR_OVERLAP": frozenset({"stock.r03_sector_overlap_clusters"}),
    "R03_SECTOR_LOO": frozenset({"stock.r03_sector_loo_support_facts"}),
    "PRICE_LIMITS": frozenset({"stock.source_price_limit_day_facts"}),
    "LIMIT_UP_LADDER": frozenset({"stock.source_limit_up_streak_day_facts"}),
    "CROSS_SECTION": frozenset(
        {
            "stock.source_cross_section_day_facts",
            "stock.source_cross_section_endpoints",
        }
    ),
    "MARKET_INDICES_ENV": frozenset(
        {
            "stock.source_market_index_day_facts",
            "stock.source_market_environment_day_facts",
        }
    ),
    "FORWARD_PATH": frozenset({"stock.source_forward_path_facts"}),
    "D2_LIFECYCLE": frozenset(
        {
            "stock.d2_episode_day_states",
            "stock.d2_primary_episode_day_facts",
            "stock.stock_risk_day_facts",
            "stock.stock_priority_day_facts",
            "stock.stock_radar_day_events",
            "stock.stock_near_miss_day_facts",
            "stock.d0_parent_scenario_detail_facts",
        }
    ),
    "COHORT_STATS": frozenset({"stock.source_cohort_group_stats"}),
    "FORMAL_FOCUS": frozenset({"stock.formal_focus_episode_day_facts"}),
    "FORMAL_COHORT": frozenset(
        {
            "stock.formal_cohort_evaluations",
            "stock.formal_cohort_event_subrows",
            "stock.formal_research_observations",
        }
    ),
    "FORMAL_BENCHMARK_M5": frozenset(
        {
            "stock.formal_forward_benchmark_members",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_m5_matched_controls",
            "stock.formal_m5_control_outcomes",
        }
    ),
    "FORMAL_STRUCTURE_EVENTS": frozenset({"stock.formal_structure_first_events"}),
    "FEP_BASELINE": frozenset({"stock.source_fep_baseline_facts"}),
    "OBSERVATION_SEGMENTS": frozenset(
        {"stock.source_research_observation_segment_days"}
    ),
    "RPS_PULSE_GROUPS": frozenset({"stock.source_rps_pulse_t0_change_facts"}),
}


_FACT_DATE_COUNT_QUERIES: dict[str, tuple[str, bool]] = {
    "stock.source_raw_daily": (
        "SELECT session_date, count(*)::bigint FROM stock.source_raw_daily WHERE session_date<=%s GROUP BY session_date",
        True,
    ),
    "stock.source_baostock_session_directory": (
        "SELECT session_date, count(*)::bigint FROM stock.source_baostock_session_directory WHERE session_date<=%s GROUP BY session_date",
        True,
    ),
    "stock.source_market_index_daily": (
        "SELECT session_date, count(*)::bigint FROM stock.source_market_index_daily WHERE session_date<=%s GROUP BY session_date",
        True,
    ),
    "stock.source_symbol_price_profiles": (
        "SELECT target_session, count(*)::bigint FROM stock.source_symbol_price_profiles WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_breadth_days": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_breadth_days WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.r03_formal_market_breadth_facts": (
        "SELECT trade_date, count(*)::bigint FROM stock.r03_formal_market_breadth_facts WHERE trade_date<=%s GROUP BY trade_date",
        True,
    ),
    "stock.source_market_participation_days": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_participation_days WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_pool_seed_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_pool_seed_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_d0_scenario_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_d0_scenario_day_facts WHERE target_session<=%s AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN') GROUP BY target_session",
        True,
    ),
    "stock.source_d0_launch_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_d0_launch_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_d1_structure_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_d1_structure_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_d0_formal_admission_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_d0_formal_admission_day_facts WHERE target_session<=%s AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN') GROUP BY target_session",
        True,
    ),
    "stock.source_rule_evaluations": (
        "SELECT target_session, count(*)::bigint FROM stock.source_rule_evaluations WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_sector_cross_period_pulse_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_sector_cross_period_pulse_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_sector_pulse_adjacent_transitions": (
        "SELECT p.target_session, count(*)::bigint FROM stock.source_sector_pulse_adjacent_transitions t JOIN stock.source_sector_cross_period_pulse_facts p ON p.id=t.target_pulse_id WHERE p.target_session<=%s GROUP BY p.target_session",
        True,
    ),
    "stock.source_sector_pulse_followup_facts": (
        "SELECT p.target_session, count(*)::bigint FROM stock.source_sector_pulse_followup_facts f JOIN stock.source_sector_cross_period_pulse_facts p ON p.id=f.pulse_fact_id WHERE p.target_session<=%s GROUP BY p.target_session",
        True,
    ),
    "stock.source_sector_pulse_cohort_group_facts": (
        "SELECT t0_session, count(*)::bigint FROM stock.source_sector_pulse_cohort_group_facts WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.r03_sector_native_day_facts": (
        "SELECT trade_date, count(*)::bigint FROM stock.r03_sector_native_day_facts WHERE trade_date<=%s GROUP BY trade_date",
        True,
    ),
    "stock.r03_sector_rotation_board_day_facts": (
        "SELECT trade_date, count(*)::bigint FROM stock.r03_sector_rotation_board_day_facts WHERE trade_date<=%s GROUP BY trade_date",
        True,
    ),
    "stock.r03_sector_overlap_clusters": (
        "SELECT trade_date, count(*)::bigint FROM stock.r03_sector_overlap_clusters WHERE trade_date<=%s GROUP BY trade_date",
        True,
    ),
    "stock.r03_sector_loo_support_facts": (
        "SELECT trade_date, count(*)::bigint FROM stock.r03_sector_loo_support_facts WHERE trade_date<=%s GROUP BY trade_date",
        True,
    ),
    "stock.source_price_limit_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_price_limit_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_limit_up_streak_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_limit_up_streak_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_cross_section_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_cross_section_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_environment_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_environment_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_forward_path_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_forward_path_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_cohort_group_stats": (
        "SELECT target_session, count(*)::bigint FROM stock.source_cohort_group_stats WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.formal_focus_episode_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.formal_focus_episode_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.formal_cohort_evaluations": (
        "SELECT target_session, count(*)::bigint FROM stock.formal_cohort_evaluations WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.formal_cohort_event_subrows": (
        "SELECT target_session, count(*)::bigint FROM stock.formal_cohort_event_subrows WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.formal_research_observations": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_research_observations WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.formal_forward_benchmark_members": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_forward_benchmark_members WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.formal_forward_target_outcomes": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_forward_target_outcomes WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.formal_forward_benchmarks": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_forward_benchmarks WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.formal_m5_matched_controls": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_m5_matched_controls WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.formal_m5_control_outcomes": (
        "SELECT ob.t0_session, count(*)::bigint FROM stock.formal_m5_control_outcomes o JOIN stock.formal_research_observations ob ON ob.id=o.observation_id WHERE ob.t0_session<=%s GROUP BY ob.t0_session",
        True,
    ),
    "stock.formal_structure_first_events": (
        "SELECT t0_session, count(*)::bigint FROM stock.formal_structure_first_events WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.source_fep_baseline_facts": (
        "SELECT COALESCE(target_session, period_end_session), count(*)::bigint FROM stock.source_fep_baseline_facts WHERE COALESCE(target_session, period_end_session)<=%s GROUP BY 1",
        True,
    ),
    "stock.source_research_observation_segment_days": (
        "SELECT t0_session, count(*)::bigint FROM stock.source_research_observation_segment_days WHERE t0_session<=%s GROUP BY t0_session",
        True,
    ),
    "stock.source_rps_pulse_t0_change_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_rps_pulse_t0_change_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_breadth_symbols": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_breadth_symbols WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_breadth_change_days": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_breadth_change_days WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_participation_unknown_reasons": (
        "SELECT d.target_session, count(*)::bigint FROM stock.source_market_participation_unknown_reasons r JOIN stock.source_market_participation_days d ON d.id=r.participation_day_id WHERE d.target_session<=%s GROUP BY d.target_session",
        True,
    ),
    "stock.source_research_enrollments": (
        "SELECT d.target_session, count(*)::bigint FROM stock.source_research_enrollments e JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id WHERE d.target_session<=%s GROUP BY d.target_session",
        True,
    ),
    "stock.source_d1_material_anchor_day_facts": (
        "SELECT s.target_session, count(*)::bigint FROM stock.source_d1_material_anchor_day_facts a JOIN stock.source_d1_structure_day_facts s ON s.id=a.d1_structure_id WHERE s.target_session<=%s GROUP BY s.target_session",
        True,
    ),
    "stock.source_t0_early_observation_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_t0_early_observation_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_sector_pulse_cohort_reason_facts": (
        "SELECT g.t0_session, count(*)::bigint FROM stock.source_sector_pulse_cohort_reason_facts r JOIN stock.source_sector_pulse_cohort_group_facts g ON g.id=r.cohort_group_fact_id WHERE g.t0_session<=%s GROUP BY g.t0_session",
        True,
    ),
    "stock.source_cross_section_endpoints": (
        "SELECT target_session, count(*)::bigint FROM stock.source_cross_section_endpoints WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.source_market_index_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.source_market_index_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.d2_episode_day_states": (
        "SELECT session_date, count(*)::bigint FROM stock.d2_episode_day_states WHERE session_date<=%s GROUP BY session_date",
        True,
    ),
    "stock.d2_primary_episode_day_facts": (
        "SELECT session_date, count(*)::bigint FROM stock.d2_primary_episode_day_facts WHERE session_date<=%s GROUP BY session_date",
        True,
    ),
    "stock.stock_risk_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.stock_risk_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.stock_priority_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.stock_priority_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.stock_radar_day_events": (
        "SELECT target_session, count(*)::bigint FROM stock.stock_radar_day_events WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.stock_near_miss_day_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.stock_near_miss_day_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
    "stock.d0_parent_scenario_detail_facts": (
        "SELECT target_session, count(*)::bigint FROM stock.d0_parent_scenario_detail_facts WHERE target_session<=%s GROUP BY target_session",
        True,
    ),
}


_MULTI_SLICE_FACT_TABLES: frozenset[str] = frozenset(
    {
        "stock.source_rule_evaluations",
        "stock.source_research_observation_segment_days",
        "stock.source_sector_pulse_followup_facts",
    }
)


def read_raw_coverage(
    config: Mapping[str, Any], *, cutoff: date, fast_plan_mode: bool = False
) -> dict[str, Any]:
    """读取截止日内BaoStock双坐标Raw覆盖及捕获请求闭合状态。"""
    if type(cutoff) is not date:
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_REQUIRED", "Raw覆盖核验必须绑定研究截止日"
        )
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        from stock_a.storage.postgres import completeness_ledger

        coverage_rows: list[tuple[Any, ...]] = []
        plan_records: dict[tuple[str, str], Mapping[str, Any]] = {}
        fully_recorded: list[date] = []
        needs_legacy = True
        for domain, coordinate in (
            ("BAOSTOCK_RAW", "RAW_UNADJUSTED"),
            ("BAOSTOCK_QFQ", "FORWARD_ADJUSTED"),
        ):
            for (
                day,
                rec,
            ) in completeness_ledger.read_source_session_completeness_in_cursor(
                cursor,
                source_domain=domain,
                cutoff=cutoff,
            ).items():
                # D04：区分真实缺行情/冲突/失效与“仅缺独立总体证据的未校准旧日”：
                # STALE、冲突或真实请求不完整必须进入 plan_records 阻止旧进度回退；
                # 仅因旧历史缺少独立总体证据（PRICE_UNIVERSE_EVIDENCE_MISSING）且未标 STALE 时，
                # 不直接触发不必要全量下载，仍走未校准旧覆盖核验。
                if (
                    rec["completeness_status"] == "STALE"
                    or rec["invalidated_reason"] == "PRICE_UNIVERSE_SOURCE_CONFLICT"
                    or (
                        rec["expected_entity_count"] is not None
                        and rec["invalidated_reason"]
                        != "PRICE_UNIVERSE_EVIDENCE_MISSING"
                    )
                ):
                    plan_records[(day.isoformat(), coordinate)] = rec
        if fast_plan_mode:
            fully_recorded = sorted(
                {
                    date.fromisoformat(day)
                    for day, coordinate in plan_records
                    if coordinate == "RAW_UNADJUSTED"
                    and (day, "FORWARD_ADJUSTED") in plan_records
                    and (
                        plan_records[(day, "RAW_UNADJUSTED")]["completeness_status"]
                        == "STALE"
                        or (
                            plan_records[(day, "RAW_UNADJUSTED")][
                                "input_through_session"
                            ]
                            is not None
                            and plan_records[(day, "RAW_UNADJUSTED")][
                                "input_through_session"
                            ]
                            <= cutoff
                        )
                    )
                    and (
                        plan_records[(day, "FORWARD_ADJUSTED")]["completeness_status"]
                        == "STALE"
                        or (
                            plan_records[(day, "FORWARD_ADJUSTED")][
                                "input_through_session"
                            ]
                            is not None
                            and plan_records[(day, "FORWARD_ADJUSTED")][
                                "input_through_session"
                            ]
                            <= cutoff
                        )
                    )
                }
            )
            if fully_recorded:
                from stock_a.research.entry_context.sessions import _load_calendar

                cursor.execute(
                    """SELECT min(range_start_session)
                       FROM stock.source_captures
                       WHERE provider='BAOSTOCK' AND range_end_session<=%s
                         AND price_coordinates && ARRAY['RAW_UNADJUSTED','FORWARD_ADJUSTED']::text[]""",
                    (cutoff,),
                )
                first_capture_day = cursor.fetchone()[0]
                needs_legacy = first_capture_day is not None and not {
                    day
                    for day in _load_calendar(cutoff)[3]
                    if first_capture_day <= day <= cutoff
                } <= set(fully_recorded)

        if needs_legacy:
            if fast_plan_mode:
                # 未校准存量回退时保留单表聚合优化（仅扫描未闭环日期），消除百万行 × 十万行双 HASH JOIN。
                cursor.execute(
                    """SELECT capture_id,
                              (price_coordinates @> ARRAY['RAW_UNADJUSTED']::text[]) AS has_raw,
                              (price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]) AS has_qfq
                       FROM stock.source_captures
                       WHERE provider='BAOSTOCK' AND range_end_session<=%s""",
                    (cutoff,),
                )
                valid_raw_cids: list[int] = []
                valid_qfq_cids: list[int] = []
                for cid_v, has_raw, has_qfq in cursor.fetchall():
                    if has_raw:
                        valid_raw_cids.append(int(cid_v))
                    if has_qfq:
                        valid_qfq_cids.append(int(cid_v))
                valid_raw_set = set(valid_raw_cids)
                valid_qfq_set = set(valid_qfq_cids)
                cursor.execute(
                    """SELECT r.capture_id, r.adjustment_flag, r.source_code,
                              r.eligible_start_session, r.eligible_end_session,
                              (
                                  r.request_status IN ('COMPLETED','NO_DATA')
                                  AND (
                                      r.request_status='NO_DATA'
                                      OR r.completed_through_session>=r.range_end_session
                                  )
                                  AND r.eligible_start_session IS NOT NULL
                                  AND r.eligible_end_session IS NOT NULL
                              ) AS base_ok,
                              COALESCE(r.response_row_count, 0)::bigint
                       FROM stock.source_capture_requests r
                       WHERE r.range_end_session<=%s
                         AND (
                             (r.adjustment_flag='3' AND r.capture_id=ANY(%s::bigint[]))
                             OR (r.adjustment_flag='2' AND r.capture_id=ANY(%s::bigint[]))
                         )""",
                    (cutoff, valid_raw_cids, valid_qfq_cids),
                )
                req_ok_by_cap_flag: dict[tuple[int, str], bool] = {}
                resp_sum_by_cap_flag: dict[tuple[int, str], int] = {}
                request_span_rows = []
                for (
                    cid_r,
                    flag_r,
                    code_r,
                    es_r,
                    ee_r,
                    base_ok_r,
                    resp_r,
                ) in cursor.fetchall():
                    cf_k = (int(cid_r), str(flag_r))
                    req_ok_by_cap_flag[cf_k] = req_ok_by_cap_flag.get(
                        cf_k, True
                    ) and bool(base_ok_r)
                    resp_sum_by_cap_flag[cf_k] = resp_sum_by_cap_flag.get(
                        cf_k, 0
                    ) + int(resp_r or 0)
                    if es_r is not None and ee_r is not None and es_r <= ee_r:
                        request_span_rows.append((cid_r, flag_r, code_r, es_r, ee_r))
                raw_daily_agg: list[tuple[Any, ...]] = []
                invalid_raw_req_buckets: set[tuple[date, int]] = set()
                invalid_qfq_req_buckets: set[tuple[date, int]] = set()
                if valid_raw_cids or valid_qfq_cids:
                    cursor.execute(
                        """SELECT d.session_date,
                                  d.raw_source_capture_id,
                                  d.qfq_source_capture_id,
                                  count(*)::bigint AS total_rows,
                                  count(*) FILTER (WHERE d.price_quality IS NOT NULL)::bigint AS raw_qual,
                                  count(*) FILTER (WHERE d.price_quality='OBSERVED')::bigint AS raw_obs,
                                  count(*) FILTER (WHERE d.qfq_price_quality IS NOT NULL)::bigint AS qfq_qual,
                                  count(*) FILTER (WHERE d.qfq_price_quality='OBSERVED')::bigint AS qfq_obs
                           FROM stock.source_raw_daily d
                           WHERE d.session_date<=%s
                             AND NOT (d.session_date=ANY(%s::date[]))
                           GROUP BY 1, 2, 3""",
                        (cutoff, fully_recorded),
                    )
                    raw_daily_agg = cursor.fetchall()
                    if valid_raw_cids:
                        cursor.execute(
                            """SELECT DISTINCT d.session_date, d.raw_source_capture_id
                               FROM stock.source_raw_daily d
                               LEFT JOIN stock.source_capture_requests r
                                 ON r.capture_id=d.raw_source_capture_id
                                AND r.adjustment_flag='3'
                                AND r.source_code=d.source_code
                                AND r.range_end_session<=%s
                               WHERE d.session_date<=%s
                                 AND NOT (d.session_date=ANY(%s::date[]))
                                 AND d.raw_source_capture_id=ANY(%s::bigint[])
                                 AND NOT (
                                     r.capture_id IS NOT NULL
                                     AND r.request_status IN ('COMPLETED','NO_DATA')
                                     AND (
                                         r.request_status='NO_DATA'
                                         OR r.completed_through_session>=r.range_end_session
                                     )
                                     AND r.eligible_start_session IS NOT NULL
                                     AND r.eligible_end_session IS NOT NULL
                                     AND d.session_date BETWEEN r.eligible_start_session
                                                            AND r.eligible_end_session
                                 )""",
                            (cutoff, cutoff, fully_recorded, valid_raw_cids),
                        )
                        invalid_raw_req_buckets = {
                            (r[0], int(r[1]))
                            for r in cursor.fetchall()
                            if r[0] is not None and r[1] is not None
                        }
                    if valid_qfq_cids:
                        cursor.execute(
                            """SELECT DISTINCT d.session_date, d.qfq_source_capture_id
                               FROM stock.source_raw_daily d
                               LEFT JOIN stock.source_capture_requests r
                                 ON r.capture_id=d.qfq_source_capture_id
                                AND r.adjustment_flag='2'
                                AND r.source_code=d.source_code
                                AND r.range_end_session<=%s
                               WHERE d.session_date<=%s
                                 AND NOT (d.session_date=ANY(%s::date[]))
                                 AND d.qfq_source_capture_id=ANY(%s::bigint[])
                                 AND NOT (
                                     r.capture_id IS NOT NULL
                                     AND r.request_status IN ('COMPLETED','NO_DATA')
                                     AND (
                                         r.request_status='NO_DATA'
                                         OR r.completed_through_session>=r.range_end_session
                                     )
                                     AND r.eligible_start_session IS NOT NULL
                                     AND r.eligible_end_session IS NOT NULL
                                     AND d.session_date BETWEEN r.eligible_start_session
                                                            AND r.eligible_end_session
                                 )""",
                            (cutoff, cutoff, fully_recorded, valid_qfq_cids),
                        )
                        invalid_qfq_req_buckets = {
                            (r[0], int(r[1]))
                            for r in cursor.fetchall()
                            if r[0] is not None and r[1] is not None
                        }
                daily_bucket_rows = []
                for (
                    sess_d,
                    rcid,
                    qcid,
                    tot_r,
                    r_qual,
                    r_obs,
                    q_qual,
                    q_obs,
                ) in raw_daily_agg:
                    r_valid = rcid is not None and int(rcid) in valid_raw_set
                    q_valid = qcid is not None and int(qcid) in valid_qfq_set
                    if not r_valid and not q_valid:
                        continue
                    r_cid_out = int(rcid) if r_valid else None
                    q_cid_out = int(qcid) if q_valid else None
                    r_req_ok = (
                        req_ok_by_cap_flag.get((r_cid_out, "3"), False)
                        and (sess_d, r_cid_out) not in invalid_raw_req_buckets
                        if r_valid and r_cid_out is not None
                        else None
                    )
                    q_req_ok = (
                        req_ok_by_cap_flag.get((q_cid_out, "2"), False)
                        and (sess_d, q_cid_out) not in invalid_qfq_req_buckets
                        if q_valid and q_cid_out is not None
                        else None
                    )
                    daily_bucket_rows.append(
                        (
                            sess_d,
                            r_cid_out,
                            q_cid_out,
                            int(tot_r) if r_valid else 0,
                            int(r_qual) if r_valid else 0,
                            int(r_obs) if r_valid else 0,
                            r_req_ok,
                            resp_sum_by_cap_flag.get((r_cid_out, "3"), 0)
                            if r_valid and r_cid_out is not None
                            else 0,
                            int(tot_r) if q_valid else 0,
                            int(q_qual) if q_valid else 0,
                            int(q_obs) if q_valid else 0,
                            q_req_ok,
                            resp_sum_by_cap_flag.get((q_cid_out, "2"), 0)
                            if q_valid and q_cid_out is not None
                            else 0,
                        )
                    )
            else:
                cursor.execute("SET LOCAL work_mem = '128MB'")
                cursor.execute(
                    """WITH valid_cr AS MATERIALIZED (
                          SELECT capture_id
                          FROM stock.source_captures
                          WHERE provider='BAOSTOCK'
                            AND range_end_session<=%s
                            AND price_coordinates @> ARRAY['RAW_UNADJUSTED']::text[]
                      ),
                      valid_cq AS MATERIALIZED (
                          SELECT capture_id
                          FROM stock.source_captures
                          WHERE provider='BAOSTOCK'
                            AND range_end_session<=%s
                            AND price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]
                      ),
                      req_raw AS MATERIALIZED (
                          SELECT r.capture_id,
                                 r.source_code,
                                 (
                                     r.request_status IN ('COMPLETED','NO_DATA')
                                     AND (
                                         r.request_status='NO_DATA'
                                         OR r.completed_through_session>=r.range_end_session
                                     )
                                     AND r.eligible_start_session IS NOT NULL
                                     AND r.eligible_end_session IS NOT NULL
                                 ) AS base_ok,
                                 r.eligible_start_session,
                                 r.eligible_end_session,
                                 r.response_row_count
                          FROM stock.source_capture_requests r
                          JOIN valid_cr c ON c.capture_id=r.capture_id
                          WHERE r.adjustment_flag='3'
                            AND r.range_end_session<=%s
                      ),
                      req_qfq AS MATERIALIZED (
                          SELECT r.capture_id,
                                 r.source_code,
                                 (
                                     r.request_status IN ('COMPLETED','NO_DATA')
                                     AND (
                                         r.request_status='NO_DATA'
                                         OR r.completed_through_session>=r.range_end_session
                                     )
                                     AND r.eligible_start_session IS NOT NULL
                                     AND r.eligible_end_session IS NOT NULL
                                 ) AS base_ok,
                                 r.eligible_start_session,
                                 r.eligible_end_session,
                                 r.response_row_count
                          FROM stock.source_capture_requests r
                          JOIN valid_cq c ON c.capture_id=r.capture_id
                          WHERE r.adjustment_flag='2'
                            AND r.range_end_session<=%s
                      )
                      SELECT d.session_date,
                      CASE WHEN cr.capture_id IS NOT NULL
                           THEN d.raw_source_capture_id END AS raw_capture_id,
                      CASE WHEN cq.capture_id IS NOT NULL
                           THEN d.qfq_source_capture_id END AS qfq_capture_id,
                      count(*) FILTER (WHERE cr.capture_id IS NOT NULL)::bigint
                          AS raw_rows,
                      count(*) FILTER (
                          WHERE cr.capture_id IS NOT NULL
                            AND d.price_quality IS NOT NULL
                      )::bigint AS raw_qual,
                      count(*) FILTER (
                          WHERE cr.capture_id IS NOT NULL
                            AND d.price_quality='OBSERVED'
                      )::bigint AS raw_obs,
                      bool_and(
                          rr.capture_id IS NOT NULL
                          AND rr.base_ok
                          AND d.session_date BETWEEN rr.eligible_start_session
                                                 AND rr.eligible_end_session
                      ) FILTER (
                          WHERE cr.capture_id IS NOT NULL
                      ) AS raw_req_ok,
                      coalesce(
                          sum(
                              CASE WHEN rr.eligible_start_session IS NOT NULL
                                    AND rr.eligible_end_session IS NOT NULL
                                    AND d.session_date
                                        BETWEEN rr.eligible_start_session
                                            AND rr.eligible_end_session
                                   THEN rr.response_row_count
                                   ELSE 0 END
                          ) FILTER (
                              WHERE cr.capture_id IS NOT NULL
                          ),
                          0
                      )::bigint AS raw_resp_rows,
                      count(*) FILTER (WHERE cq.capture_id IS NOT NULL)::bigint
                          AS qfq_rows,
                      count(*) FILTER (
                          WHERE cq.capture_id IS NOT NULL
                            AND d.qfq_price_quality IS NOT NULL
                      )::bigint AS qfq_qual,
                      count(*) FILTER (
                          WHERE cq.capture_id IS NOT NULL
                            AND d.qfq_price_quality='OBSERVED'
                      )::bigint AS qfq_obs,
                      bool_and(
                          rq.capture_id IS NOT NULL
                          AND rq.base_ok
                          AND d.session_date BETWEEN rq.eligible_start_session
                                                 AND rq.eligible_end_session
                      ) FILTER (
                          WHERE cq.capture_id IS NOT NULL
                      ) AS qfq_req_ok,
                      coalesce(
                          sum(
                              CASE WHEN rq.eligible_start_session IS NOT NULL
                                    AND rq.eligible_end_session IS NOT NULL
                                    AND d.session_date
                                        BETWEEN rq.eligible_start_session
                                            AND rq.eligible_end_session
                                   THEN rq.response_row_count
                                   ELSE 0 END
                          ) FILTER (
                              WHERE cq.capture_id IS NOT NULL
                          ),
                          0
                      )::bigint AS qfq_resp_rows
                 FROM stock.source_raw_daily d
                 LEFT JOIN valid_cr cr
                   ON cr.capture_id=d.raw_source_capture_id
                 LEFT JOIN valid_cq cq
                   ON cq.capture_id=d.qfq_source_capture_id
                 LEFT JOIN req_raw rr
                   ON rr.capture_id=d.raw_source_capture_id
                  AND rr.source_code=d.source_code
                 LEFT JOIN req_qfq rq
                   ON rq.capture_id=d.qfq_source_capture_id
                  AND rq.source_code=d.source_code
                WHERE d.session_date<=%s AND NOT (d.session_date=ANY(%s::date[]))
                  AND (cr.capture_id IS NOT NULL OR cq.capture_id IS NOT NULL)
                GROUP BY 1,2,3""",
                    (cutoff, cutoff, cutoff, cutoff, cutoff, fully_recorded),
                )
                daily_bucket_rows = cursor.fetchall()
                cursor.execute(
                    """SELECT r.capture_id,r.adjustment_flag,r.source_code,
                      r.eligible_start_session,r.eligible_end_session
                 FROM stock.source_capture_requests r
                 JOIN stock.source_captures c ON c.capture_id=r.capture_id
                WHERE c.provider='BAOSTOCK'
                  AND c.range_end_session<=%s
                  AND r.range_end_session<=%s
                  AND r.eligible_start_session IS NOT NULL
                  AND r.eligible_end_session IS NOT NULL
                  AND r.eligible_start_session<=r.eligible_end_session
                  AND (
                      (r.adjustment_flag='3'
                       AND c.price_coordinates @> ARRAY['RAW_UNADJUSTED']::text[])
                      OR (r.adjustment_flag='2'
                          AND c.price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[])
                  )""",
                    (cutoff, cutoff),
                )
                request_span_rows = cursor.fetchall()

            bucket_map: dict[tuple[date, str], dict[str, Any]] = {}
            for (
                sess,
                raw_cid,
                qfq_cid,
                raw_rows,
                raw_qual,
                raw_obs,
                raw_req_ok,
                raw_resp,
                qfq_rows,
                qfq_qual,
                qfq_obs,
                qfq_req_ok,
                qfq_resp,
            ) in daily_bucket_rows:
                for coord, cid, rc, qc, oc, ok, resp in (
                    (
                        "RAW_UNADJUSTED",
                        raw_cid,
                        raw_rows,
                        raw_qual,
                        raw_obs,
                        raw_req_ok,
                        raw_resp,
                    ),
                    (
                        "FORWARD_ADJUSTED",
                        qfq_cid,
                        qfq_rows,
                        qfq_qual,
                        qfq_obs,
                        qfq_req_ok,
                        qfq_resp,
                    ),
                ):
                    if not rc or cid is None:
                        continue
                    entry = bucket_map.setdefault(
                        (sess, coord),
                        {
                            "cap_rows": {},
                            "row_count": 0,
                            "quality_row_count": 0,
                            "observed_value_row_count": 0,
                            "requests_complete": True,
                            "resp_rows": 0,
                        },
                    )
                    cid_int = int(cid)
                    entry["cap_rows"][cid_int] = entry["cap_rows"].get(
                        cid_int, 0
                    ) + int(rc)
                    entry["row_count"] += int(rc)
                    entry["quality_row_count"] += int(qc)
                    entry["observed_value_row_count"] += int(oc)
                    entry["requests_complete"] = entry["requests_complete"] and bool(ok)
                    entry["resp_rows"] += int(resp)

            spans_by_cap_flag: dict[tuple[int, str], list[tuple[str, date, date]]] = {}
            intervals_by_cap_flag: dict[
                tuple[int, str], dict[tuple[date, date], int]
            ] = {}
            for cid, flag, code, start_s, end_s in request_span_rows:
                key = (int(cid), str(flag))
                spans_by_cap_flag.setdefault(key, []).append(
                    (str(code), start_s, end_s)
                )
                iv = intervals_by_cap_flag.setdefault(key, {})
                iv[(start_s, end_s)] = iv.get((start_s, end_s), 0) + 1

            for (sess, coord), entry in sorted(bucket_map.items()):
                cap_rows = entry["cap_rows"]
                capture_ids = sorted(cap_rows)
                primary_cid = min(capture_ids, key=lambda c: (-cap_rows[c], c))
                flag = "3" if coord == "RAW_UNADJUSTED" else "2"
                if len(capture_ids) == 1:
                    expected_cnt = sum(
                        cnt
                        for (s_start, s_end), cnt in intervals_by_cap_flag.get(
                            (capture_ids[0], flag), {}
                        ).items()
                        if s_start <= sess <= s_end
                    )
                else:
                    expected_codes: set[str] = set()
                    for cid in capture_ids:
                        for code, s_start, s_end in spans_by_cap_flag.get(
                            (cid, flag), ()
                        ):
                            if s_start <= sess <= s_end:
                                expected_codes.add(code)
                    expected_cnt = len(expected_codes)
                coverage_rows.append(
                    (
                        sess,
                        coord,
                        capture_ids,
                        primary_cid,
                        len(capture_ids),
                        bool(entry["requests_complete"]),
                        int(expected_cnt),
                        int(entry["resp_rows"]),
                        int(entry["row_count"]),
                        int(entry["row_count"]),
                        int(entry["quality_row_count"]),
                        int(entry["observed_value_row_count"]),
                    )
                )
        cursor.execute(
            """SELECT target_session,source_capture_id,
                      history_requested_session_count,count(*)::bigint
               FROM stock.source_symbol_price_profiles
               WHERE target_session<=%s
                 AND NOT EXISTS (
                     SELECT 1 FROM stock.module_session_completeness m_blk
                     WHERE m_blk.module_code='CORE_PROFILE' AND m_blk.scope_key='DEFAULT'
                       AND m_blk.target_session=source_symbol_price_profiles.target_session
                       AND m_blk.completeness_status<>'COMPLETE'
                 )
                 AND (
                     NOT %s OR NOT EXISTS (
                         SELECT 1 FROM stock.module_session_completeness m
                         WHERE m.module_code='CORE_PROFILE' AND m.scope_key='DEFAULT'
                           AND m.target_session=source_symbol_price_profiles.target_session
                     )
                 )
               GROUP BY target_session,source_capture_id,
                        history_requested_session_count
               ORDER BY target_session DESC,source_capture_id""",
            (cutoff, fast_plan_mode),
        )
        profile_rows = cursor.fetchall()
        if fast_plan_mode:
            for (
                _,
                day,
            ), record in completeness_ledger.read_module_session_completeness_in_cursor(
                cursor,
                module_code="CORE_PROFILE",
                scope_key="DEFAULT",
                cutoff=cutoff,
            ).items():
                if (
                    record["completeness_status"] == "COMPLETE"
                    and record["profile_history_session_count"] is not None
                ):
                    profile_rows.append(
                        (
                            day,
                            None,
                            record["profile_history_session_count"],
                            record["row_count"],
                        )
                    )
        breadth_rows: list[tuple[Any, ...]] = []
        if not fast_plan_mode:
            cursor.execute(
                """SELECT d.target_session,d.source_capture_id,
                          d.contract_version,d.calendar_revision,count(*)::bigint
                   FROM stock.source_market_breadth_days d
                   JOIN stock.source_market_breadth_symbols s
                     ON s.breadth_day_id=d.id
                   WHERE d.target_session<=%s
                     AND d.contract_version='MKT-02_BAOSTOCK_QFQ_POSITIVE_RETURN_STATE_DELTA_R3'
                   GROUP BY d.target_session,d.source_capture_id,
                            d.contract_version,d.calendar_revision
                   ORDER BY d.target_session,d.source_capture_id""",
                (cutoff,),
            )
            breadth_rows = cursor.fetchall()
        cursor.execute(
            """SELECT d1_history_session_count
               FROM stock.source_d1_structure_day_facts
               WHERE target_session=(
                   SELECT max(target_session) FROM stock.source_d1_structure_day_facts
                   WHERE target_session<=%s
               )
               GROUP BY d1_history_session_count
               ORDER BY d1_history_session_count""",
            (cutoff,),
        )
        d1_windows = [int(row[0]) for row in cursor.fetchall()]

    price_coordinate_versions: list[dict[str, Any]] = []
    versions_by_session_coordinate: dict[str, dict[str, dict[str, Any]]] = {}
    for row in coverage_rows:
        (
            session,
            coordinate,
            source_capture_ids,
            primary_capture_id,
            capture_count,
            requests_complete,
            expected_symbols,
            request_response_rows,
            row_count,
            symbol_count,
            quality_count,
            observed_count,
        ) = row
        session_text = session.isoformat()
        capture_ids = sorted({int(value) for value in source_capture_ids or ()})
        capture_count = int(capture_count)
        expected_symbols = int(expected_symbols)
        row_count = int(row_count)
        symbol_count = int(symbol_count)
        quality_count = int(quality_count)
        observed_count = int(observed_count)
        closed = (
            bool(requests_complete)
            and expected_symbols > 0
            and row_count == expected_symbols
            and symbol_count == row_count
            and quality_count == row_count
        )
        representative_capture_id = (
            capture_ids[0]
            if len(capture_ids) == 1
            else (
                int(primary_capture_id)
                if closed and primary_capture_id is not None
                else None
            )
        )
        version = {
            "session_date": session_text,
            "source_capture_id": representative_capture_id,
            "source_capture_ids": capture_ids,
            "capture_count": capture_count,
            "price_coordinate": coordinate,
            "coverage_status": "COMPLETE" if closed else "INCOMPLETE",
            "requests_complete": bool(requests_complete),
            "capture_requested_symbol_count": (
                expected_symbols if (len(capture_ids) == 1 or closed) else None
            ),
            "row_count": row_count,
            "expected_row_count": expected_symbols,
            "capture_request_response_row_count": int(request_response_rows),
            "symbol_count": symbol_count,
            "quality_row_count": quality_count,
            "observed_value_row_count": observed_count,
        }
        price_coordinate_versions.append(version)
        versions_by_session_coordinate.setdefault(session_text, {})[coordinate] = (
            version
        )

    for (day, coordinate), record in plan_records.items():
        input_through = record["input_through_session"]
        status = record["completeness_status"]
        if status == "COMPLETE" and (input_through is None or input_through > cutoff):
            status = "UNVERIFIED_AT_CUTOFF"
        if not fast_plan_mode:
            actual = versions_by_session_coordinate.get(day, {}).get(coordinate)
            if actual is not None and (
                status != "COMPLETE"
                or actual["row_count"] != record["actual_entity_count"]
            ):
                actual["coverage_status"] = (
                    status if status != "COMPLETE" else "INCOMPLETE"
                )
                actual["requests_complete"] = False
            continue
        versions_by_session_coordinate.setdefault(day, {})[coordinate] = {
            "session_date": day,
            "price_coordinate": coordinate,
            "source_capture_id": None,
            "source_capture_ids": [],
            "capture_count": None,
            "coverage_status": status,
            "invalidated_reason": record.get("invalidated_reason"),
            "requests_complete": status == "COMPLETE",
            "expected_row_count": record["expected_entity_count"],
            "row_count": record["actual_entity_count"],
            "scope_capture_id": record["scope_capture_id"],
            "capture_requested_symbol_count": None,
            "capture_request_response_row_count": None,
            "symbol_count": None,
            "quality_row_count": None,
            "observed_value_row_count": None,
        }
    price_coordinate_versions = [
        version
        for _, by_coordinate in sorted(versions_by_session_coordinate.items())
        for _, version in sorted(by_coordinate.items())
    ]

    coordinate_status_by_session = {
        session_text: {
            coordinate: version["coverage_status"]
            for coordinate, version in by_coordinate.items()
        }
        for session_text, by_coordinate in versions_by_session_coordinate.items()
    }
    closed_sessions = sorted(
        session_text
        for session_text, by_coordinate in coordinate_status_by_session.items()
        if set(by_coordinate) == {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
        and all(status == "COMPLETE" for status in by_coordinate.values())
    )
    ambiguous_sessions = sorted(
        session_text
        for session_text, by_coordinate in coordinate_status_by_session.items()
        if session_text not in closed_sessions
        or set(by_coordinate) != {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
    )
    raw_version_by_session = {
        session_text: by_coordinate["RAW_UNADJUSTED"]
        for session_text, by_coordinate in versions_by_session_coordinate.items()
        if "RAW_UNADJUSTED" in by_coordinate
    }

    complete_profiles = []
    for (
        target_session,
        capture_id,
        history_count,
        profile_rows_count,
    ) in profile_rows:
        session_text = target_session.isoformat()
        raw_version = raw_version_by_session.get(session_text)
        if raw_version is not None and int(profile_rows_count) == int(
            raw_version["row_count"]
        ):
            coordinate_versions = versions_by_session_coordinate.get(session_text, {})
            complete_profiles.append(
                {
                    "target_session": target_session,
                    "source_capture_id": int(capture_id)
                    if capture_id is not None
                    else None,
                    "source_capture_ids_by_coordinate": {
                        coordinate: version.get("source_capture_id")
                        for coordinate, version in coordinate_versions.items()
                    },
                    "history_session_count": int(history_count),
                    "row_count": int(profile_rows_count),
                }
            )
    latest_profile_session = (
        max(item["target_session"] for item in complete_profiles)
        if complete_profiles
        else None
    )
    latest_profiles = [
        item
        for item in complete_profiles
        if item["target_session"] == latest_profile_session
    ]
    profile_windows = sorted(
        {item["history_session_count"] for item in latest_profiles}
    )
    profile_captures = sorted(
        {
            item["source_capture_id"]
            for item in latest_profiles
            if item["source_capture_id"] is not None
        }
    )

    breadth_completed_versions = []
    for (
        target_session,
        capture_id,
        contract_version,
        calendar_revision,
        symbol_rows,
    ) in breadth_rows:
        session_text = target_session.isoformat()
        capture_id = int(capture_id)
        version = raw_version_by_session.get(session_text)
        if version is not None and int(symbol_rows) == int(version["row_count"]):
            coordinate_versions = versions_by_session_coordinate.get(session_text, {})
            breadth_completed_versions.append(
                {
                    "target_session": session_text,
                    "source_capture_id": capture_id,
                    "source_capture_ids_by_coordinate": {
                        coordinate: item.get("source_capture_id")
                        for coordinate, item in coordinate_versions.items()
                    },
                    "contract_version": contract_version,
                    "calendar_revision": calendar_revision,
                    "symbol_rows": int(symbol_rows),
                }
            )
    breadth_completed_sessions = sorted(
        {item["target_session"] for item in breadth_completed_versions}
    )

    module_watermarks = read_module_completion_watermarks(
        config, cutoff=cutoff, fast_plan_mode=fast_plan_mode
    )
    if fast_plan_mode and not breadth_completed_sessions:
        breadth_completed_sessions = sorted(
            module_watermarks["module_completed_sessions"].get("MARKET_BREADTH", ())
        )
    research_modules = (
        "SEED",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "SECTOR_PULSE",
        "SECTOR_FOLLOWUP",
    )
    research_dates = [
        date.fromisoformat(day)
        for module in research_modules
        for day in module_watermarks["module_completed_sessions"].get(module, ())
    ]
    last_completed_session = max(research_dates) if research_dates else None
    latest_research_modules = [
        module
        for module in research_modules
        if last_completed_session is not None
        and module_watermarks["module_completion_watermarks"].get(module)
        == last_completed_session.isoformat()
    ]
    completed_captures = {
        module_watermarks["module_completion_source_captures"].get(module)
        for module in latest_research_modules
    }
    completed_captures.discard(None)
    last_completed_capture = (
        next(iter(completed_captures)) if len(completed_captures) == 1 else None
    )
    return {
        "cutoff": cutoff.isoformat(),
        "stored_session_count": len(closed_sessions),
        "first_stored_session": closed_sessions[0] if closed_sessions else None,
        "last_stored_session": closed_sessions[-1] if closed_sessions else None,
        "closed_sessions": closed_sessions,
        "closed_versions": [
            item
            for item in price_coordinate_versions
            if item["coverage_status"] == "COMPLETE"
        ],
        "ambiguous_sessions": ambiguous_sessions,
        "price_coordinate_versions": price_coordinate_versions,
        "price_coordinate_reader_status": "AVAILABLE",
        "last_completed_research_session": (
            last_completed_session.isoformat() if last_completed_session else None
        ),
        "last_completed_source_capture_id": last_completed_capture,
        "latest_complete_profile_session": (
            latest_profile_session.isoformat() if latest_profile_session else None
        ),
        "current_profile_history_session_count": (
            profile_windows[0] if len(profile_windows) == 1 else None
        ),
        "profile_history_window_ambiguous": len(profile_windows) > 1,
        "latest_profile_source_capture_id": (
            profile_captures[0] if len(profile_captures) == 1 else None
        ),
        "profile_completed_sessions": sorted(
            {item["target_session"].isoformat() for item in complete_profiles}
        ),
        "profile_completed_versions": complete_profiles,
        "market_breadth_completed_sessions": breadth_completed_sessions,
        "market_breadth_completed_versions": breadth_completed_versions,
        "current_d1_history_session_count": (
            d1_windows[0] if len(d1_windows) == 1 else None
        ),
        "d1_history_window_ambiguous": len(d1_windows) > 1,
        "source_coverage": "PG_BAOSTOCK_DUAL_COORDINATE_RAW",
        "source_request_performed": False,
        "database_write_attempted": False,
        **module_watermarks,
    }


def read_raw_symbols_by_session(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
    source_capture_id: int | None = None,
    cutoff: date,
) -> dict[str, Any]:
    """按BaoStock双坐标有效事实读取截止日内各官方会话的证券代码（支持跨捕获）。"""
    if type(cutoff) is not date:
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_REQUIRED", "Raw证券范围读取必须绑定研究截止日"
        )
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "Raw证券范围读取来源捕获ID必须为正整数"
        )
    if isinstance(target_sessions, (str, bytes)) or not isinstance(
        target_sessions, Sequence
    ):
        raise DataJobPgError(
            "DATA_JOB_SESSION_SCOPE_INVALID", "Raw证券范围必须是官方会话日期列表"
        )
    sessions = tuple(target_sessions)
    if (
        not sessions
        or any(type(session) is not date for session in sessions)
        or len(set(sessions)) != len(sessions)
    ):
        raise DataJobPgError(
            "DATA_JOB_SESSION_SCOPE_INVALID", "Raw证券范围为空、重复或包含无效日期"
        )
    after_cutoff = sorted(session for session in sessions if session > cutoff)
    if after_cutoff:
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_EXCEEDED",
            "Raw证券范围中存在超过研究截止日的会话；未读取来源数据",
        )
    ordered_sessions = tuple(sorted(sessions))
    capture_sql = "AND d.source_capture_id=%s" if source_capture_id is not None else ""
    params: list[Any] = [list(ordered_sessions)]
    if source_capture_id is not None:
        params.append(source_capture_id)
    params.append(cutoff)
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            f"""SELECT d.session_date,
                      array_agg(DISTINCT d.source_symbol ORDER BY d.source_symbol),
                      count(DISTINCT d.source_symbol)
               FROM stock.source_raw_daily d
               JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
               WHERE d.session_date=ANY(%s) {capture_sql}
                 AND d.session_date<=%s AND c.provider='BAOSTOCK'
                 AND c.price_coordinates @> ARRAY[
                     'RAW_UNADJUSTED','FORWARD_ADJUSTED'
                 ]::text[]
               GROUP BY d.session_date
               ORDER BY d.session_date""",
            tuple(params),
        )
        rows = cursor.fetchall()
    symbols_by_session = {session.isoformat(): [] for session in ordered_sessions}
    counts_by_session = {session.isoformat(): 0 for session in ordered_sessions}
    for session, symbols, symbol_count in rows:
        session_key = session.isoformat()
        normalized_symbols = sorted({str(symbol) for symbol in (symbols or ())})
        if len(normalized_symbols) != int(symbol_count):
            raise DataJobPgError(
                "DATA_JOB_RAW_SYMBOL_READBACK_INVALID",
                f"PG去重证券数与来源行计数不一致：{session_key}",
            )
        symbols_by_session[session_key] = normalized_symbols
        counts_by_session[session_key] = int(symbol_count)
    return {
        "target_sessions": [session.isoformat() for session in ordered_sessions],
        "source_capture_id": source_capture_id,
        "cutoff": cutoff.isoformat(),
        "symbols_by_session": symbols_by_session,
        "symbol_counts_by_session": counts_by_session,
        "missing_sessions": [
            session for session, count in counts_by_session.items() if count == 0
        ],
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def read_module_completion_watermarks(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    observation_rule_ids: Sequence[str] | None = None,
    fast_plan_mode: bool = False,
) -> dict[str, Any]:
    """按当前有效业务事实、最新任务进度与PG读回行数计算模块完成状态与水位。"""
    if type(cutoff) is not date:
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_REQUIRED", "模块完成水位核验必须绑定研究截止日"
        )
    return _compute_module_completion_watermarks(
        config,
        cutoff=cutoff,
        observation_rule_ids=observation_rule_ids,
        fast_plan_mode=fast_plan_mode,
    )


def _compute_module_completion_watermarks(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    observation_rule_ids: Sequence[str] | None = None,
    fast_plan_mode: bool = False,
) -> dict[str, Any]:
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        return _compute_module_completion_watermarks_in_cursor(
            cursor,
            config=config,
            cutoff=cutoff,
            observation_rule_ids=observation_rule_ids,
            fast_plan_mode=fast_plan_mode,
            single_cursor_only=False,
        )


def _compute_module_completion_watermarks_in_cursor(
    cursor: Any,
    *,
    config: Mapping[str, Any] | None = None,
    cutoff: date,
    observation_rule_ids: Sequence[str] | None = None,
    fast_plan_mode: bool = False,
    single_cursor_only: bool = False,
) -> dict[str, Any]:
    if True:
        cursor.execute(
            """SELECT DISTINCT ON (
                          p.business_table,
                          p.target_session,
                          CASE
                              WHEN p.business_table IN (
                                  'stock.source_rule_evaluations',
                                  'stock.source_research_observation_segment_days'
                              )
                              THEN COALESCE(p.rule_ids, ARRAY[]::text[])
                              WHEN p.stage_code LIKE 'FORMAL_COHORT:%%'
                              THEN ARRAY[p.stage_code]::text[]
                              ELSE ARRAY[]::text[]
                          END
                      )
                      p.job_id,p.target_session,p.business_table,p.status,
                      p.expected_rows,p.verified_rows,p.source_capture_id,
                      p.profile_revision,p.producer_version,p.profile_history_session_count,
                      p.d1_history_session_count,p.calendar_revision,
                      p.industry_snapshot_id,p.concept_snapshot_id,
                      p.rule_ids,p.followup_target_sessions,j.request_key,
                      p.completed_at,j.research_cutoff,p.stage_code
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session<=%s
                 AND NOT (
                     p.status IN ('NO_CHANGE', 'NOT_STARTED')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
                 AND NOT (
                     p.status IN ('INCOMPLETE', 'BLOCKED', 'INTERRUPTED')
                     AND p.started_at IS NULL
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                     AND p.verified_rows IS NULL
                     AND COALESCE(p.inserted_rows, 0) = 0
                     AND COALESCE(p.updated_rows, 0) = 0
                     AND COALESCE(p.deleted_rows, 0) = 0
                     AND COALESCE(p.error_code, '') NOT IN (
                         'UPSTREAM_SOURCE_CHANGED',
                         'DERIVED_RESULT_CLEARED'
                     )
                 )
               ORDER BY p.business_table, p.target_session,
                        CASE
                            WHEN p.business_table IN (
                                'stock.source_rule_evaluations',
                                'stock.source_research_observation_segment_days'
                            )
                            THEN COALESCE(p.rule_ids, ARRAY[]::text[])
                            WHEN p.stage_code LIKE 'FORMAL_COHORT:%%'
                            THEN ARRAY[p.stage_code]::text[]
                            ELSE ARRAY[]::text[]
                        END,
                        COALESCE(p.updated_at, j.updated_at) DESC,
                        p.job_id DESC""",
            (cutoff,),
        )
        rows = cursor.fetchall()
        from stock_a.storage.postgres import completeness_ledger

        ledger_by_module = (
            completeness_ledger.read_all_module_completeness_by_cutoff_in_cursor(
                cursor,
                cutoff=cutoff,
            )
        )
        # 到期与区间范围由各自读者判定，不能按日期把任一分区投影成整个模块完成。
        plan_records: dict[str, dict[date, tuple[str, int]]] = {}
        for module, records in ledger_by_module.items():
            if module in {
                "FEP_BASELINE",
                "FORMAL_BENCHMARK_M5",
                "FORMAL_STRUCTURE_EVENTS",
                "FORWARD_PATH",
                "SECTOR_FOLLOWUP",
                "COHORT_STATS",
                "FOCUS_RESEARCH_CONTEXT",
                "OBSERVATION_SEGMENTS",
            }:
                continue
            if module == "MARKET_BREADTH":
                scopes = ("SOURCE", "FORMAL_R03")
            elif module == "FORMAL_COHORT":
                from stock_a.storage.postgres.formal_cohort import (
                    ALL_FORMAL_COHORT_RULES,
                )

                scopes = ALL_FORMAL_COHORT_RULES
            else:
                scopes = ("DEFAULT",)
            candidate_days = {
                day
                for scope, day in records
                if scope in scopes
                or (
                    scope == "DEFAULT"
                    and records[(scope, day)]["completeness_status"] != "COMPLETE"
                )
            }
            for day in candidate_days:
                group = [records.get((scope, day)) for scope in scopes]
                present = [item for item in group if item is not None]
                statuses = {item["completeness_status"] for item in present}
                # 任一子 scope 为 STALE/INCOMPLETE 立即阻断，绝不允许缺失其它子 scope 时回退旧进度绕过失效。
                if "STALE" in statuses or "INCOMPLETE" in statuses:
                    state = "STALE" if "STALE" in statuses else "INCOMPLETE"
                    plan_records.setdefault(module, {})[day] = (
                        state,
                        sum(item["row_count"] for item in present),
                    )
                    continue
                if any(item is None for item in group):
                    default_rec = records.get(("DEFAULT", day))
                    if (
                        default_rec is not None
                        and default_rec["completeness_status"] != "COMPLETE"
                    ):
                        plan_records.setdefault(module, {})[day] = (
                            default_rec["completeness_status"],
                            sum(item["row_count"] for item in present),
                        )
                    continue
                state = "NOT_DUE" if "NOT_DUE" in statuses else "COMPLETE"
                plan_records.setdefault(module, {})[day] = (
                    state,
                    sum(item["row_count"] for item in present),
                )

        if fast_plan_mode:
            owners_by_table: dict[str, set[str]] = {}
            for module, tables in _MODULE_PROGRESS_TABLES.items():
                for table in tables:
                    owners_by_table.setdefault(table, set()).add(module)
            progress_rows = rows
            rows = [
                row
                for row in progress_rows
                if any(
                    row[1] not in plan_records.get(owner, {})
                    for owner in owners_by_table.get(row[2], ())
                )
            ]
        existing_tables: set[str] = set()
        price_ledger_invalidated_days: set[date] = set()
        price_ledger_complete_counts: dict[date, int] = {}
        price_total_rows_by_session: dict[date, int] = {}
        price_verified_raw_by_session: dict[date, int] = {}
        price_verified_qfq_by_session: dict[date, int] = {}
        fact_counts_by_table_session: dict[str, dict[date, int]] = {}
        cumulative_counts_by_capture: dict[str, dict[int, dict[date, int]]] = {}
        pb_cont_incomplete_sessions: set[date] = set()
        cohort_counts_by_session_cutoff: dict[tuple[date, date], int] = {}
        basic_counts_by_capture: dict[int, int] = {}
        tdx_snapshot_counts: dict[str, dict[int, int]] = {}
        scoped_fact_counts: dict[tuple[UUID, str, date], int] = {}
        pb_scen_counts_by_session: dict[date, int] = {}
        pb_adm_counts_by_session: dict[date, int] = {}
        cursor.execute(
            """SELECT 'stock.' || table_name
               FROM information_schema.tables
               WHERE table_schema='stock'"""
        )
        existing_tables = {str(r[0]) for r in cursor.fetchall()}
        # 仅对存在已完成进度的业务表执行真实事实行数核验（fast_plan_mode 按需裁剪无关空表，绝不跳过真实事实校验）
        completed_progress_tables: set[str] = {
            str(r[2])
            for r in rows
            if r[3] in _COMPLETE_PROGRESS_STATUSES
            and r[4] is not None
            and r[5] is not None
            and int(r[4]) == int(r[5])
        }
        d2_required_tables = set(_MODULE_PROGRESS_TABLES.get("D2_LIFECYCLE", ()))
        d2_completed_sessions: list[date] = sorted(
            {
                r[1]
                for r in rows
                if r[2] in d2_required_tables
                and r[3] in _COMPLETE_PROGRESS_STATUSES
                and r[4] is not None
                and r[5] is not None
                and int(r[4]) == int(r[5])
                and isinstance(r[1], date)
            }
        )
        if fast_plan_mode and d2_completed_sessions:
            completed_progress_tables.update(
                {
                    "stock.source_pool_seed_day_facts",
                    "stock.source_d0_scenario_day_facts",
                    "stock.source_d0_formal_admission_day_facts",
                }
            )
        price_progress_sessions: list[date] = sorted(
            {
                r[1]
                for r in rows
                if r[2] == "stock.source_raw_daily"
                and r[3] in _COMPLETE_PROGRESS_STATUSES
                and r[4] is not None
                and r[5] is not None
                and int(r[4]) == int(r[5])
                and isinstance(r[1], date)
            }
        )
        if "stock.source_raw_daily" in existing_tables and price_progress_sessions:
            raw_source_ledger: dict[date, dict[str, Any]] = {}
            qfq_source_ledger: dict[date, dict[str, Any]] = {}
            if "stock.source_session_completeness" in existing_tables:
                raw_source_ledger = (
                    completeness_ledger.read_source_session_completeness_in_cursor(
                        cursor,
                        source_domain="BAOSTOCK_RAW",
                        sessions=price_progress_sessions,
                        cutoff=cutoff,
                    )
                )
                qfq_source_ledger = (
                    completeness_ledger.read_source_session_completeness_in_cursor(
                        cursor,
                        source_domain="BAOSTOCK_QFQ",
                        sessions=price_progress_sessions,
                        cutoff=cutoff,
                    )
                )
            for day in price_progress_sessions:
                raw_rec = raw_source_ledger.get(day)
                qfq_rec = qfq_source_ledger.get(day)
                coord_invalid = False
                for coord_rec in (raw_rec, qfq_rec):
                    if coord_rec is None:
                        continue
                    c_status = coord_rec.get("completeness_status")
                    c_reason = coord_rec.get("invalidated_reason")
                    c_through = coord_rec.get("input_through_session")
                    c_expected = coord_rec.get("expected_entity_count")
                    if (
                        c_status == "STALE"
                        or c_reason == "PRICE_UNIVERSE_SOURCE_CONFLICT"
                        or (
                            c_status == "INCOMPLETE"
                            and c_expected is not None
                            and c_reason != "PRICE_UNIVERSE_EVIDENCE_MISSING"
                        )
                        or (
                            c_status == "COMPLETE"
                            and (c_through is None or c_through > cutoff)
                        )
                    ):
                        coord_invalid = True
                        break
                if coord_invalid:
                    price_ledger_invalidated_days.add(day)
                    continue
                if (
                    raw_rec is not None
                    and qfq_rec is not None
                    and raw_rec.get("completeness_status") == "COMPLETE"
                    and qfq_rec.get("completeness_status") == "COMPLETE"
                    and raw_rec.get("expected_entity_count") is not None
                    and qfq_rec.get("expected_entity_count") is not None
                    and int(raw_rec["actual_entity_count"])
                    == int(raw_rec["expected_entity_count"])
                    and int(qfq_rec["actual_entity_count"])
                    == int(qfq_rec["expected_entity_count"])
                    and int(raw_rec["actual_entity_count"])
                    == int(qfq_rec["actual_entity_count"])
                ):
                    price_ledger_complete_counts[day] = int(
                        raw_rec["actual_entity_count"]
                    )

            price_sql_verify_sessions = [
                day
                for day in price_progress_sessions
                if day not in price_ledger_invalidated_days
                and (not fast_plan_mode or day not in price_ledger_complete_counts)
            ]
            if price_sql_verify_sessions:
                raw_join_sql, raw_where_sql = (
                    completeness_ledger._build_verified_price_join_and_where_sql(
                        raw=True, day_expr="p.session_date"
                    )
                )
                qfq_join_sql, qfq_where_sql = (
                    completeness_ledger._build_verified_price_join_and_where_sql(
                        raw=False, day_expr="p.session_date"
                    )
                )
                cursor.execute(
                    """SELECT p.session_date, count(*)::bigint
                       FROM stock.source_raw_daily p
                       WHERE p.session_date = ANY(%s::date[])
                       GROUP BY p.session_date""",
                    (price_sql_verify_sessions,),
                )
                for sess, cnt in cursor.fetchall():
                    if sess is not None:
                        price_total_rows_by_session[sess] = int(cnt)
                # 防止 PG 优化器低估 source_capture_requests 行数退化为 Nested Loop 全表重扫，
                # 仅在当前批量双坐标核验期间临时关闭 nestloop 并随即恢复。
                cursor.execute("SHOW enable_nestloop")
                prev_nestloop_row = cursor.fetchone()
                prev_nestloop = (
                    str(prev_nestloop_row[0]).lower()
                    if prev_nestloop_row and prev_nestloop_row[0] is not None
                    else "on"
                )
                try:
                    cursor.execute("SET LOCAL enable_nestloop = off")
                    cursor.execute("SET LOCAL work_mem = '64MB'")
                    cursor.execute(
                        f"""SELECT p.session_date, count(DISTINCT p.source_symbol)::bigint
                            FROM stock.source_raw_daily p
                            {raw_join_sql}
                            WHERE p.session_date = ANY(%s::date[])
                              AND c.range_end_session <= %s
                              AND {raw_where_sql}
                            GROUP BY p.session_date""",
                        ("RAW_UNADJUSTED", "3", price_sql_verify_sessions, cutoff),
                    )
                    for sess, cnt in cursor.fetchall():
                        if sess is not None:
                            price_verified_raw_by_session[sess] = int(cnt)
                    cursor.execute(
                        f"""SELECT p.session_date, count(DISTINCT p.source_symbol)::bigint
                            FROM stock.source_raw_daily p
                            {qfq_join_sql}
                            WHERE p.session_date = ANY(%s::date[])
                              AND c.range_end_session <= %s
                              AND {qfq_where_sql}
                            GROUP BY p.session_date""",
                        ("FORWARD_ADJUSTED", "2", price_sql_verify_sessions, cutoff),
                    )
                    for sess, cnt in cursor.fetchall():
                        if sess is not None:
                            price_verified_qfq_by_session[sess] = int(cnt)
                finally:
                    cursor.execute(
                        "SET LOCAL enable_nestloop = on"
                        if prev_nestloop == "on"
                        else "SET LOCAL enable_nestloop = off"
                    )

        fact_counts_by_table_session: dict[str, dict[date, int]] = {}
        cumulative_counts_by_capture: dict[str, dict[int, dict[date, int]]] = {}
        for table_name in (
            "source_baostock_session_directory",
            "source_market_index_daily",
        ):
            qualified = f"stock.{table_name}"
            if qualified not in existing_tables or (
                fast_plan_mode and qualified not in completed_progress_tables
            ):
                continue
            cursor.execute(
                f"""SELECT source_capture_id,session_date,count(*)::bigint
                    FROM {qualified} WHERE session_date<=%s
                    GROUP BY source_capture_id,session_date""",
                (cutoff,),
            )
            capture_map: dict[int, dict[date, int]] = {}
            by_day_cum: dict[date, int] = {}
            for capture_id, session_date, count in cursor.fetchall():
                cnt_int = int(count)
                if capture_id is not None:
                    capture_map.setdefault(int(capture_id), {})[session_date] = cnt_int
                if session_date is not None:
                    by_day_cum[session_date] = by_day_cum.get(session_date, 0) + cnt_int
            cumulative_counts_by_capture[qualified] = capture_map
            fact_counts_by_table_session[qualified] = by_day_cum

        _skip_fact_count_tables = {
            "stock.source_raw_daily",
            "stock.source_baostock_session_directory",
            "stock.source_market_index_daily",
            "stock.source_fep_baseline_facts",
            "stock.source_cohort_group_stats",
            "stock.source_rule_evaluations",
            "stock.source_research_observation_segment_days",
            "stock.source_sector_pulse_followup_facts",
        }
        remaining_fact_queries = [
            (tbl, sql)
            for tbl, (sql, _has_param) in _FACT_DATE_COUNT_QUERIES.items()
            if tbl not in _skip_fact_count_tables
            and tbl in existing_tables
            and (not fast_plan_mode or tbl in completed_progress_tables)
        ]
        need_pb_cont_check = {
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_scenario_day_facts",
            "stock.source_d0_formal_admission_day_facts",
        }.issubset(existing_tables) and (
            not fast_plan_mode or bool(d2_completed_sessions)
        )
        pb_cont_incomplete_sessions: set[date] = set()
        if fast_plan_mode and d2_completed_sessions:
            _pb_cont_sql = """WITH pb_s AS MATERIALIZED (
                           SELECT id, target_session, source_symbol, scenario
                           FROM stock.source_d0_scenario_day_facts
                           WHERE target_session = ANY(%s::date[])
                             AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       ),
                       pb_a AS MATERIALIZED (
                           SELECT raw_fact_id, target_session, source_symbol, scenario
                           FROM stock.source_d0_formal_admission_day_facts
                           WHERE target_session = ANY(%s::date[])
                             AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       ),
                       pb_ok AS MATERIALIZED (
                           SELECT s.target_session, s.source_symbol, s.scenario
                           FROM pb_s s
                           JOIN pb_a a
                             ON a.raw_fact_id = s.id
                            AND a.target_session = s.target_session
                            AND a.source_symbol = s.source_symbol
                            AND a.scenario = s.scenario
                       )
                       SELECT DISTINCT seed.target_session
                       FROM stock.source_pool_seed_day_facts seed
                       CROSS JOIN (
                           VALUES ('STRONG_PULLBACK'), ('TREND_CONTINUE')
                       ) AS sc(scenario)
                       LEFT JOIN pb_ok ok
                         ON ok.target_session = seed.target_session
                        AND ok.source_symbol = seed.source_symbol
                        AND ok.scenario = sc.scenario
                       WHERE seed.target_session = ANY(%s::date[])
                         AND ok.target_session IS NULL"""
            _pb_cont_params: tuple[Any, ...] = (
                d2_completed_sessions,
                d2_completed_sessions,
                d2_completed_sessions,
            )
        else:
            _pb_cont_sql = """WITH pb_s AS MATERIALIZED (
                           SELECT id, target_session, source_symbol, scenario
                           FROM stock.source_d0_scenario_day_facts
                           WHERE target_session <= %s
                             AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       ),
                       pb_a AS MATERIALIZED (
                           SELECT raw_fact_id, target_session, source_symbol, scenario
                           FROM stock.source_d0_formal_admission_day_facts
                           WHERE target_session <= %s
                             AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       ),
                       pb_ok AS MATERIALIZED (
                           SELECT s.target_session, s.source_symbol, s.scenario
                           FROM pb_s s
                           JOIN pb_a a
                             ON a.raw_fact_id = s.id
                            AND a.target_session = s.target_session
                            AND a.source_symbol = s.source_symbol
                            AND a.scenario = s.scenario
                       )
                       SELECT DISTINCT seed.target_session
                       FROM stock.source_pool_seed_day_facts seed
                       CROSS JOIN (
                           VALUES ('STRONG_PULLBACK'), ('TREND_CONTINUE')
                       ) AS sc(scenario)
                       LEFT JOIN pb_ok ok
                         ON ok.target_session = seed.target_session
                        AND ok.source_symbol = seed.source_symbol
                        AND ok.scenario = sc.scenario
                       WHERE seed.target_session <= %s
                         AND ok.target_session IS NULL"""
            _pb_cont_params = (cutoff, cutoff, cutoff)

        if (
            not single_cursor_only
            and config is not None
            and len(remaining_fact_queries) >= 6
        ):
            num_fact_buckets = 4
            buckets: list[list[tuple[str, str]]] = [[] for _ in range(num_fact_buckets)]
            for idx_q, item_q in enumerate(remaining_fact_queries):
                buckets[idx_q % num_fact_buckets].append(item_q)

            def _run_fact_bucket(
                items: list[tuple[str, str]],
            ) -> list[tuple[str, dict[date, int]]]:
                out_list: list[tuple[str, dict[date, int]]] = []
                with source_raw._transaction(
                    config, write=False, statement_timeout_ms=90000
                ) as (_w_conn, w_cur, _w_scope):
                    for tbl_name, q_sql in items:
                        w_cur.execute(q_sql, (cutoff,))
                        out_list.append(
                            (
                                tbl_name,
                                {
                                    r[0]: int(r[1])
                                    for r in w_cur.fetchall()
                                    if r[0] is not None
                                },
                            )
                        )
                return out_list

            def _run_pb_cont_query() -> set[date]:
                with source_raw._transaction(
                    config, write=False, statement_timeout_ms=90000
                ) as (_w_conn, w_cur, _w_scope):
                    w_cur.execute("SET LOCAL work_mem = '128MB'")
                    w_cur.execute(_pb_cont_sql, _pb_cont_params)
                    return {r[0] for r in w_cur.fetchall() if r[0] is not None}

            max_w = num_fact_buckets + (1 if need_pb_cont_check else 0)
            with ThreadPoolExecutor(max_workers=max_w) as pool:
                fact_futs = [pool.submit(_run_fact_bucket, b) for b in buckets if b]
                pb_fut = pool.submit(_run_pb_cont_query) if need_pb_cont_check else None
                for fut in fact_futs:
                    for tbl_name, day_map in fut.result():
                        fact_counts_by_table_session[tbl_name] = day_map
                if pb_fut is not None:
                    pb_cont_incomplete_sessions = pb_fut.result()
        else:
            for tbl, sql in remaining_fact_queries:
                cursor.execute(sql, (cutoff,))
                fact_counts_by_table_session[tbl] = {
                    r[0]: int(r[1]) for r in cursor.fetchall() if r[0] is not None
                }
            if need_pb_cont_check:
                cursor.execute("SET LOCAL work_mem = '128MB'")
                cursor.execute(_pb_cont_sql, _pb_cont_params)
                pb_cont_incomplete_sessions = {
                    r[0] for r in cursor.fetchall() if r[0] is not None
                }
        cohort_counts_by_session_cutoff: dict[tuple[date, date], int] = {}
        if "stock.source_cohort_group_stats" in existing_tables and (
            not fast_plan_mode
            or "stock.source_cohort_group_stats" in completed_progress_tables
        ):
            cursor.execute(
                """SELECT target_session, research_cutoff, count(*)::bigint
                   FROM stock.source_cohort_group_stats
                   WHERE target_session<=%s
                   GROUP BY target_session, research_cutoff""",
                (cutoff,),
            )
            cohort_counts_by_session_cutoff = {
                (r[0], r[1]): int(r[2])
                for r in cursor.fetchall()
                if r[0] is not None and r[1] is not None
            }
        basic_counts_by_capture: dict[int, int] = {}
        if "stock.source_baostock_stock_basic" in existing_tables and (
            not fast_plan_mode
            or "stock.source_baostock_stock_basic" in completed_progress_tables
        ):
            cursor.execute(
                """SELECT b.source_capture_id, count(*)::bigint
                   FROM stock.source_baostock_stock_basic b
                   JOIN stock.source_captures c ON c.capture_id=b.source_capture_id
                   WHERE c.range_end_session<=%s
                   GROUP BY b.source_capture_id""",
                (cutoff,),
            )
            basic_counts_by_capture = {
                int(r[0]): int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }
        tdx_snapshot_counts: dict[str, dict[int, int]] = {}
        if "stock.tdx_sector_source_snapshots" in existing_tables and (
            not fast_plan_mode
            or "stock.tdx_sector_source_snapshots" in completed_progress_tables
        ):
            cursor.execute(
                "SELECT snapshot_id, count(*)::bigint FROM stock.tdx_sector_source_snapshots GROUP BY snapshot_id"
            )
            tdx_snapshot_counts["stock.tdx_sector_source_snapshots"] = {
                int(r[0]): int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }
        if "stock.tdx_sector_catalog" in existing_tables and (
            not fast_plan_mode
            or "stock.tdx_sector_catalog" in completed_progress_tables
        ):
            cursor.execute(
                "SELECT snapshot_id, count(*)::bigint FROM stock.tdx_sector_catalog GROUP BY snapshot_id"
            )
            tdx_snapshot_counts["stock.tdx_sector_catalog"] = {
                int(r[0]): int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }
        if "stock.tdx_sector_members" in existing_tables and (
            not fast_plan_mode
            or "stock.tdx_sector_members" in completed_progress_tables
        ):
            cursor.execute(
                """SELECT c.snapshot_id, count(*)::bigint
                   FROM stock.tdx_sector_members m
                   JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                   GROUP BY c.snapshot_id"""
            )
            tdx_snapshot_counts["stock.tdx_sector_members"] = {
                int(r[0]): int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }
        # 批量聚合多切片事实表（source_rule_evaluations / source_research_observation_segment_days /
        # source_sector_pulse_followup_facts），严格模式与快速模式共用同一套精确事实计数。
        rule_eval_days = sorted(
            {
                r[1]
                for r in rows
                if r[2] == "stock.source_rule_evaluations"
                and r[3] in _COMPLETE_PROGRESS_STATUSES
                and r[14] is not None
                and isinstance(r[1], date)
            }
        )
        rule_eval_counts_by_day_rule: dict[tuple[date, str], int] = {}
        if rule_eval_days and "stock.source_rule_evaluations" in existing_tables:
            cursor.execute(
                """SELECT target_session, rule_id, count(*)::bigint
                   FROM stock.source_rule_evaluations
                   WHERE target_session=ANY(%s::date[])
                   GROUP BY target_session, rule_id""",
                (rule_eval_days,),
            )
            rule_eval_counts_by_day_rule = {
                (r[0], str(r[1])): int(r[2])
                for r in cursor.fetchall()
                if r[0] is not None and r[1] is not None
            }
        seg_days_std = sorted(
            {
                r[1]
                for r in rows
                if r[2] == "stock.source_research_observation_segment_days"
                and r[3] in _COMPLETE_PROGRESS_STATUSES
                and r[14] is not None
                and (r[18] is None or r[18] >= cutoff)
                and isinstance(r[1], date)
            }
        )
        seg_counts_by_day_rule: dict[tuple[date, str], int] = {}
        if (
            seg_days_std
            and "stock.source_research_observation_segment_days" in existing_tables
        ):
            cursor.execute(
                """SELECT t0_session, rule_id, count(*)::bigint
                   FROM stock.source_research_observation_segment_days
                   WHERE t0_session=ANY(%s::date[]) AND observation_session<=%s
                   GROUP BY t0_session, rule_id""",
                (seg_days_std, cutoff),
            )
            seg_counts_by_day_rule = {
                (r[0], str(r[1])): int(r[2])
                for r in cursor.fetchall()
                if r[0] is not None and r[1] is not None
            }
        sf_days_std = sorted(
            {
                r[1]
                for r in rows
                if r[2] == "stock.source_sector_pulse_followup_facts"
                and r[3] in _COMPLETE_PROGRESS_STATUSES
                and r[15] is not None
                and (r[18] is None or r[1] <= r[18])
                and isinstance(r[1], date)
            }
        )
        sf_counts_by_t0_target: dict[tuple[date, date], int] = {}
        if (
            sf_days_std
            and "stock.source_sector_pulse_followup_facts" in existing_tables
            and "stock.source_sector_cross_period_pulse_facts" in existing_tables
        ):
            cursor.execute(
                """SELECT p.target_session, f.target_session, count(*)::bigint
                   FROM stock.source_sector_pulse_followup_facts f
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON p.id=f.pulse_fact_id
                   WHERE p.target_session=ANY(%s::date[])
                   GROUP BY p.target_session, f.target_session""",
                (sf_days_std,),
            )
            sf_counts_by_t0_target = {
                (r[0], r[1]): int(r[2])
                for r in cursor.fetchall()
                if r[0] is not None and r[1] is not None
            }
        for row in rows:
            (
                job_id,
                target_session,
                business_table,
                status,
                _expected_rows,
                _verified_rows,
                _capture_id,
                _profile_revision,
                _producer_version,
                _profile_history_session_count,
                _d1_history_session_count,
                _calendar_revision,
                _industry_snapshot_id,
                _concept_snapshot_id,
                rule_ids,
                followup_target_sessions,
                _request_key,
                _completed_at,
                job_research_cutoff,
                _stage_code,
            ) = row
            if status not in _COMPLETE_PROGRESS_STATUSES:
                continue
            scope_key = (job_id, str(business_table), target_session)
            if business_table == "stock.source_rule_evaluations":
                if rule_ids is None:
                    scoped_fact_counts[scope_key] = -1
                    continue
                scoped_fact_counts[scope_key] = sum(
                    rule_eval_counts_by_day_rule.get((target_session, str(rid)), 0)
                    for rid in set(rule_ids)
                )
            elif business_table == "stock.source_research_observation_segment_days":
                if rule_ids is None:
                    scoped_fact_counts[scope_key] = -1
                    continue
                eff_seg_cut = job_research_cutoff or cutoff
                if eff_seg_cut >= cutoff:
                    scoped_fact_counts[scope_key] = sum(
                        seg_counts_by_day_rule.get((target_session, str(rid)), 0)
                        for rid in set(rule_ids)
                    )
                else:
                    cursor.execute(
                        """SELECT count(*)
                           FROM stock.source_research_observation_segment_days
                           WHERE t0_session=%s AND observation_session<=%s
                             AND rule_id=ANY(%s::text[])""",
                        (target_session, eff_seg_cut, list(rule_ids)),
                    )
                    scoped_fact_counts[scope_key] = int(cursor.fetchone()[0])
            elif business_table == "stock.source_sector_pulse_followup_facts":
                if followup_target_sessions is None:
                    scoped_fact_counts[scope_key] = -1
                    continue
                eff_sf_cut = job_research_cutoff or cutoff
                if target_session <= eff_sf_cut:
                    scoped_fact_counts[scope_key] = sum(
                        sf_counts_by_t0_target.get((target_session, ft_d), 0)
                        for ft_d in set(followup_target_sessions)
                    )
                else:
                    scoped_fact_counts[scope_key] = 0
        pb_scen_counts_by_session: dict[date, int] = {}
        pb_adm_counts_by_session: dict[date, int] = {}
        if "stock.source_d0_scenario_day_facts" in existing_tables and (
            not fast_plan_mode or bool(d2_completed_sessions)
        ):
            if fast_plan_mode:
                cursor.execute(
                    """SELECT target_session, count(*)::bigint
                       FROM stock.source_d0_scenario_day_facts
                       WHERE target_session = ANY(%s::date[])
                         AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       GROUP BY target_session""",
                    (d2_completed_sessions,),
                )
            else:
                cursor.execute(
                    """SELECT target_session, count(*)::bigint
                       FROM stock.source_d0_scenario_day_facts
                       WHERE target_session <= %s
                         AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       GROUP BY target_session""",
                    (cutoff,),
                )
            pb_scen_counts_by_session = {
                r[0]: int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }
        if "stock.source_d0_formal_admission_day_facts" in existing_tables and (
            not fast_plan_mode or bool(d2_completed_sessions)
        ):
            if fast_plan_mode:
                cursor.execute(
                    """SELECT target_session, count(*)::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session = ANY(%s::date[])
                         AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       GROUP BY target_session""",
                    (d2_completed_sessions,),
                )
            else:
                cursor.execute(
                    """SELECT target_session, count(*)::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session <= %s
                         AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
                       GROUP BY target_session""",
                    (cutoff,),
                )
            pb_adm_counts_by_session = {
                r[0]: int(r[1]) for r in cursor.fetchall() if r[0] is not None
            }

    latest_by_table_session: dict[tuple[str, date], dict[str, Any]] = {}
    records_by_table_session: dict[tuple[str, date], list[dict[str, Any]]] = {}
    for (
        job_id,
        target_session,
        business_table,
        status,
        expected_rows,
        verified_rows,
        capture_id,
        profile_revision,
        producer_version,
        profile_history_session_count,
        d1_history_session_count,
        calendar_revision,
        industry_snapshot_id,
        concept_snapshot_id,
        rule_ids,
        followup_target_sessions,
        request_key,
        completed_at,
        job_research_cutoff,
        stage_code_val,
    ) in rows:
        module_capture_id = int(capture_id) if capture_id is not None else None
        record = {
            "job_id": job_id,
            "stage_code": str(stage_code_val) if stage_code_val is not None else None,
            "target_session": target_session,
            "business_table": business_table,
            "status": str(status),
            "expected_rows": int(expected_rows) if expected_rows is not None else None,
            "verified_rows": int(verified_rows) if verified_rows is not None else None,
            "source_capture_id": module_capture_id,
            "profile_revision": profile_revision,
            "producer_version": producer_version,
            "profile_history_session_count": profile_history_session_count,
            "d1_history_session_count": d1_history_session_count,
            "calendar_revision": calendar_revision,
            "industry_snapshot_id": industry_snapshot_id,
            "concept_snapshot_id": concept_snapshot_id,
            "rule_ids": tuple(sorted(rule_ids)) if rule_ids is not None else None,
            "followup_target_sessions": (
                tuple(sorted(followup_target_sessions))
                if followup_target_sessions is not None
                else None
            ),
            "request_key": str(request_key) if request_key else None,
            "completed_at": completed_at,
            "job_research_cutoff": job_research_cutoff,
        }
        records_by_table_session.setdefault(
            (business_table, target_session), []
        ).append(record)
        prev = latest_by_table_session.get((business_table, target_session))
        if prev is None or int(job_id) > int(prev["job_id"]):
            latest_by_table_session[(business_table, target_session)] = record

    sessions_by_module: dict[str, set[date]] = {
        module: set() for module in _MODULE_PROGRESS_TABLES
    }
    captures_by_module_session: dict[tuple[str, date], set[int]] = {}
    completed_units_by_module: dict[str, list[dict[str, Any]]] = {
        module: [] for module in _MODULE_PROGRESS_TABLES
    }
    module_session_states: dict[str, dict[str, str]] = {
        module: {} for module in _MODULE_PROGRESS_TABLES
    }

    requested_rule_set = (
        frozenset(str(r) for r in observation_rule_ids)
        if observation_rule_ids is not None
        else None
    )
    _rule_sliced_tables = {
        "stock.source_rule_evaluations",
        "stock.source_research_observation_segment_days",
    }

    for module, required_tables in _MODULE_PROGRESS_TABLES.items():
        candidate_sessions = {
            sess for (tbl, sess) in latest_by_table_session if tbl in required_tables
        }
        for target_session in sorted(candidate_sessions):
            if fast_plan_mode and target_session in plan_records.get(module, {}):
                continue
            table_record_lists: list[list[dict[str, Any]]] = []
            missing_requested_rule_slice = False
            for tbl in required_tables:
                recs = list(records_by_table_session.get((tbl, target_session), ()))
                if tbl in _rule_sliced_tables and recs:
                    non_null_recs = [r for r in recs if r["rule_ids"] is not None]
                    if non_null_recs:
                        recs = non_null_recs
                    if requested_rule_set is not None:
                        exact = [
                            r
                            for r in recs
                            if r["rule_ids"] is not None
                            and frozenset(r["rule_ids"]) == requested_rule_set
                        ]
                        if exact:
                            recs = exact
                        else:
                            overlapping = [
                                r
                                for r in recs
                                if r["rule_ids"] is not None
                                and bool(frozenset(r["rule_ids"]) & requested_rule_set)
                            ]
                            if not overlapping:
                                recs = []
                            else:
                                subset_recs = [
                                    r
                                    for r in overlapping
                                    if frozenset(r["rule_ids"]).issubset(
                                        requested_rule_set
                                    )
                                ]
                                covered_subset = frozenset().union(
                                    *(frozenset(r["rule_ids"]) for r in subset_recs)
                                )
                                if covered_subset == requested_rule_set:
                                    recs = subset_recs
                                else:
                                    superset_recs = [
                                        r
                                        for r in overlapping
                                        if requested_rule_set.issubset(
                                            frozenset(r["rule_ids"])
                                        )
                                    ]
                                    if superset_recs:
                                        recs = superset_recs
                                    else:
                                        recs = overlapping
                                        missing_requested_rule_slice = True
                table_record_lists.append(recs)
            if module == "FORMAL_COHORT":
                from stock_a.storage.postgres.formal_cohort import (
                    ALL_FORMAL_COHORT_RULES,
                )

                expected_fc_stages = {
                    f"FORMAL_COHORT:{rule_id}" for rule_id in ALL_FORMAL_COHORT_RULES
                }
                for tbl_recs in table_record_lists:
                    fc_stages_present = {
                        r.get("stage_code")
                        for r in tbl_recs
                        if r and isinstance(r.get("stage_code"), str)
                    }
                    if not expected_fc_stages.issubset(fc_stages_present):
                        missing_requested_rule_slice = True
                        break
            if missing_requested_rule_slice or any(
                not recs for recs in table_record_lists
            ):
                module_session_states[module][target_session.isoformat()] = (
                    "NOT_COMPUTED"
                )
                continue
            table_records = [rec for recs in table_record_lists for rec in recs]
            assert all(rec is not None for rec in table_records)
            if any(rec["status"] == "RUNNING" for rec in table_records if rec):
                module_session_states[module][target_session.isoformat()] = "RUNNING"
                continue
            if any(
                rec["status"]
                in {
                    "FAILED",
                    "INTERRUPTED",
                    "BLOCKED",
                    "INCOMPLETE",
                    "NOT_COMPUTED",
                    "CLEARED",
                }
                for rec in table_records
                if rec
            ):
                module_session_states[module][target_session.isoformat()] = (
                    "FAILED_OR_INVALIDATED"
                )
                continue
            all_verified = all(
                rec is not None
                and rec["status"] in _COMPLETE_PROGRESS_STATUSES
                and rec["completed_at"] is not None
                and rec["expected_rows"] is not None
                and rec["verified_rows"] == rec["expected_rows"]
                for rec in table_records
            )
            if not all_verified:
                module_session_states[module][target_session.isoformat()] = (
                    "FAILED_OR_INVALIDATED"
                )
                continue
            if module == "TDX_SECTOR_MEMBERS" and any(
                rec["industry_snapshot_id"] is None
                or rec["concept_snapshot_id"] is None
                for rec in table_records
                if rec
            ):
                module_session_states[module][target_session.isoformat()] = (
                    "FAILED_OR_INVALIDATED"
                )
                continue
            # 核对当前PG有效业务表事实是否依然完整（绝不单凭历史 data_job_progress 放行 NO_CHANGE）
            fact_invalidated = False
            for rec in table_records:
                assert rec is not None
                tbl = rec["business_table"]
                if tbl not in existing_tables:
                    if not fast_plan_mode:
                        fact_invalidated = True
                        break
                    continue
                expected_cnt = int(rec["expected_rows"])
                actual_cnt: int | None = None
                if tbl == "stock.source_fep_baseline_facts":
                    job_cutoff = rec.get("job_research_cutoff")
                    raw_fep_sessions = rec.get("followup_target_sessions")
                    fep_sessions = tuple(
                        sorted(
                            {
                                d if isinstance(d, date) else date.fromisoformat(str(d))
                                for d in (raw_fep_sessions or ())
                                if d is not None
                            }
                        )
                    )
                    if job_cutoff is None or not fep_sessions:
                        # 历史旧记录未登记明确 followup_target_sessions 范围，不能以全 cutoff 聚合冒充完成。
                        fact_invalidated = True
                        break
                    if single_cursor_only or config is None:
                        fact_invalidated = True
                        break
                    eff_fep_cutoff = min(cutoff, job_cutoff)
                    from stock_a.storage.postgres.fep_baseline import (
                        inspect_fep_baseline_scope_completeness,
                    )

                    fep_scope_check = inspect_fep_baseline_scope_completeness(
                        config,
                        research_cutoff=eff_fep_cutoff,
                        target_sessions=fep_sessions,
                        rule_ids=(
                            "LAUNCH_CONFIRM",
                            "RECOVERY_TURN",
                            "s1",
                            "s2",
                            "seed",
                        ),
                        horizons=(1, 3, 5),
                        lightweight=fast_plan_mode,
                    )
                    if not fep_scope_check.get("is_complete"):
                        fact_invalidated = True
                        break
                    continue
                elif tbl == "stock.source_cohort_group_stats":
                    job_cutoff = rec.get("job_research_cutoff")
                    if job_cutoff is not None:
                        actual_cnt = cohort_counts_by_session_cutoff.get(
                            (target_session, job_cutoff), 0
                        )
                elif tbl == "stock.source_baostock_stock_basic":
                    cap_id = rec.get("source_capture_id")
                    if cap_id is not None:
                        actual_cnt = basic_counts_by_capture.get(int(cap_id), 0)
                elif tbl == "stock.source_raw_daily":
                    # K01：按业务日与合法双坐标覆盖核验完成状态，代表捕获 ID 仅作来源追溯，不作为全日过滤键。
                    if target_session in price_ledger_invalidated_days:
                        actual_cnt = -1
                    elif (
                        fast_plan_mode
                        and target_session in price_ledger_complete_counts
                    ):
                        actual_cnt = price_ledger_complete_counts[target_session]
                    else:
                        total_cnt = price_total_rows_by_session.get(target_session, 0)
                        raw_cnt = price_verified_raw_by_session.get(target_session, 0)
                        qfq_cnt = price_verified_qfq_by_session.get(target_session, 0)
                        if total_cnt == raw_cnt == qfq_cnt and (
                            target_session not in price_ledger_complete_counts
                            or price_ledger_complete_counts[target_session] == total_cnt
                        ):
                            actual_cnt = total_cnt
                        else:
                            actual_cnt = -1
                elif tbl in {
                    "stock.source_baostock_session_directory",
                    "stock.source_market_index_daily",
                }:
                    cap_id = rec.get("source_capture_id")
                    if cap_id is not None:
                        by_session = cumulative_counts_by_capture.get(tbl, {}).get(
                            int(cap_id), {}
                        )
                        actual_cnt = sum(
                            count
                            for session_date, count in by_session.items()
                            if session_date <= target_session
                        )
                elif tbl in tdx_snapshot_counts:
                    snap_ids = {
                        int(s)
                        for s in (
                            rec.get("industry_snapshot_id"),
                            rec.get("concept_snapshot_id"),
                        )
                        if s is not None
                    }
                    if snap_ids:
                        actual_cnt = sum(
                            tdx_snapshot_counts[tbl].get(sid, 0) for sid in snap_ids
                        )
                elif tbl in _MULTI_SLICE_FACT_TABLES:
                    actual_cnt = scoped_fact_counts.get(
                        (rec["job_id"], tbl, target_session)
                    )
                elif tbl in fact_counts_by_table_session:
                    actual_cnt = fact_counts_by_table_session[tbl].get(
                        target_session, 0
                    )

                if actual_cnt is None:
                    if not fast_plan_mode:
                        fact_invalidated = True
                        break
                    continue
                if actual_cnt < 0 or actual_cnt != expected_cnt:
                    fact_invalidated = True
                    break
            if not fact_invalidated and module == "D2_LIFECYCLE":
                pb_scen_cnt = pb_scen_counts_by_session.get(target_session, 0)
                pb_adm_cnt = pb_adm_counts_by_session.get(target_session, 0)
                seed_cnt = fact_counts_by_table_session.get(
                    "stock.source_pool_seed_day_facts", {}
                ).get(target_session, 0)
                if (
                    target_session in pb_cont_incomplete_sessions
                    or pb_scen_cnt != pb_adm_cnt
                    or (
                        seed_cnt > 0
                        and (pb_scen_cnt == 0 or pb_scen_cnt < seed_cnt * 2)
                    )
                ):
                    fact_invalidated = True
                if not fact_invalidated and fast_plan_mode:
                    # 同步核对 D0 上游进度未失效
                    for d0_dep_tbl in (
                        "stock.source_d0_scenario_day_facts",
                        "stock.source_d0_formal_admission_day_facts",
                    ):
                        d0_rec = latest_by_table_session.get(
                            (d0_dep_tbl, target_session)
                        )
                        if (
                            d0_rec is None
                            or d0_rec["status"] not in _COMPLETE_PROGRESS_STATUSES
                            or d0_rec["completed_at"] is None
                            or d0_rec["expected_rows"] is None
                            or d0_rec["verified_rows"] != d0_rec["expected_rows"]
                        ):
                            fact_invalidated = True
                            break
            if fact_invalidated:
                module_session_states[module][target_session.isoformat()] = (
                    "FAILED_OR_INVALIDATED"
                )
                continue

            is_empty_result = all(
                rec is not None and rec["expected_rows"] == 0 for rec in table_records
            )
            module_session_states[module][target_session.isoformat()] = (
                "COMPLETED_EMPTY" if is_empty_result else "COMPLETED_WITH_ROWS"
            )
            sessions_by_module[module].add(target_session)
            capture_ids_for_day = {
                rec["source_capture_id"]
                for rec in table_records
                if rec and rec["source_capture_id"] is not None
            }
            rep = table_records[0]
            assert rep is not None
            rep_capture_id = (
                next(iter(capture_ids_for_day))
                if len(capture_ids_for_day) == 1
                else rep["source_capture_id"]
            )
            if rep_capture_id is not None:
                captures_by_module_session.setdefault(
                    (module, target_session), set()
                ).add(int(rep_capture_id))
            completed_units_by_module[module].append(
                {
                    "job_id": str(rep["job_id"]),
                    "target_session": target_session.isoformat(),
                    "completion_state": module_session_states[module][
                        target_session.isoformat()
                    ],
                    "source_capture_id": rep_capture_id,
                    "source_capture_ids_by_coordinate": (
                        {
                            "RAW_UNADJUSTED": rep_capture_id,
                            "FORWARD_ADJUSTED": rep_capture_id,
                        }
                        if module != "TDX_SECTOR_MEMBERS" and rep_capture_id is not None
                        else {}
                    ),
                    "industry_snapshot_id": rep["industry_snapshot_id"],
                    "concept_snapshot_id": rep["concept_snapshot_id"],
                    "profile_revision": rep["profile_revision"],
                    "producer_version": rep["producer_version"],
                    "request_key": rep["request_key"],
                    "business_tables": [
                        {
                            "business_table": rec["business_table"],
                            "expected_rows": int(rec["expected_rows"]),
                            "verified_rows": int(rec["verified_rows"]),
                            "source_capture_id": rec["source_capture_id"],
                            "source_capture_ids_by_coordinate": (
                                {
                                    "RAW_UNADJUSTED": rec["source_capture_id"],
                                    "FORWARD_ADJUSTED": rec["source_capture_id"],
                                }
                                if module != "TDX_SECTOR_MEMBERS"
                                and rec["source_capture_id"] is not None
                                else {}
                            ),
                            "profile_revision": rec["profile_revision"],
                            "producer_version": rec["producer_version"],
                            "profile_history_session_count": rec[
                                "profile_history_session_count"
                            ],
                            "d1_history_session_count": rec["d1_history_session_count"],
                            "calendar_revision": rec["calendar_revision"],
                            "industry_snapshot_id": rec["industry_snapshot_id"],
                            "concept_snapshot_id": rec["concept_snapshot_id"],
                            "request_key": rec["request_key"],
                        }
                        for rec in sorted(
                            (r for r in table_records if r is not None),
                            key=lambda item: item["business_table"],
                        )
                    ],
                }
            )

    for module, days in plan_records.items():
        if module not in sessions_by_module:
            continue
        existing_unit_days = {
            u["target_session"] for u in completed_units_by_module[module]
        }
        mod_ledger = ledger_by_module.get(module, {})
        for day, (state, count) in days.items():
            day_iso = day.isoformat()
            if state == "COMPLETE":
                if fast_plan_mode:
                    sessions_by_module[module].add(day)
                    comp_state = (
                        "COMPLETED_EMPTY" if count == 0 else "COMPLETED_WITH_ROWS"
                    )
                    module_session_states[module][day_iso] = comp_state
                    if day_iso not in existing_unit_days:
                        day_recs = [
                            rec
                            for (_sk, d), rec in mod_ledger.items()
                            if d == day and rec["completeness_status"] == "COMPLETE"
                        ]

                        def _unique_ledger_meta(field: str) -> Any:
                            vals = {
                                r.get(field)
                                for r in day_recs
                                if r.get(field) is not None
                            }
                            return next(iter(vals)) if len(vals) == 1 else None

                        cal_rev = _unique_ledger_meta("calendar_revision")
                        prof_win = _unique_ledger_meta("profile_history_session_count")
                        d1_win = _unique_ledger_meta("d1_history_session_count")
                        ind_snap = _unique_ledger_meta("industry_snapshot_id")
                        con_snap = _unique_ledger_meta("concept_snapshot_id")
                        req_tbls = sorted(_MODULE_PROGRESS_TABLES.get(module, ()))
                        # D05：绝不将模块总行数复制到每张分表，也不拼接任意第一条非空记录的元数据；
                        # 单表模块直接填真实行数，多表模块优先取同日已验证且未失效的真实分表进度计数，缺证明确 None。
                        prog_tbl_recs = [
                            latest_by_table_session.get((tbl_name, day))
                            for tbl_name in req_tbls
                        ]
                        prog_tbl_valid = (
                            len(req_tbls) > 1
                            and all(
                                r is not None
                                and r["status"] in _COMPLETE_PROGRESS_STATUSES
                                and r["completed_at"] is not None
                                and r["expected_rows"] is not None
                                and r["verified_rows"] == r["expected_rows"]
                                for r in prog_tbl_recs
                            )
                            and sum(
                                int(r["verified_rows"])
                                for r in prog_tbl_recs
                                if r is not None
                            )
                            == int(count)
                        )
                        bt_entries: list[dict[str, Any]] = []
                        for tbl_name, p_rec in zip(req_tbls, prog_tbl_recs):
                            if len(req_tbls) == 1:
                                tbl_exp: int | None = int(count)
                                tbl_ver: int | None = int(count)
                            elif prog_tbl_valid and p_rec is not None:
                                tbl_exp = int(p_rec["expected_rows"])
                                tbl_ver = int(p_rec["verified_rows"])
                            else:
                                tbl_exp = None
                                tbl_ver = None
                            bt_entries.append(
                                {
                                    "business_table": tbl_name,
                                    "expected_rows": tbl_exp,
                                    "verified_rows": tbl_ver,
                                    "source_capture_id": None,
                                    "source_capture_ids_by_coordinate": {},
                                    "profile_revision": None,
                                    "producer_version": None,
                                    "profile_history_session_count": prof_win,
                                    "d1_history_session_count": d1_win,
                                    "calendar_revision": cal_rev,
                                    "industry_snapshot_id": ind_snap,
                                    "concept_snapshot_id": con_snap,
                                    "request_key": None,
                                }
                            )
                        completed_units_by_module[module].append(
                            {
                                "job_id": None,
                                "target_session": day_iso,
                                "completion_state": comp_state,
                                "module_row_count": int(count),
                                "source_capture_id": None,
                                "source_capture_ids_by_coordinate": {},
                                "industry_snapshot_id": ind_snap,
                                "concept_snapshot_id": con_snap,
                                "profile_revision": None,
                                "producer_version": None,
                                "request_key": None,
                                "from_completeness_ledger": True,
                                "business_tables": bt_entries,
                            }
                        )
                        existing_unit_days.add(day_iso)
            else:
                sessions_by_module[module].discard(day)
                module_session_states[module][day_iso] = state
                completed_units_by_module[module] = [
                    unit
                    for unit in completed_units_by_module[module]
                    if unit["target_session"] != day_iso
                ]
    # 任何到期型/规则型/区间型模块只要台账中当日任一相关 scope 标为 STALE/INCOMPLETE，严禁通过旧进度兜底放行。
    for module in (
        "FORWARD_PATH",
        "SECTOR_FOLLOWUP",
        "FORMAL_BENCHMARK_M5",
        "FORMAL_STRUCTURE_EVENTS",
        "FEP_BASELINE",
        "COHORT_STATS",
        "FOCUS_RESEARCH_CONTEXT",
        "OBSERVATION_SEGMENTS",
    ):
        if module not in sessions_by_module:
            continue
        for (_scope, day), record in ledger_by_module.get(module, {}).items():
            status = record["completeness_status"]
            if status in ("STALE", "INCOMPLETE"):
                sessions_by_module[module].discard(day)
                module_session_states[module][day.isoformat()] = status
                completed_units_by_module[module] = [
                    unit
                    for unit in completed_units_by_module[module]
                    if unit["target_session"] != day.isoformat()
                ]

    completed_sessions = {
        module: sorted(day.isoformat() for day in sessions)
        for module, sessions in sessions_by_module.items()
    }
    watermarks = {
        module: dates[-1] if dates else None
        for module, dates in completed_sessions.items()
    }
    latest_captures = {}
    for module, watermark in watermarks.items():
        if watermark is None:
            latest_captures[module] = None
            continue
        capture_ids = captures_by_module_session.get(
            (module, date.fromisoformat(watermark)), set()
        )
        latest_captures[module] = (
            next(iter(capture_ids)) if len(capture_ids) == 1 else None
        )
    for units in completed_units_by_module.values():
        units.sort(
            key=lambda item: (
                item["target_session"],
                item["source_capture_id"] or 0,
                item["industry_snapshot_id"] or 0,
                item["concept_snapshot_id"] or 0,
            )
        )
    result = {
        "completed_sessions_by_module": completed_sessions,
        "latest_completed_by_module": watermarks,
        "completed_units_by_module": completed_units_by_module,
        "module_completed_sessions": completed_sessions,
        "module_completion_watermarks": watermarks,
        "module_completion_source_captures": latest_captures,
        "module_session_states": module_session_states,
    }
    return result


def check_d2_lifecycle_day_completion_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
    allow_fact_only_when_no_progress: bool = False,
) -> dict[str, Any]:
    """有界单日只读核对D2生命周期及PB/CONT四场景真实完成状态（与FILL水位线同口径）。"""
    from stock_a.storage.postgres.completeness_ledger import (
        get_module_session_read_state_in_cursor,
    )

    ledger = get_module_session_read_state_in_cursor(
        cursor,
        module_code="D2_LIFECYCLE",
        target_session=target_session,
        legacy_readback=True,
    )
    if ledger["recorded"]:
        return {
            "is_complete": not ledger["blocked"],
            "reason": "R04_FORMAL_LIFECYCLE_LEDGER_UNAVAILABLE"
            if ledger["blocked"]
            else None,
        }
    required_tables = tuple(sorted(_MODULE_PROGRESS_TABLES["D2_LIFECYCLE"]))
    cursor.execute(
        """SELECT DISTINCT ON (p.business_table)
                  p.business_table, p.status, p.expected_rows, p.verified_rows, p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table=ANY(%s::text[])
             AND NOT (
                 p.status='NO_CHANGE'
                 AND p.completed_at IS NULL
                 AND p.expected_rows IS NULL
             )
           ORDER BY p.business_table,
                    COALESCE(p.updated_at, j.updated_at) DESC,
                    p.job_id DESC""",
        (target_session, list(required_tables)),
    )
    progress_rows = cursor.fetchall()
    has_progress_records = bool(progress_rows)
    expected_by_table: dict[str, int] = {}
    if not has_progress_records and allow_fact_only_when_no_progress:
        pass
    elif len(progress_rows) < len(required_tables):
        return {
            "is_complete": False,
            "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
        }
    else:
        for tbl, status, expected_rows, verified_rows, completed_at in progress_rows:
            if (
                str(status) not in _COMPLETE_PROGRESS_STATUSES
                or completed_at is None
                or expected_rows is None
                or int(verified_rows) != int(expected_rows)
            ):
                return {
                    "is_complete": False,
                    "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
                }
            expected_by_table[str(tbl)] = int(expected_rows)
    cursor.execute(
        """
        SELECT
            (SELECT count(*)::bigint FROM stock.d2_episode_day_states
             WHERE entity_type = 'STOCK' AND calendar_id = %s AND rule_identity = %s AND session_date = %s),
            (SELECT count(*)::bigint FROM stock.d2_primary_episode_day_facts
             WHERE entity_type = 'STOCK' AND calendar_id = %s AND rule_identity = %s AND session_date = %s),
            (SELECT count(*)::bigint FROM stock.stock_risk_day_facts WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.stock_priority_day_facts WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.stock_radar_day_events WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.stock_near_miss_day_facts WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.d0_parent_scenario_detail_facts WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.source_pool_seed_day_facts WHERE target_session = %s),
            (SELECT count(*)::bigint FROM stock.source_d0_scenario_day_facts
             WHERE target_session = %s AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')),
            (SELECT count(*)::bigint FROM stock.source_d0_formal_admission_day_facts
             WHERE target_session = %s AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')),
            (SELECT count(*)::bigint
             FROM stock.source_pool_seed_day_facts seed
             CROSS JOIN (VALUES ('STRONG_PULLBACK'), ('TREND_CONTINUE')) AS sc(scenario)
             LEFT JOIN stock.source_d0_scenario_day_facts s
               ON s.target_session = seed.target_session
              AND s.source_symbol = seed.source_symbol
              AND s.scenario = sc.scenario
             LEFT JOIN stock.source_d0_formal_admission_day_facts a
               ON a.raw_fact_id = s.id
              AND a.target_session = seed.target_session
              AND a.source_symbol = seed.source_symbol
              AND a.scenario = sc.scenario
             WHERE seed.target_session = %s
               AND (s.id IS NULL OR a.id IS NULL))
        """,
        (
            calendar_id,
            rule_identity,
            target_session,
            calendar_id,
            rule_identity,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
            target_session,
        ),
    )
    (
        d2_cnt,
        pri_cnt,
        risk_cnt,
        prio_cnt,
        radar_cnt,
        nm_cnt,
        detail_cnt,
        seed_cnt,
        pb_scen_cnt,
        pb_adm_cnt,
        pb_missing_key_cnt,
    ) = (int(v) for v in cursor.fetchone())
    actual_by_table = {
        "stock.d2_episode_day_states": d2_cnt,
        "stock.d2_primary_episode_day_facts": pri_cnt,
        "stock.stock_risk_day_facts": risk_cnt,
        "stock.stock_priority_day_facts": prio_cnt,
        "stock.stock_radar_day_events": radar_cnt,
        "stock.stock_near_miss_day_facts": nm_cnt,
        "stock.d0_parent_scenario_detail_facts": detail_cnt,
    }
    for tbl, expected_cnt in expected_by_table.items():
        if actual_by_table.get(tbl) != expected_cnt:
            return {
                "is_complete": False,
                "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
            }
    if not has_progress_records and seed_cnt == 0:
        return {
            "is_complete": False,
            "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
        }
    if seed_cnt > 0 and (
        pri_cnt != seed_cnt or risk_cnt != seed_cnt or prio_cnt != seed_cnt
    ):
        return {
            "is_complete": False,
            "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
        }
    if (
        pb_missing_key_cnt > 0
        or pb_scen_cnt != pb_adm_cnt
        or (seed_cnt > 0 and (pb_scen_cnt == 0 or pb_scen_cnt < seed_cnt * 2))
    ):
        return {
            "is_complete": False,
            "reason": "R04_FORMAL_LIFECYCLE_NOT_COMPUTED",
        }
    return {
        "is_complete": True,
        "reason": "OK",
    }
