"""初始化与手动日更任务的typed PostgreSQL状态。"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
import copy
from datetime import date
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import threading
from typing import Any
from uuid import UUID

from . import business_reset, source_raw


def _fast_fraction_from_scalar(val: Any) -> Fraction | None:
    """将 int/Decimal/str 精确转换为 Fraction（整数 Decimal 走快路径，语义与 Fraction(str(val)) 完全一致）。"""
    if val is None:
        return None
    if type(val) is int:
        return Fraction(val)
    if isinstance(val, Decimal):
        try:
            if not val.is_finite():
                return None
            val_int = int(val)
            if val == val_int:
                return Fraction(val_int)
            return Fraction(val)
        except (TypeError, ValueError, ArithmeticError):
            return None
    try:
        return Fraction(str(val))
    except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
        return None


def _fast_fraction_pair(
    num: Any, den: Any, *, positive_den_only: bool = False
) -> Fraction | None:
    """将分子/分母精确转换为 Fraction（整数 Decimal 走快路径，与 Fraction(str(num))/Fraction(str(den)) 完全一致）。"""
    if num is None or den is None:
        return None
    if type(num) is int and type(den) is int:
        if (positive_den_only and den <= 0) or den == 0:
            return None
        return Fraction(num, den)
    if isinstance(num, Decimal) and isinstance(den, Decimal):
        try:
            if not num.is_finite() or not den.is_finite():
                return None
            if (positive_den_only and den <= 0) or den == 0:
                return None
            n_int = int(num)
            d_int = int(den)
            if num == n_int and den == d_int:
                return Fraction(n_int, d_int)
            return Fraction(num) / Fraction(den)
        except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
            return None
    try:
        den_f = Fraction(str(den))
        if (positive_den_only and den_f <= 0) or den_f == 0:
            return None
        return Fraction(str(num)) / den_f
    except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
        return None


_RAW_DAILY_BUCKET_CACHE_LOCK = threading.Lock()
_RAW_DAILY_BUCKET_CACHE: dict[
    tuple[Any, ...], tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]
] = {}
_RAW_DAILY_CAPTURE_COUNTS_CACHE: dict[tuple[Any, ...], dict[tuple[int, date], int]] = {}
_WATERMARKS_MEM_CACHE_LOCK = threading.Lock()
_WATERMARKS_MEM_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_MATURATION_SCOPE_MEM_CACHE_LOCK = threading.Lock()
_MATURATION_SCOPE_MEM_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_FEP_SCOPE_MEM_CACHE_LOCK = threading.Lock()
_FEP_SCOPE_MEM_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}


def clear_watermark_caches() -> None:
    """在业务表或任务进度写入、清理边界显式清除进程级模块完成水位、成熟度与FEP范围缓存。"""
    with _WATERMARKS_MEM_CACHE_LOCK:
        _WATERMARKS_MEM_CACHE.clear()
    with _MATURATION_SCOPE_MEM_CACHE_LOCK:
        _MATURATION_SCOPE_MEM_CACHE.clear()
    with _FEP_SCOPE_MEM_CACHE_LOCK:
        _FEP_SCOPE_MEM_CACHE.clear()


def clear_raw_coverage_caches() -> None:
    """在 Raw/捕获写入、修订或清理边界显式清除进程级 Raw 覆盖、水位、成熟度与FEP范围缓存。"""
    with _RAW_DAILY_BUCKET_CACHE_LOCK:
        _RAW_DAILY_BUCKET_CACHE.clear()
        _RAW_DAILY_CAPTURE_COUNTS_CACHE.clear()
    with _WATERMARKS_MEM_CACHE_LOCK:
        _WATERMARKS_MEM_CACHE.clear()
    with _MATURATION_SCOPE_MEM_CACHE_LOCK:
        _MATURATION_SCOPE_MEM_CACHE.clear()
    with _FEP_SCOPE_MEM_CACHE_LOCK:
        _FEP_SCOPE_MEM_CACHE.clear()


def _read_watermarks_mem_cache_key(
    cursor: Any,
    cutoff: date,
    observation_rule_ids: tuple[str, ...] | None,
) -> tuple[Any, ...]:
    """构造完备的水位与成熟度缓存失效指纹：覆盖捕获、任务进度与全库 stock 表实时写统计。"""
    req_cache = _WATERMARK_REQUEST_CACHE.get()
    req_fp_key = ("__wm_fp__", cutoff, observation_rule_ids)
    if req_cache is not None and req_fp_key in req_cache:
        return req_cache[req_fp_key]  # type: ignore[return-value]
    raw_key = _read_raw_capture_cache_key(cursor, cutoff)
    cursor.execute(
        """SELECT j.cnt, j.max_upd, j.max_comp,
                  p.cnt, p.max_upd, p.max_comp, p.sum_ver, p.sum_exp,
                  st.cnt, st.sum_ins, st.sum_upd, st.sum_del, st.sum_live,
                  cls.sum_filenode
           FROM (
               SELECT count(*)::bigint AS cnt,
                      max(updated_at) AS max_upd,
                      max(completed_at) AS max_comp
               FROM stock.data_jobs
           ) j
           CROSS JOIN (
               SELECT count(*)::bigint AS cnt,
                      max(updated_at) AS max_upd,
                      max(completed_at) AS max_comp,
                      coalesce(sum(verified_rows), 0)::bigint AS sum_ver,
                      coalesce(sum(expected_rows), 0)::bigint AS sum_exp
               FROM stock.data_job_progress
           ) p
           CROSS JOIN (
               SELECT count(*)::bigint AS cnt,
                      coalesce(sum(n_tup_ins), 0)::bigint AS sum_ins,
                      coalesce(sum(n_tup_upd), 0)::bigint AS sum_upd,
                      coalesce(sum(n_tup_del), 0)::bigint AS sum_del,
                      coalesce(sum(n_live_tup), 0)::bigint AS sum_live
               FROM pg_stat_user_tables
               WHERE schemaname='stock'
           ) st
           CROSS JOIN (
               SELECT coalesce(sum(c.relfilenode::bigint), 0)::bigint AS sum_filenode
               FROM pg_class c
               JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname='stock' AND c.relkind='r'
           ) cls"""
    )
    fp = (raw_key, observation_rule_ids, cursor.fetchone())
    if req_cache is not None:
        req_cache[req_fp_key] = fp  # type: ignore[assignment]
    return fp


def _read_raw_capture_cache_key(cursor: Any, cutoff: date) -> tuple[Any, ...]:
    req_cache = _WATERMARK_REQUEST_CACHE.get()
    req_raw_key = ("__raw_fp__", cutoff)
    if req_cache is not None and req_raw_key in req_cache:
        return req_cache[req_raw_key]  # type: ignore[return-value]
    cursor.execute(
        """SELECT sc.max_cid, sc.cnt, sc.max_val, sc.sum_req_sym, sc.max_end,
                  rq.max_upd, rq.cnt, rq.done_cnt, rq.max_comp_sess, rq.sum_resp,
                  (SELECT coalesce(min(id), 0)::bigint FROM stock.source_raw_daily),
                  (SELECT coalesce(max(id), 0)::bigint FROM stock.source_raw_daily)
           FROM (
               SELECT coalesce(max(capture_id), 0)::bigint AS max_cid,
                      count(*)::bigint AS cnt,
                      max(validated_at) AS max_val,
                      coalesce(sum(requested_symbol_count), 0)::bigint AS sum_req_sym,
                      max(range_end_session) AS max_end
               FROM stock.source_captures
           ) sc
           CROSS JOIN (
               SELECT max(updated_at) AS max_upd,
                      count(*)::bigint AS cnt,
                      count(*) FILTER (
                          WHERE request_status IN ('COMPLETED','NO_DATA')
                      )::bigint AS done_cnt,
                      max(completed_through_session) AS max_comp_sess,
                      coalesce(sum(response_row_count), 0)::bigint AS sum_resp
               FROM stock.source_capture_requests
           ) rq"""
    )
    res = (cutoff, cursor.fetchone())
    if req_cache is not None:
        req_cache[req_raw_key] = res  # type: ignore[assignment]
    return res


_WATERMARK_REQUEST_CACHE: ContextVar[dict[tuple[Any, ...], dict[str, Any]] | None] = (
    ContextVar("_WATERMARK_REQUEST_CACHE", default=None)
)


@contextmanager
def readonly_watermark_cache() -> Iterator[None]:
    """仅在单次 capabilities/plan 只读请求内复用同参水位查询与只读连接，请求结束立即失效。"""
    token = _WATERMARK_REQUEST_CACHE.set({})
    try:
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

_CLEANUP_MODULES = {
    "CORE_PROFILE": {
        "parent_table": "stock.source_symbol_price_profiles",
        "child_table": None,
        "cleanup_tables": ("stock.source_symbol_price_profiles",),
        "progress_tables": ("stock.source_symbol_price_profiles",),
        "algorithm_column": "producer_version",
        "algorithm_label": "Core/Profile生产者版本",
    },
    "MARKET_BREADTH": {
        "parent_table": "stock.source_market_breadth_days",
        "child_table": "stock.source_market_breadth_symbols",
        "cleanup_tables": (
            "stock.source_market_breadth_change_days",
            "stock.source_market_breadth_symbols",
            "stock.source_market_breadth_days",
            "stock.r03_formal_market_breadth_facts",
        ),
        "progress_tables": (
            "stock.source_market_breadth_change_days",
            "stock.source_market_breadth_symbols",
            "stock.source_market_breadth_days",
            "stock.r03_formal_market_breadth_facts",
        ),
        "algorithm_column": "contract_version",
        "algorithm_label": "市场宽度合同版本",
    },
    "D1": {
        "parent_table": "stock.source_d1_structure_day_facts",
        "child_table": "stock.source_d1_material_anchor_day_facts",
        "cleanup_tables": (
            "stock.source_research_enrollments",
            "stock.source_rule_evaluations",
            "stock.source_d1_anchor_day_observations",
            "stock.source_d1_anchors",
            "stock.source_d1_material_anchor_day_facts",
            "stock.source_d1_structure_day_facts",
        ),
        "progress_tables": (
            "stock.source_d1_material_anchor_day_facts",
            "stock.source_d1_structure_day_facts",
        ),
        "row_checked_fk_tables": frozenset(
            {
                "stock.source_research_observation_segment_days",
                "stock.source_rps_pulse_t0_change_facts",
                "stock.source_t0_early_observation_facts",
            }
        ),
        "required_relations": (
            (
                "stock.source_rule_evaluations",
                "stock.source_research_enrollments",
            ),
            (
                "stock.source_d1_structure_day_facts",
                "stock.source_d1_material_anchor_day_facts",
            ),
            (
                "stock.source_rule_evaluations",
                "stock.source_research_observation_segment_days",
            ),
            (
                "stock.source_rule_evaluations",
                "stock.source_rps_pulse_t0_change_facts",
            ),
            (
                "stock.source_rule_evaluations",
                "stock.source_t0_early_observation_facts",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_research_observation_segment_days",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_rps_pulse_t0_change_facts",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_t0_early_observation_facts",
            ),
        ),
        "algorithm_column": "producer_version",
        "algorithm_label": "D1生产者版本",
    },
    "D0": {
        "parent_table": "stock.source_d0_scenario_day_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.source_research_enrollments",
            "stock.source_d0_launch_day_facts",
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_scenario_day_facts",
        ),
        "progress_tables": (
            "stock.source_d0_scenario_day_facts",
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_launch_day_facts",
            "stock.source_research_enrollments",
        ),
        "row_checked_fk_tables": frozenset(
            {
                "stock.source_d0_formal_admission_day_facts",
                "stock.source_research_observation_segment_days",
                "stock.source_rps_pulse_t0_change_facts",
                "stock.source_t0_early_observation_facts",
            }
        ),
        "required_relations": (
            (
                "stock.source_d0_launch_day_facts",
                "stock.source_research_enrollments",
            ),
            (
                "stock.source_d0_scenario_day_facts",
                "stock.source_d0_formal_admission_day_facts",
            ),
            (
                "stock.source_pool_seed_day_facts",
                "stock.source_d0_formal_admission_day_facts",
            ),
            (
                "stock.source_d0_launch_day_facts",
                "stock.source_t0_early_observation_facts",
            ),
            (
                "stock.source_pool_seed_day_facts",
                "stock.source_t0_early_observation_facts",
            ),
            (
                "stock.source_pool_seed_day_facts",
                "stock.source_rps_pulse_t0_change_facts",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_research_observation_segment_days",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_rps_pulse_t0_change_facts",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_t0_early_observation_facts",
            ),
        ),
        "algorithm_column": "producer_version",
        "algorithm_label": "D0/Seed生产者版本",
    },
    "FOCUS_FORMAL": {
        "parent_table": "stock.source_d0_formal_admission_day_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.source_t0_early_observation_facts",
            "stock.source_research_enrollments",
            "stock.source_rule_evaluations",
            "stock.source_d0_formal_admission_day_facts",
        ),
        "progress_tables": (
            "stock.source_d0_formal_admission_day_facts",
            "stock.source_rule_evaluations",
            "stock.source_t0_early_observation_facts",
        ),
        "row_checked_fk_tables": frozenset(
            {
                "stock.source_research_observation_segment_days",
                "stock.source_rps_pulse_t0_change_facts",
            }
        ),
        "algorithm_column": "raw_producer_version",
        "algorithm_label": "Focus正式准入生产者版本",
    },
    "SECTOR_PULSE": {
        "parent_table": "stock.source_sector_cross_period_pulse_facts",
        "child_table": None,
        "cleanup_tables": ("stock.source_sector_cross_period_pulse_facts",),
        "progress_tables": (
            "stock.source_sector_cross_period_pulse_facts",
            "stock.source_sector_pulse_adjacent_transitions",
        ),
        "algorithm_column": "algorithm_contract",
        "algorithm_label": "行业/GN概念PULSE算法版本",
    },
    "SECTOR_TRANSITION": {
        "parent_table": "stock.source_sector_pulse_adjacent_transitions",
        "child_table": None,
        "cleanup_tables": ("stock.source_sector_pulse_adjacent_transitions",),
        "progress_tables": ("stock.source_sector_pulse_adjacent_transitions",),
        "algorithm_column": "transition_contract",
        "algorithm_label": "板块相邻转移合同版本",
    },
    "SECTOR_FOLLOWUP": {
        "parent_table": "stock.source_sector_pulse_followup_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.source_sector_pulse_cohort_reason_facts",
            "stock.source_sector_pulse_cohort_group_facts",
            "stock.source_sector_pulse_followup_facts",
        ),
        "progress_tables": (
            "stock.source_sector_pulse_followup_facts",
            "stock.source_sector_pulse_cohort_group_facts",
            "stock.source_sector_pulse_cohort_reason_facts",
        ),
        "required_relations": (
            (
                "stock.source_sector_pulse_cohort_group_facts",
                "stock.source_sector_pulse_cohort_reason_facts",
            ),
        ),
        "algorithm_column": "followup_contract",
        "algorithm_label": "板块跨日后继合同版本",
    },
    "R03_SECTOR_NATIVE": {
        "parent_table": "stock.r03_sector_native_day_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.r03_sector_loo_candidate_facts",
            "stock.r03_sector_loo_support_facts",
            "stock.r03_sector_overlap_pair_facts",
            "stock.r03_sector_overlap_board_facts",
            "stock.r03_sector_overlap_clusters",
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_rotation_day_states",
            "stock.r03_sector_rotation_basket_members",
            "stock.r03_sector_rotation_episodes",
            "stock.r03_sector_native_day_facts",
        ),
        "progress_tables": ("stock.r03_sector_native_day_facts",),
        "algorithm_column": None,
        "algorithm_label": "R03正式板块Native与资格合同版本",
    },
    "R03_SECTOR_ROTATION": {
        "parent_table": "stock.r03_sector_rotation_episodes",
        "child_table": "stock.r03_sector_rotation_board_day_facts",
        "cleanup_tables": (
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_rotation_day_states",
            "stock.r03_sector_rotation_basket_members",
            "stock.r03_sector_rotation_episodes",
        ),
        "progress_tables": (
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_rotation_episodes",
            "stock.r03_sector_rotation_basket_members",
            "stock.r03_sector_rotation_day_states",
        ),
        "algorithm_column": None,
        "algorithm_label": "R03正式Rotation生命周期合同版本",
    },
    "R03_SECTOR_OVERLAP": {
        "parent_table": "stock.r03_sector_overlap_clusters",
        "child_table": "stock.r03_sector_overlap_board_facts",
        "cleanup_tables": (
            "stock.r03_sector_overlap_pair_facts",
            "stock.r03_sector_overlap_board_facts",
            "stock.r03_sector_overlap_clusters",
        ),
        "progress_tables": (
            "stock.r03_sector_overlap_clusters",
            "stock.r03_sector_overlap_board_facts",
        ),
        "algorithm_column": None,
        "algorithm_label": "R03正式Overlap聚类合同版本",
    },
    "R03_SECTOR_LOO": {
        "parent_table": "stock.r03_sector_loo_support_facts",
        "child_table": "stock.r03_sector_loo_candidate_facts",
        "cleanup_tables": (
            "stock.r03_sector_loo_candidate_facts",
            "stock.r03_sector_loo_support_facts",
        ),
        "progress_tables": (
            "stock.r03_sector_loo_support_facts",
            "stock.r03_sector_loo_candidate_facts",
        ),
        "algorithm_column": None,
        "algorithm_label": "R03正式LOO支持板块合同版本",
    },
    "D2_LIFECYCLE": {
        "parent_table": "stock.d2_episode_day_states",
        "child_table": None,
        "cleanup_tables": (
            "stock.stock_near_miss_day_facts",
            "stock.stock_radar_day_events",
            "stock.stock_priority_day_facts",
            "stock.stock_risk_day_facts",
            "stock.d2_primary_episode_day_facts",
            "stock.d2_episode_day_states",
            "stock.d2_parent_peak_events",
            "stock.d2_episodes",
            "stock.d0_parent_scenario_detail_facts",
            "stock.formal_focus_episode_day_facts",
            "stock.formal_structure_first_events",
            "stock.formal_m5_control_outcomes",
            "stock.formal_m5_matched_controls",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_forward_benchmark_members",
            "stock.formal_research_observations",
            "stock.formal_cohort_event_subrows",
            "stock.formal_cohort_evaluations",
        ),
        "progress_tables": (
            "stock.d2_episode_day_states",
            "stock.d2_primary_episode_day_facts",
            "stock.stock_risk_day_facts",
            "stock.stock_priority_day_facts",
            "stock.stock_radar_day_events",
            "stock.stock_near_miss_day_facts",
            "stock.d0_parent_scenario_detail_facts",
        ),
        "algorithm_column": "rule_identity",
        "algorithm_label": "R04正式D2生命周期与下游投影",
    },
    "PRICE_LIMITS": {
        "parent_table": "stock.source_price_limit_day_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.source_limit_up_streak_day_facts",
            "stock.source_price_limit_day_facts",
        ),
        "progress_tables": ("stock.source_price_limit_day_facts",),
        "algorithm_column": "contract_version",
        "algorithm_label": "涨跌停限价合同版本",
    },
    "LIMIT_UP_LADDER": {
        "parent_table": "stock.source_limit_up_streak_day_facts",
        "child_table": None,
        "cleanup_tables": ("stock.source_limit_up_streak_day_facts",),
        "progress_tables": ("stock.source_limit_up_streak_day_facts",),
        "algorithm_column": "contract_version",
        "algorithm_label": "日线连板梯队合同版本",
    },
    "CROSS_SECTION": {
        "parent_table": "stock.source_cross_section_day_facts",
        "child_table": "stock.source_cross_section_endpoints",
        "cleanup_tables": (
            "stock.source_rps_pulse_t0_change_facts",
            "stock.source_research_observation_segment_days",
            "stock.source_t0_early_observation_facts",
            "stock.source_d0_formal_admission_day_facts",
            "stock.source_research_enrollments",
            "stock.source_rule_evaluations",
            "stock.source_cohort_group_stats",
            "stock.source_fep_baseline_facts",
            "stock.source_d0_launch_day_facts",
            "stock.source_d1_anchor_day_observations",
            "stock.source_d1_anchors",
            "stock.source_d1_material_anchor_day_facts",
            "stock.source_d1_structure_day_facts",
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_scenario_day_facts",
            "stock.source_symbol_price_profiles",
            "stock.source_cross_section_endpoints",
            "stock.source_cross_section_day_facts",
        ),
        "progress_tables": (
            "stock.source_cross_section_day_facts",
            "stock.source_cross_section_endpoints",
        ),
        "downstream_progress_tables": (
            "stock.source_symbol_price_profiles",
            "stock.source_pool_seed_day_facts",
            "stock.source_d0_scenario_day_facts",
            "stock.source_d0_launch_day_facts",
            "stock.source_d0_formal_admission_day_facts",
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
            "stock.source_research_observation_segment_days",
            "stock.source_rps_pulse_t0_change_facts",
            "stock.source_rule_evaluations",
            "stock.source_research_enrollments",
            "stock.source_cohort_group_stats",
            "stock.source_fep_baseline_facts",
        ),
        "required_relations": (
            (
                "stock.source_d1_structure_day_facts",
                "stock.source_d1_material_anchor_day_facts",
            ),
            (
                "stock.source_d0_scenario_day_facts",
                "stock.source_d0_formal_admission_day_facts",
            ),
            (
                "stock.source_pool_seed_day_facts",
                "stock.source_d0_formal_admission_day_facts",
            ),
            (
                "stock.source_rule_evaluations",
                "stock.source_research_enrollments",
            ),
            (
                "stock.source_d0_launch_day_facts",
                "stock.source_research_enrollments",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_t0_early_observation_facts",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_research_observation_segment_days",
            ),
            (
                "stock.source_research_enrollments",
                "stock.source_rps_pulse_t0_change_facts",
            ),
            (
                "stock.source_t0_early_observation_facts",
                "stock.source_rps_pulse_t0_change_facts",
            ),
        ),
        "algorithm_column": "contract_version",
        "algorithm_label": "全市场横截面10因子合同版本",
    },
    "MARKET_INDICES_ENV": {
        "parent_table": "stock.source_market_environment_day_facts",
        "child_table": "stock.source_market_index_day_facts",
        "cleanup_tables": (
            "stock.source_market_index_day_facts",
            "stock.source_market_environment_day_facts",
        ),
        "progress_tables": (
            "stock.source_market_index_day_facts",
            "stock.source_market_environment_day_facts",
        ),
        "algorithm_column": "rule_version",
        "algorithm_label": "市场复合环境展示规则版本",
    },
    "FORWARD_PATH": {
        "parent_table": "stock.source_forward_path_facts",
        "child_table": None,
        "cleanup_tables": (
            "stock.source_s2_t1_cohort_stats",
            "stock.source_cohort_group_stats",
            "stock.source_fep_baseline_facts",
            "stock.source_forward_path_facts",
        ),
        "progress_tables": ("stock.source_forward_path_facts",),
        "algorithm_column": "path_rule_version",
        "algorithm_label": "Forward路径版本",
    },
    "COHORT_STATS": {
        "parent_table": "stock.source_cohort_group_stats",
        "child_table": None,
        "cleanup_tables": ("stock.source_cohort_group_stats",),
        "progress_tables": ("stock.source_cohort_group_stats",),
        "algorithm_column": "rule_version",
        "algorithm_label": "Cohort分组统计规则版本",
    },
    "FEP_BASELINE": {
        "parent_table": "stock.source_fep_baseline_facts",
        "child_table": None,
        "cleanup_tables": ("stock.source_fep_baseline_facts",),
        "progress_tables": ("stock.source_fep_baseline_facts",),
        "algorithm_column": "rule_version",
        "algorithm_label": "FEP基线规则版本",
    },
    "OBSERVATION_SEGMENTS": {
        "parent_table": "stock.source_research_observation_segment_days",
        "child_table": None,
        "cleanup_tables": ("stock.source_research_observation_segment_days",),
        "progress_tables": ("stock.source_research_observation_segment_days",),
        "algorithm_column": "rule_version",
        "algorithm_label": "观察持续分段规则版本",
    },
    "RPS_PULSE_GROUPS": {
        "parent_table": "stock.source_rps_pulse_t0_change_facts",
        "child_table": None,
        "cleanup_tables": ("stock.source_rps_pulse_t0_change_facts",),
        "progress_tables": ("stock.source_rps_pulse_t0_change_facts",),
        "algorithm_column": "calculation_version",
        "algorithm_label": "RPS位次变化×PULSE计算版本",
    },
    "MARKET_PARTICIPATION": {
        "parent_table": "stock.source_market_participation_days",
        "child_table": "stock.source_market_participation_unknown_reasons",
        "cleanup_tables": (
            "stock.source_market_participation_unknown_reasons",
            "stock.source_market_participation_days",
        ),
        "progress_tables": (
            "stock.source_market_participation_unknown_reasons",
            "stock.source_market_participation_days",
        ),
        "algorithm_column": "producer_version",
        "algorithm_label": "市场成交参与生产者版本",
    },
    "FORMAL_FOCUS": {
        "parent_table": "stock.formal_focus_episode_day_facts",
        "child_table": None,
        "cleanup_tables": ("stock.formal_focus_episode_day_facts",),
        "progress_tables": ("stock.formal_focus_episode_day_facts",),
        "algorithm_column": None,
        "algorithm_label": "正式Focus队列",
    },
    "FORMAL_COHORT": {
        "parent_table": "stock.formal_cohort_evaluations",
        "child_table": "stock.formal_cohort_event_subrows",
        "cleanup_tables": (
            "stock.formal_structure_first_events",
            "stock.formal_m5_control_outcomes",
            "stock.formal_m5_matched_controls",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_forward_benchmark_members",
            "stock.formal_research_observations",
            "stock.formal_cohort_event_subrows",
            "stock.formal_cohort_evaluations",
        ),
        "progress_tables": (
            "stock.formal_cohort_evaluations",
            "stock.formal_cohort_event_subrows",
            "stock.formal_research_observations",
        ),
        "required_relations": (
            ("stock.formal_cohort_evaluations", "stock.formal_cohort_event_subrows"),
            ("stock.formal_research_observations", "stock.formal_m5_matched_controls"),
            ("stock.formal_research_observations", "stock.formal_m5_control_outcomes"),
            (
                "stock.formal_research_observations",
                "stock.formal_forward_target_outcomes",
            ),
            (
                "stock.formal_research_observations",
                "stock.formal_structure_first_events",
            ),
        ),
        "algorithm_column": None,
        "algorithm_label": "正式Cohort评价与T0登记",
    },
    "FORMAL_BENCHMARK_M5": {
        "parent_table": "stock.formal_forward_benchmark_members",
        "child_table": "stock.formal_forward_benchmarks",
        "cleanup_tables": (
            "stock.formal_m5_control_outcomes",
            "stock.formal_m5_matched_controls",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_forward_benchmark_members",
        ),
        "progress_tables": (
            "stock.formal_forward_benchmark_members",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_m5_matched_controls",
            "stock.formal_m5_control_outcomes",
        ),
        "required_relations": (
            ("stock.formal_research_observations", "stock.formal_m5_matched_controls"),
            ("stock.formal_research_observations", "stock.formal_m5_control_outcomes"),
            (
                "stock.formal_research_observations",
                "stock.formal_forward_target_outcomes",
            ),
        ),
        "algorithm_column": None,
        "algorithm_label": "正式固定基准与M5结算",
    },
    "FORMAL_STRUCTURE_EVENTS": {
        "parent_table": "stock.formal_structure_first_events",
        "child_table": None,
        "cleanup_tables": ("stock.formal_structure_first_events",),
        "progress_tables": ("stock.formal_structure_first_events",),
        "algorithm_column": None,
        "algorithm_label": "正式T0结构首事件",
    },
}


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
        raw_cache_key = (
            bool(fast_plan_mode),
            _read_raw_capture_cache_key(cursor, cutoff),
        )
        with _RAW_DAILY_BUCKET_CACHE_LOCK:
            cached_buckets = _RAW_DAILY_BUCKET_CACHE.get(raw_cache_key)
            if cached_buckets is not None:
                daily_bucket_rows, request_span_rows = cached_buckets
            elif fast_plan_mode:
                # 普通计划模式：先取合法捕获ID与请求摘要，再对 source_raw_daily 单表聚合，
                # 消除 100 万行 × 10 万行的双 HASH JOIN，语义与逐行 JOIN 等价。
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
                                  d.source_capture_id,
                                  count(*)::bigint AS total_rows,
                                  count(*) FILTER (WHERE d.price_quality IS NOT NULL)::bigint AS raw_qual,
                                  count(*) FILTER (WHERE d.price_quality='OBSERVED')::bigint AS raw_obs,
                                  count(*) FILTER (WHERE d.qfq_price_quality IS NOT NULL)::bigint AS qfq_qual,
                                  count(*) FILTER (WHERE d.qfq_price_quality='OBSERVED')::bigint AS qfq_obs
                           FROM stock.source_raw_daily d
                           WHERE d.session_date<=%s
                           GROUP BY 1, 2, 3, 4""",
                        (cutoff,),
                    )
                    raw_daily_agg = cursor.fetchall()
                    # 同步填充 (source_capture_id, session_date) 计数缓存，供水位核验零额外扫描复用
                    cap_sess_counts: dict[tuple[int, date], int] = {}
                    for row_a in raw_daily_agg:
                        s_d, _rc, _qc, sc_id, tot_c = (
                            row_a[0],
                            row_a[1],
                            row_a[2],
                            row_a[3],
                            row_a[4],
                        )
                        if sc_id is not None and s_d is not None:
                            k_cs = (int(sc_id), s_d)
                            cap_sess_counts[k_cs] = cap_sess_counts.get(k_cs, 0) + int(
                                tot_c or 0
                            )
                    if len(_RAW_DAILY_CAPTURE_COUNTS_CACHE) >= 4:
                        _RAW_DAILY_CAPTURE_COUNTS_CACHE.clear()
                    _RAW_DAILY_CAPTURE_COUNTS_CACHE[raw_cache_key[1]] = cap_sess_counts
                    # 核验是否存在脱离合法请求或越界会话的 RAW / QFQ 行（与严格路径 bool_and 等价）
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
                            (cutoff, cutoff, valid_raw_cids),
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
                            (cutoff, cutoff, valid_qfq_cids),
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
                    _scid,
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
                if len(_RAW_DAILY_BUCKET_CACHE) >= 8:
                    _RAW_DAILY_BUCKET_CACHE.clear()
                _RAW_DAILY_BUCKET_CACHE[raw_cache_key] = (
                    daily_bucket_rows,
                    request_span_rows,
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
                WHERE d.session_date<=%s
                  AND (cr.capture_id IS NOT NULL OR cq.capture_id IS NOT NULL)
                GROUP BY 1,2,3""",
                    (cutoff, cutoff, cutoff, cutoff, cutoff),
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
                if len(_RAW_DAILY_BUCKET_CACHE) >= 4:
                    _RAW_DAILY_BUCKET_CACHE.clear()
                _RAW_DAILY_BUCKET_CACHE[raw_cache_key] = (
                    daily_bucket_rows,
                    request_span_rows,
                )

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
                entry["cap_rows"][cid_int] = entry["cap_rows"].get(cid_int, 0) + int(rc)
                entry["row_count"] += int(rc)
                entry["quality_row_count"] += int(qc)
                entry["observed_value_row_count"] += int(oc)
                entry["requests_complete"] = entry["requests_complete"] and bool(ok)
                entry["resp_rows"] += int(resp)

        spans_by_cap_flag: dict[tuple[int, str], list[tuple[str, date, date]]] = {}
        intervals_by_cap_flag: dict[tuple[int, str], dict[tuple[date, date], int]] = {}
        for cid, flag, code, start_s, end_s in request_span_rows:
            key = (int(cid), str(flag))
            spans_by_cap_flag.setdefault(key, []).append((str(code), start_s, end_s))
            iv = intervals_by_cap_flag.setdefault(key, {})
            iv[(start_s, end_s)] = iv.get((start_s, end_s), 0) + 1

        coverage_rows: list[tuple[Any, ...]] = []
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
                    for code, s_start, s_end in spans_by_cap_flag.get((cid, flag), ()):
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
               GROUP BY target_session,source_capture_id,
                        history_requested_session_count
               ORDER BY target_session DESC,source_capture_id""",
            (cutoff,),
        )
        profile_rows = cursor.fetchall()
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
                    "source_capture_id": int(capture_id),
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
    profile_captures = sorted({item["source_capture_id"] for item in latest_profiles})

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
    req_cache = _WATERMARK_REQUEST_CACHE.get()
    rule_ids_key = (
        tuple(observation_rule_ids) if observation_rule_ids is not None else None
    )
    cache_key = (cutoff, rule_ids_key, bool(fast_plan_mode))
    if req_cache is not None and cache_key in req_cache:
        return req_cache[cache_key]
    with _WATERMARKS_MEM_CACHE_LOCK:
        with source_raw._transaction(
            config, write=False, statement_timeout_ms=10000
        ) as (_fp_conn, fp_cursor, _fp_scope):
            mem_cache_key = (
                bool(fast_plan_mode),
                _read_watermarks_mem_cache_key(fp_cursor, cutoff, rule_ids_key),
            )
        cached_wm = _WATERMARKS_MEM_CACHE.get(mem_cache_key)
        if cached_wm is not None:
            copied = copy.deepcopy(cached_wm)
            if req_cache is not None:
                req_cache[cache_key] = copied
            return copied
        result = _compute_module_completion_watermarks(
            config,
            cutoff=cutoff,
            observation_rule_ids=observation_rule_ids,
            fast_plan_mode=fast_plan_mode,
        )
        if len(_WATERMARKS_MEM_CACHE) >= 8:
            _WATERMARKS_MEM_CACHE.clear()
        _WATERMARKS_MEM_CACHE[mem_cache_key] = copy.deepcopy(result)
        if req_cache is not None:
            req_cache[cache_key] = result
        return result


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
        existing_tables: set[str] = set()
        raw_counts_by_capture_session: dict[tuple[int, date], int] = {}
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
        if "stock.source_raw_daily" in existing_tables and (
            not fast_plan_mode or "stock.source_raw_daily" in completed_progress_tables
        ):
            raw_cap_key = _read_raw_capture_cache_key(cursor, cutoff)
            with _RAW_DAILY_BUCKET_CACHE_LOCK:
                cached_cap_counts = _RAW_DAILY_CAPTURE_COUNTS_CACHE.get(raw_cap_key)
                if cached_cap_counts is not None:
                    raw_counts_by_capture_session = dict(cached_cap_counts)
                else:
                    cursor.execute(
                        """SELECT source_capture_id,session_date,count(*)::bigint
                           FROM stock.source_raw_daily
                           WHERE session_date<=%s
                           GROUP BY source_capture_id,session_date""",
                        (cutoff,),
                    )
                    raw_counts_by_capture_session = {
                        (int(capture_id), session): int(count)
                        for capture_id, session, count in cursor.fetchall()
                        if capture_id is not None and session is not None
                    }
                    if len(_RAW_DAILY_CAPTURE_COUNTS_CACHE) >= 4:
                        _RAW_DAILY_CAPTURE_COUNTS_CACHE.clear()
                    _RAW_DAILY_CAPTURE_COUNTS_CACHE[raw_cap_key] = dict(
                        raw_counts_by_capture_session
                    )
        fact_counts_by_table_session: dict[str, dict[date, int]] = {}
        if (
            "stock.source_raw_daily" in existing_tables
            and raw_counts_by_capture_session
        ):
            by_day_raw: dict[date, int] = {}
            for (_cid, sess), cnt in raw_counts_by_capture_session.items():
                by_day_raw[sess] = by_day_raw.get(sess, 0) + cnt
            fact_counts_by_table_session["stock.source_raw_daily"] = by_day_raw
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

        if len(remaining_fact_queries) >= 6:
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
                    cap_id = rec.get("source_capture_id")
                    if cap_id is not None:
                        actual_cnt = raw_counts_by_capture_session.get(
                            (int(cap_id), target_session), 0
                        )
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

    completed_sessions = {
        module: sorted(day.isoformat() for day in sessions)
        for module, sessions in sessions_by_module.items()
    }
    watermarks = {
        module: max(sessions).isoformat() if sessions else None
        for module, sessions in sessions_by_module.items()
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


def _cleanup_scope(
    module_code: str,
    target_sessions: Sequence[date],
    cutoff: date,
) -> tuple[dict[str, Any], tuple[date, ...]]:
    if not isinstance(module_code, str) or module_code not in _CLEANUP_MODULES:
        raise DataJobPgError(
            "DATA_JOB_CLEANUP_MODULE_REJECTED", "该派生模块没有登记安全清理实现"
        )
    if type(cutoff) is not date:
        raise DataJobPgError("DATA_JOB_CUTOFF_REQUIRED", "派生清理必须绑定研究截止日")
    if isinstance(target_sessions, (str, bytes)) or not isinstance(
        target_sessions, Sequence
    ):
        raise DataJobPgError(
            "DATA_JOB_CLEANUP_SESSION_INVALID", "清理目标必须是明确的官方会话列表"
        )
    sessions = tuple(target_sessions)
    if (
        not sessions
        or any(type(session) is not date or session > cutoff for session in sessions)
        or len(set(sessions)) != len(sessions)
    ):
        raise DataJobPgError(
            "DATA_JOB_CLEANUP_SESSION_INVALID",
            "清理目标日期重复、无效或超过研究截止日",
        )
    return _CLEANUP_MODULES[module_code], tuple(sorted(sessions))


def _formal_cohort_cleanup_rules(
    module_code: str, rule_ids: Sequence[str] | None
) -> tuple[str, ...] | None:
    if module_code != "FORMAL_COHORT":
        if rule_ids is not None:
            raise DataJobPgError(
                "DATA_JOB_FORMAL_COHORT_RULE_SCOPE_INVALID",
                "正式Cohort规则范围只能用于FORMAL_COHORT清理",
            )
        return None
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    if rule_ids is None:
        return tuple(sorted(ALL_FORMAL_COHORT_RULES))
    if (
        isinstance(rule_ids, (str, bytes))
        or not isinstance(rule_ids, Sequence)
        or not rule_ids
        or any(
            not isinstance(item, str) or item not in ALL_FORMAL_COHORT_RULES
            for item in rule_ids
        )
        or len(set(rule_ids)) != len(rule_ids)
    ):
        raise DataJobPgError(
            "DATA_JOB_FORMAL_COHORT_RULE_SCOPE_INVALID",
            "正式Cohort清理规则必须是注册规则的非空唯一子集",
        )
    return tuple(sorted(rule_ids))


def _forward_path_cleanup_details(
    cursor: Any,
    *,
    target_sessions: tuple[date, ...],
    cutoff: date,
) -> dict[str, Any]:
    """统计FORWARD_PATH清理关联的S2/T+1、Cohort、FEP(T0/EQUAL_DATE)及进度影响。"""
    selected = sorted(set(target_sessions))
    if not selected:
        return {
            "dependent_rows": {},
            "dependent_target_sessions": (),
            "fep_baseline_ids": (),
        }
    cursor.execute(
        """WITH affected_s2_t1 AS (
               SELECT target_session, endpoint_session, research_cutoff,
                      t0_s2_state, t1_s2_state
               FROM stock.source_s2_t1_cohort_stats
               WHERE target_session=ANY(%s::date[])
                 AND research_cutoff<=%s
           ), affected_cohort AS (
               SELECT ctid, target_session
               FROM stock.source_cohort_group_stats
               WHERE target_session=ANY(%s::date[])
                 AND research_cutoff<=%s
           ), affected_t0_fep AS (
               SELECT id, research_cutoff, target_session,
                      rule_id, rule_version, profile_family,
                      calendar_revision, path_rule_version,
                      source_time_quality, parser_contract, lane, horizon
               FROM stock.source_fep_baseline_facts
               WHERE summary_scope='T0'
                 AND target_session=ANY(%s::date[])
           ), affected_t0_fep_partitions AS (
               SELECT DISTINCT target_session, rule_id, rule_version, profile_family,
                      calendar_revision, path_rule_version,
                      source_time_quality, parser_contract, lane, horizon
               FROM affected_t0_fep
           ), affected_fep AS (
               SELECT id, research_cutoff FROM affected_t0_fep
               UNION
               SELECT DISTINCT f.id, f.research_cutoff
               FROM stock.source_fep_baseline_facts f
               JOIN affected_t0_fep_partitions t0
                 ON f.rule_id=t0.rule_id AND f.rule_version=t0.rule_version
                AND f.profile_family=t0.profile_family
                AND f.calendar_revision=t0.calendar_revision
                AND f.path_rule_version=t0.path_rule_version
                AND f.source_time_quality=t0.source_time_quality
                AND f.parser_contract=t0.parser_contract
                AND f.lane=t0.lane AND f.horizon=t0.horizon
               WHERE f.summary_scope='EQUAL_DATE'
                 AND f.source_capture_id IS NULL
                 AND f.period_start_session<=t0.target_session
                 AND t0.target_session<=f.period_end_session
           ), affected_fep_progress_sessions AS (
               SELECT DISTINCT p.target_session
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.business_table='stock.source_fep_baseline_facts'
                 AND j.research_cutoff IN (
                     SELECT DISTINCT research_cutoff FROM affected_fep
                 )
           )
           SELECT
             (SELECT count(*) FROM affected_s2_t1),
             (SELECT count(*) FROM affected_cohort),
             (SELECT count(*) FROM affected_fep),
             COALESCE((SELECT array_agg(target_session ORDER BY target_session)
                       FROM affected_fep_progress_sessions),ARRAY[]::date[]),
             COALESCE((SELECT array_agg(id ORDER BY id)
                       FROM affected_fep),ARRAY[]::bigint[])""",
        (selected, cutoff, selected, cutoff, selected),
    )
    row = cursor.fetchone()
    dep_rows: dict[str, int] = {}
    for tbl, cnt in (
        ("stock.source_s2_t1_cohort_stats", int(row[0] or 0)),
        ("stock.source_cohort_group_stats", int(row[1] or 0)),
        ("stock.source_fep_baseline_facts", int(row[2] or 0)),
    ):
        if cnt > 0:
            dep_rows[tbl] = cnt
    return {
        "dependent_rows": dep_rows,
        "dependent_target_sessions": tuple(row[3] or ()),
        "fep_baseline_ids": tuple(int(v) for v in (row[4] or ())),
    }


def _select_deletable_d1_anchors_in_cursor(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    exclude_formal_admission_sessions: Sequence[date] = (),
) -> list[tuple[int, date]]:
    """预览与执行共用的可删 D1 锚选择：仅删创建日命中、删后无剩余观察且无真实后继引用的锚。"""
    sessions = sorted({day for day in target_sessions if type(day) is date})
    if not sessions:
        return []
    excl_fa = sorted(
        {day for day in exclude_formal_admission_sessions if type(day) is date}
    )
    cursor.execute(
        """SELECT a.id, a.created_session
           FROM stock.source_d1_anchors a
           WHERE a.created_session = ANY(%s::date[])
             AND NOT EXISTS (
                 SELECT 1 FROM stock.source_d1_anchor_day_observations o
                 WHERE o.anchor_id = a.id
                   AND NOT (o.target_session = ANY(%s::date[]))
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.d2_episodes e
                 WHERE e.linked_anchor_id = a.anchor_uid
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.formal_focus_episode_day_facts f
                 WHERE f.linked_anchor_id = a.anchor_uid
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.formal_research_observations ro
                 WHERE ro.linked_anchor_id = a.anchor_uid
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.formal_cohort_event_subrows cs
                 WHERE cs.linked_anchor_id = a.anchor_uid
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.d0_parent_scenario_detail_facts dp
                 WHERE dp.linked_anchor_id = a.anchor_uid
             )
             AND NOT EXISTS (
                 SELECT 1 FROM stock.source_d0_formal_admission_day_facts fa
                 WHERE fa.linked_anchor_id = a.anchor_uid
                   AND NOT (fa.target_session = ANY(%s::date[]))
             )
           ORDER BY a.created_session, a.id""",
        (sessions, sessions, excl_fa),
    )
    return [(int(row[0]), row[1]) for row in cursor.fetchall()]


def _cross_section_cleanup_details(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    source_capture_id: int | None = None,
    cutoff: date,
) -> dict[str, Any]:
    """一次解析横截面直接后继和其实际历史窗口覆盖的D1链（按日期与父子数字ID，不限同捕获/旧版本常量）。"""
    selected = tuple(sorted(set(target_sessions)))
    cursor.execute(
        """WITH RECURSIVE scope AS (
               SELECT unnest(%s::date[]) AS target_session
           ), profile_rows AS (
               SELECT DISTINCT p.target_session
               FROM stock.source_symbol_price_profiles p
               JOIN scope s ON s.target_session=p.target_session
            ), root_d1 AS (
               SELECT DISTINCT d.id,d.target_session,
                      d.d1_history_session_count,d.calendar_revision,
                      d.history_window_start
               FROM stock.source_d1_structure_day_facts d
               WHERE d.target_session<=%s
                 AND EXISTS (
                     SELECT 1 FROM scope s
                     WHERE d.history_window_start<=s.target_session
                       AND s.target_session<=d.target_session
                 )
            ), root_rules AS (
               SELECT DISTINCT r.id,r.target_session,
                      r.rule_id,r.rule_version,r.profile_revision,
                      r.history_session_count,r.d1_history_session_count,
                      r.event_window_start,r.calendar_revision
               FROM stock.source_rule_evaluations r
               WHERE (
                   r.target_session IN (SELECT target_session FROM profile_rows)
                    OR EXISTS (
                        SELECT 1 FROM root_d1 d
                        WHERE d.target_session=r.target_session
                          AND d.d1_history_session_count=r.d1_history_session_count
                          AND d.calendar_revision=r.calendar_revision
                          AND d.history_window_start=r.event_window_start
                    )
               )
            ), affected_cohort_stats AS (
               SELECT DISTINCT c.ctid,c.target_session
               FROM stock.source_cohort_group_stats c
               JOIN root_rules r
                 ON c.target_session=r.target_session
                AND c.rule_id=r.rule_id
               WHERE c.research_cutoff<=%s
            ), affected_t0_fep AS (
               SELECT DISTINCT f.id,f.research_cutoff,f.target_session,
                      f.rule_id,f.rule_version,f.profile_family,
                      f.calendar_revision,f.path_rule_version,
                      f.source_time_quality,f.parser_contract,f.lane,f.horizon
               FROM stock.source_fep_baseline_facts f
               JOIN root_rules r
                 ON f.target_session=r.target_session
                AND f.rule_id=r.rule_id
               WHERE f.summary_scope='T0' AND f.research_cutoff IS NOT NULL
            ), affected_t0_fep_partitions AS (
               SELECT DISTINCT target_session, rule_id, rule_version, profile_family,
                      calendar_revision, path_rule_version,
                      source_time_quality, parser_contract, lane, horizon
               FROM affected_t0_fep
            ), affected_fep_baselines AS (
               SELECT id,research_cutoff FROM affected_t0_fep
               UNION
               SELECT DISTINCT f.id,f.research_cutoff
               FROM stock.source_fep_baseline_facts f
               JOIN affected_t0_fep_partitions t0
                 ON f.rule_id=t0.rule_id AND f.rule_version=t0.rule_version
                AND f.profile_family=t0.profile_family
                AND f.calendar_revision=t0.calendar_revision
                AND f.path_rule_version=t0.path_rule_version
                AND f.source_time_quality=t0.source_time_quality
                AND f.parser_contract=t0.parser_contract
                AND f.lane=t0.lane AND f.horizon=t0.horizon
               WHERE f.summary_scope='EQUAL_DATE'
                 AND f.source_capture_id IS NULL
                 AND f.period_start_session<=t0.target_session
                 AND t0.target_session<=f.period_end_session
            ), affected_fep_progress_sessions AS (
               SELECT DISTINCT p.target_session
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.business_table='stock.source_fep_baseline_facts'
                 AND j.research_cutoff IN (
                     SELECT DISTINCT research_cutoff FROM affected_fep_baselines
                 )
            ), root_d0 AS (
               SELECT DISTINCT d.id,d.target_session
               FROM stock.source_d0_launch_day_facts d
               WHERE d.target_session IN (SELECT target_session FROM profile_rows)
           ), root_seed AS (
               SELECT DISTINCT f.id,f.target_session
               FROM stock.source_pool_seed_day_facts f
               JOIN profile_rows p ON p.target_session=f.target_session
           ), affected_enrollments(id) AS (
               SELECT e.id
               FROM stock.source_research_enrollments e
               WHERE e.rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.previous_rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.d0_fact_id IN (SELECT id FROM root_d0)
               UNION
               SELECT child.id
               FROM stock.source_research_enrollments child
               JOIN affected_enrollments parent
                 ON child.parent_enrollment_id=parent.id
           ), affected_enrollment_dates AS (
               SELECT a.id,COALESCE(r.target_session,d.target_session) AS target_session
               FROM affected_enrollments a
               LEFT JOIN stock.source_research_enrollments e ON e.id=a.id
               LEFT JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
               LEFT JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
           ), affected_t0 AS (
               SELECT t.id
               FROM stock.source_t0_early_observation_facts t
               WHERE (
                   t.target_session IN (SELECT target_session FROM profile_rows)
                   OR t.target_session IN (SELECT target_session FROM root_d1)
                   OR t.enrollment_id IN (SELECT id FROM affected_enrollments)
                   OR t.rule_fact_id IN (SELECT id FROM root_rules)
                   OR t.d0_fact_id IN (SELECT id FROM root_d0)
                   OR t.seed_fact_id IN (SELECT id FROM root_seed)
               )
           ), affected_observation_segments AS (
               SELECT o.id,o.t0_session
               FROM stock.source_research_observation_segment_days o
               WHERE o.anchor_rule_fact_id IN (SELECT id FROM root_rules)
                  OR o.evidence_rule_fact_id IN (SELECT id FROM root_rules)
                  OR o.source_enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR o.parent_enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR o.linked_enrollment_id IN (SELECT id FROM affected_enrollments)
           ), affected_pulse_changes AS (
                SELECT DISTINCT p.target_session
               FROM stock.source_rps_pulse_t0_change_facts p
               WHERE p.source_t0_fact_id IN (SELECT id FROM affected_t0)
                  OR p.enrollment_id IN (SELECT id FROM affected_enrollments)
           ), dependent_sessions AS (
               SELECT target_session FROM root_d1
               WHERE target_session<>ALL(%s::date[])
               UNION
               SELECT target_session FROM affected_enrollment_dates
               WHERE target_session IS NOT NULL
                 AND target_session<>ALL(%s::date[])
               UNION
               SELECT target_session FROM affected_pulse_changes
               WHERE target_session<>ALL(%s::date[])
               UNION
               SELECT t0_session FROM affected_observation_segments
               WHERE t0_session<>ALL(%s::date[])
                UNION
                SELECT target_session FROM affected_cohort_stats
                WHERE target_session<>ALL(%s::date[])
                UNION
                SELECT target_session FROM affected_fep_progress_sessions
                WHERE target_session<>ALL(%s::date[])
           )
           SELECT
             (SELECT count(*) FROM stock.source_symbol_price_profiles p
              WHERE p.target_session IN (SELECT target_session FROM profile_rows)),
             (SELECT count(*) FROM root_seed),
             (SELECT count(*) FROM stock.source_d0_scenario_day_facts f
              WHERE f.target_session IN (SELECT target_session FROM profile_rows)),
             (SELECT count(*) FROM root_d0),
             (SELECT count(*) FROM stock.source_d0_formal_admission_day_facts f
              WHERE f.target_session IN (SELECT target_session FROM profile_rows)),
             (SELECT count(*) FROM root_d1),
             (SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
              WHERE a.d1_structure_id IN (SELECT id FROM root_d1)),
             (SELECT count(*) FROM root_rules),
             (SELECT count(*) FROM affected_enrollments),
             (SELECT count(*) FROM affected_t0),
             (SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts p
              WHERE p.source_t0_fact_id IN (SELECT id FROM affected_t0)
                 OR p.enrollment_id IN (SELECT id FROM affected_enrollments)),
             (SELECT count(*) FROM affected_observation_segments),
             (SELECT count(*) FROM affected_cohort_stats),
             (SELECT count(*) FROM affected_fep_baselines),
             COALESCE((SELECT array_agg(target_session ORDER BY target_session)
                       FROM dependent_sessions),ARRAY[]::date[]),
             COALESCE((SELECT array_agg(DISTINCT target_session ORDER BY target_session)
                       FROM profile_rows),ARRAY[]::date[]),
             ARRAY[]::text[],
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_rules),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_d0),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_seed),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_enrollments),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_t0),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_d1),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id)
                       FROM affected_observation_segments),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id)
                       FROM affected_fep_baselines),ARRAY[]::bigint[])""",
        (
            list(selected),
            cutoff,
            cutoff,
            list(selected),
            list(selected),
            list(selected),
            list(selected),
            list(selected),
            list(selected),
        ),
    )
    row = cursor.fetchone()
    table_names = (
        "stock.source_symbol_price_profiles",
        "stock.source_pool_seed_day_facts",
        "stock.source_d0_scenario_day_facts",
        "stock.source_d0_launch_day_facts",
        "stock.source_d0_formal_admission_day_facts",
        "stock.source_d1_structure_day_facts",
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_rule_evaluations",
        "stock.source_research_enrollments",
        "stock.source_t0_early_observation_facts",
        "stock.source_rps_pulse_t0_change_facts",
        "stock.source_research_observation_segment_days",
        "stock.source_cohort_group_stats",
        "stock.source_fep_baseline_facts",
    )
    id_names = (
        "dependent_target_sessions",
        "profile_sessions",
        "profile_revisions",
        "rule_fact_ids",
        "d0_fact_ids",
        "seed_fact_ids",
        "enrollment_ids",
        "t0_fact_ids",
        "d1_structure_ids",
        "observation_segment_ids",
    )
    d1_structure_ids = tuple(row[22] or ())
    profile_sessions = tuple(row[15] or ())
    d1_anchor_obs_count = 0
    d1_anchors_count = 0
    if d1_structure_ids:
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.source_d1_structure_day_facts
               WHERE id = ANY(%s::bigint[])
               ORDER BY target_session""",
            (list(d1_structure_ids),),
        )
        affected_d1_sessions = [r[0] for r in cursor.fetchall() if r[0] is not None]
        if affected_d1_sessions:
            cursor.execute(
                """SELECT count(*)
                   FROM stock.source_d1_anchor_day_observations
                   WHERE target_session = ANY(%s::date[])""",
                (affected_d1_sessions,),
            )
            d1_anchor_obs_count = int(cursor.fetchone()[0] or 0)
            deletable_anchors = _select_deletable_d1_anchors_in_cursor(
                cursor,
                target_sessions=affected_d1_sessions,
                exclude_formal_admission_sessions=profile_sessions,
            )
            d1_anchors_count = len(deletable_anchors)
    return {
        "dependent_rows": {
            **{table: int(row[index]) for index, table in enumerate(table_names[:12])},
            **{
                table: int(row[12 + index])
                for index, table in enumerate(table_names[12:])
            },
            "stock.source_d1_anchor_day_observations": d1_anchor_obs_count,
            "stock.source_d1_anchors": d1_anchors_count,
        },
        **{name: tuple(row[14 + index] or ()) for index, name in enumerate(id_names)},
        "fep_baseline_ids": tuple(row[24] or ()),
    }


def _cross_section_cleanup_dependencies(
    cursor: Any, *, target_session: date, source_capture_id: int | None = None
) -> dict[str, Any]:
    """核对横截面所派生Profile/Seed/D0/D1及真实相邻登记引用（按日期与父子数字ID）。"""
    from stock_a.storage.postgres.research_day_facts import _D1_PRODUCER_VERSION_7

    cursor.execute(
        """WITH RECURSIVE scope AS (
               SELECT %s::date AS target_session
           ), root_profiles AS (
               SELECT 1
               FROM stock.source_symbol_price_profiles p,scope s
               WHERE p.target_session=s.target_session
               LIMIT 1
           ), root_d1 AS (
               SELECT d.id,d.target_session
               FROM stock.source_d1_structure_day_facts d,scope s
               WHERE d.target_session=s.target_session
                 AND d.producer_version=%s
           ), root_rules AS (
               SELECT r.id,r.target_session
               FROM stock.source_rule_evaluations r,scope s
               WHERE r.target_session=s.target_session
                 AND (
                     EXISTS (SELECT 1 FROM root_profiles)
                     OR EXISTS (SELECT 1 FROM root_d1)
                 )
           ), root_d0 AS (
               SELECT d.id,d.target_session
               FROM stock.source_d0_launch_day_facts d,scope s
               WHERE d.target_session=s.target_session
                 AND EXISTS (SELECT 1 FROM root_profiles)
           ), root_seed AS (
               SELECT f.id FROM stock.source_pool_seed_day_facts f,scope s
               WHERE f.target_session=s.target_session
                 AND EXISTS (SELECT 1 FROM root_profiles)
           ), affected_enrollments(id) AS (
               SELECT e.id
               FROM stock.source_research_enrollments e
               WHERE e.rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.previous_rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.d0_fact_id IN (SELECT id FROM root_d0)
               UNION
               SELECT child.id
               FROM stock.source_research_enrollments child
               JOIN affected_enrollments parent
                 ON child.parent_enrollment_id=parent.id
           ), affected_enrollment_dates AS (
               SELECT a.id,COALESCE(r.target_session,d.target_session) AS target_session
               FROM affected_enrollments a
               LEFT JOIN stock.source_research_enrollments e ON e.id=a.id
               LEFT JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
               LEFT JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
           ), affected_t0 AS (
               SELECT t.id,t.enrollment_id
               FROM stock.source_t0_early_observation_facts t,scope s
               WHERE (t.target_session=s.target_session
                      AND (EXISTS (SELECT 1 FROM root_profiles)
                           OR EXISTS (SELECT 1 FROM root_d1)))
                  OR t.enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR t.rule_fact_id IN (SELECT id FROM root_rules)
                  OR t.d0_fact_id IN (SELECT id FROM root_d0)
                  OR t.seed_fact_id IN (SELECT id FROM root_seed)
           )
           SELECT
               (SELECT count(*) FROM stock.source_symbol_price_profiles p,scope s
                WHERE p.target_session=s.target_session),
               (SELECT count(*) FROM root_seed),
               (SELECT count(*) FROM stock.source_d0_scenario_day_facts f,scope s
                WHERE f.target_session=s.target_session
                  AND EXISTS (SELECT 1 FROM root_profiles)),
               (SELECT count(*) FROM stock.source_d0_launch_day_facts f,scope s
                WHERE f.target_session=s.target_session
                  AND EXISTS (SELECT 1 FROM root_profiles)),
               (SELECT count(*) FROM stock.source_d0_formal_admission_day_facts f,scope s
                WHERE f.target_session=s.target_session
                  AND EXISTS (SELECT 1 FROM root_profiles)),
               (SELECT count(*) FROM root_d1),
               (SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
                JOIN root_d1 d ON d.id=a.d1_structure_id),
               (SELECT count(*) FROM root_rules),
               (SELECT count(*) FROM affected_enrollments),
               (SELECT count(*) FROM affected_t0),
               (SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts p
                WHERE p.source_t0_fact_id IN (SELECT id FROM affected_t0)
                   OR p.enrollment_id IN (SELECT id FROM affected_enrollments)),
               (SELECT count(*) FROM stock.source_research_observation_segment_days o
                WHERE o.anchor_rule_fact_id IN (SELECT id FROM root_rules)
                   OR o.evidence_rule_fact_id IN (SELECT id FROM root_rules)
                   OR o.source_enrollment_id IN (SELECT id FROM affected_enrollments)
                   OR o.parent_enrollment_id IN (SELECT id FROM affected_enrollments)
                   OR o.linked_enrollment_id IN (SELECT id FROM affected_enrollments)),
               COALESCE((
                   SELECT array_agg(DISTINCT d.target_session ORDER BY d.target_session)
                   FROM affected_enrollment_dates d,scope s
                   WHERE d.target_session IS NOT NULL
                     AND d.target_session<>s.target_session
               ),ARRAY[]::date[])""",
        (
            target_session,
            _D1_PRODUCER_VERSION_7,
        ),
    )
    row = cursor.fetchone()
    table_names = (
        "stock.source_symbol_price_profiles",
        "stock.source_pool_seed_day_facts",
        "stock.source_d0_scenario_day_facts",
        "stock.source_d0_launch_day_facts",
        "stock.source_d0_formal_admission_day_facts",
        "stock.source_d1_structure_day_facts",
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_rule_evaluations",
        "stock.source_research_enrollments",
        "stock.source_t0_early_observation_facts",
        "stock.source_rps_pulse_t0_change_facts",
        "stock.source_research_observation_segment_days",
    )
    return {
        "dependent_rows": {
            table: int(row[index]) for index, table in enumerate(table_names)
        },
        "dependent_target_sessions": tuple(row[12] or ()),
    }


def _cross_section_cleanup_target_ids(
    cursor: Any, *, target_session: date, source_capture_id: int | None = None
) -> dict[str, tuple[Any, ...]]:
    """在同一事务中冻结需要清理的准确业务ID集合（按日期与父子数字ID）。"""
    from stock_a.storage.postgres.research_day_facts import _D1_PRODUCER_VERSION_7

    cursor.execute(
        """WITH RECURSIVE scope AS (
               SELECT %s::date AS target_session
           ), root_profiles AS (
               SELECT 1
               FROM stock.source_symbol_price_profiles p,scope s
               WHERE p.target_session=s.target_session
               LIMIT 1
           ), root_d1 AS (
               SELECT d.id FROM stock.source_d1_structure_day_facts d,scope s
               WHERE d.target_session=s.target_session
                 AND d.producer_version=%s
           ), root_rules AS (
               SELECT r.id FROM stock.source_rule_evaluations r,scope s
               WHERE r.target_session=s.target_session
                 AND (
                     EXISTS (SELECT 1 FROM root_profiles)
                     OR EXISTS (SELECT 1 FROM root_d1)
                 )
           ), root_d0 AS (
               SELECT d.id FROM stock.source_d0_launch_day_facts d,scope s
               WHERE d.target_session=s.target_session
                 AND EXISTS (SELECT 1 FROM root_profiles)
           ), root_seed AS (
               SELECT f.id FROM stock.source_pool_seed_day_facts f,scope s
               WHERE f.target_session=s.target_session
                 AND EXISTS (SELECT 1 FROM root_profiles)
           ), affected_enrollments(id) AS (
               SELECT e.id
               FROM stock.source_research_enrollments e
               WHERE e.rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.previous_rule_fact_id IN (SELECT id FROM root_rules)
                  OR e.d0_fact_id IN (SELECT id FROM root_d0)
               UNION
               SELECT child.id
               FROM stock.source_research_enrollments child
               JOIN affected_enrollments parent
                 ON child.parent_enrollment_id=parent.id
           ), affected_t0(id) AS (
               SELECT t.id
               FROM stock.source_t0_early_observation_facts t,scope s
               WHERE (t.target_session=s.target_session
                      AND (EXISTS (SELECT 1 FROM root_profiles)
                           OR EXISTS (SELECT 1 FROM root_d1)))
                  OR t.enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR t.rule_fact_id IN (SELECT id FROM root_rules)
                  OR t.d0_fact_id IN (SELECT id FROM root_d0)
                  OR t.seed_fact_id IN (SELECT id FROM root_seed)
           )
           SELECT
             ARRAY[]::text[],
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_rules),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_d0),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_seed),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_enrollments),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_t0),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM root_d1),ARRAY[]::bigint[])""",
        (target_session, _D1_PRODUCER_VERSION_7),
    )
    row = cursor.fetchone()
    names = (
        "profile_revisions",
        "rule_fact_ids",
        "d0_fact_ids",
        "seed_fact_ids",
        "enrollment_ids",
        "t0_fact_ids",
        "d1_structure_ids",
    )
    return {name: tuple(row[index] or ()) for index, name in enumerate(names)}


def _cross_section_d1_descendant_dependencies(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    source_capture_id: int | None = None,
    cutoff: date,
) -> dict[str, Any]:
    """找出D1 R4实际历史窗口覆盖被改会话的后继事实及其相邻登记（不限同捕获）。"""
    from stock_a.storage.postgres.research_day_facts import _D1_PRODUCER_VERSION_7

    selected = tuple(sorted(set(target_sessions)))
    cursor.execute(
        """WITH RECURSIVE selected_sessions AS (
               SELECT unnest(%s::date[]) AS target_session
           ), affected_d1 AS (
               SELECT DISTINCT d.id,d.target_session
               FROM stock.source_d1_structure_day_facts d
               WHERE d.producer_version=%s
                 AND d.target_session<=%s
                 AND d.target_session>=(SELECT min(target_session) FROM selected_sessions)
                 AND d.target_session<>ALL(%s::date[])
                 AND EXISTS (
                     SELECT 1 FROM selected_sessions s
                     WHERE d.history_window_start<=s.target_session
                       AND s.target_session<d.target_session
                 )
           ), affected_rules AS (
               SELECT DISTINCT r.id,r.target_session,r.rule_id,r.rule_version,
                               r.profile_revision,r.history_session_count,
                               r.d1_history_session_count,r.event_window_start,
                               r.calendar_revision
               FROM stock.source_rule_evaluations r
               WHERE r.target_session IN (SELECT target_session FROM affected_d1)
           ), affected_enrollments(id) AS (
               SELECT e.id
               FROM stock.source_research_enrollments e
               WHERE e.rule_fact_id IN (SELECT id FROM affected_rules)
                  OR e.previous_rule_fact_id IN (SELECT id FROM affected_rules)
               UNION
               SELECT child.id
               FROM stock.source_research_enrollments child
               JOIN affected_enrollments parent
                 ON child.parent_enrollment_id=parent.id
           ), affected_enrollment_dates AS (
               SELECT a.id,r.target_session
               FROM affected_enrollments a
               JOIN stock.source_research_enrollments e ON e.id=a.id
               JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
           ), affected_t0 AS (
               SELECT t.id
               FROM stock.source_t0_early_observation_facts t
               WHERE (t.target_session IN (SELECT target_session FROM affected_d1)
                      OR t.rule_fact_id IN (SELECT id FROM affected_rules)
                      OR t.enrollment_id IN (SELECT id FROM affected_enrollments))
           ), affected_observation_segments AS (
               SELECT o.id,o.t0_session,o.observation_session
               FROM stock.source_research_observation_segment_days o
               WHERE o.anchor_rule_fact_id IN (SELECT id FROM affected_rules)
                  OR o.evidence_rule_fact_id IN (SELECT id FROM affected_rules)
                  OR o.source_enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR o.parent_enrollment_id IN (SELECT id FROM affected_enrollments)
                  OR o.linked_enrollment_id IN (SELECT id FROM affected_enrollments)
           )
           SELECT
             (SELECT count(*) FROM affected_d1),
             (SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
              WHERE a.d1_structure_id IN (SELECT id FROM affected_d1)),
             (SELECT count(*) FROM affected_rules),
             (SELECT count(*) FROM affected_enrollments),
             (SELECT count(*) FROM affected_t0),
             (SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts p
              WHERE p.source_t0_fact_id IN (SELECT id FROM affected_t0)
                 OR p.enrollment_id IN (SELECT id FROM affected_enrollments)),
             (SELECT count(*) FROM affected_observation_segments),
             COALESCE((
                 SELECT array_agg(target_session ORDER BY target_session)
                 FROM (
                     SELECT target_session FROM affected_d1
                     UNION
                     SELECT target_session FROM affected_enrollment_dates
                 ) q
             ),ARRAY[]::date[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_d1),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_rules),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_enrollments),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_t0),ARRAY[]::bigint[]),
             COALESCE((SELECT array_agg(id ORDER BY id) FROM affected_observation_segments),ARRAY[]::bigint[])""",
        (
            list(selected),
            _D1_PRODUCER_VERSION_7,
            cutoff,
            list(selected),
        ),
    )
    row = cursor.fetchone()
    table_names = (
        "stock.source_d1_structure_day_facts",
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_rule_evaluations",
        "stock.source_research_enrollments",
        "stock.source_t0_early_observation_facts",
        "stock.source_rps_pulse_t0_change_facts",
        "stock.source_research_observation_segment_days",
    )
    id_names = (
        "d1_structure_ids",
        "rule_fact_ids",
        "enrollment_ids",
        "t0_fact_ids",
        "observation_segment_ids",
    )
    return {
        "dependent_rows": {
            table: int(row[index]) for index, table in enumerate(table_names)
        },
        "dependent_target_sessions": tuple(row[7] or ()),
        "dependent_ids": {
            name: tuple(row[8 + index] or ()) for index, name in enumerate(id_names)
        },
    }


def _cleanup_fk_blockers(cursor: Any, spec: Mapping[str, Any]) -> list[dict[str, str]]:
    cleanup_tables = tuple(
        str(table)
        for table in spec.get(
            "cleanup_tables", (spec["child_table"], spec["parent_table"])
        )
    )
    cleanup_table_set = set(cleanup_tables)
    relations_by_parent: dict[str, set[str]] = {
        table: set() for table in cleanup_tables
    }
    details: list[tuple[str, str, str, str]] = []
    for table in cleanup_tables:
        cursor.execute("SELECT to_regclass(%s)::text", (table,))
        if cursor.fetchone()[0] is None:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_TABLE_MISSING",
                f"派生清理所需正式业务表不存在：{table}",
            )
        cursor.execute(
            """SELECT parent.relname,child.relname,c.conname,
                      pg_get_constraintdef(c.oid)
               FROM pg_constraint c
               JOIN pg_class parent ON parent.oid=c.confrelid
               JOIN pg_namespace parent_schema ON parent_schema.oid=parent.relnamespace
               JOIN pg_class child ON child.oid=c.conrelid
               JOIN pg_namespace child_schema ON child_schema.oid=child.relnamespace
               WHERE c.contype='f' AND parent_schema.nspname='stock'
                 AND child_schema.nspname='stock' AND parent.relname=%s
               ORDER BY child.relname,c.conname""",
            (table.removeprefix("stock."),),
        )
        for (
            referenced_name,
            referencing_name,
            constraint_name,
            definition,
        ) in cursor.fetchall():
            referenced_table = f"stock.{referenced_name}"
            referencing_table = f"stock.{referencing_name}"
            relations_by_parent.setdefault(referenced_table, set()).add(
                referencing_table
            )
            details.append(
                (
                    referenced_table,
                    referencing_table,
                    str(constraint_name),
                    str(definition),
                )
            )

    row_checked_fk_tables = set(spec.get("row_checked_fk_tables", ()))
    blockers = []
    for table in cleanup_tables:
        for referencing_table in sorted(
            relations_by_parent[table] - cleanup_table_set - row_checked_fk_tables
        ):
            matching = next(
                item
                for item in details
                if item[0] == table and item[1] == referencing_table
            )
            blockers.append(
                {
                    "referenced_table": table,
                    "dependent_table": referencing_table,
                    "constraint": matching[2],
                    "reason": "依赖表未纳入此模块的有界清理顺序",
                }
            )
    for relation in spec.get("required_relations", ()):
        if (
            not isinstance(relation, Sequence)
            or isinstance(relation, (str, bytes))
            or len(relation) < 2
            or any(not isinstance(table, str) or not table for table in relation)
        ):
            blockers.append(
                {
                    "referenced_table": "",
                    "dependent_table": "",
                    "constraint": "",
                    "reason": "预期的父子外键关系配置无效",
                }
            )
            continue
        referenced_table, *dependent_tables = relation
        for dependent_table in dependent_tables:
            if dependent_table not in relations_by_parent.get(referenced_table, set()):
                blockers.append(
                    {
                        "referenced_table": referenced_table,
                        "dependent_table": dependent_table,
                        "constraint": "",
                        "reason": "预期的父子外键关系与现存PG结构不一致",
                    }
                )
    return blockers


def _cleanup_version_rows(
    cursor: Any,
    module_code: str,
    target_sessions: tuple[date, ...],
    cutoff: date,
    *,
    formal_cohort_rule_ids: tuple[str, ...] | None = None,
) -> list[dict[str, Any]]:
    """按目标会话与普通业务键盘点现役派生结果和其真实下游依赖。"""
    if module_code == "FORMAL_FOCUS":
        cursor.execute(
            """SELECT target_session,count(*)::bigint
               FROM stock.formal_focus_episode_day_facts
               WHERE target_session=ANY(%s::date[]) AND target_session<=%s
               GROUP BY target_session ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": {},
                "algorithm_version": "TRACKING_COHORT_R1",
                "parent_rows": int(row[1]),
                "child_rows": 0,
                "dependent_rows": {},
                "dependent_target_sessions": (),
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "FORMAL_COHORT":
        rules = formal_cohort_rule_ids or ()
        versions: list[dict[str, Any]] = []
        for target_session in target_sessions:
            cursor.execute(
                """SELECT id FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s AND rule_id=ANY(%s::text[])
                   ORDER BY id""",
                (target_session, list(rules)),
            )
            evaluation_ids = tuple(int(row[0]) for row in cursor.fetchall())
            cursor.execute(
                """SELECT id FROM stock.formal_research_observations
                   WHERE t0_session=%s AND rule_id=ANY(%s::text[])
                   ORDER BY id""",
                (target_session, list(rules)),
            )
            observation_ids = tuple(int(row[0]) for row in cursor.fetchall())
            cursor.execute(
                """SELECT count(*)::bigint FROM stock.formal_cohort_event_subrows
                   WHERE evaluation_id=ANY(%s::bigint[])""",
                (list(evaluation_ids),),
            )
            subrow_count = int(cursor.fetchone()[0] or 0)
            dependent_rows: dict[str, int] = {}
            for table, query in (
                (
                    "stock.formal_structure_first_events",
                    "SELECT count(*) FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                ),
                (
                    "stock.formal_m5_control_outcomes",
                    "SELECT count(*) FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                ),
                (
                    "stock.formal_m5_matched_controls",
                    "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
                ),
                (
                    "stock.formal_forward_target_outcomes",
                    "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                ),
                (
                    "stock.formal_forward_benchmarks",
                    "SELECT count(*) FROM stock.formal_forward_benchmarks WHERE t0_session=%s AND target_key=ANY(%s::text[])",
                ),
            ):
                cursor.execute(
                    query,
                    (target_session, [f"OBS:{item}" for item in observation_ids])
                    if table == "stock.formal_forward_benchmarks"
                    else (list(observation_ids),),
                )
                dependent_rows[table] = int(cursor.fetchone()[0] or 0)
            if evaluation_ids:
                cursor.execute(
                    """SELECT rule_id, entity_id
                       FROM stock.formal_cohort_evaluations
                       WHERE id=ANY(%s::bigint[]) AND entity_type='STOCK'""",
                    (list(evaluation_ids),),
                )
                stock_eval_pairs = [(str(r[0]), str(r[1])) for r in cursor.fetchall()]
                if stock_eval_pairs:
                    from stock_a.storage.postgres.formal_cohort import (
                        count_prior_m5_clean_outcomes_in_cursor,
                    )

                    dependent_rows["stock.formal_m5_control_outcomes"] = (
                        dependent_rows.get("stock.formal_m5_control_outcomes", 0)
                        + count_prior_m5_clean_outcomes_in_cursor(
                            cursor,
                            changed_sessions=(target_session,),
                            rule_entity_pairs_by_session={
                                target_session: stock_eval_pairs
                            },
                            exclude_t0_sessions=target_sessions,
                        )
                    )
            from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

            if rules == tuple(sorted(ALL_FORMAL_COHORT_RULES)):
                cursor.execute(
                    """SELECT count(*)::bigint
                       FROM stock.formal_forward_benchmark_members
                       WHERE t0_session=%s""",
                    (target_session,),
                )
                dependent_rows["stock.formal_forward_benchmark_members"] = int(
                    cursor.fetchone()[0] or 0
                )
            versions.append(
                {
                    "target_session": target_session,
                    "source_version": {},
                    "algorithm_version": "TRACKING_COHORT_R1",
                    "parent_rows": len(evaluation_ids),
                    "child_rows": subrow_count,
                    "dependent_rows": {
                        **dependent_rows,
                        "stock.formal_research_observations": len(observation_ids),
                    },
                    "dependent_target_sessions": (),
                    "dependent_ids": {
                        "evaluation_ids": evaluation_ids,
                        "observation_ids": observation_ids,
                    },
                    "version_key": {"rule_ids": list(rules)},
                }
            )
        return versions

    if module_code == "FORMAL_BENCHMARK_M5":
        versions: list[dict[str, Any]] = []
        for target_session in target_sessions:
            cursor.execute(
                """SELECT id FROM stock.formal_research_observations
                   WHERE t0_session=%s ORDER BY id""",
                (target_session,),
            )
            observation_ids = tuple(int(row[0]) for row in cursor.fetchall())
            dependent_rows: dict[str, int] = {}
            for table, query in (
                (
                    "stock.formal_forward_target_outcomes",
                    "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE t0_session=%s",
                ),
                (
                    "stock.formal_m5_matched_controls",
                    "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE t0_session=%s",
                ),
                (
                    "stock.formal_m5_control_outcomes",
                    "SELECT count(*) FROM stock.formal_m5_control_outcomes o JOIN stock.formal_research_observations ob ON ob.id=o.observation_id WHERE ob.t0_session=%s",
                ),
            ):
                cursor.execute(query, (target_session,))
                dependent_rows[table] = int(cursor.fetchone()[0] or 0)
            cursor.execute(
                """SELECT count(*)::bigint FROM stock.formal_forward_benchmarks
                   WHERE t0_session=%s""",
                (target_session,),
            )
            benchmark_count = int(cursor.fetchone()[0] or 0)
            cursor.execute(
                """SELECT count(*)::bigint FROM stock.formal_forward_benchmark_members
                   WHERE t0_session=%s""",
                (target_session,),
            )
            member_count = int(cursor.fetchone()[0] or 0)
            versions.append(
                {
                    "target_session": target_session,
                    "source_version": {},
                    "algorithm_version": "FORWARD_COMPARISON_R1",
                    "parent_rows": member_count,
                    "child_rows": benchmark_count,
                    "dependent_rows": dependent_rows,
                    "dependent_target_sessions": (),
                    "dependent_ids": {"observation_ids": observation_ids},
                    "version_key": {"t0_session": target_session.isoformat()},
                }
            )
        return versions

    if module_code == "FORMAL_STRUCTURE_EVENTS":
        cursor.execute(
            """SELECT t0_session,count(*)::bigint
               FROM stock.formal_structure_first_events
               WHERE t0_session=ANY(%s::date[]) AND t0_session<=%s
               GROUP BY t0_session ORDER BY t0_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": {},
                "algorithm_version": "FORWARD_COMPARISON_R1",
                "parent_rows": int(row[1]),
                "child_rows": 0,
                "dependent_rows": {},
                "dependent_target_sessions": (),
                "version_key": {"t0_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "CORE_PROFILE":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),
                      max(producer_version),count(*)
               FROM stock.source_symbol_price_profiles
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": (
                    {
                        "source_capture_id": int(row[1]),
                        "producer_version": str(row[2] or ""),
                    }
                    if row[1] is not None
                    else {"producer_version": str(row[2] or "")}
                ),
            }
            for row in cursor.fetchall()
        ]

    if module_code == "MARKET_BREADTH":
        cursor.execute(
            """SELECT d.target_session,max(d.source_capture_id),max(d.calendar_revision),
                      max(d.contract_version),count(DISTINCT d.id),
                      count(DISTINCT s.source_symbol)
               FROM stock.source_market_breadth_days d
               LEFT JOIN stock.source_market_breadth_symbols s
                 ON s.breadth_day_id=d.id
               WHERE d.target_session=ANY(%s) AND d.target_session<=%s
               GROUP BY d.target_session
               ORDER BY d.target_session""",
            (list(target_sessions), cutoff),
        )
        versions = [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[3] or ""),
                "calendar_revision": str(row[2] or ""),
                "parent_rows": int(row[4]),
                "child_rows": int(row[5]),
                "version_key": {
                    "source_capture_id": int(row[1]) if row[1] is not None else None,
                    "calendar_revision": str(row[2] or ""),
                    "contract_version": str(row[3] or ""),
                },
            }
            for row in cursor.fetchall()
        ]
        by_day: dict[date, dict[str, Any]] = {}
        for version in versions:
            target = version["target_session"]
            by_day[target] = version
            cursor.execute(
                """SELECT count(*)::bigint,
                          coalesce(array_agg(DISTINCT target_session
                                             ORDER BY target_session),'{}'::date[])
                   FROM stock.source_market_breadth_change_days
                   WHERE target_session=%s OR before_session=%s""",
                (target, target),
            )
            dependent_count, dependent_targets = cursor.fetchone()
            version["dependent_rows"] = {
                "stock.source_market_breadth_change_days": int(dependent_count),
                "stock.r03_formal_market_breadth_facts": 0,
            }
            version["dependent_target_sessions"] = tuple(dependent_targets or ())
        cursor.execute(
            """SELECT trade_date
               FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date=ANY(%s) AND trade_date<=%s
               ORDER BY trade_date""",
            (list(target_sessions), cutoff),
        )
        for (f_day,) in cursor.fetchall():
            if f_day in by_day:
                by_day[f_day]["dependent_rows"][
                    "stock.r03_formal_market_breadth_facts"
                ] += 1
            else:
                versions.append(
                    {
                        "target_session": f_day,
                        "source_version": {},
                        "algorithm_version": "R03_FORMAL_SECTOR_V1",
                        "calendar_revision": "",
                        "parent_rows": 0,
                        "child_rows": 0,
                        "dependent_rows": {
                            "stock.source_market_breadth_change_days": 0,
                            "stock.r03_formal_market_breadth_facts": 1,
                        },
                        "dependent_target_sessions": (),
                        "version_key": {
                            "source_capture_id": None,
                            "calendar_revision": None,
                            "contract_version": "R03_FORMAL_SECTOR_V1",
                        },
                    }
                )
        return versions

    if module_code == "D1":
        cursor.execute(
            """SELECT d.target_session,max(d.source_capture_id),
                      max(d.d1_history_session_count),max(d.producer_version),
                      max(d.calendar_revision),count(DISTINCT d.id),count(DISTINCT a.id)
               FROM stock.source_d1_structure_day_facts d
               LEFT JOIN stock.source_d1_material_anchor_day_facts a
                 ON a.d1_structure_id=d.id
               WHERE d.target_session=ANY(%s) AND d.target_session<=%s
               GROUP BY d.target_session
               ORDER BY d.target_session""",
            (list(target_sessions), cutoff),
        )
        rows = cursor.fetchall()
        d1_all_sessions = [row[0] for row in rows if row[0] is not None]
        obs_count_by_day: dict[date, int] = {}
        anchor_count_by_day: dict[date, int] = {}
        if d1_all_sessions:
            cursor.execute(
                """SELECT target_session, count(*)::integer
                   FROM stock.source_d1_anchor_day_observations
                   WHERE target_session = ANY(%s::date[])
                   GROUP BY target_session""",
                (d1_all_sessions,),
            )
            obs_count_by_day = {r[0]: int(r[1]) for r in cursor.fetchall()}
            for _aid, created_day in _select_deletable_d1_anchors_in_cursor(
                cursor, target_sessions=d1_all_sessions
            ):
                anchor_count_by_day[created_day] = (
                    anchor_count_by_day.get(created_day, 0) + 1
                )
        versions = []
        for row in rows:
            target_session = row[0]
            capture_id = int(row[1]) if row[1] is not None else None
            history_count = int(row[2])
            producer_version = str(row[3])
            calendar_revision = str(row[4])
            cursor.execute(
                """SELECT count(*) FROM stock.source_rule_evaluations
                   WHERE target_session=%s""",
                (target_session,),
            )
            rule_rows = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(DISTINCT e.id)
                   FROM stock.source_research_enrollments e
                   JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
                   WHERE r.target_session=%s""",
                (target_session,),
            )
            enrollment_rows = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT current_rule.target_session,count(DISTINCT e.id)
                   FROM stock.source_research_enrollments e
                   JOIN stock.source_rule_evaluations current_rule
                     ON current_rule.id=e.rule_fact_id
                   JOIN stock.source_rule_evaluations previous_rule
                     ON previous_rule.id=e.previous_rule_fact_id
                   WHERE previous_rule.target_session=%s
                     AND current_rule.target_session>%s
                   GROUP BY current_rule.target_session
                   ORDER BY current_rule.target_session""",
                (target_session, target_session),
            )
            later_sessions = [
                {"target_session": target_row[0], "rows": int(target_row[1])}
                for target_row in cursor.fetchall()
            ]
            versions.append(
                {
                    "target_session": target_session,
                    "source_version": (
                        {"source_capture_id": capture_id}
                        if capture_id is not None
                        else {}
                    ),
                    "algorithm_version": producer_version,
                    "calendar_revision": calendar_revision,
                    "d1_history_session_count": history_count,
                    "parent_rows": int(row[5]),
                    "child_rows": int(row[6]),
                    "dependent_rows": {
                        "stock.source_rule_evaluations": rule_rows,
                        "stock.source_research_enrollments": enrollment_rows,
                        "stock.source_d1_anchor_day_observations": obs_count_by_day.get(
                            target_session, 0
                        ),
                        "stock.source_d1_anchors": anchor_count_by_day.get(
                            target_session, 0
                        ),
                    },
                    "dependent_target_sessions": [],
                    "blocking_dependent_target_sessions": later_sessions,
                    "version_key": {"target_session": target_session.isoformat()},
                }
            )
        return versions

    if module_code == "D0":
        cursor.execute(
            """WITH scopes AS (
                   SELECT target_session FROM stock.source_d0_scenario_day_facts
                   WHERE target_session=ANY(%s) AND target_session<=%s
                   UNION
                   SELECT target_session FROM stock.source_pool_seed_day_facts
                   WHERE target_session=ANY(%s) AND target_session<=%s
                   UNION
                   SELECT target_session FROM stock.source_d0_launch_day_facts
                   WHERE target_session=ANY(%s) AND target_session<=%s
               )
               SELECT s.target_session,
                 (SELECT max(d.source_capture_id) FROM stock.source_d0_scenario_day_facts d
                  WHERE d.target_session=s.target_session),
                 (SELECT count(*) FROM stock.source_d0_scenario_day_facts d
                  WHERE d.target_session=s.target_session),
                 (SELECT count(*) FROM stock.source_pool_seed_day_facts p
                  WHERE p.target_session=s.target_session),
                 (SELECT count(*) FROM stock.source_d0_launch_day_facts d
                  WHERE d.target_session=s.target_session),
                 (SELECT count(DISTINCT e.id)
                  FROM stock.source_research_enrollments e
                  JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
                  WHERE d.target_session=s.target_session),
                 jsonb_build_object(
                   'D0',coalesce((SELECT jsonb_agg(DISTINCT producer_version
                                                    ORDER BY producer_version)
                     FROM stock.source_d0_scenario_day_facts d
                     WHERE d.target_session=s.target_session),'[]'::jsonb),
                   'SEED',coalesce((SELECT jsonb_agg(DISTINCT producer_version
                                                      ORDER BY producer_version)
                     FROM stock.source_pool_seed_day_facts p
                     WHERE p.target_session=s.target_session),'[]'::jsonb),
                   'D0_LAUNCH',coalesce((SELECT jsonb_agg(DISTINCT producer_version
                                                          ORDER BY producer_version)
                     FROM stock.source_d0_launch_day_facts d
                     WHERE d.target_session=s.target_session),'[]'::jsonb)
                 )
               FROM scopes s
               ORDER BY s.target_session""",
            (
                list(target_sessions),
                cutoff,
                list(target_sessions),
                cutoff,
                list(target_sessions),
                cutoff,
            ),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": json.dumps(
                    row[6], ensure_ascii=False, sort_keys=True
                ),
                "parent_rows": int(row[2]),
                "child_rows": 0,
                "dependent_rows": {
                    "stock.source_pool_seed_day_facts": int(row[3]),
                    "stock.source_d0_launch_day_facts": int(row[4]),
                    "stock.source_research_enrollments": int(row[5]),
                },
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "FOCUS_FORMAL":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),
                      max(raw_producer_version),max(calendar_revision),count(*)
               FROM stock.source_d0_formal_admission_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
                 AND admission_contract='STOCK_A_D0_EVENT_ADMISSION_R1'
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        rows = cursor.fetchall()
        versions: list[dict[str, Any]] = []
        for row in rows:
            target_session = row[0]
            capture_id = int(row[1]) if row[1] is not None else None
            raw_producer_version = str(row[2] or "")
            calendar_revision = str(row[3] or "")
            cursor.execute(
                """SELECT count(*) FROM stock.source_rule_evaluations
                   WHERE target_session=%s""",
                (target_session,),
            )
            rule_rows = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.source_t0_early_observation_facts t
                   JOIN stock.source_rule_evaluations r ON r.id=t.rule_fact_id
                   WHERE r.target_session=%s""",
                (target_session,),
            )
            t0_rows = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(DISTINCT e.id) FROM stock.source_research_enrollments e
                   JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
                   WHERE r.target_session=%s""",
                (target_session,),
            )
            enrollment_rows = int(cursor.fetchone()[0])
            versions.append(
                {
                    "target_session": target_session,
                    "source_version": (
                        {"source_capture_id": capture_id}
                        if capture_id is not None
                        else {}
                    ),
                    "algorithm_version": raw_producer_version,
                    "parent_rows": int(row[4]),
                    "child_rows": 0,
                    "dependent_rows": {
                        "stock.source_rule_evaluations": rule_rows,
                        "stock.source_research_enrollments": enrollment_rows,
                        "stock.source_t0_early_observation_facts": t0_rows,
                    },
                    "version_key": {
                        "source_capture_id": capture_id,
                        "raw_producer_version": raw_producer_version,
                        "calendar_revision": calendar_revision,
                        "admission_contract": "STOCK_A_D0_EVENT_ADMISSION_R1",
                    },
                }
            )
        return versions

    if module_code == "R03_SECTOR_NATIVE":
        cursor.execute(
            """SELECT trade_date, count(*)
               FROM stock.r03_sector_native_day_facts
               WHERE trade_date=ANY(%s) AND trade_date<=%s
               GROUP BY trade_date
               ORDER BY trade_date""",
            (list(target_sessions), cutoff),
        )
        native_rows = cursor.fetchall()
        native_versions: list[dict[str, Any]] = []
        selected_days = {row[0] for row in native_rows}
        min_day = min(selected_days) if selected_days else None
        subsequent_attached = False
        for t_day, cnt in native_rows:
            extra_days: list[date] = []
            if not subsequent_attached and min_day is not None:
                subsequent_attached = True
                cursor.execute(
                    """
                    SELECT DISTINCT d FROM (
                        SELECT trade_date AS d FROM stock.r03_sector_native_day_facts
                        WHERE trade_date > %s AND trade_date <= %s
                        UNION
                        SELECT trade_date AS d FROM stock.r03_sector_loo_support_facts
                        WHERE trade_date >= %s AND trade_date <= %s
                        UNION
                        SELECT trade_date AS d FROM stock.r03_sector_overlap_clusters
                        WHERE trade_date >= %s AND trade_date <= %s
                        UNION
                        SELECT trade_date AS d FROM stock.r03_sector_rotation_board_day_facts
                        WHERE trade_date >= %s AND trade_date <= %s
                        UNION
                        SELECT trade_date AS d FROM stock.r03_sector_rotation_day_states
                        WHERE trade_date >= %s AND trade_date <= %s
                    ) sub
                    WHERE NOT (d = ANY(%s))
                    ORDER BY d
                    """,
                    (
                        min_day,
                        cutoff,
                        min_day,
                        cutoff,
                        min_day,
                        cutoff,
                        min_day,
                        cutoff,
                        min_day,
                        cutoff,
                        list(selected_days),
                    ),
                )
                extra_days = [r[0] for r in cursor.fetchall()]

            scope_days = [t_day, *extra_days]
            all_affected_days = sorted(selected_days | set(extra_days))
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_loo_candidate_facts c
                   JOIN stock.r03_sector_loo_support_facts f ON f.id=c.loo_fact_id
                   WHERE f.trade_date=ANY(%s)""",
                (scope_days,),
            )
            loo_cand_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_loo_support_facts
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            loo_sup_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_overlap_board_facts
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            ov_board_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_overlap_pair_facts
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            ov_pair_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_overlap_clusters
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            ov_cluster_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            rot_board_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_rotation_day_states
                   WHERE trade_date=ANY(%s)""",
                (scope_days,),
            )
            rot_state_cnt = int(cursor.fetchone()[0])
            extra_native_cnt = 0
            orphan_bm_cnt = 0
            orphan_ep_cnt = 0
            if extra_days:
                cursor.execute(
                    """SELECT count(*) FROM stock.r03_sector_native_day_facts
                       WHERE trade_date=ANY(%s)""",
                    (extra_days,),
                )
                extra_native_cnt = int(cursor.fetchone()[0])
            if not extra_days and len(native_versions) == 0 or extra_days:
                # 仅在首个版本条目汇总孤儿篮子和 Episode
                if len(native_versions) == 0:
                    cursor.execute(
                        """SELECT count(*) FROM stock.r03_sector_rotation_basket_members bm
                           JOIN stock.r03_sector_rotation_episodes e ON e.id=bm.episode_id
                           WHERE NOT EXISTS (
                               SELECT 1 FROM stock.r03_sector_rotation_day_states s
                               WHERE s.episode_id=e.id AND NOT (s.trade_date=ANY(%s))
                           )""",
                        (all_affected_days,),
                    )
                    orphan_bm_cnt = int(cursor.fetchone()[0])
                    cursor.execute(
                        """SELECT count(*) FROM stock.r03_sector_rotation_episodes e
                           WHERE NOT EXISTS (
                               SELECT 1 FROM stock.r03_sector_rotation_day_states s
                               WHERE s.episode_id=e.id AND NOT (s.trade_date=ANY(%s))
                           )""",
                        (all_affected_days,),
                    )
                    orphan_ep_cnt = int(cursor.fetchone()[0])
            native_versions.append(
                {
                    "target_session": t_day,
                    "source_version": {},
                    "algorithm_version": "R03_FORMAL_SECTOR_V1",
                    "parent_rows": int(cnt),
                    "child_rows": 0,
                    "dependent_rows": {
                        "stock.r03_sector_loo_candidate_facts": loo_cand_cnt,
                        "stock.r03_sector_loo_support_facts": loo_sup_cnt,
                        "stock.r03_sector_overlap_pair_facts": ov_pair_cnt,
                        "stock.r03_sector_overlap_board_facts": ov_board_cnt,
                        "stock.r03_sector_overlap_clusters": ov_cluster_cnt,
                        "stock.r03_sector_rotation_board_day_facts": rot_board_cnt,
                        "stock.r03_sector_rotation_day_states": rot_state_cnt,
                        "stock.r03_sector_rotation_basket_members": orphan_bm_cnt,
                        "stock.r03_sector_rotation_episodes": orphan_ep_cnt,
                        "stock.r03_sector_native_day_facts": extra_native_cnt,
                    },
                    "dependent_target_sessions": tuple(extra_days),
                    "version_key": {"target_session": t_day.isoformat()},
                }
            )
        return native_versions

    if module_code == "R03_SECTOR_OVERLAP":
        cursor.execute(
            """SELECT trade_date, count(*)
               FROM stock.r03_sector_overlap_clusters
               WHERE trade_date=ANY(%s) AND trade_date<=%s
               GROUP BY trade_date
               ORDER BY trade_date""",
            (list(target_sessions), cutoff),
        )
        versions = []
        for t_day, cnt in cursor.fetchall():
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_overlap_board_facts
                   WHERE trade_date=%s""",
                (t_day,),
            )
            child_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_overlap_pair_facts
                   WHERE trade_date=%s""",
                (t_day,),
            )
            pair_cnt = int(cursor.fetchone()[0])
            versions.append(
                {
                    "target_session": t_day,
                    "source_version": {},
                    "algorithm_version": "R03_FORMAL_SECTOR_V1",
                    "parent_rows": int(cnt),
                    "child_rows": child_cnt,
                    "dependent_rows": {
                        "stock.r03_sector_overlap_pair_facts": pair_cnt,
                    },
                    "version_key": {"target_session": t_day.isoformat()},
                }
            )
        return versions

    if module_code == "R03_SECTOR_LOO":
        cursor.execute(
            """SELECT f.trade_date, count(DISTINCT f.id), count(c.id)
               FROM stock.r03_sector_loo_support_facts f
               LEFT JOIN stock.r03_sector_loo_candidate_facts c ON c.loo_fact_id=f.id
               WHERE f.trade_date=ANY(%s) AND f.trade_date<=%s
               GROUP BY f.trade_date
               ORDER BY f.trade_date""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": {},
                "algorithm_version": "R03_FORMAL_SECTOR_V1",
                "parent_rows": int(row[1]),
                "child_rows": int(row[2]),
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "R03_SECTOR_ROTATION":
        cursor.execute(
            """SELECT DISTINCT d_day FROM (
                   SELECT trade_date AS d_day
                   FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date=ANY(%s) AND trade_date<=%s
                   UNION
                   SELECT trade_date AS d_day
                   FROM stock.r03_sector_rotation_day_states
                   WHERE trade_date=ANY(%s) AND trade_date<=%s
               ) t
               ORDER BY d_day""",
            (list(target_sessions), cutoff, list(target_sessions), cutoff),
        )
        rot_versions: list[dict[str, Any]] = []
        for (t_day,) in cursor.fetchall():
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date=%s""",
                (t_day,),
            )
            board_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(*) FROM stock.r03_sector_rotation_day_states
                   WHERE trade_date=%s""",
                (t_day,),
            )
            state_cnt = int(cursor.fetchone()[0])
            cursor.execute(
                """SELECT count(DISTINCT e.id), count(DISTINCT bm.id)
                   FROM stock.r03_sector_rotation_episodes e
                   LEFT JOIN stock.r03_sector_rotation_basket_members bm ON bm.episode_id=e.id
                   WHERE e.t0_session=%s
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.r03_sector_rotation_day_states s2
                         WHERE s2.episode_id=e.id AND NOT (s2.trade_date=ANY(%s))
                     )""",
                (t_day, list(target_sessions)),
            )
            ep_cnt, bm_cnt = cursor.fetchone()
            rot_versions.append(
                {
                    "target_session": t_day,
                    "source_version": {},
                    "algorithm_version": "R03_FORMAL_SECTOR_V1",
                    "parent_rows": int(ep_cnt or 0),
                    "child_rows": board_cnt,
                    "dependent_rows": {
                        "stock.r03_sector_rotation_day_states": state_cnt,
                        "stock.r03_sector_rotation_basket_members": int(bm_cnt or 0),
                    },
                    "version_key": {"target_session": t_day.isoformat()},
                }
            )
        return rot_versions

    if module_code == "SECTOR_PULSE":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),
                      max(algorithm_contract),count(*)
               FROM stock.source_sector_cross_period_pulse_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {
                    "source_capture_id": int(row[1]) if row[1] is not None else None,
                    "algorithm_contract": str(row[2] or ""),
                },
            }
            for row in cursor.fetchall()
        ]

    if module_code == "SECTOR_TRANSITION":
        cursor.execute(
            """SELECT p.target_session,max(p.source_capture_id),
                      max(t.transition_contract),
                      coalesce(array_agg(DISTINCT t.target_pulse_id
                                         ORDER BY t.target_pulse_id),
                               ARRAY[]::bigint[]),
                      count(*),coalesce(array_agg(DISTINCT t.previous_pulse_id
                                                  ORDER BY t.previous_pulse_id),
                                        ARRAY[]::bigint[])
               FROM stock.source_sector_pulse_adjacent_transitions t
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id=t.target_pulse_id
               WHERE p.target_session=ANY(%s) AND p.target_session<=%s
               GROUP BY p.target_session
               ORDER BY p.target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[4]),
                "child_rows": 0,
                "version_key": {
                    "target_session": row[0].isoformat(),
                    "target_pulse_ids": [int(value) for value in row[3]],
                    "previous_pulse_ids": [int(value) for value in row[5]],
                },
            }
            for row in cursor.fetchall()
        ]

    if module_code == "PRICE_LIMITS":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),
                      max(contract_version),max(calendar_revision),count(*)
               FROM stock.source_price_limit_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        limit_versions: list[dict[str, Any]] = []
        for row in cursor.fetchall():
            cursor.execute(
                """SELECT count(*)
                   FROM stock.source_limit_up_streak_day_facts
                   WHERE target_session=%s""",
                (row[0],),
            )
            streak_rows = int(cursor.fetchone()[0])
            limit_versions.append(
                {
                    "target_session": row[0],
                    "source_version": (
                        {"source_capture_id": int(row[1])} if row[1] is not None else {}
                    ),
                    "algorithm_version": str(row[2] or ""),
                    "parent_rows": int(row[4]),
                    "child_rows": 0,
                    "dependent_rows": {
                        "stock.source_limit_up_streak_day_facts": streak_rows,
                    },
                    "version_key": {"target_session": row[0].isoformat()},
                }
            )
        return limit_versions

    if module_code == "LIMIT_UP_LADDER":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),
                      max(contract_version),max(calendar_revision),count(*)
               FROM stock.source_limit_up_streak_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[4]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "CROSS_SECTION":
        cursor.execute(
            """SELECT target_session, max(price_capture_id),
                      max(contract_version), max(calendar_revision), count(*)
               FROM stock.source_cross_section_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        cs_versions = []
        for row in cursor.fetchall():
            cursor.execute(
                """SELECT count(*)
                   FROM stock.source_cross_section_endpoints
                   WHERE target_session=%s""",
                (row[0],),
            )
            ep_rows = int(cursor.fetchone()[0])
            cs_versions.append(
                {
                    "target_session": row[0],
                    "source_version": (
                        {"source_capture_id": int(row[1])} if row[1] is not None else {}
                    ),
                    "algorithm_version": str(row[2] or ""),
                    "parent_rows": int(row[4]),
                    "child_rows": ep_rows,
                    "table_counts": {
                        "stock.source_cross_section_day_facts": int(row[4]),
                        "stock.source_cross_section_endpoints": ep_rows,
                    },
                    "version_key": {
                        "price_capture_id": int(row[1]) if row[1] is not None else None,
                        "contract_version": str(row[2] or ""),
                        "calendar_revision": str(row[3] or ""),
                    },
                }
            )
        return cs_versions

    if module_code == "MARKET_INDICES_ENV":
        cursor.execute(
            """SELECT target_session, max(stock_capture_id), max(index_capture_id),
                      max(rule_version), count(*)
               FROM stock.source_market_environment_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        env_by_day = {row[0]: row for row in cursor.fetchall()}
        cursor.execute(
            """SELECT target_session, max(index_capture_id), max(contract_version), count(*)
               FROM stock.source_market_index_day_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        idx_by_day = {row[0]: row for row in cursor.fetchall()}
        env_versions = []
        for day in sorted(set(env_by_day) | set(idx_by_day)):
            env_row = env_by_day.get(day)
            idx_row = idx_by_day.get(day)
            env_cnt = int(env_row[4]) if env_row is not None else 0
            idx_cnt = int(idx_row[3]) if idx_row is not None else 0
            stock_cap = (
                int(env_row[1])
                if env_row is not None and env_row[1] is not None
                else None
            )
            idx_cap = (
                int(env_row[2])
                if env_row is not None and env_row[2] is not None
                else (
                    int(idx_row[1])
                    if idx_row is not None and idx_row[1] is not None
                    else None
                )
            )
            alg_ver = (
                str(env_row[3] or "")
                if env_row is not None
                else (str(idx_row[2] or "") if idx_row is not None else "")
            )
            env_versions.append(
                {
                    "target_session": day,
                    "source_version": {
                        "stock_capture_id": stock_cap,
                        "index_capture_id": idx_cap,
                    },
                    "algorithm_version": alg_ver,
                    "parent_rows": env_cnt,
                    "child_rows": idx_cnt,
                    "table_counts": {
                        "stock.source_market_environment_day_facts": env_cnt,
                        "stock.source_market_index_day_facts": idx_cnt,
                    },
                    "version_key": {"target_session": day.isoformat()},
                }
            )
        return env_versions

    if module_code == "FORWARD_PATH":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),max(path_rule_version),count(*)
               FROM stock.source_forward_path_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "COHORT_STATS":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),max(rule_version),count(*)
               FROM stock.source_cohort_group_stats
               WHERE target_session=ANY(%s) AND target_session<=%s
                 AND research_cutoff<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff, cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "FEP_BASELINE":
        cursor.execute(
            """SELECT sess, max(source_capture_id), max(rule_version), count(DISTINCT id)
               FROM (
                   SELECT f.id, f.target_session AS sess, f.source_capture_id, f.rule_version
                   FROM stock.source_fep_baseline_facts f
                   WHERE f.summary_scope='T0' AND f.target_session=ANY(%s::date[])
                   UNION ALL
                   SELECT f.id, d.sess, f.source_capture_id, f.rule_version
                   FROM stock.source_fep_baseline_facts f
                   JOIN unnest(%s::date[]) AS d(sess)
                     ON f.summary_scope='EQUAL_DATE'
                    AND f.period_start_session <= d.sess
                    AND f.period_end_session >= d.sess
               ) matched
               GROUP BY sess ORDER BY sess""",
            (list(target_sessions), list(target_sessions)),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "OBSERVATION_SEGMENTS":
        cursor.execute(
            """SELECT t0_session,max(source_capture_id),max(rule_version),count(*)
               FROM stock.source_research_observation_segment_days
               WHERE t0_session=ANY(%s) AND t0_session<=%s
               GROUP BY t0_session
               ORDER BY t0_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "RPS_PULSE_GROUPS":
        cursor.execute(
            """SELECT target_session,max(source_capture_id),max(calculation_version),count(*)
               FROM stock.source_rps_pulse_t0_change_facts
               WHERE target_session=ANY(%s) AND target_session<=%s
               GROUP BY target_session
               ORDER BY target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": 0,
                "version_key": {"target_session": row[0].isoformat()},
            }
            for row in cursor.fetchall()
        ]

    if module_code == "SECTOR_FOLLOWUP":
        cursor.execute(
            """WITH scopes AS (
                   SELECT p.target_session AS t0_session
                   FROM stock.source_sector_cross_period_pulse_facts p
                   WHERE p.target_session=ANY(%s) AND p.target_session<=%s
                   UNION
                   SELECT g.t0_session
                   FROM stock.source_sector_pulse_cohort_group_facts g
                   WHERE g.t0_session=ANY(%s) AND g.t0_session<=%s
               )
               SELECT s.t0_session,
                 (SELECT max(p.source_capture_id)
                  FROM stock.source_sector_cross_period_pulse_facts p
                  WHERE p.target_session=s.t0_session),
                 (SELECT count(*) FROM stock.source_sector_pulse_followup_facts f
                  JOIN stock.source_sector_cross_period_pulse_facts p
                    ON p.id=f.pulse_fact_id
                  WHERE p.target_session=s.t0_session),
                 (SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts g
                  WHERE g.t0_session=s.t0_session),
                 (SELECT count(*) FROM stock.source_sector_pulse_cohort_reason_facts r
                  JOIN stock.source_sector_pulse_cohort_group_facts g
                    ON g.id=r.cohort_group_fact_id
                  WHERE g.t0_session=s.t0_session),
                 jsonb_build_object(
                   'pulse',coalesce((SELECT jsonb_agg(DISTINCT p.algorithm_contract
                     ORDER BY p.algorithm_contract)
                     FROM stock.source_sector_cross_period_pulse_facts p
                     WHERE p.target_session=s.t0_session),'[]'::jsonb),
                   'cohort',coalesce((SELECT jsonb_agg(DISTINCT jsonb_build_array(
                     g.cohort_contract,g.followup_contract,
                     g.calendar_revision) ORDER BY jsonb_build_array(
                     g.cohort_contract,g.followup_contract,
                     g.calendar_revision))
                     FROM stock.source_sector_pulse_cohort_group_facts g
                     WHERE g.t0_session=s.t0_session),'[]'::jsonb)
                 )
               FROM scopes s
               ORDER BY s.t0_session""",
            (list(target_sessions), cutoff, list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": json.dumps(
                    row[5], ensure_ascii=False, sort_keys=True
                ),
                "parent_rows": int(row[2]),
                "child_rows": 0,
                "dependent_rows": {
                    "stock.source_sector_pulse_cohort_group_facts": int(row[3]),
                    "stock.source_sector_pulse_cohort_reason_facts": int(row[4]),
                },
                "version_key": {
                    "source_capture_id": int(row[1]) if row[1] is not None else None,
                    "algorithm_versions": row[5],
                },
            }
            for row in cursor.fetchall()
        ]

    if module_code == "MARKET_PARTICIPATION":
        cursor.execute(
            """SELECT d.target_session,max(d.source_capture_id),
                      max(d.producer_version),count(DISTINCT d.id),
                      count(*) FILTER (WHERE r.participation_day_id IS NOT NULL)
               FROM stock.source_market_participation_days d
               LEFT JOIN stock.source_market_participation_unknown_reasons r
                 ON r.participation_day_id=d.id
               WHERE d.target_session=ANY(%s) AND d.target_session<=%s
               GROUP BY d.target_session
               ORDER BY d.target_session""",
            (list(target_sessions), cutoff),
        )
        return [
            {
                "target_session": row[0],
                "source_version": (
                    {"source_capture_id": int(row[1])} if row[1] is not None else {}
                ),
                "algorithm_version": str(row[2] or ""),
                "parent_rows": int(row[3]),
                "child_rows": int(row[4]),
                "version_key": {
                    "source_capture_id": int(row[1]) if row[1] is not None else None,
                    "producer_version": str(row[2] or ""),
                },
            }
            for row in cursor.fetchall()
        ]
    if module_code == "D2_LIFECYCLE":
        if not target_sessions:
            return []
        min_sess = min(target_sessions)
        cursor.execute(
            """WITH d2_dates AS (
                   SELECT session_date AS target_session FROM stock.d2_episode_day_states
                   WHERE session_date >= %s AND session_date <= %s
                   UNION
                   SELECT session_date FROM stock.d2_primary_episode_day_facts
                   WHERE session_date >= %s AND session_date <= %s
                   UNION
                   SELECT target_session FROM stock.stock_risk_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                   UNION
                   SELECT target_session FROM stock.stock_priority_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                   UNION
                   SELECT target_session FROM stock.stock_radar_day_events
                   WHERE target_session >= %s AND target_session <= %s
                   UNION
                   SELECT target_session FROM stock.stock_near_miss_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                   UNION
                   SELECT peak_session AS target_session
                   FROM stock.d2_parent_peak_events
                   WHERE peak_session >= %s AND peak_session <= %s
                   UNION
                   SELECT birth_session AS target_session
                   FROM stock.d2_episodes
                   WHERE birth_session >= %s AND birth_session <= %s
                   UNION
                   SELECT target_session FROM stock.d0_parent_scenario_detail_facts
                   WHERE target_session >= %s AND target_session <= %s
               )
               SELECT target_session FROM d2_dates ORDER BY target_session""",
            (min_sess, cutoff) * 9,
        )
        all_d2_dates = [row[0] for row in cursor.fetchall()]
        cursor.execute(
            """SELECT target_session FROM stock.formal_focus_episode_day_facts
               WHERE target_session >= %s AND target_session <= %s
               UNION SELECT target_session FROM stock.formal_cohort_evaluations
               WHERE target_session >= %s AND target_session <= %s
               UNION SELECT target_session FROM stock.formal_cohort_event_subrows
               WHERE target_session >= %s AND target_session <= %s
               UNION SELECT t0_session FROM stock.formal_research_observations
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmarks
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_m5_matched_controls
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session >= %s AND ob.t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_structure_first_events
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT p.target_session FROM stock.data_job_progress p
               WHERE p.target_session >= %s AND p.target_session <= %s
                 AND p.business_table=ANY(%s::text[])
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
               ORDER BY 1""",
            (min_sess, cutoff) * 10
            + (
                min_sess,
                cutoff,
                [
                    "stock.formal_focus_episode_day_facts",
                    "stock.formal_cohort_evaluations",
                    "stock.formal_cohort_event_subrows",
                    "stock.formal_research_observations",
                    "stock.formal_forward_benchmark_members",
                    "stock.formal_forward_target_outcomes",
                    "stock.formal_forward_benchmarks",
                    "stock.formal_m5_matched_controls",
                    "stock.formal_m5_control_outcomes",
                    "stock.formal_structure_first_events",
                ],
            ),
        )
        r05_dates = [row[0] for row in cursor.fetchall()]
        all_affected_dates = sorted(set(all_d2_dates) | set(r05_dates))
        if not all_affected_dates:
            return []
        cursor.execute(
            """WITH scope AS (
                   SELECT %s::date AS start_session,%s::date AS end_session
               )
               SELECT
                   (SELECT max(e.rule_identity) FROM stock.d2_episodes e
                    JOIN stock.d2_episode_day_states s ON s.episode_id = e.episode_id
                    CROSS JOIN scope r
                    WHERE s.session_date BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.d2_episode_day_states s CROSS JOIN scope r
                    WHERE s.session_date BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.d2_primary_episode_day_facts f CROSS JOIN scope r
                    WHERE f.session_date BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.stock_risk_day_facts f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.stock_priority_day_facts f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.stock_radar_day_events f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.stock_near_miss_day_facts f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.d2_parent_peak_events f CROSS JOIN scope r
                    WHERE f.peak_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.d2_episodes e CROSS JOIN scope r
                    WHERE e.birth_session BETWEEN r.start_session AND r.end_session
                      AND NOT EXISTS (
                          SELECT 1 FROM stock.d2_episode_day_states s
                          WHERE s.episode_id=e.episode_id
                            AND (s.session_date<r.start_session OR s.session_date>r.end_session)
                      )),
                   (SELECT count(*) FROM stock.d0_parent_scenario_detail_facts f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_focus_episode_day_facts f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_cohort_evaluations f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_cohort_event_subrows f CROSS JOIN scope r
                    WHERE f.target_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_research_observations f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_forward_benchmark_members f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_forward_target_outcomes f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_forward_benchmarks f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_m5_matched_controls f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_m5_control_outcomes o
                    JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
                    CROSS JOIN scope r
                    WHERE ob.t0_session BETWEEN r.start_session AND r.end_session),
                   (SELECT count(*) FROM stock.formal_structure_first_events f CROSS JOIN scope r
                    WHERE f.t0_session BETWEEN r.start_session AND r.end_session)""",
            (min_sess, cutoff),
        )
        cnt_row = cursor.fetchone()
        rule_ver = str(cnt_row[0] or "STOCK_A_D2_REDUCER_R1")
        earlier_structure_count = 0
        cursor.execute(
            """SELECT t0_session, horizon, count(*)::bigint
               FROM stock.formal_structure_first_events
               WHERE t0_session < %s
               GROUP BY t0_session, horizon""",
            (min_sess,),
        )
        earlier_structure_groups = cursor.fetchall()
        if earlier_structure_groups:
            from stock_a.research.entry_context.sessions import _load_calendar

            _, _, _, official_sessions = _load_calendar(cutoff)
            session_index = {day: idx for idx, day in enumerate(official_sessions)}
            for earlier_t0, horizon, grp_cnt in earlier_structure_groups:
                t0_idx = session_index.get(earlier_t0)
                if t0_idx is None:
                    continue
                end_idx = t0_idx + int(horizon)
                if end_idx >= len(official_sessions):
                    continue
                endpoint_day = official_sessions[end_idx]
                if min_sess <= endpoint_day <= cutoff:
                    earlier_structure_count += int(grp_cnt)
        req_dates = [d for d in all_affected_dates if d in set(target_sessions)] or [
            min_sess
        ]
        out_versions = []
        for idx, d_sess in enumerate(req_dates):
            if idx == 0:
                earlier_clean_count = 0
                cursor.execute(
                    """SELECT target_session, rule_id, entity_id
                       FROM stock.formal_cohort_evaluations
                       WHERE target_session >= %s AND target_session <= %s
                         AND entity_type='STOCK'""",
                    (min_sess, cutoff),
                )
                d2_eval_pairs_by_day: dict[date, list[tuple[str, str]]] = {}
                for eval_day, eval_rule, eval_entity in cursor.fetchall():
                    d2_eval_pairs_by_day.setdefault(eval_day, []).append(
                        (str(eval_rule), str(eval_entity))
                    )
                if d2_eval_pairs_by_day:
                    from stock_a.storage.postgres.formal_cohort import (
                        count_prior_m5_clean_outcomes_in_cursor,
                    )

                    earlier_clean_count = count_prior_m5_clean_outcomes_in_cursor(
                        cursor,
                        changed_sessions=sorted(d2_eval_pairs_by_day),
                        rule_entity_pairs_by_session=d2_eval_pairs_by_day,
                        exclude_t0_sessions=sorted(
                            d for d in d2_eval_pairs_by_day if min_sess <= d <= cutoff
                        ),
                    )
                out_versions.append(
                    {
                        "target_session": d_sess,
                        "source_version": {},
                        "algorithm_version": rule_ver,
                        "parent_rows": int(cnt_row[1]),
                        "child_rows": 0,
                        "dependent_rows": {
                            "stock.d2_primary_episode_day_facts": int(cnt_row[2]),
                            "stock.stock_risk_day_facts": int(cnt_row[3]),
                            "stock.stock_priority_day_facts": int(cnt_row[4]),
                            "stock.stock_radar_day_events": int(cnt_row[5]),
                            "stock.stock_near_miss_day_facts": int(cnt_row[6]),
                            "stock.d2_parent_peak_events": int(cnt_row[7]),
                            "stock.d2_episodes": int(cnt_row[8]),
                            "stock.d0_parent_scenario_detail_facts": int(cnt_row[9]),
                            "stock.formal_focus_episode_day_facts": int(cnt_row[10]),
                            "stock.formal_cohort_evaluations": int(cnt_row[11]),
                            "stock.formal_cohort_event_subrows": int(cnt_row[12]),
                            "stock.formal_research_observations": int(cnt_row[13]),
                            "stock.formal_forward_benchmark_members": int(cnt_row[14]),
                            "stock.formal_forward_target_outcomes": int(cnt_row[15]),
                            "stock.formal_forward_benchmarks": int(cnt_row[16]),
                            "stock.formal_m5_matched_controls": int(cnt_row[17]),
                            "stock.formal_m5_control_outcomes": int(cnt_row[18])
                            + earlier_clean_count,
                            "stock.formal_structure_first_events": int(cnt_row[19])
                            + earlier_structure_count,
                        },
                        "dependent_target_sessions": tuple(all_affected_dates),
                        "version_key": {"rule_identity": rule_ver},
                    }
                )
            else:
                out_versions.append(
                    {
                        "target_session": d_sess,
                        "source_version": {},
                        "algorithm_version": rule_ver,
                        "parent_rows": 0,
                        "child_rows": 0,
                        "dependent_rows": {},
                        "dependent_target_sessions": (),
                        "version_key": {"rule_identity": rule_ver},
                    }
                )
        return out_versions
    raise DataJobPgError(
        "DATA_JOB_CLEANUP_MODULE_REJECTED", "模块没有对应的精确来源捕获版本查询"
    )


def _resolve_r03_upstream_cascade_plan(
    cursor: Any,
    *,
    module_code: str,
    versions: Sequence[Mapping[str, Any]],
    cutoff: date,
    preserve_frozen_t0_before: date | None = None,
) -> dict[str, Any]:
    """按官方日历窗口偏移与状态机后继解析受影响的 R03 板块日期与正式市场宽度日期。

    当 preserve_frozen_t0_before 指定（例如除权换基）时，严禁将早于该边界的
    历史 R03 板块状态、Rotation Episode 与冻结篮子纳入清理计划，仅清理 >= 边界的受影响后继。
    """
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    empty: dict[str, Any] = {
        "sector_sessions": set(),
        "rotation_episode_cutoffs": {},
        "market_sessions": set(),
        "counts_by_table": {},
        "affected_sessions": set(),
    }
    if (
        module_code not in {"D0", "CORE_PROFILE", "CROSS_SECTION", "TDX_SECTOR_MEMBERS"}
        or not versions
    ):
        return empty

    from stock_a.application.data_jobs import _load_official_sessions

    _cal_id, _cal_rev, official_sessions = _load_official_sessions(cutoff)
    sess_index = {d: idx for idx, d in enumerate(official_sessions)}

    sector_sessions: set[date] = set()
    rotation_episode_cutoffs: dict[int, date] = {}
    market_sessions: set[date] = set()

    def _add_offset_days(
        base_day: date, offsets: tuple[int, ...], dest: set[date]
    ) -> None:
        if base_day <= cutoff:
            dest.add(base_day)
        idx = sess_index.get(base_day)
        if idx is None:
            return
        for off in offsets:
            if idx + off < len(official_sessions):
                cand = official_sessions[idx + off]
                if cand <= cutoff:
                    dest.add(cand)

    for v in versions:
        v_day = (
            v["target_session"]
            if isinstance(v["target_session"], date)
            else date.fromisoformat(str(v["target_session"]))
        )
        if module_code == "CORE_PROFILE":
            _add_offset_days(v_day, (1, 3, 4), market_sessions)
            _add_offset_days(v_day, (1, 3), sector_sessions)
        elif module_code == "D0":
            # 纯 Seed 不清独立市场宽度，仅影响 R03 板块 {t, t+1, t+3} 及后继
            _add_offset_days(v_day, (1, 3), sector_sessions)
        elif module_code == "CROSS_SECTION":
            _add_offset_days(v_day, (3,), market_sessions)
            _add_offset_days(v_day, (1, 3), sector_sessions)
            dep_ids = v.get("dependent_ids")
            if isinstance(dep_ids, Mapping):
                for dp in dep_ids.get("profile_sessions") or ():
                    dp_day = dp if isinstance(dp, date) else date.fromisoformat(str(dp))
                    _add_offset_days(dp_day, (1, 3, 4), market_sessions)
                    _add_offset_days(dp_day, (1, 3), sector_sessions)
        elif module_code == "TDX_SECTOR_MEMBERS":
            for s in official_sessions:
                if v_day <= s <= cutoff:
                    sector_sessions.add(s)

    if preserve_cutoff is not None and sector_sessions:
        sector_sessions = {d for d in sector_sessions if d >= preserve_cutoff}

    if sector_sessions:
        direct_sec_days = sorted(sector_sessions)
        # 仅当直接依赖窗口 {v_day, v_day+1, v_day+3} 实际命中已存 R03 事实或进度时，
        # 才从最早命中日起向状态机后继扩展；避免首次补算预热日（如 t-3）误删不依赖该日的已存合法日（如 t-1）。
        cursor.execute(
            """SELECT min(d) FROM (
                   SELECT trade_date AS d FROM stock.r03_sector_native_day_facts
                   WHERE trade_date = ANY(%s::date[])
                   UNION ALL
                   SELECT trade_date AS d FROM stock.r03_sector_loo_support_facts
                   WHERE trade_date = ANY(%s::date[])
                   UNION ALL
                   SELECT trade_date AS d FROM stock.r03_sector_overlap_clusters
                   WHERE trade_date = ANY(%s::date[])
                   UNION ALL
                   SELECT trade_date AS d FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date = ANY(%s::date[])
                   UNION ALL
                   SELECT trade_date AS d FROM stock.r03_sector_rotation_day_states
                   WHERE trade_date = ANY(%s::date[])
                   UNION ALL
                   SELECT target_session AS d FROM stock.data_job_progress
                   WHERE target_session = ANY(%s::date[])
                     AND business_table = ANY(%s)
                     AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
               ) sub""",
            (
                direct_sec_days,
                direct_sec_days,
                direct_sec_days,
                direct_sec_days,
                direct_sec_days,
                direct_sec_days,
                [
                    "stock.r03_sector_native_day_facts",
                    "stock.r03_sector_rotation_board_day_facts",
                    "stock.r03_sector_overlap_clusters",
                    "stock.r03_sector_loo_support_facts",
                ],
            ),
        )
        hit_min_row = cursor.fetchone()
        hit_min_day = hit_min_row[0] if hit_min_row is not None else None
        if hit_min_day is not None:
            cursor.execute(
                """SELECT DISTINCT d FROM (
                       SELECT trade_date AS d FROM stock.r03_sector_native_day_facts
                       WHERE trade_date >= %s AND trade_date <= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_loo_support_facts
                       WHERE trade_date >= %s AND trade_date <= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_overlap_clusters
                       WHERE trade_date >= %s AND trade_date <= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_rotation_board_day_facts
                       WHERE trade_date >= %s AND trade_date <= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_rotation_day_states
                       WHERE trade_date >= %s AND trade_date <= %s
                       UNION
                       SELECT target_session AS d FROM stock.data_job_progress
                       WHERE target_session >= %s AND target_session <= %s
                         AND business_table = ANY(%s)
                         AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                   ) sub
                   ORDER BY d""",
                (
                    hit_min_day,
                    cutoff,
                    hit_min_day,
                    cutoff,
                    hit_min_day,
                    cutoff,
                    hit_min_day,
                    cutoff,
                    hit_min_day,
                    cutoff,
                    hit_min_day,
                    cutoff,
                    [
                        "stock.r03_sector_native_day_facts",
                        "stock.r03_sector_rotation_board_day_facts",
                        "stock.r03_sector_overlap_clusters",
                        "stock.r03_sector_loo_support_facts",
                    ],
                ),
            )
            for (d_row,) in cursor.fetchall():
                sector_sessions.add(d_row)

        cursor.execute(
            """SELECT DISTINCT episode_id, min(trade_date)
               FROM stock.r03_sector_rotation_board_day_facts
               WHERE trade_date = ANY(%s) AND episode_id IS NOT NULL
               GROUP BY episode_id""",
            (sorted(sector_sessions),),
        )
        for ep_id, td in cursor.fetchall():
            ep_i = int(ep_id)
            eff_td = max(td, preserve_cutoff) if preserve_cutoff is not None else td
            if (
                ep_i not in rotation_episode_cutoffs
                or eff_td < rotation_episode_cutoffs[ep_i]
            ):
                rotation_episode_cutoffs[ep_i] = eff_td

    if rotation_episode_cutoffs:
        ep_frontier = set(rotation_episode_cutoffs.keys())
        while ep_frontier:
            if preserve_cutoff is not None:
                cursor.execute(
                    """SELECT id, t0_session
                       FROM stock.r03_sector_rotation_episodes
                       WHERE parent_episode_id = ANY(%s)
                         AND t0_session >= %s
                         AND t0_session <= %s""",
                    (sorted(ep_frontier), preserve_cutoff, cutoff),
                )
            else:
                cursor.execute(
                    """SELECT id, t0_session
                       FROM stock.r03_sector_rotation_episodes
                       WHERE parent_episode_id = ANY(%s) AND t0_session <= %s""",
                    (sorted(ep_frontier), cutoff),
                )
            new_children = set()
            for ch_id, ch_t0 in cursor.fetchall():
                ch_i = int(ch_id)
                eff_ch_t0 = (
                    max(ch_t0, preserve_cutoff)
                    if preserve_cutoff is not None
                    else ch_t0
                )
                if (
                    ch_i not in rotation_episode_cutoffs
                    or eff_ch_t0 < rotation_episode_cutoffs[ch_i]
                ):
                    rotation_episode_cutoffs[ch_i] = eff_ch_t0
                    new_children.add(ch_i)
            ep_frontier = new_children

        for ep_i, min_ep_d in list(rotation_episode_cutoffs.items()):
            cursor.execute(
                """SELECT DISTINCT trade_date
                   FROM stock.r03_sector_rotation_board_day_facts
                   WHERE episode_id = %s AND trade_date >= %s AND trade_date <= %s""",
                (ep_i, min_ep_d, cutoff),
            )
            for (td,) in cursor.fetchall():
                if preserve_cutoff is None or td >= preserve_cutoff:
                    sector_sessions.add(td)

    counts_by_table: dict[str, int] = {}
    affected_sessions: set[date] = set()
    if sector_sessions:
        s_dates = sorted(sector_sessions)
        affected_sessions.update(s_dates)
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.r03_sector_loo_candidate_facts c
               JOIN stock.r03_sector_loo_support_facts f ON f.id = c.loo_fact_id
               WHERE f.trade_date = ANY(%s)""",
            (s_dates,),
        )
        cnt = int(cursor.fetchone()[0])
        if cnt:
            counts_by_table["stock.r03_sector_loo_candidate_facts"] = cnt
        for tbl in (
            "stock.r03_sector_loo_support_facts",
            "stock.r03_sector_overlap_pair_facts",
            "stock.r03_sector_overlap_board_facts",
            "stock.r03_sector_overlap_clusters",
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_native_day_facts",
        ):
            cursor.execute(
                f"SELECT count(*)::bigint FROM {tbl} WHERE trade_date = ANY(%s)",
                (s_dates,),
            )
            cnt = int(cursor.fetchone()[0])
            if cnt:
                counts_by_table[tbl] = cnt

    if rotation_episode_cutoffs:
        ep_ids = list(rotation_episode_cutoffs.keys())
        ep_dates = [rotation_episode_cutoffs[eid] for eid in ep_ids]
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.r03_sector_rotation_day_states s
               JOIN unnest(%s::bigint[], %s::date[]) AS ep(eid, min_d)
                 ON s.episode_id = ep.eid
               WHERE s.trade_date >= ep.min_d AND s.trade_date <= %s""",
            (ep_ids, ep_dates, cutoff),
        )
        cnt_ds = int(cursor.fetchone()[0])
        if cnt_ds:
            counts_by_table["stock.r03_sector_rotation_day_states"] = cnt_ds
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.r03_sector_rotation_basket_members bm
               JOIN stock.r03_sector_rotation_episodes e ON e.id = bm.episode_id
               WHERE bm.episode_id = ANY(%s::bigint[])
                 AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (
                     SELECT 1 FROM stock.r03_sector_rotation_day_states s
                     LEFT JOIN unnest(%s::bigint[], %s::date[]) AS ep(eid, min_d)
                       ON s.episode_id = ep.eid
                     WHERE s.episode_id = bm.episode_id
                       AND (ep.eid IS NULL OR s.trade_date < ep.min_d OR s.trade_date > %s)
                 )""",
            (ep_ids, preserve_cutoff, preserve_cutoff, ep_ids, ep_dates, cutoff),
        )
        cnt_bm = int(cursor.fetchone()[0])
        if cnt_bm:
            counts_by_table["stock.r03_sector_rotation_basket_members"] = cnt_bm
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.r03_sector_rotation_episodes e
               WHERE e.id = ANY(%s::bigint[])
                 AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (
                     SELECT 1 FROM stock.r03_sector_rotation_day_states s
                     LEFT JOIN unnest(%s::bigint[], %s::date[]) AS ep(eid, min_d)
                       ON s.episode_id = ep.eid
                     WHERE s.episode_id = e.id
                       AND (ep.eid IS NULL OR s.trade_date < ep.min_d OR s.trade_date > %s)
                 )""",
            (ep_ids, preserve_cutoff, preserve_cutoff, ep_ids, ep_dates, cutoff),
        )
        cnt_ep = int(cursor.fetchone()[0])
        if cnt_ep:
            counts_by_table["stock.r03_sector_rotation_episodes"] = cnt_ep

    if market_sessions:
        m_dates = sorted(market_sessions)
        affected_sessions.update(m_dates)
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date = ANY(%s)""",
            (m_dates,),
        )
        cnt_m = int(cursor.fetchone()[0])
        if cnt_m:
            counts_by_table["stock.r03_formal_market_breadth_facts"] = cnt_m

    return {
        "sector_sessions": sector_sessions,
        "rotation_episode_cutoffs": rotation_episode_cutoffs,
        "market_sessions": market_sessions,
        "counts_by_table": counts_by_table,
        "affected_sessions": affected_sessions,
    }


def _cascade_invalidate_market_environment_for_formal_breadth(
    cursor: Any,
    *,
    deleted_formal_sessions: Sequence[date],
    cutoff: date | None = None,
    current_job_id: UUID | None = None,
    error_code: str = "DERIVED_RESULT_CLEARED",
    return_sessions: bool = False,
) -> tuple[Any, ...]:
    """清理或失效正式市场宽度时，按 >= min_day（<= cutoff）级联删除复合市场环境并重置对应进度。"""
    if not deleted_formal_sessions:
        return (0, [], []) if return_sessions else (0, [])
    min_day = min(deleted_formal_sessions)
    if cutoff is not None:
        cursor.execute(
            """DELETE FROM stock.source_market_environment_day_facts
               WHERE target_session >= %s AND target_session <= %s
               RETURNING target_session""",
            (min_day, cutoff),
        )
    else:
        cursor.execute(
            """DELETE FROM stock.source_market_environment_day_facts
               WHERE target_session >= %s
               RETURNING target_session""",
            (min_day,),
        )
    deleted_env_sessions = sorted({row[0] for row in cursor.fetchall()})
    inv_rows: list[tuple[Any, Any]] = []
    if deleted_env_sessions:
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                   verified_rows=NULL,inserted_rows=0,updated_rows=0,
                   quality_status=NULL,error_code=%s,
                   error_message='正式市场宽度已清理或修订；复合市场环境及后续滞后状态需重新生成。',
                   deleted_rows=0,
                   updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
               WHERE p.target_session = ANY(%s)
                 AND p.business_table='stock.source_market_environment_day_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND (%s::uuid IS NULL OR p.job_id<>%s)
               RETURNING p.job_id, p.business_table""",
            (error_code, deleted_env_sessions, current_job_id, current_job_id),
        )
        inv_rows.extend(cursor.fetchall())
    if return_sessions:
        return len(deleted_env_sessions), inv_rows, deleted_env_sessions
    return len(deleted_env_sessions), inv_rows


def apply_r03_upstream_cascade_invalidation(
    cursor: Any,
    *,
    r03_plan: Mapping[str, Any],
    cutoff: date,
    current_job_id: UUID | None = None,
    error_code: str = "DERIVED_RESULT_CLEARED",
    error_message: str = "对应派生结果或其依赖的上游横截面/Profile/前态已清理；需按依赖重新生成。",
    preserve_frozen_t0_before: date | None = None,
    return_sessions_by_table: bool = False,
) -> tuple[Any, ...]:
    """根据 _resolve_r03_upstream_cascade_plan 的结果事务删除受影响 R03 事实并失效对应 data_job_progress。

    当 preserve_frozen_t0_before 指定（例如除权换基）时，SQL 级硬锁保护早于该边界的历史
    R03 板块日事实、Rotation Episode 与冻结篮子成员，仅清理 >= 边界的受影响状态。
    """
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    r03_cascade_counts: dict[str, int] = {}
    r03_cascade_sessions: set[date] = set()
    r03_sessions_by_table: dict[str, set[date]] = {}
    invalidated_rows: list[tuple[Any, str]] = []

    raw_sector_sessions = r03_plan.get("sector_sessions") or ()
    sector_sessions = sorted(
        d
        for d in raw_sector_sessions
        if type(d) is date and (preserve_cutoff is None or d >= preserve_cutoff)
    )
    if sector_sessions:
        cursor.execute(
            """DELETE FROM stock.r03_sector_loo_candidate_facts c
               USING stock.r03_sector_loo_support_facts f
               WHERE c.loo_fact_id=f.id AND f.trade_date=ANY(%s)
               RETURNING f.trade_date""",
            (sector_sessions,),
        )
        for row in cursor.fetchall():
            r03_cascade_counts["stock.r03_sector_loo_candidate_facts"] = (
                r03_cascade_counts.get("stock.r03_sector_loo_candidate_facts", 0) + 1
            )
            r03_cascade_sessions.add(row[0])
            r03_sessions_by_table.setdefault(
                "stock.r03_sector_loo_candidate_facts", set()
            ).add(row[0])
        for tbl in (
            "stock.r03_sector_loo_support_facts",
            "stock.r03_sector_overlap_pair_facts",
            "stock.r03_sector_overlap_board_facts",
            "stock.r03_sector_overlap_clusters",
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_native_day_facts",
        ):
            cursor.execute(
                f"DELETE FROM {tbl} WHERE trade_date=ANY(%s) RETURNING trade_date",
                (sector_sessions,),
            )
            for row in cursor.fetchall():
                r03_cascade_counts[tbl] = r03_cascade_counts.get(tbl, 0) + 1
                r03_cascade_sessions.add(row[0])
                r03_sessions_by_table.setdefault(tbl, set()).add(row[0])

    if r03_plan.get("rotation_episode_cutoffs"):
        ep_ids = list(r03_plan["rotation_episode_cutoffs"].keys())
        ep_dates = [
            max(r03_plan["rotation_episode_cutoffs"][eid], preserve_cutoff)
            if preserve_cutoff is not None
            else r03_plan["rotation_episode_cutoffs"][eid]
            for eid in ep_ids
        ]
        cursor.execute(
            """DELETE FROM stock.r03_sector_rotation_day_states s
               USING unnest(%s::bigint[], %s::date[]) AS ep(eid, min_d)
               WHERE s.episode_id=ep.eid
                 AND s.trade_date>=ep.min_d
                 AND s.trade_date<=%s
                 AND (%s::date IS NULL OR s.trade_date>=%s)
               RETURNING s.trade_date""",
            (ep_ids, ep_dates, cutoff, preserve_cutoff, preserve_cutoff),
        )
        for row in cursor.fetchall():
            r03_cascade_counts["stock.r03_sector_rotation_day_states"] = (
                r03_cascade_counts.get("stock.r03_sector_rotation_day_states", 0) + 1
            )
            r03_cascade_sessions.add(row[0])
            r03_sessions_by_table.setdefault(
                "stock.r03_sector_rotation_day_states", set()
            ).add(row[0])
        cursor.execute(
            """DELETE FROM stock.r03_sector_rotation_basket_members bm
               USING stock.r03_sector_rotation_episodes e
               WHERE bm.episode_id = e.id
                 AND bm.episode_id = ANY(%s::bigint[])
                 AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=bm.episode_id)
               RETURNING e.t0_session""",
            (ep_ids, preserve_cutoff, preserve_cutoff),
        )
        bm_del_rows = cursor.fetchall()
        if bm_del_rows:
            r03_cascade_counts["stock.r03_sector_rotation_basket_members"] = len(
                bm_del_rows
            )
            r03_sessions_by_table.setdefault(
                "stock.r03_sector_rotation_basket_members", set()
            ).update(row[0] for row in bm_del_rows if type(row[0]) is date)
        cursor.execute(
            """UPDATE stock.r03_sector_rotation_episodes e SET parent_episode_id=NULL
               WHERE e.parent_episode_id = ANY(%s::bigint[])
                 AND EXISTS (
                     SELECT 1 FROM stock.r03_sector_rotation_episodes pe
                     WHERE pe.id = e.parent_episode_id
                       AND (%s::date IS NULL OR pe.t0_session >= %s)
                 )
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=e.parent_episode_id)""",
            (ep_ids, preserve_cutoff, preserve_cutoff),
        )
        cursor.execute(
            """DELETE FROM stock.r03_sector_rotation_episodes e
               WHERE e.id = ANY(%s::bigint[])
                 AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=e.id)
               RETURNING e.t0_session""",
            (ep_ids, preserve_cutoff, preserve_cutoff),
        )
        ep_del_rows = cursor.fetchall()
        if ep_del_rows:
            r03_cascade_counts["stock.r03_sector_rotation_episodes"] = len(ep_del_rows)
            r03_sessions_by_table.setdefault(
                "stock.r03_sector_rotation_episodes", set()
            ).update(row[0] for row in ep_del_rows if type(row[0]) is date)

    market_sessions = sorted(r03_plan.get("market_sessions") or ())
    if market_sessions:
        cursor.execute(
            """DELETE FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date=ANY(%s)
               RETURNING trade_date""",
            (market_sessions,),
        )
        deleted_formal_sessions = sorted({row[0] for row in cursor.fetchall()})
        if deleted_formal_sessions:
            r03_cascade_counts["stock.r03_formal_market_breadth_facts"] = len(
                deleted_formal_sessions
            )
            r03_cascade_sessions.update(deleted_formal_sessions)
            r03_sessions_by_table.setdefault(
                "stock.r03_formal_market_breadth_facts", set()
            ).update(deleted_formal_sessions)
            env_del_cnt, env_inv, deleted_env_sessions = (
                _cascade_invalidate_market_environment_for_formal_breadth(
                    cursor,
                    deleted_formal_sessions=deleted_formal_sessions,
                    cutoff=cutoff,
                    current_job_id=current_job_id,
                    error_code=error_code,
                    return_sessions=True,
                )
            )
            if env_del_cnt > 0:
                r03_cascade_counts["stock.source_market_environment_day_facts"] = (
                    r03_cascade_counts.get(
                        "stock.source_market_environment_day_facts", 0
                    )
                    + env_del_cnt
                )
                r03_cascade_sessions.update(deleted_env_sessions)
                r03_sessions_by_table.setdefault(
                    "stock.source_market_environment_day_facts", set()
                ).update(deleted_env_sessions)
            invalidated_rows.extend(env_inv)

    if sector_sessions:
        r03_sector_prog_tables = [
            "stock.r03_sector_native_day_facts",
            "stock.r03_sector_rotation_board_day_facts",
            "stock.r03_sector_rotation_episodes",
            "stock.r03_sector_rotation_basket_members",
            "stock.r03_sector_rotation_day_states",
            "stock.r03_sector_overlap_clusters",
            "stock.r03_sector_overlap_board_facts",
            "stock.r03_sector_overlap_pair_facts",
            "stock.r03_sector_loo_support_facts",
            "stock.r03_sector_loo_candidate_facts",
        ]
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                   verified_rows=NULL,inserted_rows=0,updated_rows=0,
                   quality_status=NULL,error_code=%s,error_message=%s,
                   deleted_rows=0,
                   industry_snapshot_id=CASE
                       WHEN p.completed_at IS NOT NULL
                            AND p.expected_rows IS NOT NULL
                            AND p.verified_rows IS NOT NULL
                            AND p.expected_rows >= 0
                            AND p.verified_rows = p.expected_rows
                       THEN p.industry_snapshot_id
                       ELSE NULL
                   END,
                   concept_snapshot_id=CASE
                       WHEN p.completed_at IS NOT NULL
                            AND p.expected_rows IS NOT NULL
                            AND p.verified_rows IS NOT NULL
                            AND p.expected_rows >= 0
                            AND p.verified_rows = p.expected_rows
                       THEN p.concept_snapshot_id
                       ELSE NULL
                   END,
                   updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
               WHERE p.target_session=ANY(%s)
                 AND p.business_table=ANY(%s)
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND (%s::uuid IS NULL OR p.job_id<>%s)
               RETURNING job_id, business_table, target_session""",
            (
                error_code,
                error_message,
                sector_sessions,
                r03_sector_prog_tables,
                current_job_id,
                current_job_id,
            ),
        )
        for inv_jid, inv_tbl, inv_ts in cursor.fetchall():
            invalidated_rows.append((inv_jid, inv_tbl))
            if type(inv_ts) is date and inv_ts <= cutoff:
                r03_sessions_by_table.setdefault(str(inv_tbl), set()).add(inv_ts)

    if market_sessions:
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                   verified_rows=NULL,inserted_rows=0,updated_rows=0,
                   quality_status=NULL,error_code=%s,
                   error_message='正式市场宽度依赖的Profile或CrossSection已清理；需重新生成。',
                   deleted_rows=0,
                   updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
               WHERE p.target_session=ANY(%s)
                 AND p.business_table='stock.r03_formal_market_breadth_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND (%s::uuid IS NULL OR p.job_id<>%s)
               RETURNING job_id, business_table, target_session""",
            (error_code, market_sessions, current_job_id, current_job_id),
        )
        for inv_jid, inv_tbl, inv_ts in cursor.fetchall():
            invalidated_rows.append((inv_jid, inv_tbl))
            if type(inv_ts) is date and inv_ts <= cutoff:
                r03_sessions_by_table.setdefault(str(inv_tbl), set()).add(inv_ts)

    if return_sessions_by_table:
        return (
            r03_cascade_counts,
            r03_cascade_sessions,
            invalidated_rows,
            r03_sessions_by_table,
        )
    return r03_cascade_counts, r03_cascade_sessions, invalidated_rows


def invalidate_sector_derived_for_tdx_revision_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    cutoff: date,
    current_job_id: UUID | None = None,
) -> dict[str, Any]:
    """在调用方已开启的写事务 cursor 内，按真实依赖精准失效受影响的板块派生及进度。

    仅处理 >= target_session 且 <= cutoff 的板块派生（R03 Native/Rotation/Overlap/LOO 及
    SECTOR_PULSE/TRANSITION/FOLLOWUP 与引用待删 Pulse 的早段观察），严格保留 < target_session
    的历史快照、历史日事实、已冻结 T0 篮子及独立股票/Core/Profile/CrossSection 事实；
    不触发任何研究生产。
    """
    error_code = "TDX_SECTOR_MEMBERS_REVISED"
    error_message = (
        "同日TDX行业/GN板块成员来源已修订；受影响的板块派生及后继需重新生成。"
    )
    deleted_counts: dict[str, int] = {}
    affected_sessions: set[date] = set()
    invalidated_progress: list[tuple[Any, str]] = []

    r03_plan = _resolve_r03_upstream_cascade_plan(
        cursor,
        module_code="TDX_SECTOR_MEMBERS",
        versions=[{"target_session": target_session}],
        cutoff=cutoff,
    )
    r03_counts, r03_sessions, r03_inv = apply_r03_upstream_cascade_invalidation(
        cursor,
        r03_plan=r03_plan,
        cutoff=cutoff,
        current_job_id=current_job_id,
        error_code=error_code,
        error_message=error_message,
    )
    for tbl, cnt in r03_counts.items():
        deleted_counts[tbl] = deleted_counts.get(tbl, 0) + int(cnt)
    affected_sessions.update(r03_sessions)
    invalidated_progress.extend(r03_inv)

    # 同步处理实际存在的 SECTOR_PULSE / SECTOR_TRANSITION / SECTOR_FOLLOWUP（仅 >= target_session 且 <= cutoff）
    cursor.execute(
        """SELECT id, target_session
           FROM stock.source_sector_cross_period_pulse_facts
           WHERE target_session >= %s AND target_session <= %s""",
        (target_session, cutoff),
    )
    pulse_rows = cursor.fetchall()
    pulse_ids = [int(row[0]) for row in pulse_rows]
    pulse_sessions = sorted({row[1] for row in pulse_rows})
    if pulse_sessions:
        affected_sessions.update(pulse_sessions)

    t0_obs_sessions: set[date] = set()
    transition_sessions: set[date] = set()
    if pulse_ids:
        cursor.execute(
            """SELECT t.id, p.target_session
               FROM stock.source_sector_pulse_adjacent_transitions t
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id = t.target_pulse_id
               WHERE t.target_pulse_id = ANY(%s::bigint[])
                  OR t.previous_pulse_id = ANY(%s::bigint[])""",
            (pulse_ids, pulse_ids),
        )
        transition_rows = cursor.fetchall()
        transition_ids = [int(row[0]) for row in transition_rows]
        transition_sessions.update(
            row[1] for row in transition_rows if row[1] is not None
        )
        affected_sessions.update(transition_sessions)

        # 若有 T0 早段观察事实引用待删 Pulse 或 Transition，先按真实 FK 删除，防止 FK 冲突。
        if transition_ids:
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE pulse_fact_id = ANY(%s::bigint[])
                      OR pulse_transition_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (pulse_ids, transition_ids),
            )
        else:
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE pulse_fact_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (pulse_ids,),
            )
        deleted_obs_rows = cursor.fetchall()
        if deleted_obs_rows:
            deleted_counts["stock.source_t0_early_observation_facts"] = len(
                deleted_obs_rows
            )
            t0_obs_sessions.update(
                row[0] for row in deleted_obs_rows if row[0] is not None
            )
            affected_sessions.update(t0_obs_sessions)

        if transition_ids:
            cursor.execute(
                """DELETE FROM stock.source_sector_pulse_adjacent_transitions
                   WHERE id = ANY(%s::bigint[])""",
                (transition_ids,),
            )
            if cursor.rowcount:
                deleted_counts["stock.source_sector_pulse_adjacent_transitions"] = int(
                    cursor.rowcount
                )

        # Followup 子表外键为 pulse_fact_id，按父 Pulse ID 精确删除，保留 < target_session 的已冻结 T0 篮子及后继。
        cursor.execute(
            """DELETE FROM stock.source_sector_pulse_followup_facts
               WHERE pulse_fact_id = ANY(%s::bigint[])""",
            (pulse_ids,),
        )
        if cursor.rowcount:
            deleted_counts["stock.source_sector_pulse_followup_facts"] = int(
                cursor.rowcount
            )

    # Cohort Reason / Group 均按 t0_session >= target_session 且 <= cutoff 精准删除，使用真实外键列 cohort_group_fact_id。
    cursor.execute(
        """DELETE FROM stock.source_sector_pulse_cohort_reason_facts r
           USING stock.source_sector_pulse_cohort_group_facts g
           WHERE r.cohort_group_fact_id = g.id
             AND g.t0_session >= %s AND g.t0_session <= %s""",
        (target_session, cutoff),
    )
    if cursor.rowcount:
        deleted_counts["stock.source_sector_pulse_cohort_reason_facts"] = int(
            cursor.rowcount
        )

    cursor.execute(
        """DELETE FROM stock.source_sector_pulse_cohort_group_facts
           WHERE t0_session >= %s AND t0_session <= %s
           RETURNING t0_session""",
        (target_session, cutoff),
    )
    deleted_cohort_sessions = cursor.fetchall()
    if deleted_cohort_sessions:
        deleted_counts["stock.source_sector_pulse_cohort_group_facts"] = len(
            deleted_cohort_sessions
        )
        affected_sessions.update(
            row[0] for row in deleted_cohort_sessions if row[0] is not None
        )

    if pulse_ids:
        cursor.execute(
            """DELETE FROM stock.source_sector_cross_period_pulse_facts
               WHERE id = ANY(%s::bigint[])""",
            (pulse_ids,),
        )
        if cursor.rowcount:
            deleted_counts["stock.source_sector_cross_period_pulse_facts"] = int(
                cursor.rowcount
            )

    pulse_prog_tables = [
        "stock.source_sector_cross_period_pulse_facts",
        "stock.source_sector_pulse_adjacent_transitions",
        "stock.source_sector_pulse_followup_facts",
        "stock.source_sector_pulse_cohort_group_facts",
        "stock.source_sector_pulse_cohort_reason_facts",
    ]
    cursor.execute(
        """UPDATE stock.data_job_progress AS p
           SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
               verified_rows=NULL,inserted_rows=0,updated_rows=0,
               quality_status=NULL,error_code=%s,error_message=%s,
               deleted_rows=0,
               updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
           WHERE p.target_session >= %s AND p.target_session <= %s
             AND p.business_table=ANY(%s)
             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
             AND (%s::uuid IS NULL OR p.job_id<>%s)
           RETURNING p.job_id, p.business_table""",
        (
            error_code,
            error_message,
            target_session,
            cutoff,
            pulse_prog_tables,
            current_job_id,
            current_job_id,
        ),
    )
    invalidated_progress.extend(cursor.fetchall())

    if transition_sessions:
        extra_trans_sessions = sorted(
            d for d in transition_sessions if d < target_session or d > cutoff
        )
        if extra_trans_sessions:
            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                       verified_rows=NULL,inserted_rows=0,updated_rows=0,
                       quality_status=NULL,error_code=%s,error_message=%s,
                       deleted_rows=0,
                       updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
                   WHERE p.target_session=ANY(%s::date[])
                     AND p.business_table='stock.source_sector_pulse_adjacent_transitions'
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND (%s::uuid IS NULL OR p.job_id<>%s)
                   RETURNING p.job_id, p.business_table""",
                (
                    error_code,
                    error_message,
                    extra_trans_sessions,
                    current_job_id,
                    current_job_id,
                ),
            )
            invalidated_progress.extend(cursor.fetchall())

    if t0_obs_sessions:
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                   verified_rows=NULL,inserted_rows=0,updated_rows=0,
                   quality_status=NULL,error_code=%s,error_message=%s,
                   deleted_rows=0,
                   updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table='stock.source_t0_early_observation_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND (%s::uuid IS NULL OR p.job_id<>%s)
               RETURNING p.job_id, p.business_table""",
            (
                error_code,
                error_message,
                sorted(t0_obs_sessions),
                current_job_id,
                current_job_id,
            ),
        )
        invalidated_progress.extend(cursor.fetchall())

    if invalidated_progress:
        for inv_jid in {row[0] for row in invalidated_progress}:
            cursor.execute(
                """UPDATE stock.data_jobs j
                   SET status='INCOMPLETE',
                       completed_units=(
                           SELECT count(*) FROM stock.data_job_progress p
                           WHERE p.job_id=j.job_id
                             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                              'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                       ),
                       last_error_code=%s,
                       last_error_message=%s,
                       updated_at=clock_timestamp(), completed_at=clock_timestamp()
                   WHERE j.job_id=%s AND j.status IN ('COMPLETED','NO_CHANGE')""",
                (error_code, error_message, inv_jid),
            )

    return {
        "deleted_counts": deleted_counts,
        "affected_sessions": sorted(d.isoformat() for d in affected_sessions),
        "invalidated_progress_count": len(invalidated_progress),
    }


def invalidate_sector_derived_for_tdx_revision(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    current_job_id: UUID | None = None,
) -> dict[str, Any]:
    """同日TDX行业/GN成员来源修订时，按真实依赖精准失效受影响的板块派生及进度。"""
    with source_raw._transaction(config, write=True, statement_timeout_ms=30000) as (
        _conn,
        cursor,
        _scope,
    ):
        result = invalidate_sector_derived_for_tdx_revision_in_cursor(
            cursor,
            target_session=target_session,
            cutoff=cutoff,
            current_job_id=current_job_id,
        )
    clear_watermark_caches()
    return result


def _cleanup_preview_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_sessions: tuple[date, ...],
    cutoff: date,
    formal_cohort_rule_ids: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    spec, sessions = _cleanup_scope(module_code, target_sessions, cutoff)
    cohort_rules = _formal_cohort_cleanup_rules(module_code, formal_cohort_rule_ids)
    blockers = _cleanup_fk_blockers(cursor, spec)
    versions = _cleanup_version_rows(
        cursor,
        module_code,
        sessions,
        cutoff,
        formal_cohort_rule_ids=cohort_rules,
    )
    if module_code == "FORMAL_COHORT" and cohort_rules is not None:
        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.formal_research_observations child
               JOIN stock.formal_research_observations parent
                 ON parent.id=child.parent_observation_id
               WHERE parent.t0_session=ANY(%s::date[])
                 AND parent.rule_id=ANY(%s::text[])
                 AND child.t0_session<=%s
                 AND NOT (
                     child.t0_session=ANY(%s::date[])
                     AND child.rule_id=ANY(%s::text[])
                 )""",
            (
                list(sessions),
                list(cohort_rules),
                cutoff,
                list(sessions),
                list(cohort_rules),
            ),
        )
        unselected_children = int(cursor.fetchone()[0] or 0)
        if unselected_children:
            blockers.append(
                {
                    "referenced_table": "stock.formal_research_observations",
                    "dependent_table": "stock.formal_research_observations",
                    "constraint": "未纳入本次清理的父观察后继引用",
                    "reason": (
                        f"选中规则的T0观察仍被{unselected_children}条未纳入日期/规则范围的观察引用；"
                        "避免将后继父键静默置空，当前范围不能安全清理。"
                    ),
                }
            )
    if module_code == "CROSS_SECTION" and versions:
        selected_scope_sessions = tuple(
            sorted({version["target_session"] for version in versions})
        )
        details = _cross_section_cleanup_details(
            cursor,
            target_sessions=selected_scope_sessions,
            cutoff=cutoff,
        )
        dependent_ids = {
            name: details[name]
            for name in (
                "profile_sessions",
                "profile_revisions",
                "rule_fact_ids",
                "d0_fact_ids",
                "seed_fact_ids",
                "enrollment_ids",
                "t0_fact_ids",
                "d1_structure_ids",
                "observation_segment_ids",
                "fep_baseline_ids",
            )
        }
        versions[0]["dependent_rows"] = details["dependent_rows"]
        versions[0]["dependent_target_sessions"] = details["dependent_target_sessions"]
        versions[0]["dependent_ids"] = dependent_ids
        for version in versions[1:]:
            version["dependent_rows"] = {}
            version["dependent_target_sessions"] = ()
            version["dependent_ids"] = {}
    elif module_code == "FORWARD_PATH" and versions:
        selected_scope_sessions = tuple(
            sorted({version["target_session"] for version in versions})
        )
        details = _forward_path_cleanup_details(
            cursor,
            target_sessions=selected_scope_sessions,
            cutoff=cutoff,
        )
        versions[0]["dependent_rows"] = details["dependent_rows"]
        versions[0]["dependent_target_sessions"] = details["dependent_target_sessions"]
        versions[0]["dependent_ids"] = {"fep_baseline_ids": details["fep_baseline_ids"]}
        for version in versions[1:]:
            version["dependent_rows"] = {}
            version["dependent_target_sessions"] = ()
            version["dependent_ids"] = {}
    elif module_code == "MARKET_INDICES_ENV" and versions:
        selected_sessions = set(sessions)
        first_session = min(version["target_session"] for version in versions)
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.source_market_environment_day_facts
               WHERE target_session>%s AND target_session<=%s
                 AND target_session<>ALL(%s::date[])
               ORDER BY target_session""",
            (first_session, cutoff, list(selected_sessions)),
        )
        dependent_sessions = tuple(row[0] for row in cursor.fetchall())
        if dependent_sessions:
            versions[0].setdefault("dependent_rows", {})[
                "stock.source_market_environment_day_facts"
            ] = len(dependent_sessions)
            versions[0]["dependent_target_sessions"] = dependent_sessions
    if module_code == "MARKET_BREADTH":
        for version in versions:
            cursor.execute(
                """SELECT count(*) FROM stock.source_market_participation_days
                   WHERE target_session=%s""",
                (version["target_session"],),
            )
            if int(cursor.fetchone()[0]) > 0:
                blockers.append(
                    {
                        "referenced_table": spec["parent_table"],
                        "dependent_table": "stock.source_market_participation_days",
                        "constraint": "业务依赖：成交参与消费同日市场宽度",
                        "reason": "先清理该日成交参与结果，再重新预览市场宽度；未纳入下游清理",
                    }
                )
                break
    if module_code == "D1":
        for version in versions:
            downstream = version.get("blocking_dependent_target_sessions", ())
            if downstream:
                dates = sorted(
                    {item["target_session"].isoformat() for item in downstream}
                )
                rows = sum(int(item["rows"]) for item in downstream)
                blockers.append(
                    {
                        "referenced_table": spec["parent_table"],
                        "dependent_table": "stock.source_research_enrollments",
                        "constraint": "业务依赖：后续研究登记引用该D1规则的相邻前态",
                        "reason": (
                            "该D1事实仍被后续会话作为前态引用；先处理后续研究登记并重新预览，"
                            f"目标会话={', '.join(dates)}，引用行数={rows}"
                        ),
                    }
                )
            target_session = version["target_session"]
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_rule_evaluations WHERE target_session=%s""",
                (target_session,),
            )
            rule_fact_ids = list(cursor.fetchone()[0] or ())
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_research_enrollments
                   WHERE rule_fact_id=ANY(%s::bigint[])
                      OR previous_rule_fact_id=ANY(%s::bigint[])""",
                (rule_fact_ids, rule_fact_ids),
            )
            enrollment_ids = list(cursor.fetchone()[0] or ())
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_t0_early_observation_facts
                   WHERE target_session<=%s
                     AND (rule_fact_id=ANY(%s::bigint[])
                          OR enrollment_id=ANY(%s::bigint[]))""",
                (cutoff, rule_fact_ids, enrollment_ids),
            )
            t0_fact_ids = list(cursor.fetchone()[0] or ())
            dependent_checks = (
                (
                    "stock.source_t0_early_observation_facts",
                    """SELECT count(*) FROM stock.source_t0_early_observation_facts
                       WHERE target_session<=%s
                         AND (rule_fact_id=ANY(%s::bigint[])
                              OR enrollment_id=ANY(%s::bigint[]))""",
                    (cutoff, rule_fact_ids, enrollment_ids),
                ),
                (
                    "stock.source_research_observation_segment_days",
                    """SELECT count(*) FROM stock.source_research_observation_segment_days
                       WHERE t0_session<=%s AND (
                           anchor_rule_fact_id=ANY(%s::bigint[])
                           OR evidence_rule_fact_id=ANY(%s::bigint[])
                           OR source_enrollment_id=ANY(%s::bigint[])
                           OR parent_enrollment_id=ANY(%s::bigint[])
                           OR linked_enrollment_id=ANY(%s::bigint[])
                       )""",
                    (
                        cutoff,
                        rule_fact_ids,
                        rule_fact_ids,
                        enrollment_ids,
                        enrollment_ids,
                        enrollment_ids,
                    ),
                ),
                (
                    "stock.source_rps_pulse_t0_change_facts",
                    """SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts
                       WHERE target_session<=%s AND (
                           rule_fact_id=ANY(%s::bigint[])
                           OR enrollment_id=ANY(%s::bigint[])
                           OR source_t0_fact_id=ANY(%s::bigint[])
                       )""",
                    (cutoff, rule_fact_ids, enrollment_ids, t0_fact_ids),
                ),
            )
            for dependent_table, query, parameters in dependent_checks:
                cursor.execute(query, parameters)
                dependent_rows = int(cursor.fetchone()[0] or 0)
                if dependent_rows:
                    blockers.append(
                        {
                            "referenced_table": spec["parent_table"],
                            "dependent_table": dependent_table,
                            "constraint": "D1真实Rule/Enrollment键的后继引用",
                            "reason": (
                                f"该D1目标规则仍被{dependent_table}中的"
                                f"{dependent_rows}行引用；先处理实际后继并重新预览"
                            ),
                        }
                    )
    if module_code == "FOCUS_FORMAL":
        for version in versions:
            t_session = version["target_session"]
            for dependent_table, sql in (
                (
                    "stock.source_research_enrollments",
                    """SELECT count(DISTINCT e.id)
                       FROM stock.source_research_enrollments e
                       JOIN stock.source_rule_evaluations current_rule
                         ON current_rule.id=e.rule_fact_id
                       JOIN stock.source_rule_evaluations previous_rule
                         ON previous_rule.id=e.previous_rule_fact_id
                       WHERE previous_rule.target_session=%s
                         AND current_rule.target_session>%s""",
                ),
                (
                    "stock.source_research_observation_segment_days",
                    """SELECT count(DISTINCT o.id)
                       FROM stock.source_research_observation_segment_days o
                       LEFT JOIN stock.source_rule_evaluations r
                         ON r.id=o.anchor_rule_fact_id OR r.id=o.evidence_rule_fact_id
                       LEFT JOIN stock.source_research_enrollments e
                         ON e.id=o.source_enrollment_id
                         OR e.id=o.parent_enrollment_id
                         OR e.id=o.linked_enrollment_id
                       LEFT JOIN stock.source_rule_evaluations er ON er.id=e.rule_fact_id
                       WHERE r.target_session=%s OR er.target_session=%s""",
                ),
                (
                    "stock.source_rps_pulse_t0_change_facts",
                    """SELECT count(*)
                       FROM stock.source_rps_pulse_t0_change_facts p
                       LEFT JOIN stock.source_rule_evaluations r ON r.id=p.rule_fact_id
                       LEFT JOIN stock.source_t0_early_observation_facts t
                         ON t.id=p.source_t0_fact_id
                       LEFT JOIN stock.source_rule_evaluations tr ON tr.id=t.rule_fact_id
                       WHERE r.target_session=%s OR tr.target_session=%s""",
                ),
            ):
                cursor.execute(sql, (t_session, t_session))
                dependent_rows = int(cursor.fetchone()[0])
                if dependent_rows:
                    blockers.append(
                        {
                            "referenced_table": "stock.source_rule_evaluations",
                            "dependent_table": dependent_table,
                            "constraint": "外键依赖：下游Focus登记或观察段仍引用该日规则事实",
                            "reason": (
                                f"PG读回到{dependent_rows}条下游事实引用"
                                "stock.source_rule_evaluations；请先清理下游观察段/登记后再清理FOCUS_FORMAL"
                            ),
                        }
                    )
    if module_code == "CORE_PROFILE":
        dependent_queries = (
            (
                "stock.source_pool_seed_day_facts",
                """SELECT count(*) FROM stock.source_pool_seed_day_facts
                   WHERE target_session=%s""",
            ),
            (
                "stock.source_market_participation_days",
                """SELECT count(*) FROM stock.source_market_participation_days
                   WHERE target_session=%s""",
            ),
            (
                "stock.source_sector_cross_period_pulse_facts",
                """SELECT count(*) FROM stock.source_sector_cross_period_pulse_facts
                   WHERE target_session=%s""",
            ),
            (
                "stock.source_d0_formal_admission_day_facts",
                """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session=%s""",
            ),
            (
                "stock.source_rule_evaluations",
                """SELECT count(*) FROM stock.source_rule_evaluations
                   WHERE target_session=%s""",
            ),
        )
        for version in versions:
            for dependent_table, query in dependent_queries:
                cursor.execute(query, (version["target_session"],))
                dependent_rows = int(cursor.fetchone()[0])
                if dependent_rows:
                    blockers.append(
                        {
                            "referenced_table": spec["parent_table"],
                            "dependent_table": dependent_table,
                            "constraint": "业务依赖：下游结果绑定该Core/Profile日期",
                            "reason": (
                                "先清理该日期依赖模块，再重新预览Core/Profile；"
                                f"PG读回到{dependent_rows}条下游事实"
                            ),
                        }
                    )
    # R03_SECTOR_NATIVE 采用同事务精确版本级联清理（含 LOO/Overlap/Rotation 及未选中后继），不再旧式阻断
    if module_code == "SECTOR_PULSE":
        for version in versions:
            cursor.execute(
                """SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts
                   WHERE t0_session=%s""",
                (version["target_session"],),
            )
            dependent_rows = int(cursor.fetchone()[0])
            if dependent_rows:
                blockers.append(
                    {
                        "referenced_table": spec["parent_table"],
                        "dependent_table": (
                            "stock.source_sector_pulse_cohort_group_facts"
                        ),
                        "constraint": "业务依赖：板块分组后继引用T0 PULSE日期",
                        "reason": (
                            "先清理该T0日期的SECTOR_FOLLOWUP，再重新预览PULSE；"
                            f"PG读回到{dependent_rows}条下游分组"
                        ),
                    }
                )
    if module_code == "SECTOR_TRANSITION":
        for version in versions:
            key = version["version_key"]
            cursor.execute(
                """SELECT count(*)
                   FROM stock.source_sector_pulse_cohort_group_facts g
                   JOIN stock.source_sector_pulse_adjacent_transitions t
                     ON t.target_pulse_id=ANY(%s::bigint[])
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON p.id=t.previous_pulse_id
                   WHERE g.t0_session=p.target_session
                     AND g.cohort_axis='ADJACENT_TRANSITION'""",
                (key["target_pulse_ids"],),
            )
            dependent_rows = int(cursor.fetchone()[0])
            if dependent_rows:
                blockers.append(
                    {
                        "referenced_table": spec["parent_table"],
                        "dependent_table": (
                            "stock.source_sector_pulse_cohort_group_facts"
                        ),
                        "constraint": "业务依赖：相邻转移分组读取本转移事实",
                        "reason": (
                            "先清理该转移前一会话的SECTOR_FOLLOWUP分组，再重新预览转移；"
                            f"PG读回到{dependent_rows}条分组"
                        ),
                    }
                )
    if module_code == "D0":
        for version in versions:
            for dependent_table, query in (
                (
                    "stock.source_sector_cross_period_pulse_facts",
                    """SELECT count(*) FROM stock.source_sector_cross_period_pulse_facts
                       WHERE target_session=%s""",
                ),
                (
                    "stock.source_sector_pulse_cohort_group_facts",
                    """SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts
                       WHERE t0_session=%s""",
                ),
            ):
                cursor.execute(query, (version["target_session"],))
                dependent_rows = int(cursor.fetchone()[0])
                if dependent_rows:
                    blockers.append(
                        {
                            "referenced_table": spec["parent_table"],
                            "dependent_table": dependent_table,
                            "constraint": "业务依赖：板块研究使用同日D0/Seed范围",
                            "reason": (
                                "先清理该日期的SECTOR_PULSE及板块后继，再重新预览D0/Seed；"
                                f"PG读回到{dependent_rows}条下游事实"
                            ),
                        }
                    )
        for version in versions:
            target_session = version["target_session"]
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_d0_scenario_day_facts WHERE target_session=%s""",
                (target_session,),
            )
            d0_fact_ids = list(cursor.fetchone()[0] or ())
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_pool_seed_day_facts WHERE target_session=%s""",
                (target_session,),
            )
            seed_fact_ids = list(cursor.fetchone()[0] or ())
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_d0_launch_day_facts WHERE target_session=%s""",
                (target_session,),
            )
            launch_fact_ids = list(cursor.fetchone()[0] or ())
            cursor.execute(
                """SELECT array_agg(id ORDER BY id)
                   FROM stock.source_research_enrollments
                   WHERE d0_fact_id=ANY(%s::bigint[])
                      OR adjacent_d0_fact_id=ANY(%s::bigint[])""",
                (launch_fact_ids, launch_fact_ids),
            )
            enrollment_ids = list(cursor.fetchone()[0] or ())
            dependent_queries = (
                (
                    "stock.source_d0_formal_admission_day_facts",
                    """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session<=%s
                         AND (raw_fact_id=ANY(%s::bigint[])
                              OR seed_fact_id=ANY(%s::bigint[]))""",
                    (cutoff, d0_fact_ids, seed_fact_ids),
                ),
                (
                    "stock.source_t0_early_observation_facts",
                    """SELECT count(*) FROM stock.source_t0_early_observation_facts
                       WHERE target_session<=%s
                         AND (d0_fact_id=ANY(%s::bigint[])
                              OR seed_fact_id=ANY(%s::bigint[])
                              OR enrollment_id=ANY(%s::bigint[]))""",
                    (cutoff, launch_fact_ids, seed_fact_ids, enrollment_ids),
                ),
                (
                    "stock.source_rps_pulse_t0_change_facts",
                    """SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts
                       WHERE target_session<=%s
                         AND (previous_seed_fact_id=ANY(%s::bigint[])
                              OR enrollment_id=ANY(%s::bigint[]))""",
                    (cutoff, seed_fact_ids, enrollment_ids),
                ),
                (
                    "stock.source_research_observation_segment_days",
                    """SELECT count(*) FROM stock.source_research_observation_segment_days
                       WHERE t0_session<=%s
                         AND (source_enrollment_id=ANY(%s::bigint[])
                              OR parent_enrollment_id=ANY(%s::bigint[])
                              OR linked_enrollment_id=ANY(%s::bigint[]))""",
                    (cutoff, enrollment_ids, enrollment_ids, enrollment_ids),
                ),
            )
            for dependent_table, query, parameters in dependent_queries:
                cursor.execute(query, parameters)
                dependent_rows = int(cursor.fetchone()[0] or 0)
                if dependent_rows:
                    blockers.append(
                        {
                            "referenced_table": spec["parent_table"],
                            "dependent_table": dependent_table,
                            "constraint": "D0真实Fact/Seed/Enrollment键的后继引用",
                            "reason": (
                                f"该D0目标仍被{dependent_table}中的"
                                f"{dependent_rows}行引用；先处理实际后继并重新预览"
                            ),
                        }
                    )
    if module_code == "PRICE_LIMITS":
        selected_session_set = set(sessions)
        for version in versions:
            cursor.execute(
                """SELECT target_session, count(*)
                   FROM stock.source_limit_up_streak_day_facts
                   WHERE target_session>%s AND target_session<=%s
                   GROUP BY target_session
                   ORDER BY target_session""",
                (version["target_session"], cutoff),
            )
            downstream_dates = [
                (row[0].isoformat(), int(row[1]))
                for row in cursor.fetchall()
                if row[0] not in selected_session_set
            ]
            if downstream_dates:
                dates_text = ", ".join(f"{d}({c}行)" for d, c in downstream_dates)
                blockers.append(
                    {
                        "referenced_table": spec["parent_table"],
                        "dependent_table": "stock.source_limit_up_streak_day_facts",
                        "constraint": "业务依赖：后续会话日线连板递推依赖本会话限价事实",
                        "reason": (
                            "后续日期存在未纳入本次清理的连板事实，禁止越界静默删除或留存过期连板："
                            f"{dates_text}；请先清理对应后续日期的LIMIT_UP_LADDER或扩大清理日期范围"
                        ),
                    }
                )
    tables = list(
        spec.get("cleanup_tables", (spec["child_table"], spec["parent_table"]))
    )
    affected_sessions = set(sessions)
    for version in versions:
        affected_sessions.update(
            session
            for session in version.get("dependent_target_sessions", ())
            if type(session) is date and session <= cutoff
        )
    ordered_affected_sessions = tuple(sorted(affected_sessions))
    rows_by_table = {table: 0 for table in tables}
    for version in versions:
        rows_by_table[spec["parent_table"]] += int(version.get("parent_rows", 0))
        if spec.get("child_table"):
            rows_by_table[spec["child_table"]] += int(version.get("child_rows", 0))
        for table, count in version.get("dependent_rows", {}).items():
            if table in rows_by_table:
                rows_by_table[table] += int(count)
    r03_cascade_preview = _resolve_r03_upstream_cascade_plan(
        cursor, module_code=module_code, versions=versions, cutoff=cutoff
    )
    for r03_tbl, r03_cnt in r03_cascade_preview["counts_by_table"].items():
        if r03_cnt > 0:
            if r03_tbl not in tables:
                tables.append(r03_tbl)
            rows_by_table[r03_tbl] = rows_by_table.get(r03_tbl, 0) + int(r03_cnt)
    if r03_cascade_preview["affected_sessions"]:
        affected_sessions.update(r03_cascade_preview["affected_sessions"])
        ordered_affected_sessions = tuple(sorted(affected_sessions))
    affected_rows = sum(rows_by_table.values())
    source_versions = sorted(
        {
            json.dumps(version["source_version"], ensure_ascii=False, sort_keys=True)
            for version in versions
        }
    )
    algorithm_versions = sorted({version["algorithm_version"] for version in versions})
    dependency_rows = [
        *[
            {
                "table": table,
                "relation": "纳入本次精确模块清理顺序",
                "rows": rows_by_table[table],
                "handled": True,
            }
            for table in tables
        ],
        *[
            {
                "table": blocker["dependent_table"],
                "relation": blocker["constraint"],
                "rows": None,
                "handled": False,
                "reason": blocker["reason"],
            }
            for blocker in blockers
        ],
    ]
    versions_for_key = []
    for version in versions:
        serialized_version = {
            **version,
            "target_session": version["target_session"].isoformat(),
            "dependent_target_sessions": [
                item.isoformat() if isinstance(item, date) else str(item)
                for item in version.get("dependent_target_sessions", ())
            ],
            "dependent_ids": {
                name: [
                    item.isoformat() if isinstance(item, date) else item
                    for item in values
                ]
                for name, values in version.get("dependent_ids", {}).items()
            },
        }
        versions_for_key.append(serialized_version)
    key_document = {
        "module_code": module_code,
        "formal_cohort_rule_ids": list(cohort_rules)
        if cohort_rules is not None
        else None,
        "target_sessions": [session.isoformat() for session in sessions],
        "affected_target_sessions": [
            session.isoformat() for session in ordered_affected_sessions
        ],
        "cutoff": cutoff.isoformat(),
        "versions": versions_for_key,
        "blockers": blockers,
    }
    preview_key = hashlib.sha256(
        json.dumps(
            key_document,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return {
        "complete": not blockers,
        "module_code": module_code,
        "module_label": module_code,
        "source_version": "; ".join(source_versions)
        if source_versions
        else "无已存结果",
        "algorithm_version": ", ".join(algorithm_versions)
        if algorithm_versions
        else "无已存结果",
        "target_sessions": [session.isoformat() for session in sessions],
        "affected_tables": tables,
        "progress_tables": list(spec.get("progress_tables", tables)),
        "affected_rows_by_table": rows_by_table,
        "affected_rows": affected_rows,
        "dependents": dependency_rows,
        "raw_rows_untouched": True,
        "versions": key_document["versions"],
        "preview_key": preview_key,
        "reason_codes": (["UNRESOLVED_CLEANUP_DEPENDENCY"] if blockers else []),
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def preview_derived_cleanup(
    config: Mapping[str, Any],
    module_code: str,
    target_sessions: Sequence[date],
    cutoff: date,
    *,
    formal_cohort_rule_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """预览一个已登记派生模块的日期、行数与外键依赖。"""
    _spec, sessions = _cleanup_scope(module_code, target_sessions, cutoff)
    cohort_rules = _formal_cohort_cleanup_rules(module_code, formal_cohort_rule_ids)
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        preview = _cleanup_preview_in_cursor(
            cursor,
            module_code=module_code,
            target_sessions=sessions,
            cutoff=cutoff,
            formal_cohort_rule_ids=cohort_rules,
        )
    return preview


def _cleanup_preview_date(value: Any) -> date:
    """将预览JSON序列化的官方会话恢复为date键。"""
    if type(value) is date:
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as error:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_PREVIEW_SESSION_INVALID",
                "清理预览中的下游会话不是有效ISO日期",
            ) from error
    raise DataJobPgError(
        "DATA_JOB_CLEANUP_PREVIEW_SESSION_INVALID",
        "清理预览中的下游会话类型无效",
    )


def clear_derived_module(
    config: Mapping[str, Any],
    module_code: str,
    target_sessions: Sequence[date],
    cutoff: date,
    *,
    expected_preview_key: str | None = None,
    current_job_id: UUID | None = None,
    formal_cohort_rule_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """在单一PG事务内按目标会话删除派生事实并失效旧进度。"""
    spec, sessions = _cleanup_scope(module_code, target_sessions, cutoff)
    cohort_rules = _formal_cohort_cleanup_rules(module_code, formal_cohort_rule_ids)
    scoped_cohort_clear = False
    if module_code == "FORMAL_COHORT":
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        scoped_cohort_clear = cohort_rules != tuple(sorted(ALL_FORMAL_COHORT_RULES))
    if not isinstance(expected_preview_key, str) or len(expected_preview_key) != 64:
        raise DataJobPgError(
            "DATA_JOB_CLEANUP_PREVIEW_REQUIRED", "执行清理前必须提交完整预览键"
        )
    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _connection,
        cursor,
        _scope,
    ):
        preview = _cleanup_preview_in_cursor(
            cursor,
            module_code=module_code,
            target_sessions=sessions,
            cutoff=cutoff,
            formal_cohort_rule_ids=cohort_rules,
        )
        if not preview["complete"]:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_DEPENDENCY_UNRESOLVED",
                "现存外键依赖没有完整的有界清理顺序；未删除任何事实",
            )
        if preview["preview_key"] != expected_preview_key:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_PREVIEW_STALE",
                "预览后来源版本、事实行数或依赖发生变化；未删除任何事实，请重新预览",
            )
        cleanup_count_tables = tuple(
            dict.fromkeys((*spec["cleanup_tables"], *spec["progress_tables"]))
        )
        busy_scope_sql = "target_session=ANY(%s)"
        busy_sessions = tuple(
            sorted(
                {
                    *sessions,
                    *(
                        _cleanup_preview_date(item)
                        for item in preview.get("affected_target_sessions", ())
                    ),
                }
            )
        )
        busy_scope_parameters: tuple[Any, ...] = (list(busy_sessions),)
        cursor.execute(
            f"""SELECT count(*) FROM stock.data_job_progress AS p
               WHERE {busy_scope_sql} AND p.business_table=ANY(%s)
                 AND p.status='RUNNING' AND (%s::uuid IS NULL OR p.job_id<>%s)""",
            (
                *busy_scope_parameters,
                list(cleanup_count_tables),
                current_job_id,
                current_job_id,
            ),
        )
        if int(cursor.fetchone()[0]):
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_BUSY",
                "目标模块日期存在正在运行的生产单元；未删除任何事实",
            )
        deleted_rows: dict[str, int] = {table: 0 for table in cleanup_count_tables}
        deleted_by_session = {
            session.isoformat(): {table: 0 for table in cleanup_count_tables}
            for session in sessions
        }
        deleted_by_rule_session: dict[str, dict[str, dict[str, int]]] = {}

        def record_r05_delete(table: str, target_session: date, count: int) -> None:
            if not count:
                return
            deleted_rows[table] = deleted_rows.get(table, 0) + count
            day_counts = deleted_by_session.setdefault(
                target_session.isoformat(),
                {name: 0 for name in cleanup_count_tables},
            )
            day_counts[table] = day_counts.get(table, 0) + count

        def record_r05_rule_deletes(
            table: str, target_session: date, rows: Sequence[tuple[Any, ...]]
        ) -> None:
            for (rule_id,) in rows:
                record_r05_delete(table, target_session, 1)
                per_session = deleted_by_rule_session.setdefault(
                    target_session.isoformat(), {}
                )
                per_rule = per_session.setdefault(str(rule_id), {})
                per_rule[table] = per_rule.get(table, 0) + 1

        def record_d2_deletes(table: str, rows: Sequence[tuple[Any, ...]]) -> None:
            for (deleted_session,) in rows:
                deleted_rows[table] = deleted_rows.get(table, 0) + 1
                session_key = deleted_session.isoformat()
                session_rows = deleted_by_session.setdefault(
                    session_key, {name: 0 for name in cleanup_count_tables}
                )
                session_rows[table] = session_rows.get(table, 0) + 1

        d2_cleanup_started = False
        for version in preview["versions"]:
            target_session = date.fromisoformat(version["target_session"])
            key = version["version_key"]
            if module_code == "FORMAL_FOCUS":
                cursor.execute(
                    """DELETE FROM stock.formal_focus_episode_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                record_r05_delete(
                    "stock.formal_focus_episode_day_facts",
                    target_session,
                    cursor.rowcount,
                )
            elif module_code == "FORMAL_COHORT":
                dependent_ids = version.get("dependent_ids", {})
                observation_ids = list(dependent_ids.get("observation_ids", ()))
                evaluation_ids = list(dependent_ids.get("evaluation_ids", ()))
                target_keys = [f"OBS:{item}" for item in observation_ids]
                for table, query, params in (
                    (
                        "stock.formal_structure_first_events",
                        "DELETE FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                        (observation_ids,),
                    ),
                    (
                        "stock.formal_m5_control_outcomes",
                        "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                        (observation_ids,),
                    ),
                    (
                        "stock.formal_m5_matched_controls",
                        "DELETE FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
                        (observation_ids,),
                    ),
                    (
                        "stock.formal_forward_target_outcomes",
                        "DELETE FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                        (observation_ids,),
                    ),
                    (
                        "stock.formal_forward_benchmarks",
                        "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=%s AND target_key=ANY(%s::text[])",
                        (target_session, target_keys),
                    ),
                ):
                    if not observation_ids:
                        continue
                    cursor.execute(query, params)
                    record_r05_delete(table, target_session, cursor.rowcount)
                if observation_ids:
                    cursor.execute(
                        """DELETE FROM stock.formal_research_observations
                           WHERE id=ANY(%s::bigint[])
                           RETURNING rule_id""",
                        (observation_ids,),
                    )
                    record_r05_rule_deletes(
                        "stock.formal_research_observations",
                        target_session,
                        cursor.fetchall(),
                    )
                if evaluation_ids:
                    cursor.execute(
                        """DELETE FROM stock.formal_cohort_event_subrows
                           WHERE evaluation_id=ANY(%s::bigint[])
                           RETURNING rule_id""",
                        (evaluation_ids,),
                    )
                    record_r05_rule_deletes(
                        "stock.formal_cohort_event_subrows",
                        target_session,
                        cursor.fetchall(),
                    )
                    cursor.execute(
                        """DELETE FROM stock.formal_cohort_evaluations
                           WHERE id=ANY(%s::bigint[])
                           RETURNING rule_id, entity_type, entity_id""",
                        (evaluation_ids,),
                    )
                    deleted_eval_rows = cursor.fetchall()
                    record_r05_rule_deletes(
                        "stock.formal_cohort_evaluations",
                        target_session,
                        [(row[0],) for row in deleted_eval_rows],
                    )
                    deleted_stock_pairs = [
                        (str(row[0]), str(row[2]))
                        for row in deleted_eval_rows
                        if str(row[1]) == "STOCK"
                    ]
                    if deleted_stock_pairs:
                        from stock_a.storage.postgres.formal_cohort import (
                            invalidate_prior_m5_clean_outcomes_in_cursor,
                        )

                        prior_clean_deleted = (
                            invalidate_prior_m5_clean_outcomes_in_cursor(
                                cursor,
                                changed_session=target_session,
                                rule_entity_pairs=deleted_stock_pairs,
                            )
                        )
                        for prior_t0, deleted_cnt in prior_clean_deleted.items():
                            record_r05_delete(
                                "stock.formal_m5_control_outcomes",
                                prior_t0,
                                deleted_cnt,
                            )
                from stock_a.storage.postgres.formal_cohort import (
                    ALL_FORMAL_COHORT_RULES,
                )

                if cohort_rules == tuple(sorted(ALL_FORMAL_COHORT_RULES)):
                    cursor.execute(
                        """DELETE FROM stock.formal_forward_benchmark_members
                           WHERE t0_session=%s""",
                        (target_session,),
                    )
                    record_r05_delete(
                        "stock.formal_forward_benchmark_members",
                        target_session,
                        cursor.rowcount,
                    )
            elif module_code == "FORMAL_BENCHMARK_M5":
                dependent_ids = version.get("dependent_ids", {})
                observation_ids = list(dependent_ids.get("observation_ids", ()))
                for table, query, params in (
                    (
                        "stock.formal_m5_control_outcomes",
                        "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                        (observation_ids,),
                    ),
                    (
                        "stock.formal_m5_matched_controls",
                        "DELETE FROM stock.formal_m5_matched_controls WHERE t0_session=%s",
                        (target_session,),
                    ),
                    (
                        "stock.formal_forward_target_outcomes",
                        "DELETE FROM stock.formal_forward_target_outcomes WHERE t0_session=%s",
                        (target_session,),
                    ),
                    (
                        "stock.formal_forward_benchmarks",
                        "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
                        (target_session,),
                    ),
                    (
                        "stock.formal_forward_benchmark_members",
                        "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
                        (target_session,),
                    ),
                ):
                    if (
                        table == "stock.formal_m5_control_outcomes"
                        and not observation_ids
                    ):
                        continue
                    cursor.execute(query, params)
                    record_r05_delete(table, target_session, cursor.rowcount)
            elif module_code == "FORMAL_STRUCTURE_EVENTS":
                cursor.execute(
                    """DELETE FROM stock.formal_structure_first_events
                       WHERE t0_session=%s""",
                    (target_session,),
                )
                record_r05_delete(
                    "stock.formal_structure_first_events",
                    target_session,
                    cursor.rowcount,
                )
            elif module_code == "CORE_PROFILE":
                cursor.execute(
                    """DELETE FROM stock.source_symbol_price_profiles
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_symbol_price_profiles"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_symbol_price_profiles"
                ] += cursor.rowcount
            elif module_code == "MARKET_BREADTH":
                cursor.execute(
                    """DELETE FROM stock.source_market_breadth_change_days
                       WHERE target_session=%s OR before_session=%s
                       RETURNING target_session""",
                    (target_session, target_session),
                )
                changed_market_sessions = [row[0] for row in cursor.fetchall()]
                deleted_rows["stock.source_market_breadth_change_days"] += len(
                    changed_market_sessions
                )
                for changed_session in changed_market_sessions:
                    session_counts = deleted_by_session.setdefault(
                        changed_session.isoformat(),
                        {table: 0 for table in cleanup_count_tables},
                    )
                    session_counts["stock.source_market_breadth_change_days"] += 1
                cursor.execute(
                    """DELETE FROM stock.source_market_breadth_symbols s
                       USING stock.source_market_breadth_days d
                       WHERE s.breadth_day_id=d.id AND d.target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_breadth_symbols"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_breadth_symbols"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_market_breadth_days
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_breadth_days"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_breadth_days"
                ] += cursor.rowcount
                if cursor.rowcount > 0:
                    from stock_a.storage.postgres.research_facts import (
                        _invalidate_downstream_stats_in_cursor,
                    )

                    _invalidate_downstream_stats_in_cursor(
                        cursor, target_session=target_session, fep_only=True
                    )
                cursor.execute(
                    """DELETE FROM stock.r03_formal_market_breadth_facts
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_formal_market_breadth_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_formal_market_breadth_facts"
                ] += cursor.rowcount
                if cursor.rowcount > 0:
                    _env_del, _env_inv = (
                        _cascade_invalidate_market_environment_for_formal_breadth(
                            cursor,
                            deleted_formal_sessions=[target_session],
                            cutoff=cutoff,
                            current_job_id=current_job_id,
                            error_code="DERIVED_RESULT_CLEARED",
                        )
                    )
                    if (
                        _env_del > 0
                        and "stock.source_market_environment_day_facts" in deleted_rows
                    ):
                        deleted_rows["stock.source_market_environment_day_facts"] += (
                            _env_del
                        )
            elif module_code == "D1":
                cursor.execute(
                    """DELETE FROM stock.source_research_enrollments e
                       WHERE e.rule_fact_id IN (
                           SELECT r.id FROM stock.source_rule_evaluations r
                           WHERE r.target_session=%s
                       )""",
                    (target_session,),
                )
                deleted_rows["stock.source_research_enrollments"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_research_enrollments"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_rule_evaluations
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_rule_evaluations"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_rule_evaluations"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d1_material_anchor_day_facts a
                       USING stock.source_d1_structure_day_facts d
                       WHERE a.d1_structure_id=d.id AND d.target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d1_material_anchor_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d1_material_anchor_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d1_structure_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d1_structure_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d1_structure_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchor_day_observations
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d1_anchor_day_observations"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d1_anchor_day_observations"
                ] += cursor.rowcount
            elif module_code == "MARKET_PARTICIPATION":
                cursor.execute(
                    """DELETE FROM stock.source_market_participation_unknown_reasons r
                       USING stock.source_market_participation_days d
                       WHERE r.participation_day_id=d.id AND d.target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_participation_unknown_reasons"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_participation_unknown_reasons"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_market_participation_days
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_participation_days"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_participation_days"
                ] += cursor.rowcount
            elif module_code == "D0":
                cursor.execute(
                    """DELETE FROM stock.source_research_enrollments e
                       USING stock.source_d0_launch_day_facts d
                       WHERE e.d0_fact_id=d.id AND d.target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_research_enrollments"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_research_enrollments"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d0_launch_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d0_launch_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d0_launch_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_pool_seed_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_pool_seed_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_pool_seed_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d0_scenario_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d0_scenario_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d0_scenario_day_facts"
                ] += cursor.rowcount
            elif module_code == "FOCUS_FORMAL":
                cursor.execute(
                    """DELETE FROM stock.source_t0_early_observation_facts t
                       WHERE t.rule_fact_id IN (
                           SELECT r.id FROM stock.source_rule_evaluations r
                           WHERE r.target_session=%s
                       )""",
                    (target_session,),
                )
                deleted_rows["stock.source_t0_early_observation_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_t0_early_observation_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_research_enrollments e
                       WHERE e.rule_fact_id IN (
                           SELECT r.id FROM stock.source_rule_evaluations r
                           WHERE r.target_session=%s
                       )""",
                    (target_session,),
                )
                deleted_rows["stock.source_research_enrollments"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_research_enrollments"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_rule_evaluations
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_rule_evaluations"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_rule_evaluations"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_d0_formal_admission_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d0_formal_admission_day_facts"
                ] += cursor.rowcount
            elif module_code == "R03_SECTOR_NATIVE":
                pass
            elif module_code == "D2_LIFECYCLE":
                if d2_cleanup_started:
                    continue
                d2_cleanup_started = True
                d2_start = min(sessions)
                for tbl, date_col in (
                    ("stock.d0_parent_scenario_detail_facts", "target_session"),
                    ("stock.stock_near_miss_day_facts", "target_session"),
                    ("stock.stock_radar_day_events", "target_session"),
                    ("stock.stock_priority_day_facts", "target_session"),
                    ("stock.stock_risk_day_facts", "target_session"),
                    ("stock.d2_primary_episode_day_facts", "session_date"),
                    ("stock.d2_episode_day_states", "session_date"),
                    ("stock.d2_parent_peak_events", "peak_session"),
                ):
                    cursor.execute(
                        f"DELETE FROM {tbl} WHERE {date_col}>=%s AND {date_col}<=%s RETURNING {date_col}",
                        (d2_start, cutoff),
                    )
                    record_d2_deletes(tbl, cursor.fetchall())
                cursor.execute(
                    """DELETE FROM stock.d2_episodes e
                       WHERE e.birth_session >= %s AND e.birth_session <= %s
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.d2_episode_day_states s
                             WHERE s.episode_id=e.episode_id
                         )
                       RETURNING e.birth_session""",
                    (d2_start, cutoff),
                )
                record_d2_deletes("stock.d2_episodes", cursor.fetchall())
            elif module_code == "R03_SECTOR_ROTATION":
                cursor.execute(
                    """DELETE FROM stock.r03_sector_rotation_board_day_facts
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_rotation_board_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_rotation_board_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.r03_sector_rotation_day_states s
                       WHERE s.trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_rotation_day_states"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_rotation_day_states"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.r03_sector_rotation_basket_members bm
                       USING stock.r03_sector_rotation_episodes e
                       WHERE bm.episode_id=e.id
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.r03_sector_rotation_day_states s
                             WHERE s.episode_id=e.id
                         )""",
                )
                deleted_rows["stock.r03_sector_rotation_basket_members"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_rotation_basket_members"
                ] += cursor.rowcount
                cursor.execute(
                    """UPDATE stock.r03_sector_rotation_episodes e
                       SET parent_episode_id=NULL
                       WHERE e.parent_episode_id IN (
                           SELECT ep.id FROM stock.r03_sector_rotation_episodes ep
                           WHERE NOT EXISTS (
                               SELECT 1 FROM stock.r03_sector_rotation_day_states s
                               WHERE s.episode_id=ep.id
                           )
                       )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.r03_sector_rotation_day_states s
                             WHERE s.episode_id=e.id
                         )""",
                )
                cursor.execute(
                    """DELETE FROM stock.r03_sector_rotation_episodes e
                       WHERE NOT EXISTS (
                           SELECT 1 FROM stock.r03_sector_rotation_day_states s
                           WHERE s.episode_id=e.id
                       )""",
                )
                deleted_rows["stock.r03_sector_rotation_episodes"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_rotation_episodes"
                ] += cursor.rowcount
            elif module_code == "R03_SECTOR_OVERLAP":
                cursor.execute(
                    """DELETE FROM stock.r03_sector_overlap_pair_facts
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_overlap_pair_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_overlap_pair_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.r03_sector_overlap_board_facts
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_overlap_board_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_overlap_board_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.r03_sector_overlap_clusters
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_overlap_clusters"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_overlap_clusters"
                ] += cursor.rowcount
            elif module_code == "R03_SECTOR_LOO":
                cursor.execute(
                    """DELETE FROM stock.r03_sector_loo_candidate_facts c
                       USING stock.r03_sector_loo_support_facts f
                       WHERE c.loo_fact_id=f.id AND f.trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_loo_candidate_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_loo_candidate_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.r03_sector_loo_support_facts
                       WHERE trade_date=%s""",
                    (target_session,),
                )
                deleted_rows["stock.r03_sector_loo_support_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.r03_sector_loo_support_facts"
                ] += cursor.rowcount
            elif module_code == "SECTOR_PULSE":
                cursor.execute(
                    """DELETE FROM stock.source_sector_cross_period_pulse_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_sector_cross_period_pulse_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_sector_cross_period_pulse_facts"
                ] += cursor.rowcount
            elif module_code == "SECTOR_TRANSITION":
                cursor.execute(
                    """DELETE FROM stock.source_sector_pulse_adjacent_transitions
                       WHERE target_pulse_id=ANY(%s::bigint[])
                         AND previous_pulse_id=ANY(%s::bigint[])""",
                    (
                        key["target_pulse_ids"],
                        key["previous_pulse_ids"],
                    ),
                )
                deleted_rows["stock.source_sector_pulse_adjacent_transitions"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_sector_pulse_adjacent_transitions"
                ] += cursor.rowcount
            elif module_code == "PRICE_LIMITS":
                # 仅清理预览范围内同会话的限价与连板事实（后续未纳入日期已在预览阶段安全阻断）
                cursor.execute(
                    """DELETE FROM stock.source_limit_up_streak_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_limit_up_streak_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_limit_up_streak_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_price_limit_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_price_limit_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_price_limit_day_facts"
                ] += cursor.rowcount
            elif module_code == "LIMIT_UP_LADDER":
                cursor.execute(
                    """DELETE FROM stock.source_limit_up_streak_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_limit_up_streak_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_limit_up_streak_day_facts"
                ] += cursor.rowcount
            elif module_code == "CROSS_SECTION":
                cursor.execute(
                    """DELETE FROM stock.source_cross_section_endpoints
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_cross_section_endpoints"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_cross_section_endpoints"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_cross_section_day_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_cross_section_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_cross_section_day_facts"
                ] += cursor.rowcount
            elif module_code == "MARKET_INDICES_ENV":
                cursor.execute(
                    """DELETE FROM stock.source_market_index_day_facts
                       WHERE target_session=%s
                       RETURNING target_session""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_index_day_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_index_day_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_market_environment_day_facts
                       WHERE target_session=%s
                       RETURNING target_session""",
                    (target_session,),
                )
                deleted_rows["stock.source_market_environment_day_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_market_environment_day_facts"
                ] += cursor.rowcount
            elif module_code == "FORWARD_PATH":
                cursor.execute(
                    """DELETE FROM stock.source_s2_t1_cohort_stats
                       WHERE target_session=%s AND research_cutoff<=%s""",
                    (target_session, cutoff),
                )
                deleted_rows["stock.source_s2_t1_cohort_stats"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_s2_t1_cohort_stats"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_cohort_group_stats
                       WHERE target_session=%s AND research_cutoff<=%s""",
                    (target_session, cutoff),
                )
                deleted_rows["stock.source_cohort_group_stats"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_cohort_group_stats"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_forward_path_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_forward_path_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_forward_path_facts"
                ] += cursor.rowcount
            elif module_code == "COHORT_STATS":
                cursor.execute(
                    """DELETE FROM stock.source_cohort_group_stats
                       WHERE target_session=%s AND research_cutoff<=%s""",
                    (target_session, cutoff),
                )
                deleted_rows["stock.source_cohort_group_stats"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_cohort_group_stats"
                ] += cursor.rowcount
            elif module_code == "FEP_BASELINE":
                cursor.execute(
                    """DELETE FROM stock.source_fep_baseline_facts
                       WHERE (summary_scope='T0' AND target_session=%s)
                          OR (
                              summary_scope='EQUAL_DATE'
                              AND period_start_session<=%s
                              AND period_end_session>=%s
                          )""",
                    (target_session, target_session, target_session),
                )
                deleted_rows["stock.source_fep_baseline_facts"] += cursor.rowcount
                deleted_by_session[target_session.isoformat()][
                    "stock.source_fep_baseline_facts"
                ] += cursor.rowcount
            elif module_code == "OBSERVATION_SEGMENTS":
                cursor.execute(
                    """DELETE FROM stock.source_research_observation_segment_days
                       WHERE t0_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_research_observation_segment_days"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_research_observation_segment_days"
                ] += cursor.rowcount
            elif module_code == "RPS_PULSE_GROUPS":
                cursor.execute(
                    """DELETE FROM stock.source_rps_pulse_t0_change_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_rps_pulse_t0_change_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_rps_pulse_t0_change_facts"
                ] += cursor.rowcount
            elif module_code == "SECTOR_FOLLOWUP":
                cursor.execute(
                    """DELETE FROM stock.source_sector_pulse_followup_facts f
                       USING stock.source_sector_cross_period_pulse_facts p
                       WHERE p.id=f.pulse_fact_id AND p.target_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_sector_pulse_followup_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_sector_pulse_followup_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_sector_pulse_cohort_reason_facts r
                       USING stock.source_sector_pulse_cohort_group_facts g
                       WHERE g.id=r.cohort_group_fact_id AND g.t0_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_sector_pulse_cohort_reason_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_sector_pulse_cohort_reason_facts"
                ] += cursor.rowcount
                cursor.execute(
                    """DELETE FROM stock.source_sector_pulse_cohort_group_facts
                       WHERE t0_session=%s""",
                    (target_session,),
                )
                deleted_rows["stock.source_sector_pulse_cohort_group_facts"] += (
                    cursor.rowcount
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_sector_pulse_cohort_group_facts"
                ] += cursor.rowcount

        if module_code == "D2_LIFECYCLE" and preview["versions"]:
            min_day = min(sessions)
            cursor.execute(
                """SELECT target_session FROM stock.formal_focus_episode_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                   UNION SELECT target_session FROM stock.formal_cohort_evaluations
                   WHERE target_session >= %s AND target_session <= %s
               UNION SELECT target_session FROM stock.formal_cohort_event_subrows
               WHERE target_session >= %s AND target_session <= %s
                   UNION SELECT t0_session FROM stock.formal_research_observations
                   WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmarks
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_m5_matched_controls
               WHERE t0_session >= %s AND t0_session <= %s
               UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session >= %s AND ob.t0_session <= %s
               UNION SELECT t0_session FROM stock.formal_structure_first_events
               WHERE t0_session >= %s AND t0_session <= %s
                   ORDER BY 1""",
                (min_day, cutoff) * 10,
            )
            r05_t0_sessions = [row[0] for row in cursor.fetchall()]
            for t0_session in r05_t0_sessions:
                for table, query in (
                    (
                        "stock.formal_structure_first_events",
                        "DELETE FROM stock.formal_structure_first_events WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_m5_control_outcomes",
                        "DELETE FROM stock.formal_m5_control_outcomes o USING stock.formal_research_observations ob WHERE ob.id=o.observation_id AND ob.t0_session=%s",
                    ),
                    (
                        "stock.formal_m5_matched_controls",
                        "DELETE FROM stock.formal_m5_matched_controls WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_forward_target_outcomes",
                        "DELETE FROM stock.formal_forward_target_outcomes WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_forward_benchmarks",
                        "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_forward_benchmark_members",
                        "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
                    ),
                ):
                    cursor.execute(query, (t0_session,))
                    record_r05_delete(table, t0_session, cursor.rowcount)
                cursor.execute(
                    """DELETE FROM stock.formal_cohort_event_subrows
                       WHERE target_session=%s""",
                    (t0_session,),
                )
                record_r05_delete(
                    "stock.formal_cohort_event_subrows", t0_session, cursor.rowcount
                )
                cursor.execute(
                    """DELETE FROM stock.formal_cohort_evaluations
                       WHERE target_session=%s
                       RETURNING rule_id, entity_type, entity_id""",
                    (t0_session,),
                )
                deleted_d2_eval_rows = cursor.fetchall()
                record_r05_delete(
                    "stock.formal_cohort_evaluations",
                    t0_session,
                    len(deleted_d2_eval_rows),
                )
                deleted_d2_stock_pairs = [
                    (str(row[0]), str(row[2]))
                    for row in deleted_d2_eval_rows
                    if str(row[1]) == "STOCK"
                ]
                if deleted_d2_stock_pairs:
                    from stock_a.storage.postgres.formal_cohort import (
                        invalidate_prior_m5_clean_outcomes_in_cursor,
                    )

                    prior_clean_deleted = invalidate_prior_m5_clean_outcomes_in_cursor(
                        cursor,
                        changed_session=t0_session,
                        rule_entity_pairs=deleted_d2_stock_pairs,
                    )
                    for prior_t0, deleted_cnt in prior_clean_deleted.items():
                        record_r05_delete(
                            "stock.formal_m5_control_outcomes",
                            prior_t0,
                            deleted_cnt,
                        )
                for table, query in (
                    (
                        "stock.formal_research_observations",
                        "DELETE FROM stock.formal_research_observations WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_focus_episode_day_facts",
                        "DELETE FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
                    ),
                ):
                    cursor.execute(query, (t0_session,))
                    record_r05_delete(table, t0_session, cursor.rowcount)

            # 更早T0的未来结构观察窗口若跨越被清理的D2日期，定向失效对应horizon的首事件行，不碰原T0观察与冻结篮子。
            cursor.execute(
                """SELECT DISTINCT t0_session, horizon
                   FROM stock.formal_structure_first_events
                   WHERE t0_session < %s
                   ORDER BY t0_session, horizon""",
                (min_day,),
            )
            earlier_structure_pairs = cursor.fetchall()
            if earlier_structure_pairs:
                from stock_a.research.entry_context.sessions import _load_calendar

                _, _, _, official_sessions = _load_calendar(cutoff)
                session_index = {day: idx for idx, day in enumerate(official_sessions)}
                for earlier_t0, horizon in earlier_structure_pairs:
                    t0_idx = session_index.get(earlier_t0)
                    if t0_idx is None:
                        continue
                    end_idx = t0_idx + int(horizon)
                    if end_idx >= len(official_sessions):
                        continue
                    endpoint_day = official_sessions[end_idx]
                    if min_day <= endpoint_day <= cutoff:
                        cursor.execute(
                            """DELETE FROM stock.formal_structure_first_events
                               WHERE t0_session=%s AND horizon=%s""",
                            (earlier_t0, int(horizon)),
                        )
                        record_r05_delete(
                            "stock.formal_structure_first_events",
                            earlier_t0,
                            cursor.rowcount,
                        )

            # D2移除会令受影响日之后的活动Focus队列整体失效，即使当日恰无D2行。
            for version in preview["versions"]:
                for dependent_day in version.get("dependent_target_sessions", ()):
                    target_day = _cleanup_preview_date(dependent_day)
                    if target_day > cutoff or target_day in r05_t0_sessions:
                        continue
                    cursor.execute(
                        """DELETE FROM stock.formal_focus_episode_day_facts
                           WHERE target_session=%s AND target_session<=%s""",
                        (target_day, cutoff),
                    )
                    record_r05_delete(
                        "stock.formal_focus_episode_day_facts",
                        target_day,
                        cursor.rowcount,
                    )

        if module_code == "R03_SECTOR_NATIVE" and preview["versions"]:
            day_set: set[date] = set()
            for version in preview["versions"]:
                day_set.add(date.fromisoformat(version["target_session"]))
                for dep_day in version.get("dependent_target_sessions", ()):
                    day_set.add(_cleanup_preview_date(dep_day))

            def _record_native_del(table: str, session_d: date) -> None:
                deleted_rows[table] += 1
                sc = deleted_by_session.setdefault(
                    session_d.isoformat(),
                    {name: 0 for name in cleanup_count_tables},
                )
                sc[table] += 1

            affected_days = sorted(day_set)
            min_day = affected_days[0]
            cursor.execute(
                """DELETE FROM stock.r03_sector_loo_candidate_facts c
                   USING stock.r03_sector_loo_support_facts f
                   WHERE c.loo_fact_id=f.id AND f.trade_date=ANY(%s)
                   RETURNING f.trade_date""",
                (affected_days,),
            )
            for row in cursor.fetchall():
                _record_native_del("stock.r03_sector_loo_candidate_facts", row[0])
            for tbl in (
                "stock.r03_sector_loo_support_facts",
                "stock.r03_sector_overlap_pair_facts",
                "stock.r03_sector_overlap_board_facts",
                "stock.r03_sector_overlap_clusters",
                "stock.r03_sector_rotation_board_day_facts",
            ):
                cursor.execute(
                    f"""DELETE FROM {tbl}
                        WHERE trade_date=ANY(%s)
                        RETURNING trade_date""",
                    (affected_days,),
                )
                for row in cursor.fetchall():
                    _record_native_del(tbl, row[0])
            cursor.execute(
                """DELETE FROM stock.r03_sector_rotation_day_states s
                   WHERE s.trade_date=ANY(%s)
                   RETURNING s.trade_date""",
                (affected_days,),
            )
            for row in cursor.fetchall():
                _record_native_del("stock.r03_sector_rotation_day_states", row[0])
            cursor.execute(
                """DELETE FROM stock.r03_sector_rotation_basket_members bm
                   USING stock.r03_sector_rotation_episodes e
                   WHERE bm.episode_id=e.id
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.r03_sector_rotation_day_states s
                         WHERE s.episode_id=e.id
                     )
                   RETURNING e.t0_session""",
            )
            for row in cursor.fetchall():
                _record_native_del("stock.r03_sector_rotation_basket_members", min_day)
            cursor.execute(
                """UPDATE stock.r03_sector_rotation_episodes e
                   SET parent_episode_id=NULL
                   WHERE e.parent_episode_id IN (
                       SELECT ep.id FROM stock.r03_sector_rotation_episodes ep
                       WHERE NOT EXISTS (
                           SELECT 1 FROM stock.r03_sector_rotation_day_states s
                           WHERE s.episode_id=ep.id
                       )
                   )
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.r03_sector_rotation_day_states s
                         WHERE s.episode_id=e.id
                     )""",
            )
            cursor.execute(
                """DELETE FROM stock.r03_sector_rotation_episodes e
                   WHERE NOT EXISTS (
                       SELECT 1 FROM stock.r03_sector_rotation_day_states s
                       WHERE s.episode_id=e.id
                   )
                   RETURNING e.t0_session""",
            )
            for row in cursor.fetchall():
                _record_native_del("stock.r03_sector_rotation_episodes", min_day)
            cursor.execute(
                """DELETE FROM stock.r03_sector_native_day_facts
                   WHERE trade_date=ANY(%s)
                   RETURNING trade_date""",
                (affected_days,),
            )
            for row in cursor.fetchall():
                _record_native_del("stock.r03_sector_native_day_facts", row[0])

        if module_code == "MARKET_INDICES_ENV" and preview["versions"]:
            selected_sessions = set(sessions)
            first_session = min(
                date.fromisoformat(version["target_session"])
                for version in preview["versions"]
            )
            cursor.execute(
                """DELETE FROM stock.source_market_environment_day_facts
                   WHERE target_session>%s AND target_session<=%s
                     AND target_session<>ALL(%s::date[])
                   RETURNING target_session""",
                (first_session, cutoff, list(selected_sessions)),
            )
            for row in cursor.fetchall():
                table = "stock.source_market_environment_day_facts"
                deleted_rows[table] += 1
                session_counts = deleted_by_session.setdefault(
                    row[0].isoformat(),
                    {name: 0 for name in cleanup_count_tables},
                )
                session_counts[table] += 1

        if module_code == "FORWARD_PATH" and preview["versions"]:
            fep_ids = (
                preview["versions"][0]
                .get("dependent_ids", {})
                .get("fep_baseline_ids", ())
            )
            if fep_ids:
                cursor.execute(
                    """DELETE FROM stock.source_fep_baseline_facts
                       WHERE id=ANY(%s::bigint[])
                       RETURNING COALESCE(target_session, period_end_session)""",
                    (list(fep_ids),),
                )
                for row in cursor.fetchall():
                    table = "stock.source_fep_baseline_facts"
                    deleted_rows[table] += 1
                    sess_key = (row[0] or sessions[0]).isoformat()
                    session_counts = deleted_by_session.setdefault(
                        sess_key,
                        {name: 0 for name in cleanup_count_tables},
                    )
                    session_counts[table] += 1

        if module_code == "CROSS_SECTION" and preview["versions"]:

            def record_deletion(table: str, count: int, session: date) -> None:
                if not count:
                    return
                deleted_rows[table] += count
                session_counts = deleted_by_session.setdefault(
                    session.isoformat(),
                    {name: 0 for name in cleanup_count_tables},
                )
                session_counts[table] += count

            selected_scope_sessions = tuple(
                sorted(
                    {
                        date.fromisoformat(version["target_session"])
                        for version in preview["versions"]
                    }
                )
            )
            target_session = selected_scope_sessions[0]
            target_ids = preview["versions"][0].get("dependent_ids", {})
            enrollment_sessions: dict[int, date] = {}
            if target_ids["enrollment_ids"]:
                cursor.execute(
                    """SELECT e.id,COALESCE(r.target_session,d.target_session)
                       FROM stock.source_research_enrollments e
                       LEFT JOIN stock.source_rule_evaluations r ON r.id=e.rule_fact_id
                       LEFT JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
                       WHERE e.id=ANY(%s::bigint[])""",
                    (list(target_ids["enrollment_ids"]),),
                )
                enrollment_sessions = {
                    int(row[0]): row[1] or target_session for row in cursor.fetchall()
                }

            cursor.execute(
                """DELETE FROM stock.source_rps_pulse_t0_change_facts
                   WHERE source_t0_fact_id=ANY(%s::bigint[])
                      OR enrollment_id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (
                    list(target_ids["t0_fact_ids"]),
                    list(target_ids["enrollment_ids"]),
                ),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_rps_pulse_t0_change_facts", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_research_observation_segment_days
                   WHERE anchor_rule_fact_id=ANY(%s::bigint[])
                      OR evidence_rule_fact_id=ANY(%s::bigint[])
                      OR source_enrollment_id=ANY(%s::bigint[])
                      OR parent_enrollment_id=ANY(%s::bigint[])
                      OR linked_enrollment_id=ANY(%s::bigint[])
                   RETURNING t0_session""",
                (
                    list(target_ids["rule_fact_ids"]),
                    list(target_ids["rule_fact_ids"]),
                    list(target_ids["enrollment_ids"]),
                    list(target_ids["enrollment_ids"]),
                    list(target_ids["enrollment_ids"]),
                ),
            )
            for row in cursor.fetchall():
                record_deletion(
                    "stock.source_research_observation_segment_days", 1, row[0]
                )

            cursor.execute(
                """DELETE FROM stock.source_cohort_group_stats
                   USING (
                       SELECT DISTINCT target_session, rule_id
                       FROM stock.source_rule_evaluations
                       WHERE id=ANY(%s::bigint[])
                   ) r
                   WHERE source_cohort_group_stats.target_session=r.target_session
                     AND source_cohort_group_stats.rule_id=r.rule_id
                     AND source_cohort_group_stats.research_cutoff<=%s
                   RETURNING source_cohort_group_stats.target_session""",
                (list(target_ids["rule_fact_ids"]), cutoff),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_cohort_group_stats", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_fep_baseline_facts
                   WHERE id=ANY(%s::bigint[])
                   RETURNING research_cutoff""",
                (list(target_ids["fep_baseline_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_fep_baseline_facts", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (list(target_ids["t0_fact_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_t0_early_observation_facts", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_research_enrollments
                   WHERE id=ANY(%s::bigint[])
                   RETURNING id""",
                (list(target_ids["enrollment_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion(
                    "stock.source_research_enrollments",
                    1,
                    enrollment_sessions.get(int(row[0]), target_session),
                )

            cursor.execute(
                """DELETE FROM stock.source_rule_evaluations
                   WHERE id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (list(target_ids["rule_fact_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_rule_evaluations", 1, row[0])

            if target_ids["profile_sessions"]:
                cursor.execute(
                    """DELETE FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=ANY(%s)
                       RETURNING target_session""",
                    (list(target_ids["profile_sessions"]),),
                )
                for row in cursor.fetchall():
                    record_deletion(
                        "stock.source_d0_formal_admission_day_facts", 1, row[0]
                    )

            cursor.execute(
                """DELETE FROM stock.source_d0_launch_day_facts
                   WHERE id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (list(target_ids["d0_fact_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_d0_launch_day_facts", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_d1_material_anchor_day_facts
                   WHERE d1_structure_id=ANY(%s::bigint[])
                   RETURNING created_session""",
                (list(target_ids["d1_structure_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_d1_material_anchor_day_facts", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_d1_structure_day_facts
                   WHERE id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (list(target_ids["d1_structure_ids"]),),
            )
            deleted_d1_sessions: set[date] = set()
            for row in cursor.fetchall():
                record_deletion("stock.source_d1_structure_day_facts", 1, row[0])
                if row[0] is not None:
                    deleted_d1_sessions.add(row[0])
            if deleted_d1_sessions:
                d1_session_list = sorted(deleted_d1_sessions)
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchor_day_observations
                       WHERE target_session=ANY(%s::date[])
                       RETURNING target_session""",
                    (d1_session_list,),
                )
                for row in cursor.fetchall():
                    record_deletion(
                        "stock.source_d1_anchor_day_observations", 1, row[0]
                    )
                deletable_d1_anchors = _select_deletable_d1_anchors_in_cursor(
                    cursor, target_sessions=d1_session_list
                )
                if deletable_d1_anchors:
                    cursor.execute(
                        """DELETE FROM stock.source_d1_anchors
                           WHERE id=ANY(%s::bigint[])
                           RETURNING created_session""",
                        ([aid for aid, _ in deletable_d1_anchors],),
                    )
                    for row in cursor.fetchall():
                        record_deletion("stock.source_d1_anchors", 1, row[0])

            cursor.execute(
                """DELETE FROM stock.source_pool_seed_day_facts
                   WHERE id=ANY(%s::bigint[])
                   RETURNING target_session""",
                (list(target_ids["seed_fact_ids"]),),
            )
            for row in cursor.fetchall():
                record_deletion("stock.source_pool_seed_day_facts", 1, row[0])

            if target_ids["profile_sessions"]:
                cursor.execute(
                    """DELETE FROM stock.source_d0_scenario_day_facts
                       WHERE target_session=ANY(%s)
                       RETURNING target_session""",
                    (list(target_ids["profile_sessions"]),),
                )
                for row in cursor.fetchall():
                    record_deletion("stock.source_d0_scenario_day_facts", 1, row[0])

                cursor.execute(
                    """DELETE FROM stock.source_symbol_price_profiles
                       WHERE target_session=ANY(%s)
                       RETURNING target_session""",
                    (list(target_ids["profile_sessions"]),),
                )
                for row in cursor.fetchall():
                    record_deletion("stock.source_symbol_price_profiles", 1, row[0])

        if module_code == "D1" and preview["versions"]:
            d1_cleared_sessions = [
                date.fromisoformat(v["target_session"])
                for v in preview["versions"]
                if v.get("target_session")
            ]
            deletable_d1_anchors = _select_deletable_d1_anchors_in_cursor(
                cursor, target_sessions=d1_cleared_sessions
            )
            if deletable_d1_anchors:
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchors
                       WHERE id=ANY(%s::bigint[])
                       RETURNING created_session""",
                    ([aid for aid, _ in deletable_d1_anchors],),
                )
                for row in cursor.fetchall():
                    deleted_rows["stock.source_d1_anchors"] += 1
                    if row[0] is not None:
                        deleted_by_session.setdefault(
                            row[0].isoformat(),
                            {table: 0 for table in cleanup_count_tables},
                        )["stock.source_d1_anchors"] += 1

        expected_counts = {
            table: int(preview.get("affected_rows_by_table", {}).get(table, 0))
            for table in cleanup_count_tables
        }
        if deleted_rows != expected_counts:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_ROWCOUNT_MISMATCH",
                "清理影响行数与预览不一致；事务回滚并保留原事实",
            )

        r03_plan = _resolve_r03_upstream_cascade_plan(
            cursor, module_code=module_code, versions=preview["versions"], cutoff=cutoff
        )
        r03_cascade_counts, r03_cascade_sessions, r03_inv_rows = (
            apply_r03_upstream_cascade_invalidation(
                cursor,
                r03_plan=r03_plan,
                cutoff=cutoff,
                current_job_id=current_job_id,
            )
        )
        r03_cascade_tables = [k for k, v in r03_cascade_counts.items() if v > 0]

        invalidated_tables = list(
            dict.fromkeys([*cleanup_count_tables, *r03_cascade_tables])
        )
        r03_planned_sessions = set(r03_plan.get("sector_sessions") or ()) | set(
            r03_plan.get("market_sessions") or ()
        )
        invalidated_sessions = sorted(set(sessions) | r03_cascade_sessions)
        downstream_invalidated_tables: list[str] = list(r03_cascade_tables)
        downstream_existing_fact_counts: dict[str, int] = {
            k: v for k, v in r03_cascade_counts.items() if v > 0
        }
        downstream_subsequent_sessions: list[str] = [
            d.isoformat() for d in sorted(r03_cascade_sessions - set(sessions))
        ]
        r05_dependent_sessions: set[date] = set()
        if module_code == "CROSS_SECTION" and sessions:
            dep_sessions = sorted(
                {
                    _cleanup_preview_date(session)
                    for version in preview["versions"]
                    for session in version.get("dependent_target_sessions", ())
                }
            )
            if dep_sessions:
                r05_dependent_sessions.update(dep_sessions)
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(dep_sessions)
                )
            downstream_tables = tuple(spec.get("downstream_progress_tables", ()))
            downstream_invalidated_tables = list(
                dict.fromkeys([*downstream_tables, *r03_cascade_tables])
            )
            downstream_existing_fact_counts = {
                **{
                    table: int(preview["affected_rows_by_table"].get(table, 0))
                    for table in downstream_tables
                },
                **{k: v for k, v in r03_cascade_counts.items() if v > 0},
            }
        elif module_code == "FORWARD_PATH" and sessions:
            dep_sessions = sorted(
                {
                    _cleanup_preview_date(session)
                    for version in preview["versions"]
                    for session in version.get("dependent_target_sessions", ())
                }
            )
            if dep_sessions:
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(dep_sessions)
                )
            downstream_tables = tuple(
                table
                for table in spec["progress_tables"]
                if table != "stock.source_forward_path_facts"
            )
            downstream_invalidated_tables = list(
                dict.fromkeys([*downstream_tables, *r03_cascade_tables])
            )
            downstream_existing_fact_counts = {
                **{
                    table: int(preview["affected_rows_by_table"].get(table, 0))
                    for table in downstream_tables
                },
                **{k: v for k, v in r03_cascade_counts.items() if v > 0},
            }
        elif module_code == "R03_SECTOR_NATIVE" and sessions:
            subsequent = sorted(
                {
                    _cleanup_preview_date(session)
                    for version in preview["versions"]
                    for session in version.get("dependent_target_sessions", ())
                }
            )
            downstream_invalidated_tables = [
                tbl
                for tbl in cleanup_count_tables
                if tbl != "stock.r03_sector_native_day_facts"
            ]
            downstream_existing_fact_counts = {
                tbl: int(preview.get("affected_rows_by_table", {}).get(tbl, 0))
                for tbl in downstream_invalidated_tables
            }
            if subsequent:
                r05_dependent_sessions.update(subsequent)
                downstream_subsequent_sessions = [d.isoformat() for d in subsequent]
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(subsequent)
                )
        elif module_code == "MARKET_INDICES_ENV" and sessions:
            subsequent = sorted(
                {
                    _cleanup_preview_date(session)
                    for version in preview["versions"]
                    for session in version.get("dependent_target_sessions", ())
                }
            )
            if subsequent:
                downstream_subsequent_sessions = [d.isoformat() for d in subsequent]
                downstream_invalidated_tables = [
                    "stock.source_market_environment_day_facts"
                ]
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(subsequent)
                )
                downstream_existing_fact_counts[
                    "stock.source_market_environment_day_facts_subsequent"
                ] = len(subsequent)

        r04_cascade_inv_rows: list[tuple[Any, str]] = []
        if module_code == "D2_LIFECYCLE" and sessions:
            min_d2_day = min(sessions)
            d2_dependent_sessions = sorted(
                {
                    _cleanup_preview_date(day)
                    for version in preview.get("versions", ())
                    for day in version.get("dependent_target_sessions", ())
                    if _cleanup_preview_date(day) <= cutoff
                }
            )
            if d2_dependent_sessions:
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(d2_dependent_sessions)
                )
                downstream_invalidated_tables = list(
                    dict.fromkeys(
                        [*downstream_invalidated_tables, *cleanup_count_tables]
                    )
                )
                downstream_existing_fact_counts.update(
                    {
                        table: int(count)
                        for table, count in preview.get(
                            "affected_rows_by_table", {}
                        ).items()
                        if int(count) > 0
                    }
                )
                downstream_subsequent_sessions = sorted(
                    set(downstream_subsequent_sessions)
                    | {
                        day.isoformat()
                        for day in d2_dependent_sessions
                        if day not in set(sessions)
                    }
                )
            cursor.execute(
                """SELECT DISTINCT target_session FROM stock.data_job_progress
                   WHERE target_session >= %s
                     AND target_session <= %s
                     AND business_table = ANY(%s)
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')""",
                (
                    min_d2_day,
                    cutoff,
                    [
                        "stock.d2_episode_day_states",
                        "stock.d2_primary_episode_day_facts",
                        "stock.stock_risk_day_facts",
                        "stock.stock_priority_day_facts",
                        "stock.stock_radar_day_events",
                        "stock.stock_near_miss_day_facts",
                    ],
                ),
            )
            extra_d2_days = [r[0] for r in cursor.fetchall()]
            if extra_d2_days:
                invalidated_sessions = sorted(
                    set(invalidated_sessions) | set(extra_d2_days)
                )
        elif (
            module_code
            in (
                "D0",
                "D1",
                "D0_D1",
                "STATIC_RESEARCH",
                "FOCUS_FORMAL",
                "FOCUS_RESEARCH_CONTEXT",
                "R03_SECTOR_LOO",
                "R03_SECTOR_NATIVE",
            )
            and sessions
        ):
            min_r04_day = min(sessions)
            if module_code == "FOCUS_FORMAL":
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchors
                       WHERE created_session = ANY(%s::date[])
                         AND structure_type IN ('DYNAMIC_MA5', 'DYNAMIC_MA20')""",
                    (list(sessions),),
                )
            r04_progress_tables = [
                "stock.d2_episode_day_states",
                "stock.d2_primary_episode_day_facts",
                "stock.stock_risk_day_facts",
                "stock.stock_priority_day_facts",
                "stock.stock_radar_day_events",
                "stock.stock_near_miss_day_facts",
            ]
            cursor.execute(
                """SELECT DISTINCT session_date
                   FROM stock.d2_episode_day_states
                   WHERE session_date >= %s AND session_date <= %s
                   UNION
                   SELECT target_session
                   FROM stock.data_job_progress
                   WHERE target_session >= %s AND target_session <= %s
                     AND business_table=ANY(%s::text[])
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                   ORDER BY 1""",
                (
                    min_r04_day,
                    cutoff,
                    min_r04_day,
                    cutoff,
                    r04_progress_tables,
                ),
            )
            d2_subsequent_days = [r[0] for r in cursor.fetchall()]
            r04_d2_tables = (
                ("stock.d0_parent_scenario_detail_facts", "target_session"),
                ("stock.stock_near_miss_day_facts", "target_session"),
                ("stock.stock_radar_day_events", "target_session"),
                ("stock.stock_priority_day_facts", "target_session"),
                ("stock.stock_risk_day_facts", "target_session"),
                ("stock.d2_primary_episode_day_facts", "session_date"),
                ("stock.d2_episode_day_states", "session_date"),
                ("stock.d2_parent_peak_events", "peak_session"),
            )
            for tbl, date_col in r04_d2_tables:
                cursor.execute(
                    f"DELETE FROM {tbl} WHERE {date_col} >= %s AND {date_col} <= %s",
                    (min_r04_day, cutoff),
                )
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (min_r04_day, cutoff),
            )
            cursor.execute(
                """DELETE FROM stock.source_d0_scenario_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (min_r04_day, cutoff),
            )
            cursor.execute(
                """DELETE FROM stock.d2_episodes e
                   WHERE e.birth_session >= %s AND e.birth_session <= %s
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.d2_episode_day_states s
                         WHERE s.episode_id = e.episode_id
                     )""",
                (min_r04_day, cutoff),
            )
            r04_progress_days = sorted(
                {
                    day
                    for day in set(d2_subsequent_days) | set(sessions)
                    if day <= cutoff
                }
            )
            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                       verified_rows=NULL,inserted_rows=0,updated_rows=0,
                       quality_status=NULL,error_code='DERIVED_RESULT_CLEARED',
                       error_message='上游R04依赖已清理，后继D2及下游投影失效；需重新生成。',
                       deleted_rows=0,
                       updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
                   WHERE p.target_session=ANY(%s)
                     AND p.business_table=ANY(%s)
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND (%s::uuid IS NULL OR p.job_id<>%s)
                   RETURNING job_id, business_table""",
                (
                    r04_progress_days,
                    r04_progress_tables,
                    current_job_id,
                    current_job_id,
                ),
            )
            r04_cascade_inv_rows.extend(cursor.fetchall())

        r05_progress_tables = (
            "stock.formal_focus_episode_day_facts",
            "stock.formal_cohort_evaluations",
            "stock.formal_cohort_event_subrows",
            "stock.formal_research_observations",
            "stock.formal_forward_benchmark_members",
            "stock.formal_forward_target_outcomes",
            "stock.formal_forward_benchmarks",
            "stock.formal_m5_matched_controls",
            "stock.formal_m5_control_outcomes",
            "stock.formal_structure_first_events",
        )
        r05_upstream_clear_modules = {
            "D0",
            "D1",
            "D0_D1",
            "STATIC_RESEARCH",
            "FOCUS_FORMAL",
            "FOCUS_RESEARCH_CONTEXT",
            "D2_LIFECYCLE",
            "CROSS_SECTION",
            "CORE_PROFILE",
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_LOO",
            "R03_SECTOR_ROTATION",
            "TDX_SECTOR_MEMBERS",
        }
        r03_market_only_sessions = (
            set(r03_plan.get("market_sessions") or ())
            - set(sessions)
            - set(r03_plan.get("sector_sessions") or ())
            - r05_dependent_sessions
        )
        r05_invalidated_sessions = sorted(
            {
                day
                for day in (set(invalidated_sessions) | r03_planned_sessions)
                - r03_market_only_sessions
                if type(day) is date and day <= cutoff
            }
        )
        r05_invalidated_progress_rows: list[tuple[Any, str]] = []
        r05_deleted_fact_counts: dict[str, int] = {}
        if module_code in r05_upstream_clear_modules and r05_invalidated_sessions:
            cursor.execute(
                """SELECT count(*) FROM stock.data_job_progress p
                   WHERE p.target_session=ANY(%s::date[])
                     AND p.business_table=ANY(%s::text[])
                     AND p.status='RUNNING'
                     AND (%s::uuid IS NULL OR p.job_id<>%s)""",
                (
                    r05_invalidated_sessions,
                    list(r05_progress_tables),
                    current_job_id,
                    current_job_id,
                ),
            )
            if int(cursor.fetchone()[0] or 0):
                raise DataJobPgError(
                    "DATA_JOB_CLEANUP_BUSY",
                    "R05失效会话存在正在运行的正式研究单元；未删除R05事实",
                )

            for target_session in reversed(r05_invalidated_sessions):
                cursor.execute(
                    """SELECT id FROM stock.formal_cohort_evaluations
                       WHERE target_session=%s ORDER BY id""",
                    (target_session,),
                )
                evaluation_ids = [int(row[0]) for row in cursor.fetchall()]
                cursor.execute(
                    """SELECT id FROM stock.formal_research_observations
                       WHERE t0_session=%s ORDER BY id""",
                    (target_session,),
                )
                observation_ids = [int(row[0]) for row in cursor.fetchall()]

                observation_scoped_deletes = (
                    (
                        "stock.formal_structure_first_events",
                        "DELETE FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                    ),
                    (
                        "stock.formal_m5_control_outcomes",
                        "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                    ),
                    (
                        "stock.formal_m5_matched_controls",
                        "DELETE FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
                    ),
                    (
                        "stock.formal_forward_target_outcomes",
                        "DELETE FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                    ),
                )
                if observation_ids:
                    for table, query in observation_scoped_deletes:
                        cursor.execute(query, (observation_ids,))
                        count = cursor.rowcount
                        record_r05_delete(table, target_session, count)
                        r05_deleted_fact_counts[table] = (
                            r05_deleted_fact_counts.get(table, 0) + count
                        )

                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmarks
                       WHERE t0_session=%s AND target_key LIKE 'OBS:%%'""",
                    (target_session,),
                )
                count = cursor.rowcount
                record_r05_delete(
                    "stock.formal_forward_benchmarks", target_session, count
                )
                r05_deleted_fact_counts["stock.formal_forward_benchmarks"] = (
                    r05_deleted_fact_counts.get("stock.formal_forward_benchmarks", 0)
                    + count
                )

                for table, query in (
                    (
                        "stock.formal_forward_benchmark_members",
                        "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
                    ),
                    (
                        "stock.formal_focus_episode_day_facts",
                        "DELETE FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
                    ),
                ):
                    cursor.execute(query, (target_session,))
                    count = cursor.rowcount
                    record_r05_delete(table, target_session, count)
                    r05_deleted_fact_counts[table] = (
                        r05_deleted_fact_counts.get(table, 0) + count
                    )

                if observation_ids:
                    cursor.execute(
                        """DELETE FROM stock.formal_research_observations
                           WHERE id=ANY(%s::bigint[])""",
                        (observation_ids,),
                    )
                    count = cursor.rowcount
                    record_r05_delete(
                        "stock.formal_research_observations",
                        target_session,
                        count,
                    )
                    r05_deleted_fact_counts["stock.formal_research_observations"] = (
                        r05_deleted_fact_counts.get(
                            "stock.formal_research_observations", 0
                        )
                        + count
                    )

                if evaluation_ids:
                    cursor.execute(
                        """DELETE FROM stock.formal_cohort_event_subrows
                           WHERE evaluation_id=ANY(%s::bigint[])""",
                        (evaluation_ids,),
                    )
                    count = cursor.rowcount
                    record_r05_delete(
                        "stock.formal_cohort_event_subrows", target_session, count
                    )
                    r05_deleted_fact_counts["stock.formal_cohort_event_subrows"] = (
                        r05_deleted_fact_counts.get(
                            "stock.formal_cohort_event_subrows", 0
                        )
                        + count
                    )
                    cursor.execute(
                        """DELETE FROM stock.formal_cohort_evaluations
                           WHERE id=ANY(%s::bigint[])
                           RETURNING rule_id, entity_type, entity_id""",
                        (evaluation_ids,),
                    )
                    deleted_up_eval_rows = cursor.fetchall()
                    count = len(deleted_up_eval_rows)
                    record_r05_delete(
                        "stock.formal_cohort_evaluations", target_session, count
                    )
                    r05_deleted_fact_counts["stock.formal_cohort_evaluations"] = (
                        r05_deleted_fact_counts.get(
                            "stock.formal_cohort_evaluations", 0
                        )
                        + count
                    )
                    deleted_up_stock_pairs = [
                        (str(row[0]), str(row[2]))
                        for row in deleted_up_eval_rows
                        if str(row[1]) == "STOCK"
                    ]
                    if deleted_up_stock_pairs:
                        from stock_a.storage.postgres.formal_cohort import (
                            invalidate_prior_m5_clean_outcomes_in_cursor,
                        )

                        prior_clean_deleted = (
                            invalidate_prior_m5_clean_outcomes_in_cursor(
                                cursor,
                                changed_session=target_session,
                                rule_entity_pairs=deleted_up_stock_pairs,
                            )
                        )
                        for prior_t0, deleted_cnt in prior_clean_deleted.items():
                            record_r05_delete(
                                "stock.formal_m5_control_outcomes",
                                prior_t0,
                                deleted_cnt,
                            )
                            r05_deleted_fact_counts[
                                "stock.formal_m5_control_outcomes"
                            ] = (
                                r05_deleted_fact_counts.get(
                                    "stock.formal_m5_control_outcomes", 0
                                )
                                + deleted_cnt
                            )

            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                       verified_rows=NULL,inserted_rows=0,updated_rows=0,
                       quality_status=NULL,error_code='UPSTREAM_SOURCE_CLEARED',
                       error_message='R05依赖输入已清理；对应T0派生结果已定向失效，需重新生成。',
                       deleted_rows=0,updated_at=clock_timestamp(),
                       completed_at=NULL,verified_at=NULL
                   WHERE p.target_session=ANY(%s::date[])
                     AND p.business_table=ANY(%s::text[])
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND (%s::uuid IS NULL OR p.job_id<>%s)
                   RETURNING job_id,business_table""",
                (
                    r05_invalidated_sessions,
                    list(r05_progress_tables),
                    current_job_id,
                    current_job_id,
                ),
            )
            r05_invalidated_progress_rows.extend(cursor.fetchall())

        r05_cascade_changed = bool(
            any(count > 0 for count in r05_deleted_fact_counts.values())
            or r05_invalidated_progress_rows
        )
        if r05_invalidated_sessions and module_code in r05_upstream_clear_modules:
            invalidated_tables = list(
                dict.fromkeys([*invalidated_tables, *r05_progress_tables])
            )
            downstream_invalidated_tables = list(
                dict.fromkeys([*downstream_invalidated_tables, *r05_progress_tables])
            )
            downstream_existing_fact_counts.update(
                {
                    table: count
                    for table, count in r05_deleted_fact_counts.items()
                    if count > 0
                }
            )
            downstream_subsequent_sessions = sorted(
                set(downstream_subsequent_sessions)
                | {
                    day.isoformat()
                    for day in r05_invalidated_sessions
                    if day not in set(sessions)
                }
            )

        invalidated_rows: list[tuple[Any, str]] = [
            *r04_cascade_inv_rows,
            *r05_invalidated_progress_rows,
        ]
        if invalidated_sessions and cleanup_count_tables and not scoped_cohort_clear:
            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status='NOT_COMPUTED',completed_units=0,expected_rows=NULL,
                       verified_rows=NULL,inserted_rows=0,updated_rows=0,
                       quality_status=NULL,error_code='DERIVED_RESULT_CLEARED',
                       error_message='对应派生结果或其依赖的上游横截面/前态已清理；需按依赖重新生成。',
                       deleted_rows=0,
                       updated_at=clock_timestamp(),completed_at=NULL,verified_at=NULL
                   WHERE p.target_session=ANY(%s)
                     AND p.business_table=ANY(%s)
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND (%s::uuid IS NULL OR p.job_id<>%s)
                   RETURNING job_id, business_table""",
                (
                    invalidated_sessions,
                    list(cleanup_count_tables),
                    current_job_id,
                    current_job_id,
                ),
            )
            invalidated_rows.extend(cursor.fetchall())
        invalidated_rows.extend(r03_inv_rows)
        invalidated_job_ids = {row[0] for row in invalidated_rows}
        downstream_invalidated_progress_count = sum(
            1 for row in invalidated_rows if row[1] in downstream_invalidated_tables
        )
        for invalidated_job_id in invalidated_job_ids:
            cursor.execute(
                """UPDATE stock.data_jobs j
                   SET status='INCOMPLETE',
                       completed_units=(
                           SELECT count(*) FROM stock.data_job_progress p
                           WHERE p.job_id=j.job_id
                             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                              'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                       ),
                       last_error_code='DERIVED_RESULT_CLEARED',
                       last_error_message='部分派生结果已清理，旧任务完成状态失效。',
                       updated_at=clock_timestamp(),completed_at=clock_timestamp()
                   WHERE job_id=%s AND status IN ('COMPLETED','NO_CHANGE')""",
                (invalidated_job_id,),
            )

        result = {
            **preview,
            "status": "CLEARED"
            if preview["affected_rows"] or r05_cascade_changed
            else "NO_CHANGE",
            "deleted_rows_by_table": deleted_rows,
            "deleted_rows_by_session": deleted_by_session,
            "deleted_rows_by_rule_session": deleted_by_rule_session,
            "downstream_invalidated_tables": downstream_invalidated_tables,
            "downstream_invalidated_progress_count": downstream_invalidated_progress_count,
            "downstream_existing_fact_counts": downstream_existing_fact_counts,
            "downstream_subsequent_sessions": downstream_subsequent_sessions,
            "r05_invalidated_sessions": [
                day.isoformat() for day in r05_invalidated_sessions
            ]
            if module_code in r05_upstream_clear_modules
            else [],
            "invalidated_progress_units": len(invalidated_rows),
            "database_write_attempted": True,
            "source_io_attempted": False,
        }
    clear_raw_coverage_caches()
    from stock_a.application import pg_price_profiles

    pg_price_profiles.clear_profile_snapshots_cache()
    return result


def _job_row(cursor: Any, job_id: UUID) -> dict[str, Any] | None:
    cursor.execute(
        """SELECT job_id,request_key,mode,initialization_mode,daily_mode,
                  profile_history_session_count,reset_preview_fingerprint,
                  target_session,research_cutoff,
                  history_session_count,d0_output_session_count,d1_output_session_count,
                  operation,selected_modules,module_output_session_counts,
                  source_version_fingerprint,
                  calendar_id,calendar_revision,status,planned_units,completed_units,
                  source_capture_id,created_at,started_at,updated_at,completed_at,
                  last_error_code,last_error_message
           FROM stock.data_jobs WHERE job_id=%s""",
        (job_id,),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    names = [column.name for column in cursor.description]
    result = dict(zip(names, row, strict=True))
    selected_modules = result.get("selected_modules")
    if (
        result.get("mode") == "INITIALIZE"
        and result.get("initialization_mode") == "RESET_ALL_BUSINESS_FACTS"
        and isinstance(selected_modules, (list, tuple))
        and set(selected_modules) == {"BAOSTOCK", "TDX_SECTOR_MEMBERS"}
        and len(selected_modules) == 2
    ):
        result["selected_modules"] = [
            "BAOSTOCK_PRICES",
            "TDX_SECTOR_MEMBERS",
        ]
    return result


def _progress_rows(cursor: Any, job_id: UUID) -> list[dict[str, Any]]:
    cursor.execute(
        """SELECT stage_order,stage_code,target_session,business_table,planned_units,
                  completed_units,expected_rows,verified_rows,inserted_rows,updated_rows,
                  source_capture_id,
                  profile_revision,producer_version,profile_history_session_count,
                  d1_history_session_count,calendar_revision,
                  industry_snapshot_id,concept_snapshot_id,deleted_rows,
                  status,quality_status,error_code,error_message,attempt_count,
                  started_at,updated_at,completed_at,verified_at
           FROM stock.data_job_progress
           WHERE job_id=%s
           ORDER BY stage_order,target_session,business_table""",
        (job_id,),
    )
    names = [column.name for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def read_job(
    config: Mapping[str, Any],
    *,
    job_id: UUID | None = None,
    mode: str | None = None,
    include_progress: bool = True,
) -> dict[str, Any] | None:
    """从唯一PG只读读取一项任务及其真实阶段/表进度。"""
    if mode is not None and mode not in {"INITIALIZE", "MANUAL_DAILY"}:
        raise DataJobPgError(
            "DATA_JOB_MODE_INVALID", "任务模式筛选须为INITIALIZE或MANUAL_DAILY"
        )
    with source_raw._transaction(config, write=False) as (_connection, cursor, _scope):
        if job_id is None:
            if mode is not None:
                cursor.execute(
                    """SELECT job_id FROM stock.data_jobs
                       WHERE mode=%s
                       ORDER BY created_at DESC,job_id DESC LIMIT 1""",
                    (mode,),
                )
            else:
                cursor.execute(
                    """SELECT job_id FROM stock.data_jobs
                       ORDER BY created_at DESC,job_id DESC LIMIT 1"""
                )
            row = cursor.fetchone()
            if row is None:
                return None
            job_id = row[0]
        task = _job_row(cursor, job_id)
        if task is None:
            return None
        if include_progress:
            task["progress"] = _progress_rows(cursor, job_id)
        else:
            task["progress"] = []
    return task


def read_running_job(config: Mapping[str, Any]) -> dict[str, Any] | None:
    """从唯一PG只读读取当前全局运行中任务摘要。"""
    with source_raw._transaction(config, write=False) as (_connection, cursor, _scope):
        cursor.execute(
            """SELECT job_id FROM stock.data_jobs
               WHERE status='RUNNING'
               ORDER BY created_at DESC,job_id DESC LIMIT 1"""
        )
        row = cursor.fetchone()
        if row is None:
            return None
        return _job_row(cursor, row[0])


def read_progress_unit(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
) -> dict[str, Any] | None:
    with source_raw._transaction(config, write=False) as (_connection, cursor, _scope):
        cursor.execute(
            """SELECT status,verified_rows,expected_rows,inserted_rows,updated_rows,
                      deleted_rows,source_capture_id,profile_revision,producer_version,
                      profile_history_session_count,d1_history_session_count,
                      calendar_revision,industry_snapshot_id,concept_snapshot_id,
                      rule_ids,followup_target_sessions,
                      verified_at,error_code,error_message
               FROM stock.data_job_progress
               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                 AND business_table=%s""",
            (job_id, stage_code, target_session, business_table),
        )
        row = cursor.fetchone()
        if row is None:
            return None
        names = [column.name for column in cursor.description]
        return dict(zip(names, row, strict=True))


def read_recent_jobs(
    config: Mapping[str, Any], *, limit: int = 8, mode: str | None = None
) -> list[dict[str, Any]]:
    if type(limit) is not int or not 1 <= limit <= 20:
        raise DataJobPgError("DATA_JOB_PAGE_INVALID", "最近任务读取范围须为1至20")
    if mode is not None and mode not in {"INITIALIZE", "MANUAL_DAILY"}:
        raise DataJobPgError(
            "DATA_JOB_MODE_INVALID", "任务模式筛选须为INITIALIZE或MANUAL_DAILY"
        )
    with source_raw._transaction(config, write=False) as (_connection, cursor, _scope):
        if mode is not None:
            cursor.execute(
                """SELECT job_id,request_key,mode,initialization_mode,daily_mode,
                          profile_history_session_count,reset_preview_fingerprint,
                          target_session,research_cutoff,
                          history_session_count,d0_output_session_count,d1_output_session_count,
                          operation,selected_modules,module_output_session_counts,
                          source_version_fingerprint,
                          calendar_id,calendar_revision,status,planned_units,completed_units,
                          source_capture_id,created_at,started_at,updated_at,completed_at,
                          last_error_code,last_error_message
                   FROM stock.data_jobs
                   WHERE mode=%s
                   ORDER BY created_at DESC,job_id DESC LIMIT %s""",
                (mode, limit),
            )
        else:
            cursor.execute(
                """SELECT job_id,request_key,mode,initialization_mode,daily_mode,
                          profile_history_session_count,reset_preview_fingerprint,
                          target_session,research_cutoff,
                          history_session_count,d0_output_session_count,d1_output_session_count,
                          operation,selected_modules,module_output_session_counts,
                          source_version_fingerprint,
                          calendar_id,calendar_revision,status,planned_units,completed_units,
                          source_capture_id,created_at,started_at,updated_at,completed_at,
                          last_error_code,last_error_message
                   FROM stock.data_jobs
                   ORDER BY created_at DESC,job_id DESC LIMIT %s""",
                (limit,),
            )
        names = [column.name for column in cursor.description]
        rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    for row in rows:
        selected_modules = row.get("selected_modules")
        if (
            row.get("mode") == "INITIALIZE"
            and row.get("initialization_mode") == "RESET_ALL_BUSINESS_FACTS"
            and isinstance(selected_modules, (list, tuple))
            and set(selected_modules) == {"BAOSTOCK", "TDX_SECTOR_MEMBERS"}
            and len(selected_modules) == 2
        ):
            row["selected_modules"] = [
                "BAOSTOCK_PRICES",
                "TDX_SECTOR_MEMBERS",
            ]
    return rows


def check_d2_lifecycle_day_completion_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
    allow_fact_only_when_no_progress: bool = False,
) -> dict[str, Any]:
    """有界单日只读核对D2生命周期及PB/CONT四场景真实完成状态（与FILL水位线同口径）。"""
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


def _populate_formal_t0_m5_candidates_in_cursor(
    cursor: Any,
    oracle: dict[str, Any],
    *,
    target_session: date,
) -> dict[str, Any]:
    """按需为 T0 成员输入补齐 M5 候选评价映射（按 symbol 复用指标与快速分数转换，语义 100% 等价）。"""
    if oracle.get("_m5_loaded", True):
        return oracle
    from stock_a.storage.postgres.formal_cohort import FORMAL_STOCK_RULES

    raw_eval_rows = oracle.get("_raw_eval_rows") or ()
    seed_by_symbol = oracle.get("_seed_by_symbol") or {}
    entity_by_symbol = oracle["entity_by_symbol"]
    t0_price_info = oracle["tdx_t0_price_info"]
    verified_industry_by_entity = oracle["verified_industry_by_entity"]
    industry_quality_by_entity = oracle["industry_quality_by_entity"]
    universe_sets_complete = bool(oracle["universe_complete"])
    upstream_progress_complete = bool(oracle.get("upstream_progress_complete"))

    cursor.execute(
        """SELECT source_symbol,pos60_exact_numerator,pos60_exact_denominator,
                  pos60_quality,liquidity_mean20_exact_numerator,
                  liquidity_mean20_exact_denominator,liquidity_mean20_quality
           FROM stock.source_symbol_price_profiles
           WHERE target_session=%s""",
        (target_session,),
    )
    prof_by_symbol = {str(r[0]): r[1:] for r in cursor.fetchall()}
    cursor.execute(
        """SELECT source_symbol,rps20_exact,rps20_quality
           FROM stock.source_cross_section_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    cs_by_symbol = {str(r[0]): r[1:] for r in cursor.fetchall()}

    # 按 symbol 预先转换 1 次 (pos60, amt20, rps20, parse_ok)，避免 5 条规则重复构造 Fraction
    sym_metrics_cache: dict[
        str,
        tuple[Fraction | None, Fraction | None, Fraction | None, bool, str, str, str],
    ] = {}
    m5_eval_by_rule_entity: dict[tuple[str, str], dict[str, Any]] = {}
    m5_eval_inputs_complete = bool(FORMAL_STOCK_RULES)
    expected_m5_eval_keys: set[tuple[str, str]] = set()

    for (
        rule_id,
        entity_id,
        source_symbol,
        board,
        is_st,
        universe_status,
        rule_state,
    ) in raw_eval_rows:
        if not source_symbol or universe_status != "ELIGIBLE":
            continue
        rule_id_s = str(rule_id)
        entity_id_s = str(entity_id)
        symbol = str(source_symbol)
        expected_m5_eval_keys.add((rule_id_s, entity_id_s))
        if entity_by_symbol.get(symbol) != entity_id_s:
            m5_eval_inputs_complete = False
            continue
        key = (rule_id_s, entity_id_s)
        if key in m5_eval_by_rule_entity:
            m5_eval_inputs_complete = False
            m5_eval_by_rule_entity.pop(key, None)
            continue
        metrics = sym_metrics_cache.get(symbol)
        if metrics is None:
            prof = prof_by_symbol.get(symbol, (None, None, None, None, None, None))
            cs = cs_by_symbol.get(symbol, (None, None))
            pos_num, pos_den, pos_quality, amt_num, amt_den, amt_quality = prof
            rps_value, rps_quality = cs
            parse_ok = True
            pos60: Fraction | None = None
            amt20: Fraction | None = None
            rps20: Fraction | None = None
            if (
                pos_quality == "OBSERVED"
                and pos_num is not None
                and pos_den is not None
            ):
                pos60 = _fast_fraction_pair(pos_num, pos_den)
                if pos60 is None:
                    parse_ok = False
            if (
                parse_ok
                and amt_quality == "OBSERVED"
                and amt_num is not None
                and amt_den is not None
            ):
                amt20 = _fast_fraction_pair(amt_num, amt_den)
                if amt20 is None:
                    parse_ok = False
            if parse_ok and rps_quality == "OBSERVED" and rps_value is not None:
                rps20 = _fast_fraction_from_scalar(rps_value)
                if rps20 is None:
                    parse_ok = False
            if not parse_ok:
                pos60 = amt20 = rps20 = None
            metrics = (
                pos60,
                amt20,
                rps20,
                parse_ok,
                str(pos_quality or "UNKNOWN"),
                str(amt_quality or "UNKNOWN"),
                str(rps_quality or "UNKNOWN"),
            )
            sym_metrics_cache[symbol] = metrics
        pos60, amt20, rps20, parse_ok, pos_q_s, amt_q_s, rps_q_s = metrics
        if not parse_ok:
            m5_eval_inputs_complete = False
        safety_state = seed_by_symbol.get(symbol)
        price_info = t0_price_info.get(symbol, {})
        m5_eval_by_rule_entity[key] = {
            "entity_id": entity_id_s,
            "source_symbol": symbol,
            "rule_state": str(rule_state),
            "safety_gate_passed": True
            if safety_state == "TRUE"
            else False
            if safety_state == "FALSE"
            else None,
            "board_type": str(board) if board is not None else None,
            "board_quality": "OBSERVED" if board is not None else "UNKNOWN",
            "is_st": is_st,
            "is_st_quality": "OBSERVED" if is_st is not None else "UNKNOWN",
            "industry_id": verified_industry_by_entity.get(entity_id_s),
            "industry_quality": industry_quality_by_entity.get(entity_id_s, "UNKNOWN"),
            "p0": price_info.get("p0")
            if price_info.get("quality") == "OBSERVED"
            else None,
            "p0_quality": str(price_info.get("quality") or "UNKNOWN"),
            "rps20": rps20,
            "rps20_quality": rps_q_s,
            "pos60": pos60,
            "pos60_quality": pos_q_s,
            "amt20": amt20,
            "amt20_quality": amt_q_s,
            "safety_quality": "OBSERVED"
            if safety_state in {"TRUE", "FALSE"}
            else "UNKNOWN",
        }
    if (
        not universe_sets_complete
        or not upstream_progress_complete
        or set(m5_eval_by_rule_entity) != expected_m5_eval_keys
    ):
        m5_eval_inputs_complete = False

    oracle["m5_evaluation_candidates"] = m5_eval_by_rule_entity
    oracle["m5_inputs_complete"] = m5_eval_inputs_complete
    oracle["_m5_loaded"] = True
    return oracle


def _formal_t0_forward_member_inputs_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    cutoff: date,
    enforce_pit_clock: bool = False,
    tdx_only_fast_path: bool = False,
    include_m5_candidates: bool = True,
    tdx_snapshot_cache: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """从已存T0总体、Seed、QFQ与有效成员事实独立重建可证明的固定成员键。"""
    from fractions import Fraction

    from stock_a.domain.formal_forward_benchmarks import (
        evaluate_market_benchmark_eligibility,
    )
    from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS
    from stock_a.storage.postgres.formal_cohort import FORMAL_STOCK_RULES
    from stock_a.storage.postgres.tdx_sector_members import (
        read_legal_t0_tdx_snapshots_in_cursor,
    )

    complete_progress_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
    legal_t0_snaps = read_legal_t0_tdx_snapshots_in_cursor(
        cursor,
        t0_session=target_session,
        research_cutoff=cutoff,
    )
    snapshot_ids_by_kind = legal_t0_snaps["snapshot_ids_by_pit"][
        bool(enforce_pit_clock)
    ]
    snapshot_meta_by_id = legal_t0_snaps["snapshot_meta_by_id"]

    if tdx_only_fast_path:
        # 当该 T0 仅有板块观察（无 STOCK/MARKET 需求）且已证全库无合法 T0 TDX 快照时，
        # 跳过全市场股票评价与日线扫描，仅按同口径核实 TDX 非 PIT 状态。
        if not snapshot_ids_by_kind["INDUSTRY"] and not snapshot_ids_by_kind["CONCEPT"]:
            np_prog: dict[str, tuple[Any, ...] | None] = {}
            for b_tbl in (
                "stock.tdx_sector_source_snapshots",
                "stock.tdx_sector_catalog",
                "stock.tdx_sector_members",
            ):
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                              p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                         AND p.business_table=%s
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE')
                         AND p.completed_at IS NOT NULL
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows IS NOT NULL
                         AND p.expected_rows=p.verified_rows
                         AND p.quality_status='COMPLETE_NON_PIT_CURRENT_MEMBERSHIP'
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, cutoff, b_tbl),
                )
                np_prog[b_tbl] = cursor.fetchone()
            np_rows = list(np_prog.values())
            if (
                all(r is not None for r in np_rows)
                and len({(int(r[0]), int(r[1])) for r in np_rows}) == 1
            ):
                np_ind_id, np_con_id = int(np_rows[0][0]), int(np_rows[0][1])
                np_arr = [np_ind_id, np_con_id]
                cursor.execute(
                    """SELECT snapshot_id,source_kind,clock_quality
                       FROM stock.tdx_sector_source_snapshots
                       WHERE snapshot_id=ANY(%s::bigint[])""",
                    (np_arr,),
                )
                np_meta = {int(r[0]): (str(r[1]), str(r[2])) for r in cursor.fetchall()}
                if np_ind_id != np_con_id and np_meta == {
                    np_ind_id: ("TDX_TDXHY_CFG", "UNKNOWN"),
                    np_con_id: ("TDX_INFOHARBOR_BLOCK_DAT", "UNKNOWN"),
                }:
                    fast_counts_ok = True
                    for b_tbl, b_q in (
                        (
                            "stock.tdx_sector_source_snapshots",
                            "SELECT count(*) FROM stock.tdx_sector_source_snapshots WHERE snapshot_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.tdx_sector_catalog",
                            "SELECT count(*) FROM stock.tdx_sector_catalog WHERE snapshot_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.tdx_sector_members",
                            "SELECT count(*) FROM stock.tdx_sector_members m JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id WHERE c.snapshot_id=ANY(%s::bigint[])",
                        ),
                    ):
                        cursor.execute(b_q, (np_arr,))
                        act_c = int(cursor.fetchone()[0] or 0)
                        pr = np_prog[b_tbl]
                        if int(pr[3]) != act_c or int(pr[4]) != act_c:
                            fast_counts_ok = False
                            break
                    if fast_counts_ok:
                        return {
                            "universe_complete": False,
                            "entity_by_symbol": {},
                            "tdx_t0_price_info": {},
                            "market_members": None,
                            "tdx_members_by_board": {},
                            "tdx_board_unavailable_reason": {},
                            "tdx_non_pit_only_confirmed": True,
                            "industry_snapshot_present": False,
                            "verified_industry_by_entity": {},
                            "industry_quality_by_entity": {},
                            "m5_evaluation_candidates": {},
                            "m5_inputs_complete": False,
                        }

    def _completed_progress_matches(
        *, stage_code: str, business_table: str, actual_count: int
    ) -> bool:
        cursor.execute(
            """SELECT p.status,p.expected_rows,p.verified_rows,p.quality_status,
                      p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s AND p.stage_code=%s
                 AND p.business_table=%s
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (target_session, stage_code, business_table),
        )
        progress = cursor.fetchone()
        return bool(
            progress is not None
            and str(progress[0]) in complete_progress_states
            and progress[1] is not None
            and progress[2] is not None
            and progress[3]
            and int(progress[1]) == actual_count
            and int(progress[2]) == actual_count
        )

    upstream_progress_complete = True
    for stage_code, business_table, count_sql in (
        (
            "CORE_PROFILE",
            "stock.source_symbol_price_profiles",
            "SELECT count(*) FROM stock.source_symbol_price_profiles WHERE target_session=%s",
        ),
        (
            "CROSS_SECTION",
            "stock.source_cross_section_day_facts",
            "SELECT count(*) FROM stock.source_cross_section_day_facts WHERE target_session=%s",
        ),
    ):
        cursor.execute(count_sql, (target_session,))
        actual_count = int(cursor.fetchone()[0] or 0)
        upstream_progress_complete = upstream_progress_complete and (
            _completed_progress_matches(
                stage_code=stage_code,
                business_table=business_table,
                actual_count=actual_count,
            )
        )
    cursor.execute(
        """SELECT count(*) FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    seed_total_count = int(cursor.fetchone()[0] or 0)
    cursor.execute(
        """SELECT count(*) FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s
             AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'""",
        (target_session,),
    )
    seed_r2_count = int(cursor.fetchone()[0] or 0)
    upstream_progress_complete = upstream_progress_complete and (
        seed_total_count == seed_r2_count
        and _completed_progress_matches(
            stage_code="STATIC_RESEARCH",
            business_table="stock.source_pool_seed_day_facts",
            actual_count=seed_total_count,
        )
    )

    stock_rules_set = set(FORMAL_STOCK_RULES)
    cursor.execute(
        """SELECT rule_id,entity_id,source_symbol,board_kind,is_st,
                  universe_status,state,entity_type
           FROM stock.formal_cohort_evaluations
           WHERE target_session=%s""",
        (target_session,),
    )
    raw_eval_rows = [
        row[:7]
        for row in cursor.fetchall()
        if row[7] == "STOCK" and row[0] in stock_rules_set
    ]
    raw_eval_rows.sort(key=lambda r: (str(r[0]), str(r[1])))
    evaluation_rows = [(row[0], row[1], row[2], row[5]) for row in raw_eval_rows]
    cursor.execute(
        """SELECT source_symbol,safety_state
           FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s
             AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'""",
        (target_session,),
    )
    seed_rows_raw = cursor.fetchall()
    seed_by_symbol: dict[str, Any] = {}
    safety_values: dict[str, set[str]] = {}
    for sym_r, saf_r in seed_rows_raw:
        sym_s = str(sym_r)
        seed_by_symbol[sym_s] = saf_r
        safety_values.setdefault(sym_s, set()).add(str(saf_r))
    safety_by_symbol = {
        symbol: next(iter(values)) if len(values) == 1 else "UNKNOWN"
        for symbol, values in safety_values.items()
    }
    entity_ids_by_symbol: dict[str, set[str]] = {}
    universe_status_by_symbol: dict[str, set[str]] = {}
    symbols_by_rule: dict[str, set[str]] = {}
    for rule_id, entity_id, source_symbol, universe_status in evaluation_rows:
        if not source_symbol:
            continue
        symbol = str(source_symbol)
        entity_ids_by_symbol.setdefault(symbol, set()).add(str(entity_id))
        universe_status_by_symbol.setdefault(symbol, set()).add(str(universe_status))
        if universe_status == "ELIGIBLE":
            symbols_by_rule.setdefault(str(rule_id), set()).add(symbol)
    entity_by_symbol: dict[str, str] = {}
    for symbol, identities in entity_ids_by_symbol.items():
        if (
            len(identities) == 1
            and next(iter(identities))
            and not next(iter(identities)).startswith("UNMAPPED:")
            and len(universe_status_by_symbol.get(symbol, ())) == 1
            and next(iter(universe_status_by_symbol.get(symbol, ())))
            in {"ELIGIBLE", "EXCLUDED"}
        ):
            entity_by_symbol[symbol] = next(iter(identities))
    entity_to_symbols: dict[str, set[str]] = {}
    for symbol, entity_id in entity_by_symbol.items():
        entity_to_symbols.setdefault(entity_id, set()).add(symbol)
    for symbols in entity_to_symbols.values():
        if len(symbols) > 1:
            for symbol in symbols:
                entity_by_symbol.pop(symbol, None)
    universe_sets_complete = (
        bool(FORMAL_STOCK_RULES)
        and set(symbols_by_rule) >= set(FORMAL_STOCK_RULES)
        and all(
            symbols_by_rule.get(rule, set())
            == symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
            for rule in FORMAL_STOCK_RULES
        )
        and not any(
            "UNMAPPED_UNKNOWN" in statuses
            for statuses in universe_status_by_symbol.values()
        )
        and all(
            symbol in entity_by_symbol
            for symbol in symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
        )
    )
    if any(
        symbol not in entity_by_symbol
        for symbol in symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
    ):
        universe_sets_complete = False

    cursor.execute(
        """SELECT source_symbol,qfq_close,qfq_price_quality,qfq_bar_status,
                  qfq_source_capture_id,qfq_adjustflag,qfq_tradestatus_value,
                  qfq_tradestatus_quality,raw_tradestatus_value,raw_tradestatus_quality
           FROM stock.source_raw_daily
           WHERE session_date=%s
           ORDER BY source_symbol,qfq_source_capture_id""",
        (target_session,),
    )
    raw_rows: dict[str, list[tuple[Any, ...]]] = {}
    capture_ids: set[int] = set()
    for row in cursor.fetchall():
        raw_rows.setdefault(str(row[0]), []).append(row)
        if type(row[4]) is int and row[4] > 0:
            capture_ids.add(int(row[4]))

    cursor.execute(
        """SELECT source_capture_id,source_symbol,trade_status
           FROM stock.source_baostock_session_directory
           WHERE session_date=%s
           ORDER BY source_capture_id,source_symbol""",
        (target_session,),
    )
    directory_rows = cursor.fetchall()
    for capture_id, _symbol, _status in directory_rows:
        if type(capture_id) is int and capture_id > 0:
            capture_ids.add(int(capture_id))
    capture_by_id: dict[int, dict[str, Any]] = {}
    if capture_ids:
        cursor.execute(
            """SELECT capture_id,provider,range_start_session,range_end_session,
                      price_coordinates,unit_contract_version
               FROM stock.source_captures
               WHERE capture_id=ANY(%s::bigint[]) AND range_end_session<=%s""",
            (sorted(capture_ids), cutoff),
        )
        capture_by_id = {
            int(row[0]): {
                "provider": row[1],
                "range_start_session": row[2],
                "range_end_session": row[3],
                "price_coordinates": set(row[4] or ()),
                "unit_contract_version": row[5],
            }
            for row in cursor.fetchall()
        }
    trade_statuses: dict[str, set[str]] = {}
    for capture_id, symbol, status in directory_rows:
        capture = capture_by_id.get(capture_id) if type(capture_id) is int else None
        if (
            capture is None
            or capture["provider"] != "BAOSTOCK"
            or capture["range_start_session"] is None
            or capture["range_start_session"] > target_session
            or capture["range_end_session"] < target_session
        ):
            continue
        trade_statuses.setdefault(str(symbol), set()).add(str(status))

    def _actual_qfq_point(row: tuple[Any, ...], symbol: str) -> Fraction | None:
        (
            _symbol,
            close_raw,
            close_quality,
            bar_status,
            capture_id,
            adjustflag,
            qfq_trade,
            qfq_trade_quality,
            raw_trade,
            raw_trade_quality,
        ) = row
        if (
            close_quality != "OBSERVED"
            or bar_status != "TARGET_PRESENT"
            or str(adjustflag) != "2"
            or type(capture_id) is not int
        ):
            return None
        capture = capture_by_id.get(capture_id)
        if (
            capture is None
            or capture["provider"] != "BAOSTOCK"
            or capture["range_start_session"] is None
            or capture["range_start_session"] > target_session
            or capture["range_end_session"] < target_session
            or "FORWARD_ADJUSTED" not in capture["price_coordinates"]
            or not capture["unit_contract_version"]
        ):
            return None
        statuses = trade_statuses.get(symbol, set())
        if len(statuses) > 1 or (statuses and statuses != {"TRADING"}):
            return None
        has_trading_evidence = statuses == {"TRADING"}
        if qfq_trade_quality == "OBSERVED":
            if str(qfq_trade) != "1":
                return None
            has_trading_evidence = True
        if raw_trade_quality == "OBSERVED":
            if str(raw_trade) != "1":
                return None
            has_trading_evidence = True
        if not has_trading_evidence or close_raw is None:
            return None
        close = _fast_fraction_from_scalar(close_raw)
        return close if close is not None and close > 0 else None

    t0_price_info: dict[str, dict[str, Any]] = {}
    for symbol, rows in raw_rows.items():
        candidates: list[tuple[Fraction, int, str]] = []
        for row in rows:
            point = _actual_qfq_point(row, symbol)
            if point is not None:
                capture_id = int(row[4])
                capture = capture_by_id[capture_id]
                candidates.append(
                    (point, capture_id, str(capture["unit_contract_version"]))
                )
        prices = {row[0] for row in candidates}
        units = {row[2] for row in candidates}
        if len(prices) == 1 and len(units) == 1:
            price = next(iter(prices))
            capture_set = {row[1] for row in candidates}
            sole_cap = next(iter(capture_set)) if len(capture_set) == 1 else None
            t0_price_info[symbol] = {
                "p0": price,
                "quality": "OBSERVED",
                "capture_id": sole_cap,
                "coordinate_id": (
                    f"BAOSTOCK_QFQ_CAPTURE:{sole_cap}" if sole_cap is not None else None
                ),
                "coordinate_quality": "OBSERVED" if sole_cap is not None else "UNKNOWN",
                "reasons": (
                    []
                    if sole_cap is not None
                    else ["T0_ECONOMIC_BASIS_REQUIRES_T0_TO_ENDPOINT_CAPTURE_PROOF"]
                ),
            }
        else:
            t0_price_info[symbol] = {
                "p0": None,
                "quality": "UNKNOWN",
                "capture_id": None,
                "coordinate_id": None,
                "coordinate_quality": "UNKNOWN",
                "reasons": [
                    "T0_QFQ_PRICE_MISSING"
                    if not prices
                    else "T0_QFQ_PRICE_CAPTURE_CONFLICT"
                ],
            }

    market_members: dict[str, dict[str, Any]] | None = None
    market_eligible: bool | None = None
    market_coverage: Fraction | None = None
    market_reason: str | None = None
    if universe_sets_complete and upstream_progress_complete:
        eligible_symbols = sorted(symbols_by_rule[FORMAL_STOCK_RULES[0]])
        basket_symbols = [
            symbol
            for symbol in eligible_symbols
            if safety_by_symbol.get(symbol) == "TRUE"
            and t0_price_info.get(symbol, {}).get("quality") == "OBSERVED"
            and symbol in entity_by_symbol
        ]
        market_eligible, market_coverage, market_reason = (
            evaluate_market_benchmark_eligibility(
                known_research_universe_count=len(eligible_symbols),
                eligible_basket_count=len(basket_symbols),
            )
        )
        market_members = {}
        if market_eligible and basket_symbols:
            weight = Fraction(1, len(basket_symbols))
            for symbol in basket_symbols:
                price = t0_price_info[symbol]
                market_members[entity_by_symbol[symbol]] = {
                    "source_symbol": symbol,
                    "p0": price["p0"],
                    "p0_quality": "OBSERVED",
                    "coordinate_id": price["coordinate_id"],
                    "coordinate_quality": price["coordinate_quality"],
                    "price_source_capture_id": price["capture_id"],
                    "weight": weight,
                }

    snapshot_ids = sorted(
        set(snapshot_ids_by_kind["INDUSTRY"] + snapshot_ids_by_kind["CONCEPT"])
    )
    tdx_progress_complete = True
    progress_rows_by_table: dict[str, tuple[Any, ...]] = {}
    for business_table in (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    ):
        cursor.execute(
            """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                      p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                 AND p.business_table=%s
                 AND p.industry_snapshot_id IS NOT NULL
                 AND p.concept_snapshot_id IS NOT NULL
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (target_session, business_table),
        )
        progress_rows_by_table[business_table] = cursor.fetchone()
    tdx_progress_rows = list(progress_rows_by_table.values())
    if any(
        row is None
        or row[0] is None
        or row[1] is None
        or row[2] not in complete_progress_states
        or row[3] is None
        or row[4] is None
        or row[5] != "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
        or row[6] is None
        for row in tdx_progress_rows
    ):
        tdx_progress_complete = False
    elif len({(int(row[0]), int(row[1])) for row in tdx_progress_rows}) != 1:
        tdx_progress_complete = False
    else:
        industry_snapshot_id, concept_snapshot_id = (
            int(tdx_progress_rows[0][0]),
            int(tdx_progress_rows[0][1]),
        )
        if set(snapshot_ids_by_kind["INDUSTRY"]) != {industry_snapshot_id} or set(
            snapshot_ids_by_kind["CONCEPT"]
        ) != {concept_snapshot_id}:
            tdx_progress_complete = False
        if tdx_progress_complete:
            snapshot_array = [industry_snapshot_id, concept_snapshot_id]
            table_count_queries = {
                "stock.tdx_sector_source_snapshots": (
                    "SELECT count(*) FROM stock.tdx_sector_source_snapshots "
                    "WHERE snapshot_id=ANY(%s::bigint[])"
                ),
                "stock.tdx_sector_catalog": (
                    "SELECT count(*) FROM stock.tdx_sector_catalog "
                    "WHERE snapshot_id=ANY(%s::bigint[])"
                ),
                "stock.tdx_sector_members": (
                    "SELECT count(*) FROM stock.tdx_sector_members m "
                    "JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id "
                    "WHERE c.snapshot_id=ANY(%s::bigint[])"
                ),
            }
            for business_table, query in table_count_queries.items():
                cursor.execute(query, (snapshot_array,))
                actual_count = int(cursor.fetchone()[0] or 0)
                progress = progress_rows_by_table[business_table]
                if int(progress[3]) != actual_count or int(progress[4]) != actual_count:
                    tdx_progress_complete = False
    tdx_non_pit_only_confirmed = False
    if not snapshot_ids_by_kind["INDUSTRY"] and not snapshot_ids_by_kind["CONCEPT"]:
        non_pit_progress_by_table: dict[str, tuple[Any, ...] | None] = {}
        for business_table in (
            "stock.tdx_sector_source_snapshots",
            "stock.tdx_sector_catalog",
            "stock.tdx_sector_members",
        ):
            row = progress_rows_by_table.get(business_table)
            if (
                row is None
                or row[0] is None
                or row[1] is None
                or row[2] not in complete_progress_states
                or row[3] is None
                or row[4] is None
                or row[5] != "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
                or row[6] is None
            ):
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                              p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                         AND p.business_table=%s
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE')
                         AND p.completed_at IS NOT NULL
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows IS NOT NULL
                         AND p.expected_rows=p.verified_rows
                         AND p.quality_status='COMPLETE_NON_PIT_CURRENT_MEMBERSHIP'
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, cutoff, business_table),
                )
                row = cursor.fetchone()
            non_pit_progress_by_table[business_table] = row
        non_pit_rows = list(non_pit_progress_by_table.values())
        if (
            all(
                row is not None
                and row[0] is not None
                and row[1] is not None
                and row[2] in complete_progress_states
                and row[3] is not None
                and row[4] is not None
                and row[5] == "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
                and row[6] is not None
                for row in non_pit_rows
            )
            and len({(int(row[0]), int(row[1])) for row in non_pit_rows}) == 1
        ):
            np_ind_id, np_con_id = (
                int(non_pit_rows[0][0]),
                int(non_pit_rows[0][1]),
            )
            np_array = [np_ind_id, np_con_id]
            cursor.execute(
                """SELECT snapshot_id,source_kind,clock_quality
                   FROM stock.tdx_sector_source_snapshots
                   WHERE snapshot_id=ANY(%s::bigint[])""",
                (np_array,),
            )
            np_meta = {int(r[0]): (str(r[1]), str(r[2])) for r in cursor.fetchall()}
            if np_ind_id != np_con_id and np_meta == {
                np_ind_id: ("TDX_TDXHY_CFG", "UNKNOWN"),
                np_con_id: ("TDX_INFOHARBOR_BLOCK_DAT", "UNKNOWN"),
            }:
                np_count_queries = {
                    "stock.tdx_sector_source_snapshots": (
                        "SELECT count(*) FROM stock.tdx_sector_source_snapshots "
                        "WHERE snapshot_id=ANY(%s::bigint[])"
                    ),
                    "stock.tdx_sector_catalog": (
                        "SELECT count(*) FROM stock.tdx_sector_catalog "
                        "WHERE snapshot_id=ANY(%s::bigint[])"
                    ),
                    "stock.tdx_sector_members": (
                        "SELECT count(*) FROM stock.tdx_sector_members m "
                        "JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id "
                        "WHERE c.snapshot_id=ANY(%s::bigint[])"
                    ),
                }
                counts_match = True
                for b_tbl, b_query in np_count_queries.items():
                    cursor.execute(b_query, (np_array,))
                    actual_cnt = int(cursor.fetchone()[0] or 0)
                    prog = non_pit_progress_by_table[b_tbl]
                    if int(prog[3]) != actual_cnt or int(prog[4]) != actual_cnt:
                        counts_match = False
                        break
                tdx_non_pit_only_confirmed = counts_match
    tdx_members_by_board: dict[tuple[str, str], dict[str, dict[str, Any]] | None] = {}
    tdx_board_unavailable_reason: dict[tuple[str, str], str] = {}
    tdx_member_symbols: dict[tuple[int, str, str], set[str]] = {}
    tdx_bad_membership_keys: set[tuple[int, str, str]] = set()
    tdx_catalog_keys: dict[int, set[tuple[str, str]]] = {}
    excluded_gn_ids = sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)
    if snapshot_ids:
        snap_cache_key = ("tdx_members_and_catalog", tuple(snapshot_ids))
        cached_tdx = (
            tdx_snapshot_cache.get(snap_cache_key)
            if tdx_snapshot_cache is not None
            else None
        )
        if cached_tdx is not None:
            tdx_member_symbols, tdx_bad_membership_keys, tdx_catalog_keys = cached_tdx
        else:
            cursor.execute(
                """SELECT c.snapshot_id,m.board_kind,m.board_native_id,m.source_symbol,
                          m.membership_quality
                   FROM stock.tdx_sector_members m
                   JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                   WHERE c.snapshot_id=ANY(%s::bigint[])
                     AND NOT (c.board_kind='CONCEPT' AND c.board_native_id=ANY(%s::text[]))
                   ORDER BY c.snapshot_id,m.board_kind,m.board_native_id,m.source_symbol""",
                (snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, kind, board_id, symbol, quality in cursor.fetchall():
                if symbol is not None and str(symbol).startswith("BJ."):
                    continue
                if quality == "OBSERVED_SOURCE_RELATION" and symbol:
                    tdx_member_symbols.setdefault(
                        (int(snapshot_id), str(kind), str(board_id)), set()
                    ).add(str(symbol))
                else:
                    tdx_bad_membership_keys.add(
                        (int(snapshot_id), str(kind), str(board_id))
                    )
            cursor.execute(
                """SELECT snapshot_id,board_kind,board_native_id
                   FROM stock.tdx_sector_catalog
                   WHERE snapshot_id=ANY(%s::bigint[])
                     AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))""",
                (snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, kind, board_id in cursor.fetchall():
                tdx_catalog_keys.setdefault(int(snapshot_id), set()).add(
                    (str(kind), str(board_id))
                )
            if tdx_snapshot_cache is not None:
                tdx_snapshot_cache[snap_cache_key] = (
                    tdx_member_symbols,
                    tdx_bad_membership_keys,
                    tdx_catalog_keys,
                )
    for kind, current_snapshot_ids in snapshot_ids_by_kind.items():
        if not current_snapshot_ids:
            continue
        board_keys = (
            set.intersection(
                *(
                    tdx_catalog_keys.get(snapshot_id, set())
                    for snapshot_id in current_snapshot_ids
                )
            )
            if current_snapshot_ids
            else set()
        )
        for board_kind, board_id in sorted(board_keys):
            if any(
                (snapshot_id, board_kind, board_id) in tdx_bad_membership_keys
                for snapshot_id in current_snapshot_ids
            ):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_BOARD_HAS_UNMAPPED_MEMBER_SLOT"
                )
                continue
            member_sets = [
                tdx_member_symbols.get((snapshot_id, board_kind, board_id), set())
                for snapshot_id in current_snapshot_ids
            ]
            if any(member_set != member_sets[0] for member_set in member_sets[1:]):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_MEMBERSHIP_SNAPSHOT_CONFLICT"
                )
                continue
            symbols = sorted(member_sets[0])
            if not symbols:
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_BOARD_HAS_NO_MEMBERS"
                )
                continue
            if any(symbol not in entity_by_symbol for symbol in symbols):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_MEMBER_IDENTITY_UNKNOWN"
                )
                continue
            weight = Fraction(1, len(symbols))
            board_members: dict[str, dict[str, Any]] = {}
            for symbol in symbols:
                info = t0_price_info.get(symbol, {})
                board_members[entity_by_symbol[symbol]] = {
                    "source_symbol": symbol,
                    "p0": info.get("p0"),
                    "p0_quality": info.get("quality", "UNKNOWN"),
                    "coordinate_id": info.get("coordinate_id"),
                    "coordinate_quality": info.get("coordinate_quality", "UNKNOWN"),
                    "price_source_capture_id": info.get("capture_id"),
                    "weight": weight,
                }
            tdx_members_by_board[(board_kind, board_id)] = board_members

    industry_membership_maps: list[dict[str, set[str]]] = []
    for snapshot_id in snapshot_ids_by_kind["INDUSTRY"]:
        symbol_boards: dict[str, set[str]] = {}
        for (candidate_snapshot, kind, board_id), symbols in tdx_member_symbols.items():
            if candidate_snapshot == snapshot_id and kind == "INDUSTRY":
                for symbol in symbols:
                    symbol_boards.setdefault(symbol, set()).add(board_id)
        industry_membership_maps.append(symbol_boards)
    verified_industry_by_symbol: dict[str, str] = {}
    industry_snapshot_present = bool(snapshot_ids_by_kind["INDUSTRY"])
    industry_snapshot_is_non_pit = any(
        bool(snapshot_meta_by_id.get(int(sid), {}).get("is_descriptive_non_pit"))
        for sid in snapshot_ids_by_kind["INDUSTRY"]
    )
    if industry_membership_maps and all(
        mapping == industry_membership_maps[0]
        for mapping in industry_membership_maps[1:]
    ):
        verified_industry_by_symbol = {
            symbol: next(iter(board_ids))
            for symbol, board_ids in industry_membership_maps[0].items()
            if len(board_ids) == 1
        }
    if enforce_pit_clock:
        cursor.execute(
            """SELECT target_entity_id,primary_industry_id
               FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND board_kind='INDUSTRY'
                 AND recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
               ORDER BY target_entity_id""",
            (target_session, cutoff),
        )
    else:
        cursor.execute(
            """SELECT target_entity_id,primary_industry_id
               FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND trade_date<=%s AND board_kind='INDUSTRY'
               ORDER BY target_entity_id""",
            (target_session, cutoff),
        )
    loo_industry_values: dict[str, set[str]] = {}
    for entity_id, industry_id in cursor.fetchall():
        if industry_id is not None:
            loo_industry_values.setdefault(str(entity_id), set()).add(str(industry_id))
    entity_by_symbol = dict(entity_by_symbol)
    verified_industry_by_entity: dict[str, str] = {}
    industry_quality_by_entity: dict[str, str] = {}
    resolved_ind_quality = "NON_PIT" if industry_snapshot_is_non_pit else "OBSERVED"
    for symbol, industry_id in verified_industry_by_symbol.items():
        ent = entity_by_symbol.get(symbol)
        if ent is None:
            continue
        loo_ids = loo_industry_values.get(ent)
        if loo_ids and loo_ids != {industry_id}:
            continue
        verified_industry_by_entity[ent] = industry_id
        industry_quality_by_entity[ent] = resolved_ind_quality

    oracle_result: dict[str, Any] = {
        "universe_complete": universe_sets_complete,
        "upstream_progress_complete": upstream_progress_complete,
        "market_eligible": market_eligible,
        "market_coverage": market_coverage,
        "market_reason": market_reason,
        "entity_by_symbol": entity_by_symbol,
        "tdx_t0_price_info": t0_price_info,
        "market_members": market_members,
        "tdx_members_by_board": tdx_members_by_board,
        "tdx_board_unavailable_reason": tdx_board_unavailable_reason,
        "tdx_non_pit_only_confirmed": tdx_non_pit_only_confirmed,
        "industry_snapshot_present": industry_snapshot_present,
        "verified_industry_by_entity": verified_industry_by_entity,
        "industry_quality_by_entity": industry_quality_by_entity,
        "m5_evaluation_candidates": {},
        "m5_inputs_complete": False,
        "_m5_loaded": False,
        "_raw_eval_rows": raw_eval_rows,
        "_seed_by_symbol": seed_by_symbol,
    }
    if include_m5_candidates:
        _populate_formal_t0_m5_candidates_in_cursor(
            cursor, oracle_result, target_session=target_session
        )
    return oracle_result


def _m5_control_candidate_oracle_complete(
    *,
    stock_observation_ids: Sequence[int],
    universe_complete: bool,
    m5_inputs_complete: bool,
    cohort_status: str,
) -> bool:
    """只在存在股票目标时要求重建M5候选；合法空控制集仍须Cohort闭合。"""
    if cohort_status != "AVAILABLE":
        return False
    if not stock_observation_ids:
        return True
    return universe_complete and m5_inputs_complete


def read_formal_maturation_work_scope(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None = None,
    include_all_prior_t0: bool = True,
    lightweight_plan: bool = False,
    calendar_revision: str | None = None,
) -> dict[str, Any]:
    """从T0观察、冻结篮子及后继结果键判定成熟补缺与合法空总体。"""
    from fractions import Fraction

    if (
        type(cutoff) is not date
        or not isinstance(official_sessions, Sequence)
        or isinstance(official_sessions, (str, bytes))
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
        or any(type(day) is not date or day > cutoff for day in official_sessions)
        or target_sessions is not None
        and (
            not isinstance(target_sessions, Sequence)
            or isinstance(target_sessions, (str, bytes))
            or any(type(day) is not date or day > cutoff for day in target_sessions)
        )
    ):
        raise DataJobPgError(
            "FORMAL_MATURITY_SCOPE_INVALID",
            "正式后继补缺范围必须绑定截止内有序官方会话",
        )
    from stock_a.domain.formal_forward_benchmarks import (
        frozen_benchmark_members_have_complete_p0,
        is_forward_output_complete,
        is_permanent_unknown_forward_reasons,
        is_valid_frozen_benchmark_members,
        is_valid_frozen_m5_controls,
    )

    horizons = (1, 3, 5, 10, 20)
    variants = ("ITT", "CLEAN_SENSITIVITY")

    def _forward_output_is_complete(
        quality: str,
        reasons: Sequence[str] | None,
        *,
        benchmark_kind: str | None = None,
    ) -> bool:
        return is_forward_output_complete(
            quality, reasons, benchmark_kind=benchmark_kind
        )

    mature_kinds = {
        "ENTRY",
        "DAILY_LANDMARK",
        "REENTRY",
        "FIRST_OBSERVED_LEFT_CENSORED",
    }
    session_index = {day: index for index, day in enumerate(official_sessions)}

    def _expected_endpoints(t0: date) -> dict[int, date | None]:
        index = session_index.get(t0)
        if index is None:
            return {horizon: None for horizon in horizons}
        return {
            horizon: official_sessions[index + horizon]
            if index + horizon < len(official_sessions)
            else None
            for horizon in horizons
        }

    with _MATURATION_SCOPE_MEM_CACHE_LOCK:
        if lightweight_plan:
            return _read_formal_maturation_work_scope_incremental_locked(
                config,
                cutoff=cutoff,
                official_sessions=official_sessions,
                target_sessions=target_sessions,
                include_all_prior_t0=include_all_prior_t0,
                horizons=horizons,
                mature_kinds=mature_kinds,
                session_index=session_index,
                _expected_endpoints=_expected_endpoints,
                calendar_revision=calendar_revision,
            )
        return _read_formal_maturation_work_scope_locked(
            config,
            cutoff=cutoff,
            official_sessions=official_sessions,
            target_sessions=target_sessions,
            include_all_prior_t0=include_all_prior_t0,
            horizons=horizons,
            variants=variants,
            mature_kinds=mature_kinds,
            session_index=session_index,
            _expected_endpoints=_expected_endpoints,
            _forward_output_is_complete=_forward_output_is_complete,
            is_permanent_unknown_forward_reasons=is_permanent_unknown_forward_reasons,
            frozen_benchmark_members_have_complete_p0=frozen_benchmark_members_have_complete_p0,
            is_valid_frozen_benchmark_members=is_valid_frozen_benchmark_members,
            is_valid_frozen_m5_controls=is_valid_frozen_m5_controls,
            Fraction=Fraction,
        )


def _read_formal_maturation_work_scope_incremental_locked(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None,
    include_all_prior_t0: bool,
    horizons: tuple[int, ...],
    mature_kinds: set[str],
    session_index: Mapping[date, int],
    _expected_endpoints: Any,
    calendar_revision: str | None = None,
) -> dict[str, Any]:
    """普通计划阶段的增量成熟检查：复用现役完成进度、官方日历新到期端点与聚合行数，
    跳过已完整闭合且上游未变历史T0的全量明细读回与M5/冻结成员重建。"""
    from stock_a.storage.postgres.formal_cohort import (
        ALL_FORMAL_COHORT_RULES,
        _FORMAL_COHORT_PROGRESS_TABLES,
    )

    bm_tables = (
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    )
    se_table = "stock.formal_structure_first_events"
    complete_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _identity,
    ):
        scoped_targets = (
            tuple(sorted({day for day in target_sessions if day <= cutoff}))
            if target_sessions
            else ()
        )
        cache_fp = _read_watermarks_mem_cache_key(cursor, cutoff, None)
        early_cache_key = (
            "INC_MAT_V1",
            cache_fp,
            tuple(official_sessions),
            scoped_targets,
            bool(include_all_prior_t0),
            calendar_revision,
        )
        cached_early = _MATURATION_SCOPE_MEM_CACHE.get(early_cache_key)
        if cached_early is not None:
            return copy.deepcopy(cached_early)

        mature_kinds_list = sorted(mature_kinds)
        if not include_all_prior_t0 and scoped_targets:
            cursor.execute(
                """SELECT t0_session,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]))::bigint,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]) AND entity_type='STOCK')::bigint
                   FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[])
                   GROUP BY t0_session""",
                (mature_kinds_list, mature_kinds_list, list(scoped_targets)),
            )
        else:
            cursor.execute(
                """SELECT t0_session,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]))::bigint,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]) AND entity_type='STOCK')::bigint
                   FROM stock.formal_research_observations
                   WHERE t0_session<=%s
                   GROUP BY t0_session""",
                (mature_kinds_list, mature_kinds_list, cutoff),
            )
        obs_counts_by_t0: dict[date, tuple[int, int]] = {}
        for t0_d, m_cnt, s_cnt in cursor.fetchall():
            if isinstance(t0_d, date):
                obs_counts_by_t0[t0_d] = (int(m_cnt or 0), int(s_cnt or 0))

        if not include_all_prior_t0 and scoped_targets:
            selected_t0_sessions = set(scoped_targets)
        else:
            selected_t0_sessions = set(obs_counts_by_t0) | set(scoped_targets)
            selected_t0_sessions = {d for d in selected_t0_sessions if d <= cutoff}
        if not selected_t0_sessions:
            empty_res = {
                "status": "AVAILABLE",
                "formal_benchmark_m5_work_sessions": (),
                "formal_structure_events_work_sessions": (),
                "by_session": {},
                "database_write_attempted": False,
            }
            _MATURATION_SCOPE_MEM_CACHE[early_cache_key] = copy.deepcopy(empty_res)
            return empty_res

        t0_list = sorted(selected_t0_sessions)
        mat_cache_key = (
            "INC_MAT_V1",
            cache_fp,
            tuple(official_sessions),
            tuple(t0_list),
            calendar_revision,
        )
        cached_mat = _MATURATION_SCOPE_MEM_CACHE.get(mat_cache_key)
        if cached_mat is not None:
            _MATURATION_SCOPE_MEM_CACHE[early_cache_key] = copy.deepcopy(cached_mat)
            return copy.deepcopy(cached_mat)

        # 1. 单次聚合读取 Cohort、Benchmark/M5、Structure Events 最新进度
        all_prog_tables = [
            *_FORMAL_COHORT_PROGRESS_TABLES,
            *bm_tables,
            se_table,
        ]
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session, p.stage_code, p.business_table)
                      p.target_session, p.stage_code, p.business_table,
                      p.status, p.expected_rows, p.verified_rows,
                      p.completed_at, p.calendar_revision,
                      COALESCE(p.updated_at, j.updated_at) AS eff_updated_at,
                      j.research_cutoff
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table=ANY(%s::text[])
                 AND (
                     p.stage_code LIKE 'FORMAL_COHORT:%%'
                     OR p.stage_code IN ('FORMAL_BENCHMARK_M5', 'FORMAL_STRUCTURE_EVENTS')
                 )
                 AND NOT (
                     p.status IN ('NOT_STARTED', 'NO_CHANGE')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY p.target_session, p.stage_code, p.business_table,
                        COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC""",
            (t0_list, all_prog_tables),
        )
        cohort_prog_by_t0: dict[date, dict[tuple[str, str], tuple[Any, ...]]] = {}
        bm_prog_by_t0: dict[date, dict[str, tuple[Any, ...]]] = {}
        se_prog_by_t0: dict[date, tuple[Any, ...]] = {}
        all_cohort_rules_set = set(ALL_FORMAL_COHORT_RULES)
        for (
            p_t0,
            p_stage,
            p_tbl,
            p_status,
            p_exp,
            p_ver,
            p_comp,
            p_crev,
            p_upd,
            p_jcut,
        ) in cursor.fetchall():
            stage_s = str(p_stage or "")
            tbl_s = str(p_tbl or "")
            rec = (p_status, p_exp, p_ver, p_comp, p_crev, p_upd, p_jcut)
            if stage_s.startswith("FORMAL_COHORT:"):
                sel_rule = stage_s.removeprefix("FORMAL_COHORT:")
                if sel_rule in all_cohort_rules_set:
                    cohort_prog_by_t0.setdefault(p_t0, {})[(sel_rule, tbl_s)] = rec
            elif stage_s == "FORMAL_BENCHMARK_M5" and tbl_s in bm_tables:
                bm_prog_by_t0.setdefault(p_t0, {})[tbl_s] = rec
            elif stage_s == "FORMAL_STRUCTURE_EVENTS" and tbl_s == se_table:
                se_prog_by_t0[p_t0] = rec

        # 2. 仅对进度已呈完成态的候选 T0 核对轻量聚合行数与已到期 NOT_DUE 残留，
        #    进度已明确为 NOT_COMPUTED / INCOMPLETE / FAILED / NOT_STARTED 的 T0 无需额外扫描。
        expected_cohort_keys = {
            (r, t)
            for r in ALL_FORMAL_COHORT_RULES
            for t in _FORMAL_COHORT_PROGRESS_TABLES
        }
        cohort_ok_by_t0: dict[date, tuple[bool, str | None, Any]] = {}
        for day_c in t0_list:
            cmap = cohort_prog_by_t0.get(day_c)
            if not cmap:
                cohort_ok_by_t0[day_c] = (False, "FORMAL_COHORT_NOT_COMPUTED", None)
                continue
            if set(cmap) != expected_cohort_keys:
                cohort_ok_by_t0[day_c] = (False, "FORMAL_COHORT_PROGRESS_MISSING", None)
                continue
            ok_c = True
            max_c_upd = None
            for rec in cmap.values():
                st_r, exp_r, ver_r, comp_r, _crev_r, upd_r, _jc_r = rec
                if (
                    st_r not in complete_states
                    or exp_r is None
                    or ver_r is None
                    or comp_r is None
                    or int(exp_r) != int(ver_r)
                ):
                    ok_c = False
                    break
                if upd_r is not None and (max_c_upd is None or upd_r > max_c_upd):
                    max_c_upd = upd_r
            cohort_ok_by_t0[day_c] = (
                (True, None, max_c_upd)
                if ok_c
                else (False, "FORMAL_COHORT_PROGRESS_NOT_COMPLETE", max_c_upd)
            )

        # 筛选可能已闭合（进度均完整且非空/空且需核对表行数）的 T0 集合
        bm_candidate_days: list[date] = []
        se_candidate_days: list[date] = []
        for day_c in t0_list:
            c_ok, _c_reason, c_upd = cohort_ok_by_t0[day_c]
            m_cnt, _s_cnt = obs_counts_by_t0.get(day_c, (0, 0))
            if c_ok:
                bmap = bm_prog_by_t0.get(day_c, {})
                if m_cnt == 0 or (
                    set(bmap) == set(bm_tables)
                    and all(
                        rec[0] in complete_states
                        and rec[1] is not None
                        and rec[2] is not None
                        and rec[3] is not None
                        and int(rec[1]) == int(rec[2])
                        for rec in bmap.values()
                    )
                ):
                    bm_candidate_days.append(day_c)
                se_rec = se_prog_by_t0.get(day_c)
                if se_rec is not None and (
                    se_rec[0] in complete_states
                    and se_rec[1] is not None
                    and se_rec[2] is not None
                    and se_rec[3] is not None
                    and int(se_rec[1]) == int(se_rec[2])
                ):
                    se_candidate_days.append(day_c)

        # 3. 轻量 SQL 按 (t0_session, horizon) 聚合键集、官方端点与 is_forward_output_complete 完成语义，
        #    仅扫描候选闭合 T0；对无法在聚合中证明的 honest-unknown 特殊 T0 局部回退严格复核。
        from stock_a.domain.formal_forward_benchmarks import (
            INCOMPLETE_FORWARD_OUTPUT_REASONS,
            _PERMANENT_UNKNOWN_REASONS_ALL,
            frozen_benchmark_members_have_complete_p0,
            is_forward_output_complete,
            is_permanent_unknown_forward_reasons,
            is_valid_frozen_benchmark_members,
            is_valid_frozen_m5_controls,
        )

        incomplete_reasons_list = sorted(INCOMPLETE_FORWARD_OUTPUT_REASONS)
        perm_unknown_all_list = sorted(_PERMANENT_UNKNOWN_REASONS_ALL)
        horizons_list = list(horizons)

        bm_member_cnt: dict[date, int] = {}
        bm_valid_member_scopes: dict[tuple[date, str, str], tuple[int, bool]] = {}
        bm_all_member_scopes_by_t0: dict[date, set[tuple[str, str]]] = {}
        bm_invalid_member_scopes_by_t0: dict[date, set[tuple[str, str]]] = {}
        bm_bench_ref_conflict_t0: set[date] = set()
        bm_bench_mcnt_conflict_t0: set[date] = set()
        bm_bench_market_cov_bad_t0: set[date] = set()
        bm_bench_scopes_by_t0: dict[
            date, list[tuple[str, str, int, int, bool, bool, bool]]
        ] = {}
        bm_ctrl_cnt: dict[date, int] = {}
        bm_ctrl_stats: dict[date, tuple[int, int, int, int]] = {}
        bm_target_by_h: dict[tuple[date, int], tuple[int, int, int, int, int]] = {}
        bm_target_total: dict[date, int] = {}
        bm_bench_by_h: dict[tuple[date, int], tuple[int, int, int, int, int, int]] = {}
        bm_bench_total: dict[date, int] = {}
        bm_m5_out_by_h: dict[tuple[date, int], tuple[int, int, int, int, int]] = {}
        bm_m5_out_total: dict[date, int] = {}

        if bm_candidate_days:
            from fractions import Fraction as _BmFraction

            ep_t0_arr: list[date] = []
            ep_h_arr: list[int] = []
            ep_d_arr: list[date | None] = []
            ep_due_arr: list[bool] = []
            for d_cand in bm_candidate_days:
                cand_eps = _expected_endpoints(d_cand)
                for h_v in horizons:
                    ep_v = cand_eps.get(h_v)
                    ep_t0_arr.append(d_cand)
                    ep_h_arr.append(int(h_v))
                    ep_d_arr.append(ep_v)
                    ep_due_arr.append(ep_v is not None and ep_v <= cutoff)

            # 3.1 核验已存冻结基准篮子成员唯一性、权重、市场门槛及非停牌成员 P0 质量
            cursor.execute(
                """WITH susp AS MATERIALIZED (
                       SELECT session_date, source_symbol
                       FROM stock.source_baostock_session_directory
                       WHERE session_date=ANY(%s::date[])
                         AND trade_status='SUSPENDED'
                   ),
                   m_rows AS (
                       SELECT m.t0_session,
                              m.benchmark_kind,
                              m.benchmark_ref_id,
                              m.member_entity_id,
                              m.weight_numerator,
                              m.weight_denominator,
                              m.t0_p0_quality,
                              (s.source_symbol IS NOT NULL) AS is_suspended,
                              count(*) OVER (
                                  PARTITION BY m.t0_session, m.benchmark_kind, m.benchmark_ref_id
                              )::bigint AS scope_cnt
                       FROM stock.formal_forward_benchmark_members m
                       LEFT JOIN susp s
                         ON s.session_date=m.t0_session
                        AND s.source_symbol=m.source_symbol
                       WHERE m.t0_session=ANY(%s::date[])
                   )
                   SELECT t0_session,
                          benchmark_kind,
                          benchmark_ref_id,
                          count(*)::bigint AS member_cnt,
                          count(DISTINCT member_entity_id) FILTER (
                              WHERE member_entity_id IS NOT NULL AND member_entity_id <> ''
                          )::bigint AS distinct_eid_cnt,
                          count(*) FILTER (
                              WHERE weight_numerator IS NULL
                                 OR weight_denominator IS NULL
                                 OR weight_numerator <= 0
                                 OR weight_denominator <= 0
                          )::bigint AS bad_weight_cnt,
                          bool_and(
                              weight_numerator IS NOT NULL
                              AND weight_denominator IS NOT NULL
                              AND weight_numerator > 0
                              AND weight_denominator > 0
                              AND weight_numerator * scope_cnt = weight_denominator
                          ) AS all_equal_weight,
                          count(*) FILTER (WHERE NOT is_suspended)::bigint AS active_cnt,
                          count(*) FILTER (
                              WHERE NOT is_suspended
                                AND COALESCE(t0_p0_quality, '') <> 'OBSERVED'
                          )::bigint AS active_p0_bad_cnt
                   FROM m_rows
                   GROUP BY t0_session, benchmark_kind, benchmark_ref_id""",
                (bm_candidate_days, bm_candidate_days),
            )
            non_equal_member_scopes: list[tuple[date, str, str, int, bool]] = []
            for (
                t0_d,
                b_kind,
                b_ref,
                m_cnt,
                dist_eid,
                bad_w,
                all_eq_w,
                act_cnt,
                act_p0_bad,
            ) in cursor.fetchall():
                m_cnt_i = int(m_cnt or 0)
                k_str = str(b_kind)
                r_str = str(b_ref)
                bm_member_cnt[t0_d] = bm_member_cnt.get(t0_d, 0) + m_cnt_i
                bm_all_member_scopes_by_t0.setdefault(t0_d, set()).add((k_str, r_str))
                p0_ok = int(act_cnt or 0) > 0 and int(act_p0_bad or 0) == 0
                if (
                    m_cnt_i <= 0
                    or int(dist_eid or 0) != m_cnt_i
                    or int(bad_w or 0) > 0
                    or (k_str == "MARKET" and m_cnt_i < 2)
                    or (
                        k_str in {"MARKET", "PRIMARY_INDUSTRY", "SUPPORT_CONCEPT"}
                        and not bool(all_eq_w)
                    )
                ):
                    bm_invalid_member_scopes_by_t0.setdefault(t0_d, set()).add(
                        (k_str, r_str)
                    )
                elif bool(all_eq_w):
                    bm_valid_member_scopes[(t0_d, k_str, r_str)] = (m_cnt_i, p0_ok)
                else:
                    non_equal_member_scopes.append((t0_d, k_str, r_str, m_cnt_i, p0_ok))

            # 极少数非等权 SELF_BASKET 冻结篮子复用现役 is_valid_frozen_benchmark_members 精确核验权重和
            if non_equal_member_scopes:
                ne_days = sorted({x[0] for x in non_equal_member_scopes})
                ne_keys = {(x[0], x[1], x[2]) for x in non_equal_member_scopes}
                cursor.execute(
                    """SELECT t0_session, benchmark_kind, benchmark_ref_id,
                              member_entity_id, weight_numerator, weight_denominator
                       FROM stock.formal_forward_benchmark_members
                       WHERE t0_session=ANY(%s::date[])
                         AND benchmark_kind='SELF_BASKET'""",
                    (ne_days,),
                )
                ne_rows_by_key: dict[
                    tuple[date, str, str],
                    tuple[list[str | None], list[_BmFraction | None]],
                ] = {}
                for t0_d, b_kind, b_ref, m_eid, w_num, w_den in cursor.fetchall():
                    k3 = (t0_d, str(b_kind), str(b_ref))
                    if k3 not in ne_keys:
                        continue
                    eids, wts = ne_rows_by_key.setdefault(k3, ([], []))
                    eids.append(str(m_eid) if m_eid is not None else None)
                    try:
                        w_val = (
                            _BmFraction(int(w_num), int(w_den))
                            if w_num is not None
                            and w_den is not None
                            and int(w_den) > 0
                            else None
                        )
                    except (TypeError, ValueError, ZeroDivisionError):
                        w_val = None
                    wts.append(w_val)
                for t0_d, k_str, r_str, m_cnt_i, p0_ok in non_equal_member_scopes:
                    eids, wts = ne_rows_by_key.get((t0_d, k_str, r_str), ([], []))
                    if is_valid_frozen_benchmark_members(
                        k_str, entity_ids=eids, weights=wts
                    ):
                        bm_valid_member_scopes[(t0_d, k_str, r_str)] = (m_cnt_i, p0_ok)
                    else:
                        bm_invalid_member_scopes_by_t0.setdefault(t0_d, set()).add(
                            (k_str, r_str)
                        )

            # 3.2 核验已存 M5 控制组 rank、身份、k、精确等权及 MATCHED 行 P0 证据
            cursor.execute(
                """WITH obs_ctrl AS (
                       SELECT c.t0_session,
                              c.observation_id,
                              (ob.id IS NOT NULL) AS valid_obs,
                              count(*)::bigint AS row_cnt,
                              count(DISTINCT c.match_status)::int AS status_cnt,
                              min(c.match_status) AS status_val,
                              count(DISTINCT c.match_k)::int AS k_cnt,
                              min(c.match_k)::int AS k_val,
                              min(c.control_rank)::int AS min_rank,
                              max(c.control_rank)::int AS max_rank,
                              count(DISTINCT c.control_rank)::int AS distinct_rank_cnt,
                              count(DISTINCT c.control_entity_id) FILTER (
                                  WHERE c.control_entity_id IS NOT NULL
                                    AND c.control_entity_id <> ''
                              )::int AS distinct_eid_cnt,
                              count(DISTINCT c.control_symbol) FILTER (
                                  WHERE c.control_symbol IS NOT NULL
                                    AND c.control_symbol <> ''
                              )::int AS distinct_sym_cnt,
                              count(*) FILTER (
                                  WHERE c.weight_num IS NULL
                                     OR c.weight_den IS NULL
                                     OR c.weight_num <= 0
                                     OR c.weight_den <= 0
                                     OR c.weight_num * c.match_k <> c.weight_den
                              )::int AS bad_weight_cnt,
                              count(*) FILTER (
                                  WHERE c.match_status = 'MATCHED'
                                    AND c.control_rank > 0
                                    AND COALESCE(c.t0_p0_quality, '') <> 'OBSERVED'
                              )::int AS p0_bad_cnt
                       FROM stock.formal_m5_matched_controls c
                       LEFT JOIN stock.formal_research_observations ob
                         ON ob.id=c.observation_id
                        AND ob.t0_session=c.t0_session
                        AND ob.enrollment_kind=ANY(%s::text[])
                        AND ob.entity_type='STOCK'
                       WHERE c.t0_session=ANY(%s::date[])
                       GROUP BY c.t0_session, c.observation_id, (ob.id IS NOT NULL)
                   )
                   SELECT t0_session,
                          COALESCE(sum(row_cnt), 0)::bigint AS total_rows,
                          count(*) FILTER (WHERE valid_obs)::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE NOT valid_obs
                                 OR status_cnt <> 1
                                 OR k_cnt <> 1
                                 OR NOT (
                                     (
                                         status_val = 'INSUFFICIENT_MATCH'
                                         AND row_cnt = 1
                                         AND min_rank = 0
                                         AND max_rank = 0
                                         AND k_val < 3
                                     )
                                     OR (
                                         status_val = 'MATCHED'
                                         AND k_val IN (3, 4, 5)
                                         AND row_cnt = k_val
                                         AND min_rank = 1
                                         AND max_rank = k_val
                                         AND distinct_rank_cnt = k_val
                                         AND distinct_eid_cnt = k_val
                                         AND distinct_sym_cnt = k_val
                                         AND bad_weight_cnt = 0
                                     )
                                 )
                          )::bigint AS invalid_struct_cnt,
                          count(*) FILTER (
                              WHERE valid_obs AND p0_bad_cnt > 0
                          )::bigint AS p0_bad_obs_cnt
                   FROM obs_ctrl
                   GROUP BY t0_session""",
                (mature_kinds_list, bm_candidate_days),
            )
            for t0_d, tot_v, v_obs, inv_v, p0_bad_v in cursor.fetchall():
                bm_ctrl_cnt[t0_d] = int(tot_v or 0)
                bm_ctrl_stats[t0_d] = (
                    int(tot_v or 0),
                    int(v_obs or 0),
                    int(inv_v or 0),
                    int(p0_bad_v or 0),
                )

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT o.t0_session,
                          o.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT o.observation_id) FILTER (
                              WHERE ob.id IS NOT NULL
                          )::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL OR NOT (o.horizon = ANY(%s::smallint[]))
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND (
                                    o.endpoint_session IS DISTINCT FROM ep.expected_ep
                                    OR NOT (
                                        (
                                            o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                            AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                        )
                                        OR (
                                            o.outcome_quality = 'UNKNOWN'
                                            AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                        )
                                    )
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (o.endpoint_session IS NULL AND o.outcome_quality = 'NOT_DUE')
                                    OR (
                                        o.endpoint_session IS NOT NULL
                                        AND o.endpoint_session > %s
                                        AND (
                                            (
                                                o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                                AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                            OR (
                                                o.outcome_quality = 'UNKNOWN'
                                                AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                            )
                                        )
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_forward_target_outcomes o
                   LEFT JOIN stock.formal_research_observations ob
                     ON ob.id=o.observation_id
                    AND ob.t0_session=o.t0_session
                    AND ob.enrollment_kind=ANY(%s::text[])
                    AND ob.entity_type='STOCK'
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session=o.t0_session AND ep.horizon=o.horizon
                   WHERE o.t0_session=ANY(%s::date[])
                   GROUP BY o.t0_session, o.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    cutoff,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    mature_kinds_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_obs,
                inv_k,
                due_bad,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_target_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_obs or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(fut_bad or 0),
                )
                bm_target_total[t0_d] = bm_target_total.get(t0_d, 0) + c_i

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT b.t0_session,
                          b.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT (ob.id, b.benchmark_kind)) FILTER (
                              WHERE ob.id IS NOT NULL
                                AND (
                                    (ob.entity_type = 'STOCK'
                                     AND b.benchmark_kind IN ('MARKET', 'PRIMARY_INDUSTRY', 'SUPPORT_CONCEPT'))
                                    OR (ob.entity_type IN ('INDUSTRY', 'CONCEPT')
                                     AND b.benchmark_kind = 'SELF_BASKET')
                                )
                          )::bigint AS valid_key_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL
                                 OR NOT (b.horizon = ANY(%s::smallint[]))
                                 OR NOT (
                                     (ob.entity_type = 'STOCK'
                                      AND b.benchmark_kind IN ('MARKET', 'PRIMARY_INDUSTRY', 'SUPPORT_CONCEPT'))
                                     OR (ob.entity_type IN ('INDUSTRY', 'CONCEPT')
                                      AND b.benchmark_kind = 'SELF_BASKET')
                                 )
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND (
                                    b.endpoint_session IS DISTINCT FROM ep.expected_ep
                                    OR NOT (
                                        (
                                            b.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                            AND NOT (COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                        )
                                        OR (
                                            b.outcome_quality = 'UNKNOWN'
                                            AND (
                                                (b.benchmark_kind = 'SUPPORT_CONCEPT'
                                                 AND 'T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                                OR (b.benchmark_kind = 'MARKET'
                                                 AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                                OR (b.benchmark_kind NOT IN ('SUPPORT_CONCEPT', 'MARKET', 'PRIMARY_INDUSTRY', 'SELF_BASKET')
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                        )
                                    )
                                )
                                AND NOT (
                                    b.endpoint_session = ep.expected_ep
                                    AND b.outcome_quality = 'UNKNOWN'
                                    AND b.benchmark_kind IN ('PRIMARY_INDUSTRY', 'SELF_BASKET')
                                    AND COALESCE(b.reason_codes, ARRAY[]::text[]) && ARRAY[
                                        'T0_NON_PIT_SNAPSHOT_UNAVAILABLE',
                                        'T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS'
                                    ]::text[]
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND b.endpoint_session = ep.expected_ep
                                AND b.outcome_quality = 'UNKNOWN'
                                AND b.benchmark_kind IN ('PRIMARY_INDUSTRY', 'SELF_BASKET')
                                AND COALESCE(b.reason_codes, ARRAY[]::text[]) && ARRAY[
                                    'T0_NON_PIT_SNAPSHOT_UNAVAILABLE',
                                    'T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS'
                                ]::text[]
                          )::bigint AS honest_unknown_suspect_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (b.endpoint_session IS NULL AND b.outcome_quality = 'NOT_DUE')
                                    OR (
                                        b.endpoint_session IS NOT NULL
                                        AND b.endpoint_session > %s
                                        AND (
                                            (
                                                b.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                                AND NOT (COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                            OR (
                                                b.outcome_quality = 'UNKNOWN'
                                                AND (
                                                    (b.benchmark_kind = 'SUPPORT_CONCEPT'
                                                     AND 'T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                                    OR (b.benchmark_kind = 'MARKET'
                                                     AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                                    OR (b.benchmark_kind NOT IN ('SUPPORT_CONCEPT', 'MARKET', 'PRIMARY_INDUSTRY', 'SELF_BASKET')
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                )
                                            )
                                        )
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_forward_benchmarks b
                   LEFT JOIN stock.formal_research_observations ob
                     ON ('OBS:' || ob.id::text) = b.target_key
                    AND ob.t0_session = b.t0_session
                    AND ob.enrollment_kind = ANY(%s::text[])
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session = b.t0_session AND ep.horizon = b.horizon
                   WHERE b.t0_session = ANY(%s::date[])
                   GROUP BY b.t0_session, b.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    cutoff,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    mature_kinds_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_key,
                inv_k,
                due_bad,
                honest_susp,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_bench_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_key or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(honest_susp or 0),
                    int(fut_bad or 0),
                )
                bm_bench_total[t0_d] = bm_bench_total.get(t0_d, 0) + c_i

            # 3.3 核验 formal_forward_benchmarks 跨期限 ref 一致性、成员计数一致性、市场覆盖率门槛及与冻结篮子对账
            cursor.execute(
                """SELECT t0_session,
                          bool_or(ref_cnt <> 1) AS has_ref_conflict,
                          bool_or(mcnt_distinct <> 1) AS has_mcnt_conflict,
                          bool_or(market_cov_bad) AS has_market_cov_bad
                   FROM (
                       SELECT b.t0_session,
                              ob.id AS obs_id,
                              b.benchmark_kind,
                              count(DISTINCT b.benchmark_ref_id)::int AS ref_cnt,
                              count(DISTINCT b.basket_member_count)::int AS mcnt_distinct,
                              bool_or(
                                  b.benchmark_kind = 'MARKET'
                                  AND b.coverage_ratio_num IS NOT NULL
                                  AND b.coverage_ratio_den IS NOT NULL
                                  AND b.coverage_ratio_den > 0
                                  AND b.coverage_ratio_num * 5 < b.coverage_ratio_den * 4
                                  AND NOT (
                                      b.benchmark_ref_id = 'MARKET_UNIVERSE'
                                      AND COALESCE(b.basket_member_count, 0) = 0
                                      AND b.outcome_quality IN ('UNKNOWN', 'NOT_DUE')
                                      AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(
                                          COALESCE(b.reason_codes, ARRAY[]::text[])
                                      )
                                  )
                              ) AS market_cov_bad
                       FROM stock.formal_forward_benchmarks b
                       JOIN stock.formal_research_observations ob
                         ON ('OBS:' || ob.id::text) = b.target_key
                        AND ob.t0_session = b.t0_session
                        AND ob.enrollment_kind = ANY(%s::text[])
                       WHERE b.t0_session = ANY(%s::date[])
                       GROUP BY b.t0_session, ob.id, b.benchmark_kind
                   ) obs_b
                   GROUP BY t0_session
                   HAVING bool_or(ref_cnt <> 1)
                       OR bool_or(mcnt_distinct <> 1)
                       OR bool_or(market_cov_bad)""",
                (mature_kinds_list, bm_candidate_days),
            )
            for t0_d, has_ref_c, has_mcnt_c, has_cov_b in cursor.fetchall():
                if has_ref_c:
                    bm_bench_ref_conflict_t0.add(t0_d)
                if has_mcnt_c:
                    bm_bench_mcnt_conflict_t0.add(t0_d)
                if has_cov_b:
                    bm_bench_market_cov_bad_t0.add(t0_d)

            cursor.execute(
                """SELECT b.t0_session,
                          b.benchmark_kind,
                          b.benchmark_ref_id,
                          COALESCE(min(b.basket_member_count), 0)::int AS min_mcnt,
                          COALESCE(max(b.basket_member_count), 0)::int AS max_mcnt,
                          bool_and(
                              b.benchmark_kind = 'SUPPORT_CONCEPT'
                              AND b.benchmark_ref_id = 'UNRESOLVED'
                              AND 'T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT' = ANY(
                                  COALESCE(b.reason_codes, ARRAY[]::text[])
                              )
                          ) AS all_confirmed_na_support,
                          bool_and(
                              b.benchmark_kind = 'MARKET'
                              AND b.benchmark_ref_id = 'MARKET_UNIVERSE'
                              AND COALESCE(b.basket_member_count, 0) = 0
                              AND b.outcome_quality IN ('UNKNOWN', 'NOT_DUE')
                              AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(
                                  COALESCE(b.reason_codes, ARRAY[]::text[])
                              )
                          ) AS all_confirmed_market_cov_unknown,
                          bool_or(b.outcome_quality = 'UNKNOWN') AS has_unknown
                   FROM stock.formal_forward_benchmarks b
                   JOIN stock.formal_research_observations ob
                     ON ('OBS:' || ob.id::text) = b.target_key
                    AND ob.t0_session = b.t0_session
                    AND ob.enrollment_kind = ANY(%s::text[])
                   WHERE b.t0_session = ANY(%s::date[])
                   GROUP BY b.t0_session, b.benchmark_kind, b.benchmark_ref_id""",
                (mature_kinds_list, bm_candidate_days),
            )
            for (
                t0_d,
                b_kind,
                b_ref,
                min_mc,
                max_mc,
                all_na_sup,
                all_mkt_cov_unk,
                has_unk,
            ) in cursor.fetchall():
                bm_bench_scopes_by_t0.setdefault(t0_d, []).append(
                    (
                        str(b_kind),
                        str(b_ref),
                        int(min_mc or 0),
                        int(max_mc or 0),
                        bool(all_na_sup),
                        bool(all_mkt_cov_unk),
                        bool(has_unk),
                    )
                )

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT ob.t0_session,
                          o.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT (o.observation_id, o.variant)) FILTER (
                              WHERE ob.enrollment_kind = ANY(%s::text[])
                                AND ob.entity_type = 'STOCK'
                                AND o.variant IN ('ITT', 'CLEAN_SENSITIVITY')
                          )::bigint AS valid_key_cnt,
                          count(*) FILTER (
                              WHERE NOT (
                                  ob.enrollment_kind = ANY(%s::text[])
                                  AND ob.entity_type = 'STOCK'
                                  AND o.variant IN ('ITT', 'CLEAN_SENSITIVITY')
                                  AND o.horizon = ANY(%s::smallint[])
                              )
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND NOT (
                                    (
                                        o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                        AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                    )
                                    OR (
                                        o.outcome_quality = 'UNKNOWN'
                                        AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                    )
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (
                                        o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                        AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                    )
                                    OR (
                                        o.outcome_quality = 'UNKNOWN'
                                        AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_m5_control_outcomes o
                   JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session=ob.t0_session AND ep.horizon=o.horizon
                   WHERE ob.t0_session=ANY(%s::date[])
                   GROUP BY ob.t0_session, o.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    mature_kinds_list,
                    mature_kinds_list,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_key,
                inv_k,
                due_bad,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_m5_out_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_key or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(fut_bad or 0),
                )
                bm_m5_out_total[t0_d] = bm_m5_out_total.get(t0_d, 0) + c_i

        se_by_h: dict[tuple[date, int], tuple[int, int, int, int]] = {}
        se_total: dict[date, int] = {}
        if se_candidate_days:
            cursor.execute(
                """SELECT e.t0_session,
                          e.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT e.observation_id) FILTER (
                              WHERE ob.id IS NOT NULL
                          )::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL
                                 OR NOT (e.horizon = ANY(%s::smallint[]))
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE e.first_exit_quality = 'NOT_DUE'
                                 OR e.first_exit_quality IS NULL
                          )::bigint AS not_due_cnt
                   FROM stock.formal_structure_first_events e
                   LEFT JOIN stock.formal_research_observations ob
                     ON ob.id=e.observation_id
                    AND ob.t0_session=e.t0_session
                    AND ob.enrollment_kind=ANY(%s::text[])
                   WHERE e.t0_session=ANY(%s::date[])
                   GROUP BY e.t0_session, e.horizon""",
                (horizons_list, mature_kinds_list, se_candidate_days),
            )
            for t0_d, h_v, tot_v, v_obs, inv_k, nd_v in cursor.fetchall():
                c_i = int(tot_v or 0)
                se_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_obs or 0),
                    int(inv_k or 0),
                    int(nd_v or 0),
                )
                se_total[t0_d] = se_total.get(t0_d, 0) + c_i

        by_session: dict[str, dict[str, Any]] = {}
        benchmark_work: list[date] = []
        structure_work: list[date] = []
        strict_fallback_days: list[date] = []

        for t0 in t0_list:
            mature_cnt, stock_cnt = obs_counts_by_t0.get(t0, (0, 0))
            non_stock_cnt = max(0, mature_cnt - stock_cnt)
            expected_bench_per_h = stock_cnt * 3 + non_stock_cnt
            endpoints = _expected_endpoints(t0)
            due = {
                h: ep for h, ep in endpoints.items() if ep is not None and ep <= cutoff
            }
            c_ok, c_reason, c_upd = cohort_ok_by_t0[t0]
            cohort_status = "AVAILABLE" if c_ok else "INCOMPLETE"

            bm_reasons: list[str] = []
            se_reasons: list[str] = []
            bm_expected = {tbl: 0 for tbl in bm_tables}
            se_expected = {se_table: 0}
            needs_strict_fallback = False

            if t0 not in session_index:
                bm_reasons.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                se_reasons.append("T0_NOT_IN_OFFICIAL_CALENDAR")

            # --- 判定 FORMAL_BENCHMARK_M5 ---
            if not c_ok:
                bm_reasons.append(c_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE")
            elif mature_cnt == 0:
                if (
                    bm_member_cnt.get(t0, 0)
                    or bm_ctrl_cnt.get(t0, 0)
                    or bm_target_total.get(t0, 0)
                    or bm_bench_total.get(t0, 0)
                    or bm_m5_out_total.get(t0, 0)
                ):
                    bm_reasons.append(
                        "FORMAL_BENCHMARK_STALE_FACTS_WITH_EMPTY_OBSERVATION_SCOPE"
                    )
            else:
                bmap = bm_prog_by_t0.get(t0, {})
                if set(bmap) != set(bm_tables):
                    bm_reasons.append("FORMAL_BENCHMARK_M5_PROGRESS_MISSING")
                else:
                    actual_by_tbl = {
                        "stock.formal_forward_benchmark_members": bm_member_cnt.get(
                            t0, 0
                        ),
                        "stock.formal_forward_target_outcomes": bm_target_total.get(
                            t0, 0
                        ),
                        "stock.formal_forward_benchmarks": bm_bench_total.get(t0, 0),
                        "stock.formal_m5_matched_controls": bm_ctrl_cnt.get(t0, 0),
                        "stock.formal_m5_control_outcomes": bm_m5_out_total.get(t0, 0),
                    }
                    min_bm_comp = None
                    for tbl in bm_tables:
                        st_r, exp_r, ver_r, comp_r, _crev_r, _upd_r, _jcut_r = bmap[tbl]
                        if (
                            st_r not in complete_states
                            or exp_r is None
                            or ver_r is None
                            or comp_r is None
                            or int(exp_r) != int(ver_r)
                        ):
                            bm_reasons.append(
                                "FORMAL_BENCHMARK_M5_PROGRESS_NOT_COMPLETE"
                            )
                            break
                        bm_expected[tbl] = int(exp_r)
                        if actual_by_tbl[tbl] != int(exp_r):
                            bm_reasons.append("FORMAL_BENCHMARK_M5_ROW_COUNT_MISMATCH")
                            break
                        if min_bm_comp is None or comp_r < min_bm_comp:
                            min_bm_comp = comp_r
                    if not bm_reasons:
                        if (
                            c_upd is not None
                            and min_bm_comp is not None
                            and c_upd > min_bm_comp
                        ):
                            bm_reasons.append("FORMAL_COHORT_UPDATED_AFTER_BENCHMARK")
                    if not bm_reasons:
                        # 核对 M5 冻结控制组覆盖全部有效 STOCK 观察、结构/rank/权重与 P0 证据
                        ctrl_tot, ctrl_vobs, ctrl_inv, ctrl_p0_bad = bm_ctrl_stats.get(
                            t0, (0, 0, 0, 0)
                        )
                        if stock_cnt == 0:
                            if ctrl_tot > 0:
                                bm_reasons.append("M5_CONTROLS_STALE_FOR_EMPTY_STOCK")
                        elif ctrl_vobs != stock_cnt or ctrl_inv > 0:
                            bm_reasons.append("M5_CONTROLS_KEYSET_INCOMPLETE")
                        elif ctrl_p0_bad > 0:
                            bm_reasons.append("M5_CONTROL_T0_PRICE_ANCHOR_INCOMPLETE")

                        # 核对 Target Outcomes 全部 5 期限键集、官方端点与 is_forward_output_complete
                        t_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_target_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if t_extra_horizons:
                            bm_reasons.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                        elif stock_cnt == 0:
                            if bm_target_total.get(t0, 0) > 0:
                                bm_reasons.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                t_tot, t_vobs, t_inv, t_dbad, t_fbad = (
                                    bm_target_by_h.get((t0, h_val), (0, 0, 0, 0, 0))
                                )
                                if (
                                    t_tot != stock_cnt
                                    or t_vobs != stock_cnt
                                    or t_inv > 0
                                ):
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_KEYSET_INCOMPLETE"
                                    )
                                    break
                                if t_dbad > 0:
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_DUE_KEY_NOT_MATURE"
                                    )
                                    break
                                if t_fbad > 0:
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_FUTURE_KEY_STATE_INVALID"
                                    )
                                    break

                        # 核对 Benchmarks 全部 5 期限键集、官方端点与分 kind 完成语义
                        b_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_bench_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if b_extra_horizons:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                (
                                    b_tot,
                                    b_vkey,
                                    b_inv,
                                    b_dbad,
                                    b_hsusp,
                                    b_fbad,
                                ) = bm_bench_by_h.get((t0, h_val), (0, 0, 0, 0, 0, 0))
                                if (
                                    b_tot != expected_bench_per_h
                                    or b_vkey != expected_bench_per_h
                                    or b_inv > 0
                                ):
                                    bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                                    break
                                if b_dbad > 0:
                                    bm_reasons.append("BENCHMARK_DUE_KEY_NOT_MATURE")
                                    break
                                if b_fbad > 0:
                                    bm_reasons.append(
                                        "BENCHMARK_FUTURE_KEY_STATE_INVALID"
                                    )
                                    break
                                if b_hsusp > 0:
                                    needs_strict_fallback = True

                        # 核对冻结基准引用一致性、真实冻结篮子结构、P0 质量及孤儿篮子
                        if t0 in bm_bench_ref_conflict_t0:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        if t0 in bm_bench_mcnt_conflict_t0:
                            bm_reasons.append("BENCHMARK_T0_MEMBER_COUNT_CONFLICT")
                        if t0 in bm_bench_market_cov_bad_t0:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        invalid_m_scopes = bm_invalid_member_scopes_by_t0.get(t0, set())
                        if invalid_m_scopes:
                            bm_reasons.append(
                                "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                            )
                        referenced_scopes: set[tuple[str, str]] = set()
                        for (
                            b_kind,
                            b_ref,
                            min_mc,
                            max_mc,
                            all_na_sup,
                            all_mkt_cov_unk,
                            has_unk,
                        ) in bm_bench_scopes_by_t0.get(t0, ()):
                            if min_mc != max_mc:
                                bm_reasons.append("BENCHMARK_T0_MEMBER_COUNT_CONFLICT")
                                continue
                            scope_k = (b_kind, b_ref)
                            valid_m = bm_valid_member_scopes.get((t0, b_kind, b_ref))
                            if valid_m is not None:
                                m_cnt_i, p0_ok = valid_m
                                referenced_scopes.add(scope_k)
                                if b_kind == "MARKET" and b_ref != "MARKET_UNIVERSE":
                                    bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                                elif min_mc != m_cnt_i:
                                    bm_reasons.append(
                                        "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                    )
                                elif not p0_ok:
                                    bm_reasons.append(
                                        "BENCHMARK_FROZEN_MEMBER_T0_PRICE_INCOMPLETE"
                                    )
                            elif (
                                b_kind == "SUPPORT_CONCEPT"
                                and b_ref == "UNRESOLVED"
                                and all_na_sup
                                and min_mc == 0
                                and scope_k
                                not in bm_all_member_scopes_by_t0.get(t0, set())
                            ):
                                continue
                            elif scope_k in invalid_m_scopes:
                                bm_reasons.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            elif (
                                b_kind == "MARKET"
                                and b_ref == "MARKET_UNIVERSE"
                                and all_mkt_cov_unk
                                and min_mc == 0
                                and scope_k
                                not in bm_all_member_scopes_by_t0.get(t0, set())
                            ):
                                # 合法不满足市场基准资格（如 79% 覆盖率或不足 2 股）的未冻结 UNKNOWN/NOT_DUE 候选：
                                # 交由现有严格核验器用独立 Oracle 核实总体完整且资格确实不满足，不重复实现规则。
                                needs_strict_fallback = True
                            elif has_unk and min_mc == 0:
                                needs_strict_fallback = True
                            else:
                                bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        orphan_m_scopes = (
                            bm_all_member_scopes_by_t0.get(t0, set())
                            - referenced_scopes
                        )
                        if orphan_m_scopes:
                            bm_reasons.append(
                                "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                            )

                        # 核对 M5 Control Outcomes 到期键集 (observation_id, ITT/CLEAN_SENSITIVITY) 与完成语义
                        m_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_m5_out_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if m_extra_horizons:
                            bm_reasons.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                        elif stock_cnt == 0:
                            if bm_m5_out_total.get(t0, 0) > 0:
                                bm_reasons.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                m_tot, m_vkey, m_inv, m_dbad, m_fbad = (
                                    bm_m5_out_by_h.get((t0, h_val), (0, 0, 0, 0, 0))
                                )
                                if h_val in due:
                                    if (
                                        m_tot != stock_cnt * 2
                                        or m_vkey != stock_cnt * 2
                                        or m_inv > 0
                                    ):
                                        bm_reasons.append(
                                            "M5_OUTCOME_KEYSET_INCOMPLETE"
                                        )
                                        break
                                    if m_dbad > 0:
                                        bm_reasons.append(
                                            "M5_OUTCOME_DUE_KEY_NOT_MATURE"
                                        )
                                        break
                                else:
                                    if m_inv > 0 or m_fbad > 0:
                                        bm_reasons.append(
                                            "M5_OUTCOME_KEYSET_INCOMPLETE"
                                        )
                                        break

            # --- 判定 FORMAL_STRUCTURE_EVENTS ---
            if due:
                expected_se_rows = mature_cnt * len(due)
                se_expected[se_table] = expected_se_rows
                if not c_ok:
                    se_reasons.append(c_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE")
                else:
                    se_rec = se_prog_by_t0.get(t0)
                    if se_rec is None:
                        se_reasons.append("FORMAL_STRUCTURE_EVENTS_NOT_COMPUTED")
                    else:
                        st_s, exp_s, ver_s, comp_s, crev_s, _upd_s, _jcut_s = se_rec
                        actual_se_total = se_total.get(t0, 0)
                        if (
                            st_s not in complete_states
                            or exp_s is None
                            or ver_s is None
                            or comp_s is None
                            or int(exp_s) != int(ver_s)
                            or int(exp_s) != actual_se_total
                            or int(exp_s) < expected_se_rows
                            or (
                                calendar_revision is not None
                                and crev_s != calendar_revision
                            )
                        ):
                            se_reasons.append(
                                "FORMAL_STRUCTURE_EVENTS_PROGRESS_OR_COUNT_INCOMPLETE"
                            )
                        elif c_upd is not None and c_upd > comp_s:
                            se_reasons.append("FORMAL_COHORT_UPDATED_AFTER_STRUCTURE")
                        else:
                            se_extra_horizons = {
                                h_k
                                for (d_k, h_k) in se_by_h
                                if d_k == t0 and h_k not in horizons
                            }
                            if se_extra_horizons:
                                se_reasons.append("STRUCTURE_DUE_KEYSET_INCOMPLETE")
                            else:
                                for h_val in horizons:
                                    s_tot, s_vobs, s_inv, s_nd = se_by_h.get(
                                        (t0, h_val), (0, 0, 0, 0)
                                    )
                                    if h_val in due:
                                        if (
                                            s_tot != mature_cnt
                                            or s_vobs != mature_cnt
                                            or s_inv > 0
                                            or s_nd > 0
                                        ):
                                            se_reasons.append(
                                                "FORMAL_STRUCTURE_DUE_KEY_NOT_MATURE"
                                            )
                                            break
                                    elif s_inv > 0 or s_nd > 0:
                                        se_reasons.append(
                                            "STRUCTURE_DUE_KEYSET_INCOMPLETE"
                                        )
                                        break

            if not bm_reasons and needs_strict_fallback:
                strict_fallback_days.append(t0)

            if bm_reasons:
                benchmark_work.append(t0)
            if se_reasons and due:
                structure_work.append(t0)
            by_session[t0.isoformat()] = {
                "due_horizons": tuple(sorted(due)),
                "observation_count": mature_cnt,
                "benchmark_observation_count": mature_cnt,
                "cohort_status": cohort_status,
                "cohort_reason": c_reason,
                "formal_benchmark_m5_complete": not bm_reasons,
                "formal_benchmark_m5_reason_codes": sorted(set(bm_reasons)),
                "formal_benchmark_m5_expected_rows": bm_expected,
                "formal_structure_events_complete": not se_reasons,
                "formal_structure_events_reason_codes": sorted(set(se_reasons)),
                "formal_structure_events_expected_rows": se_expected,
                "empty_scope_unmapped_stock_count": 0,
                "empty_scope_unknown_evaluation_count": 0,
            }

        # 退出外层只读事务后再执行局部严格回退，避免在同一连接上产生嵌套事务冲突。
    if strict_fallback_days:
        from fractions import Fraction

        strict_res = _read_formal_maturation_work_scope_locked(
            config,
            cutoff=cutoff,
            official_sessions=official_sessions,
            target_sessions=tuple(strict_fallback_days),
            include_all_prior_t0=False,
            horizons=horizons,
            variants=("ITT", "CLEAN_SENSITIVITY"),
            mature_kinds=mature_kinds,
            session_index=session_index,
            _expected_endpoints=_expected_endpoints,
            _forward_output_is_complete=is_forward_output_complete,
            is_permanent_unknown_forward_reasons=is_permanent_unknown_forward_reasons,
            frozen_benchmark_members_have_complete_p0=frozen_benchmark_members_have_complete_p0,
            is_valid_frozen_benchmark_members=is_valid_frozen_benchmark_members,
            is_valid_frozen_m5_controls=is_valid_frozen_m5_controls,
            Fraction=Fraction,
        )
        strict_bm_work = set(strict_res.get("formal_benchmark_m5_work_sessions", ()))
        strict_se_work = set(
            strict_res.get("formal_structure_events_work_sessions", ())
        )
        for s_day in strict_fallback_days:
            s_iso = s_day.isoformat()
            if s_iso in strict_res.get("by_session", {}):
                by_session[s_iso] = strict_res["by_session"][s_iso]
            if s_day in strict_bm_work and s_day not in benchmark_work:
                benchmark_work.append(s_day)
            if s_day in strict_se_work and s_day not in structure_work:
                structure_work.append(s_day)
        benchmark_work.sort()
        structure_work.sort()

    result = {
        "status": "AVAILABLE",
        "formal_benchmark_m5_work_sessions": tuple(benchmark_work),
        "formal_structure_events_work_sessions": tuple(structure_work),
        "by_session": by_session,
        "database_write_attempted": False,
    }
    if len(_MATURATION_SCOPE_MEM_CACHE) >= 8:
        _MATURATION_SCOPE_MEM_CACHE.clear()
    cached_copy = copy.deepcopy(result)
    _MATURATION_SCOPE_MEM_CACHE[mat_cache_key] = cached_copy
    _MATURATION_SCOPE_MEM_CACHE[early_cache_key] = copy.deepcopy(cached_copy)
    return result


def _read_formal_maturation_work_scope_locked(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None,
    include_all_prior_t0: bool,
    horizons: tuple[int, ...],
    variants: tuple[str, ...],
    mature_kinds: set[str],
    session_index: Mapping[date, int],
    _expected_endpoints: Any,
    _forward_output_is_complete: Any,
    is_permanent_unknown_forward_reasons: Any,
    frozen_benchmark_members_have_complete_p0: Any,
    is_valid_frozen_benchmark_members: Any,
    is_valid_frozen_m5_controls: Any,
    Fraction: Any,
) -> dict[str, Any]:
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _identity,
    ):
        scoped_targets = (
            tuple(sorted({day for day in target_sessions if day <= cutoff}))
            if target_sessions
            else ()
        )
        early_mat_cache_key = (
            _read_watermarks_mem_cache_key(cursor, cutoff, None),
            tuple(official_sessions),
            scoped_targets,
            bool(include_all_prior_t0),
        )
        cached_early_mat = _MATURATION_SCOPE_MEM_CACHE.get(early_mat_cache_key)
        if cached_early_mat is not None:
            return copy.deepcopy(cached_early_mat)
        if not include_all_prior_t0 and scoped_targets:
            cursor.execute(
                """SELECT id,t0_session,enrollment_kind,rule_id,entity_type,entity_id,
                          t0_industry_id,episode_id,event_id,time_lane
                   FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[])
                   ORDER BY t0_session,id""",
                (list(scoped_targets),),
            )
        else:
            cursor.execute(
                """SELECT id,t0_session,enrollment_kind,rule_id,entity_type,entity_id,
                          t0_industry_id,episode_id,event_id,time_lane
                   FROM stock.formal_research_observations
                   WHERE t0_session<=%s
                   ORDER BY t0_session,id""",
                (cutoff,),
            )
        observations_by_t0: dict[date, list[tuple[Any, ...]]] = {}
        for (
            observation_id,
            t0_session,
            enrollment_kind,
            rule_id,
            entity_type,
            entity_id,
            industry_id,
            episode_id,
            event_id,
            time_lane,
        ) in cursor.fetchall():
            observations_by_t0.setdefault(t0_session, []).append(
                (
                    int(observation_id),
                    str(enrollment_kind),
                    str(rule_id),
                    str(entity_type),
                    str(entity_id),
                    str(industry_id) if industry_id is not None else None,
                    str(episode_id) if episode_id is not None else None,
                    str(event_id) if event_id is not None else None,
                    str(time_lane),
                )
            )
        if not include_all_prior_t0 and scoped_targets:
            selected_t0_sessions = set(scoped_targets)
        else:
            selected_t0_sessions = set(observations_by_t0)
            selected_t0_sessions.update(scoped_targets)
            selected_t0_sessions = {
                day for day in selected_t0_sessions if day <= cutoff
            }
        if not selected_t0_sessions:
            return {
                "status": "AVAILABLE",
                "formal_benchmark_m5_work_sessions": (),
                "formal_structure_events_work_sessions": (),
                "by_session": {},
                "database_write_attempted": False,
            }

        t0_list = sorted(selected_t0_sessions)
        t0_array = t0_list
        mat_cache_key = (
            early_mat_cache_key[0],
            tuple(official_sessions),
            tuple(t0_list),
        )
        cached_mat = _MATURATION_SCOPE_MEM_CACHE.get(mat_cache_key)
        if cached_mat is not None:
            _MATURATION_SCOPE_MEM_CACHE[early_mat_cache_key] = copy.deepcopy(cached_mat)
            return copy.deepcopy(cached_mat)
        cursor.execute(
            """SELECT observation_id,t0_session,horizon,endpoint_session,
                      outcome_quality,reason_codes
               FROM stock.formal_forward_target_outcomes
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        target_rows: dict[
            date, dict[tuple[int, int], tuple[date | None, str, list[str]]]
        ] = {}
        for (
            observation_id,
            t0,
            horizon,
            endpoint,
            quality,
            reasons,
        ) in cursor.fetchall():
            target_rows.setdefault(t0, {})[(int(observation_id), int(horizon))] = (
                endpoint,
                str(quality),
                list(reasons or ()),
            )

        cursor.execute(
            """SELECT t0_session,target_key,horizon,benchmark_kind,benchmark_ref_id,
                      endpoint_session,basket_member_count,outcome_quality,
                      coverage_ratio_num,coverage_ratio_den,reason_codes
               FROM stock.formal_forward_benchmarks
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        benchmark_rows: dict[
            date,
            list[
                tuple[
                    str,
                    int,
                    str,
                    str,
                    date | None,
                    int,
                    str,
                    int | None,
                    int | None,
                    list[str],
                ]
            ],
        ] = {}
        for (
            t0,
            target_key,
            horizon,
            kind,
            ref,
            endpoint,
            member_count,
            quality,
            cov_num,
            cov_den,
            reasons,
        ) in cursor.fetchall():
            benchmark_rows.setdefault(t0, []).append(
                (
                    str(target_key),
                    int(horizon),
                    str(kind),
                    str(ref),
                    endpoint,
                    int(member_count),
                    str(quality),
                    cov_num,
                    cov_den,
                    list(reasons or ()),
                )
            )

        cursor.execute(
            """SELECT t0_session,benchmark_kind,benchmark_ref_id,member_entity_id,
                      source_symbol,t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                      coordinate_id,coordinate_quality,price_source_capture_id,
                      weight_numerator,weight_denominator
               FROM stock.formal_forward_benchmark_members
               WHERE t0_session=ANY(%s::date[])
               ORDER BY t0_session,benchmark_kind,benchmark_ref_id,member_entity_id""",
            (t0_array,),
        )
        benchmark_members_by_t0: dict[
            date, dict[tuple[str, str], dict[str, tuple[Any, ...]]]
        ] = {}
        duplicate_benchmark_member_scopes: set[tuple[date, str, str]] = set()
        for row in cursor.fetchall():
            (
                t0,
                kind,
                ref,
                member_entity_id,
                source_symbol,
                p0_num,
                p0_den,
                p0_quality,
                coordinate_id,
                coordinate_quality,
                source_capture_id,
                weight_num,
                weight_den,
            ) = row
            scope = (str(kind), str(ref))
            member_key = str(member_entity_id)
            member_row = (
                str(source_symbol),
                p0_num,
                p0_den,
                str(p0_quality),
                coordinate_id,
                str(coordinate_quality),
                source_capture_id,
                weight_num,
                weight_den,
            )
            scope_rows = benchmark_members_by_t0.setdefault(t0, {}).setdefault(
                scope, {}
            )
            if member_key in scope_rows:
                duplicate_benchmark_member_scopes.add((t0, scope[0], scope[1]))
            else:
                scope_rows[member_key] = member_row
        benchmark_member_counts: dict[date, dict[tuple[str, str], int]] = {
            t0: {scope: len(rows) for scope, rows in scopes.items()}
            for t0, scopes in benchmark_members_by_t0.items()
        }

        cursor.execute(
            """SELECT observation_id,t0_session,control_rank,control_entity_id,
                      control_symbol,match_status,match_k,distance_num,distance_den,
                      weight_num,weight_den,t0_p0_quality
               FROM stock.formal_m5_matched_controls
               WHERE t0_session=ANY(%s::date[])
               ORDER BY t0_session,observation_id,control_rank""",
            (t0_array,),
        )
        controls_by_t0: dict[date, dict[int, list[tuple[Any, ...]]]] = {}
        control_p0_quality_by_t0: dict[date, dict[int, list[str]]] = {}
        for row in cursor.fetchall():
            (
                obs_id,
                t0,
                rank,
                entity_id,
                symbol,
                status,
                match_k,
                distance_num,
                distance_den,
                weight_num,
                weight_den,
                t0_p0_quality,
            ) = row
            controls_by_t0.setdefault(t0, {}).setdefault(int(obs_id), []).append(
                (
                    int(rank),
                    entity_id,
                    symbol,
                    str(status),
                    int(match_k),
                    distance_num,
                    distance_den,
                    weight_num,
                    weight_den,
                )
            )
            if str(status) == "MATCHED" and int(rank) > 0:
                control_p0_quality_by_t0.setdefault(t0, {}).setdefault(
                    int(obs_id), []
                ).append(str(t0_p0_quality))

        cursor.execute(
            """SELECT o.observation_id,ob.t0_session,o.horizon,o.variant,
                      o.outcome_quality,o.reason_codes
               FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        m5_rows: dict[date, dict[tuple[int, int, str], tuple[str, list[str]]]] = {}
        for obs_id, t0, horizon, variant, quality, reasons in cursor.fetchall():
            m5_rows.setdefault(t0, {})[(int(obs_id), int(horizon), str(variant))] = (
                str(quality),
                list(reasons or ()),
            )

        cursor.execute(
            """SELECT observation_id,t0_session,horizon,first_exit_quality
               FROM stock.formal_structure_first_events
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        structure_rows: dict[date, dict[tuple[int, int], str]] = {}
        for obs_id, t0, horizon, quality in cursor.fetchall():
            structure_rows.setdefault(t0, {})[(int(obs_id), int(horizon))] = str(
                quality
            )

        from stock_a.storage.postgres.formal_cohort import (
            ALL_FORMAL_COHORT_RULES,
            _FORMAL_COHORT_PROGRESS_TABLES,
        )

        cursor.execute(
            """SELECT session_date, source_symbol
               FROM stock.source_baostock_session_directory
               WHERE session_date=ANY(%s::date[])
                 AND trade_status='SUSPENDED'""",
            (t0_array,),
        )
        suspended_symbols_by_t0: dict[date, set[str]] = {}
        for s_date, s_sym in cursor.fetchall():
            suspended_symbols_by_t0.setdefault(s_date, set()).add(str(s_sym))

        # 批量预读所有 t0 的 Cohort 规则切片完成状态与未知评价计数（替代循环内 60 条/天 SQL，语义 100% 等价）
        _cohort_prog_by_t0: dict[date, dict[tuple[str, str], tuple[Any, ...]]] = {}
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session,p.stage_code,p.business_table)
                      p.target_session,p.stage_code,p.business_table,p.status,
                      p.expected_rows,p.verified_rows,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table=ANY(%s::text[])
                 AND p.stage_code LIKE 'FORMAL_COHORT:%%'
                 AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                          AND p.expected_rows IS NULL)
               ORDER BY p.target_session,p.stage_code,p.business_table,
                        COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
            (t0_array, list(_FORMAL_COHORT_PROGRESS_TABLES)),
        )
        _all_cohort_rules_set = set(ALL_FORMAL_COHORT_RULES)
        for (
            p_t0,
            p_stage,
            p_tbl,
            p_status,
            p_exp,
            p_ver,
            p_comp,
        ) in cursor.fetchall():
            if not isinstance(p_stage, str) or not p_stage.startswith("FORMAL_COHORT:"):
                continue
            sel_rule = p_stage.removeprefix("FORMAL_COHORT:")
            if sel_rule in _all_cohort_rules_set:
                _cohort_prog_by_t0.setdefault(p_t0, {})[(sel_rule, str(p_tbl))] = (
                    p_status,
                    p_exp,
                    p_ver,
                    p_comp,
                )
        _cohort_eval_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        _unknown_eval_counts_by_t0: dict[date, tuple[int, int]] = {}
        cursor.execute(
            """SELECT target_session, rule_id,
                      count(*)::bigint,
                      count(*) FILTER (
                          WHERE entity_type='STOCK'
                            AND universe_status='UNMAPPED_UNKNOWN'
                      )::bigint,
                      count(*) FILTER (WHERE state='UNKNOWN')::bigint
               FROM stock.formal_cohort_evaluations
               WHERE target_session=ANY(%s::date[])
                 AND rule_id=ANY(%s::text[])
               GROUP BY target_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for ev_t0, ev_rule, ev_cnt, ev_unmapped, ev_unk in cursor.fetchall():
            _cohort_eval_cnt_by_t0_rule[(ev_t0, str(ev_rule))] = int(ev_cnt or 0)
            prev_u, prev_k = _unknown_eval_counts_by_t0.get(ev_t0, (0, 0))
            _unknown_eval_counts_by_t0[ev_t0] = (
                prev_u + int(ev_unmapped or 0),
                prev_k + int(ev_unk or 0),
            )
        _cohort_subrow_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        cursor.execute(
            """SELECT target_session, rule_id, count(*)::bigint
               FROM stock.formal_cohort_event_subrows
               WHERE target_session=ANY(%s::date[])
                 AND rule_id=ANY(%s::text[])
               GROUP BY target_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for sr_t0, sr_rule, sr_cnt in cursor.fetchall():
            _cohort_subrow_cnt_by_t0_rule[(sr_t0, str(sr_rule))] = int(sr_cnt or 0)
        _cohort_obs_h_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        cursor.execute(
            """SELECT t0_session, rule_id, count(*)::bigint
               FROM stock.formal_research_observations
               WHERE t0_session=ANY(%s::date[])
                 AND time_lane='H'
                 AND rule_id=ANY(%s::text[])
               GROUP BY t0_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for ob_t0, ob_rule, ob_cnt in cursor.fetchall():
            _cohort_obs_h_cnt_by_t0_rule[(ob_t0, str(ob_rule))] = int(ob_cnt or 0)
        _expected_cohort_prog_keys = {
            (sel_r, tbl_r)
            for sel_r in ALL_FORMAL_COHORT_RULES
            for tbl_r in _FORMAL_COHORT_PROGRESS_TABLES
        }
        _cohort_status_by_t0: dict[date, tuple[str, str | None]] = {}
        for day_c in t0_list:
            prog_map = _cohort_prog_by_t0.get(day_c)
            if not prog_map:
                _cohort_status_by_t0[day_c] = (
                    "NOT_COMPUTED",
                    "FORMAL_COHORT_NOT_COMPUTED",
                )
                continue
            if set(prog_map) != _expected_cohort_prog_keys:
                _cohort_status_by_t0[day_c] = (
                    "INCOMPLETE",
                    "FORMAL_COHORT_PROGRESS_MISSING",
                )
                continue
            day_status: tuple[str, str | None] = ("AVAILABLE", None)
            for sel_r in ALL_FORMAL_COHORT_RULES:
                for tbl_r in _FORMAL_COHORT_PROGRESS_TABLES:
                    st_r, exp_r, ver_r, comp_r = prog_map[(sel_r, tbl_r)]
                    if (
                        st_r not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                        or exp_r is None
                        or ver_r is None
                        or comp_r is None
                        or int(exp_r) != int(ver_r)
                    ):
                        day_status = (
                            "INCOMPLETE",
                            "FORMAL_COHORT_PROGRESS_NOT_COMPLETE",
                        )
                        break
                    if tbl_r == "stock.formal_cohort_evaluations":
                        act_r = _cohort_eval_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    elif tbl_r == "stock.formal_cohort_event_subrows":
                        act_r = _cohort_subrow_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    else:
                        act_r = _cohort_obs_h_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    if act_r != int(exp_r):
                        day_status = (
                            "INCOMPLETE",
                            "FORMAL_COHORT_FACT_COUNT_MISMATCH",
                        )
                        break
                if day_status[0] != "AVAILABLE":
                    break
            _cohort_status_by_t0[day_c] = day_status

        by_session: dict[str, dict[str, Any]] = {}
        benchmark_work: list[date] = []
        structure_work: list[date] = []

        def _eval_t0_chunk(
            chunk_days: Sequence[date], cursor: Any
        ) -> list[tuple[date, bool, bool, dict[str, Any]]]:
            chunk_results: list[tuple[date, bool, bool, dict[str, Any]]] = []
            tdx_snapshot_cache: dict[str, Any] = {}
            _pos_frac_cache: dict[tuple[Any, Any], Fraction | None] = {}
            chunk_benchmark_work: list[date] = []
            chunk_structure_work: list[date] = []
            chunk_by_session: dict[str, dict[str, Any]] = {}
            for t0 in chunk_days:
                t0_observations = observations_by_t0.get(t0, ())
                all_observation_ids = {
                    row[0] for row in t0_observations if row[1] in mature_kinds
                }
                benchmark_observation_ids = {
                    row[0] for row in t0_observations if row[1] in mature_kinds
                }
                m5_observation_ids = {
                    row[0]
                    for row in t0_observations
                    if row[1] in mature_kinds and row[3] == "STOCK"
                }
                target_outcome_observation_ids = m5_observation_ids
                endpoints = _expected_endpoints(t0)
                due = {
                    horizon: endpoint
                    for horizon, endpoint in endpoints.items()
                    if endpoint is not None and endpoint <= cutoff
                }
                cohort_status, cohort_reason = _cohort_status_by_t0.get(
                    t0, ("NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED")
                )
                (
                    unknown_stock_scope_rows,
                    unknown_cohort_evaluation_rows,
                ) = _unknown_eval_counts_by_t0.get(t0, (0, 0))

                benchmark_incomplete: list[str] = []
                structure_incomplete: list[str] = []
                if t0 not in session_index:
                    benchmark_incomplete.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                    structure_incomplete.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                benchmark_expected = {
                    "stock.formal_forward_benchmark_members": 0,
                    "stock.formal_forward_target_outcomes": 0,
                    "stock.formal_forward_benchmarks": 0,
                    "stock.formal_m5_matched_controls": 0,
                    "stock.formal_m5_control_outcomes": 0,
                }
                structure_expected = {"stock.formal_structure_first_events": 0}

                if not benchmark_observation_ids:
                    if cohort_status != "AVAILABLE":
                        benchmark_incomplete.append(
                            cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                        )
                    if (
                        target_rows.get(t0)
                        or benchmark_rows.get(t0)
                        or controls_by_t0.get(t0)
                        or m5_rows.get(t0)
                        or benchmark_member_counts.get(t0)
                    ):
                        benchmark_incomplete.append(
                            "FORMAL_BENCHMARK_STALE_FACTS_WITH_EMPTY_OBSERVATION_SCOPE"
                        )
                else:

                    def _parse_pos_fraction(num: Any, den: Any) -> Fraction | None:
                        if num is None or den is None:
                            return None
                        f_key = (num, den)
                        if f_key in _pos_frac_cache:
                            return _pos_frac_cache[f_key]
                        res_f = _fast_fraction_pair(num, den, positive_den_only=True)
                        if len(_pos_frac_cache) < 4096:
                            _pos_frac_cache[f_key] = res_f
                        return res_f

                    _valid_members_cache: dict[
                        tuple[str, int, tuple[Fraction, ...]], bool
                    ] = {}

                    def _frozen_members_structurally_valid(
                        kind: str,
                        members_map: Mapping[str, tuple[Any, ...]],
                        *,
                        cov_ratios: Sequence[Fraction] = (),
                    ) -> bool:
                        cache_k = (kind, id(members_map), tuple(cov_ratios))
                        cached = _valid_members_cache.get(cache_k)
                        if cached is not None:
                            return cached
                        valid = is_valid_frozen_benchmark_members(
                            kind,
                            entity_ids=list(members_map.keys()),
                            weights=[
                                _parse_pos_fraction(m[7], m[8])
                                for m in members_map.values()
                            ],
                            coverage_ratios=cov_ratios,
                        )
                        _valid_members_cache[cache_k] = valid
                        return valid

                    def _frozen_controls_structurally_valid(
                        rows: Sequence[tuple[Any, ...]],
                    ) -> bool:
                        normalized = [
                            (
                                int(r[0]),
                                str(r[1]) if r[1] is not None else None,
                                str(r[2]) if r[2] is not None else None,
                                str(r[3]),
                                int(r[4]),
                                _parse_pos_fraction(r[7], r[8]),
                            )
                            for r in rows
                        ]
                        return is_valid_frozen_m5_controls(normalized)

                    # 先识别已合法冻结的基准引用与M5控制组：后继到期仅核验独立PG冻结事实与到期成熟，
                    # 不再因当前LOO/TDX或重跑M5推翻已合法冻结。
                    stored_refs_by_obs_kind: dict[tuple[int, str], set[str]] = {}
                    stored_covs_by_obs_kind: dict[tuple[int, str], list[Fraction]] = {}
                    stored_support_rows_by_obs: dict[
                        int, list[tuple[str, list[str]]]
                    ] = {}
                    for (
                        target_key,
                        _horizon,
                        kind,
                        ref,
                        _endpoint,
                        _member_count,
                        _quality,
                        cov_num,
                        cov_den,
                        reasons,
                    ) in benchmark_rows.get(t0, ()):
                        if not target_key.startswith("OBS:"):
                            continue
                        try:
                            parsed_obs_id = int(target_key[4:])
                        except ValueError:
                            continue
                        if parsed_obs_id not in benchmark_observation_ids:
                            continue
                        stored_refs_by_obs_kind.setdefault(
                            (parsed_obs_id, kind), set()
                        ).add(ref)
                        if kind == "SUPPORT_CONCEPT":
                            stored_support_rows_by_obs.setdefault(
                                parsed_obs_id, []
                            ).append((ref, list(reasons or ())))
                        if kind == "MARKET" and cov_num is not None and cov_den:
                            try:
                                stored_covs_by_obs_kind.setdefault(
                                    (parsed_obs_id, kind), []
                                ).append(
                                    Fraction(str(cov_num)) / Fraction(str(cov_den))
                                )
                            except (TypeError, ValueError, ZeroDivisionError):
                                pass

                    t0_members_map = benchmark_members_by_t0.get(t0, {})
                    frozen_ref_by_obs_kind: dict[tuple[int, str], str] = {}
                    frozen_valid_scopes: set[tuple[str, str]] = set()
                    for (obs_id, kind), refs in stored_refs_by_obs_kind.items():
                        if len(refs) != 1:
                            continue
                        ref = next(iter(refs))
                        if (t0, kind, ref) in duplicate_benchmark_member_scopes:
                            continue
                        members_map = t0_members_map.get((kind, ref), {})
                        if _frozen_members_structurally_valid(
                            kind,
                            members_map,
                            cov_ratios=stored_covs_by_obs_kind.get((obs_id, kind), ()),
                        ):
                            frozen_ref_by_obs_kind[(obs_id, kind)] = ref
                            frozen_valid_scopes.add((kind, ref))

                    # A3: 按观察自身识别已证无支持概念的锁定观察，不因后继 LOO 变化误判未完成。
                    frozen_confirmed_na_support_obs: set[int] = {
                        obs_id
                        for obs_id, items in stored_support_rows_by_obs.items()
                        if (obs_id, "SUPPORT_CONCEPT") not in frozen_ref_by_obs_kind
                        and items
                        and all(
                            ref == "UNRESOLVED"
                            and is_permanent_unknown_forward_reasons(
                                reasons, benchmark_kind="SUPPORT_CONCEPT"
                            )
                            for ref, reasons in items
                        )
                    }

                    controls_by_obs = controls_by_t0.get(t0, {})
                    control_p0_by_obs = control_p0_quality_by_t0.get(t0, {})
                    frozen_m5_obs_ids = {
                        obs_id
                        for obs_id in m5_observation_ids
                        if _frozen_controls_structurally_valid(
                            controls_by_obs.get(obs_id, ())
                        )
                    }
                    for obs_id in frozen_m5_obs_ids:
                        p0_quals = control_p0_by_obs.get(obs_id, ())
                        if p0_quals and not frozen_benchmark_members_have_complete_p0(
                            p0_quals
                        ):
                            benchmark_incomplete.append(
                                "M5_CONTROL_T0_PRICE_ANCHOR_INCOMPLETE"
                            )

                    member_oracle_by_pit: dict[bool, tuple[bool, dict[str, Any]]] = {}
                    t0_has_stock_obs = bool(
                        target_outcome_observation_ids or m5_observation_ids
                    )

                    def _get_member_oracle(
                        pit_flag: bool,
                        *,
                        require_full: bool = False,
                        require_m5: bool = False,
                    ) -> dict[str, Any]:
                        need_full = bool(require_full or require_m5 or t0_has_stock_obs)
                        cached = member_oracle_by_pit.get(pit_flag)
                        if cached is not None and (cached[0] or not need_full):
                            oracle = cached[1]
                            if require_m5 and not oracle.get("_m5_loaded", True):
                                _populate_formal_t0_m5_candidates_in_cursor(
                                    cursor, oracle, target_session=t0
                                )
                            return oracle
                        oracle = _formal_t0_forward_member_inputs_in_cursor(
                            cursor,
                            target_session=t0,
                            cutoff=cutoff,
                            enforce_pit_clock=pit_flag,
                            tdx_only_fast_path=(not need_full),
                            include_m5_candidates=require_m5,
                            tdx_snapshot_cache=tdx_snapshot_cache,
                        )
                        member_oracle_by_pit[pit_flag] = (need_full, oracle)
                        return oracle

                    expected_target_keys = {
                        (obs_id, horizon)
                        for obs_id in target_outcome_observation_ids
                        for horizon in horizons
                    }
                    benchmark_expected["stock.formal_forward_target_outcomes"] = len(
                        expected_target_keys
                    )
                    actual_target = target_rows.get(t0, {})
                    if set(actual_target) != expected_target_keys:
                        benchmark_incomplete.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                    for (obs_id, horizon), expected_endpoint in (
                        (key, endpoints[key[1]]) for key in expected_target_keys
                    ):
                        actual = actual_target.get((obs_id, horizon))
                        is_due = (
                            expected_endpoint is not None
                            and expected_endpoint <= cutoff
                        )
                        if actual is None:
                            continue
                        endpoint, quality, reasons = actual
                        if is_due and (
                            endpoint != expected_endpoint
                            or not _forward_output_is_complete(quality, reasons)
                        ):
                            benchmark_incomplete.append(
                                "TARGET_OUTCOME_DUE_KEY_NOT_MATURE"
                            )
                        if not is_due and not (
                            (endpoint is None and quality == "NOT_DUE")
                            or (
                                endpoint is not None
                                and endpoint > cutoff
                                and _forward_output_is_complete(quality, reasons)
                            )
                        ):
                            benchmark_incomplete.append(
                                "TARGET_OUTCOME_FUTURE_KEY_STATE_INVALID"
                            )

                    expected_scopes_by_observation: dict[int, set[tuple[str, str]]] = {
                        obs_id: set() for obs_id in benchmark_observation_ids
                    }
                    unfrozen_stock_rows = [
                        row
                        for row in t0_observations
                        if row[0] in benchmark_observation_ids
                        and row[3] == "STOCK"
                        and (
                            (row[0], "MARKET") not in frozen_ref_by_obs_kind
                            or (row[0], "PRIMARY_INDUSTRY")
                            not in frozen_ref_by_obs_kind
                            or (row[0], "SUPPORT_CONCEPT") not in frozen_ref_by_obs_kind
                        )
                    ]
                    unfrozen_stock_entity_ids = sorted(
                        {row[4] for row in unfrozen_stock_rows}
                    )
                    primary_industry_by_entity_pit: dict[
                        tuple[bool, str], list[tuple[str | None, str]]
                    ] = {}
                    support_ref_by_entity_pit: dict[tuple[bool, str], str] = {}
                    support_na_by_entity_pit: dict[tuple[bool, str], bool] = {}
                    if unfrozen_stock_entity_ids:
                        cursor.execute(
                            """SELECT target_entity_id,primary_industry_id,support_status,
                                      (recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_loo_support_facts
                               WHERE trade_date=%s AND trade_date<=%s AND board_kind='INDUSTRY'
                                 AND target_entity_id=ANY(%s::text[])
                               ORDER BY target_entity_id,primary_industry_id,support_status""",
                            (cutoff, t0, cutoff, unfrozen_stock_entity_ids),
                        )
                        for (
                            entity_id,
                            industry_id,
                            status,
                            within_pit,
                        ) in cursor.fetchall():
                            item = (
                                str(industry_id) if industry_id is not None else None,
                                str(status),
                            )
                            primary_industry_by_entity_pit.setdefault(
                                (False, str(entity_id)), []
                            ).append(item)
                            if bool(within_pit):
                                primary_industry_by_entity_pit.setdefault(
                                    (True, str(entity_id)), []
                                ).append(item)
                        cursor.execute(
                            """SELECT f.target_entity_id,f.algorithm_support_board_id,
                                      f.support_status,f.candidate_count,
                                      count(c.id)::bigint,
                                      count(*) FILTER (WHERE c.is_selected_support)::bigint,
                                      max(c.board_id) FILTER (WHERE c.is_selected_support),
                                      (f.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_loo_support_facts f
                               LEFT JOIN stock.r03_sector_loo_candidate_facts c
                                 ON c.loo_fact_id=f.id
                               WHERE f.trade_date=%s AND f.trade_date<=%s AND f.board_kind='CONCEPT'
                                 AND f.target_entity_id=ANY(%s::text[])
                               GROUP BY f.id,f.target_entity_id,f.algorithm_support_board_id,
                                        f.support_status,f.candidate_count,f.recorded_at
                               ORDER BY f.target_entity_id""",
                            (cutoff, t0, cutoff, unfrozen_stock_entity_ids),
                        )
                        for (
                            entity_id,
                            support_id,
                            support_status,
                            expected_count,
                            actual_count,
                            selected_count,
                            selected_id,
                            within_pit,
                        ) in cursor.fetchall():
                            valid_selected = (
                                support_status == "SELECTED"
                                and support_id is not None
                                and expected_count is not None
                                and int(expected_count) == int(actual_count or 0)
                                and int(selected_count or 0) == 1
                                and str(selected_id) == str(support_id)
                            )
                            confirmed_na = (
                                support_status == "NA"
                                and expected_count is not None
                                and int(expected_count) == int(actual_count or 0)
                            )
                            for pit_flag in (
                                (False, True) if bool(within_pit) else (False,)
                            ):
                                support_ref_by_entity_pit[
                                    (pit_flag, str(entity_id))
                                ] = str(support_id) if valid_selected else "UNRESOLVED"
                                support_na_by_entity_pit[(pit_flag, str(entity_id))] = (
                                    confirmed_na
                                )

                    unfrozen_rotation_observations = [
                        row
                        for row in t0_observations
                        if row[0] in benchmark_observation_ids
                        and row[3] in {"INDUSTRY", "CONCEPT"}
                        and row[2].startswith("ROTATION_")
                        and (row[0], "SELF_BASKET") not in frozen_ref_by_obs_kind
                    ]
                    rotation_ids = sorted(
                        {
                            int(row[6])
                            for row in unfrozen_rotation_observations
                            if row[6] and row[6].isdigit()
                        }
                    )
                    rotation_key_by_id_pit: dict[
                        tuple[bool, int], tuple[str, str, str]
                    ] = {}
                    rotation_member_expected_by_scope_pit: dict[
                        tuple[bool, str, str], dict[str, tuple[Any, ...]] | None
                    ] = {}
                    if rotation_ids:
                        cursor.execute(
                            """SELECT e.id,e.episode_key,e.board_kind,e.board_id,
                                      e.frozen_member_count,b.entity_id,b.weight,b.p_price,
                                      (e.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_rotation_episodes e
                               LEFT JOIN stock.r03_sector_rotation_basket_members b
                                 ON b.episode_id=e.id
                               WHERE e.id=ANY(%s::bigint[]) AND e.t0_session=%s
                                 AND e.t0_session<=%s
                               ORDER BY e.id,b.entity_id""",
                            (cutoff, rotation_ids, t0, cutoff),
                        )
                        raw_rot_rows = cursor.fetchall()
                        needed_rot_pits = (
                            {row[8] != "H" for row in unfrozen_rotation_observations}
                            if raw_rot_rows
                            else set()
                        )
                        for pit_flag in needed_rot_pits:
                            # 存在匹配当前 T0 出生日的未冻结轮动篮子时，必须复用完整 oracle 核验成员映射与 T0 价格，
                            # 绝不能因无历史 TDX 快照而走 tdx_only_fast_path 用空映射假称已证无成员。
                            oracle = _get_member_oracle(pit_flag, require_full=True)
                            source_symbol_by_entity = {
                                entity_id: symbol
                                for symbol, entity_id in oracle[
                                    "entity_by_symbol"
                                ].items()
                            }
                            rot_rows_map: dict[str, list[tuple[Any, ...]]] = {}
                            rot_expected_counts: dict[str, int] = {}
                            for (
                                episode_id,
                                episode_key,
                                b_kind,
                                b_id,
                                frozen_count,
                                entity_id,
                                weight,
                                p_price,
                                within_pit,
                            ) in raw_rot_rows:
                                if pit_flag and not bool(within_pit):
                                    continue
                                key = str(episode_key)
                                rotation_key_by_id_pit[(pit_flag, int(episode_id))] = (
                                    key,
                                    str(b_kind),
                                    str(b_id),
                                )
                                rot_expected_counts[key] = int(frozen_count)
                                if entity_id is not None:
                                    rot_rows_map.setdefault(key, []).append(
                                        (str(entity_id), weight, p_price)
                                    )
                            for (
                                episode_key,
                                expected_count,
                            ) in rot_expected_counts.items():
                                rows = rot_rows_map.get(episode_key, [])
                                ref = f"ROTATION_EPISODE:{episode_key}"
                                if len(rows) != expected_count or len(
                                    {r[0] for r in rows}
                                ) != len(rows):
                                    rotation_member_expected_by_scope_pit[
                                        (pit_flag, "SELF_BASKET", ref)
                                    ] = None
                                    continue
                                expected_rows: dict[str, tuple[Any, ...]] = {}
                                weights: list[Fraction] = []
                                for entity_id, raw_weight, raw_p0 in rows:
                                    symbol = source_symbol_by_entity.get(entity_id)
                                    price_info = (
                                        oracle["tdx_t0_price_info"].get(symbol, {})
                                        if symbol
                                        else {}
                                    )
                                    try:
                                        weight = Fraction(str(raw_weight))
                                        p0 = Fraction(str(raw_p0))
                                    except (TypeError, ValueError, ZeroDivisionError):
                                        expected_rows = {}
                                        break
                                    if (
                                        not symbol
                                        or price_info.get("quality") != "OBSERVED"
                                        or price_info.get("p0") != p0
                                    ):
                                        expected_rows = {}
                                        break
                                    weights.append(weight)
                                    expected_rows[entity_id] = (
                                        symbol,
                                        p0.numerator,
                                        p0.denominator,
                                        "OBSERVED",
                                        price_info.get("coordinate_id"),
                                        str(
                                            price_info.get("coordinate_quality")
                                            or "UNKNOWN"
                                        ),
                                        price_info.get("capture_id"),
                                        weight.numerator,
                                        weight.denominator,
                                    )
                                rotation_member_expected_by_scope_pit[
                                    (pit_flag, "SELF_BASKET", ref)
                                ] = (
                                    expected_rows
                                    if expected_rows
                                    and sum(weights, Fraction()) == Fraction(1)
                                    else None
                                )

                    unfrozen_scope_pits: dict[tuple[str, str], set[bool]] = {}
                    confirmed_na_support_obs: set[int] = set()
                    unfrozen_support_unresolved_obs: set[int] = set()
                    for row in t0_observations:
                        (
                            obs_id,
                            enrollment_kind,
                            rule_id,
                            entity_type,
                            entity_id,
                            industry_id,
                            episode_id,
                            event_id,
                            time_lane,
                        ) = row
                        if obs_id not in benchmark_observation_ids:
                            continue
                        obs_pit = time_lane != "H"
                        if entity_type == "STOCK":
                            if (obs_id, "MARKET") in frozen_ref_by_obs_kind:
                                market_scope = (
                                    "MARKET",
                                    frozen_ref_by_obs_kind[(obs_id, "MARKET")],
                                )
                            else:
                                market_scope = ("MARKET", "MARKET_UNIVERSE")
                                unfrozen_scope_pits.setdefault(market_scope, set()).add(
                                    obs_pit
                                )
                            if (obs_id, "PRIMARY_INDUSTRY") in frozen_ref_by_obs_kind:
                                ind_scope = (
                                    "PRIMARY_INDUSTRY",
                                    frozen_ref_by_obs_kind[
                                        (obs_id, "PRIMARY_INDUSTRY")
                                    ],
                                )
                            else:
                                obs_member_oracle = _get_member_oracle(obs_pit)
                                expected_industry_id = obs_member_oracle[
                                    "verified_industry_by_entity"
                                ].get(entity_id)
                                if industry_id != expected_industry_id:
                                    benchmark_incomplete.append(
                                        "T0_PRIMARY_INDUSTRY_DOES_NOT_MATCH_LOO_SOURCE_FACT"
                                    )
                                ind_scope = (
                                    "PRIMARY_INDUSTRY",
                                    industry_id or "UNRESOLVED",
                                )
                                unfrozen_scope_pits.setdefault(ind_scope, set()).add(
                                    obs_pit
                                )
                            if (obs_id, "SUPPORT_CONCEPT") in frozen_ref_by_obs_kind:
                                con_scope = (
                                    "SUPPORT_CONCEPT",
                                    frozen_ref_by_obs_kind[(obs_id, "SUPPORT_CONCEPT")],
                                )
                            elif obs_id in frozen_confirmed_na_support_obs:
                                con_scope = ("SUPPORT_CONCEPT", "UNRESOLVED")
                                confirmed_na_support_obs.add(obs_id)
                            else:
                                sup_ref = support_ref_by_entity_pit.get(
                                    (obs_pit, entity_id), "UNRESOLVED"
                                )
                                con_scope = ("SUPPORT_CONCEPT", sup_ref)
                                unfrozen_scope_pits.setdefault(con_scope, set()).add(
                                    obs_pit
                                )
                                if sup_ref == "UNRESOLVED":
                                    if support_na_by_entity_pit.get(
                                        (obs_pit, entity_id), False
                                    ):
                                        confirmed_na_support_obs.add(obs_id)
                                    else:
                                        unfrozen_support_unresolved_obs.add(obs_id)
                            expected_scopes_by_observation[obs_id] = {
                                market_scope,
                                ind_scope,
                                con_scope,
                            }
                        elif entity_type in {"INDUSTRY", "CONCEPT"}:
                            if (obs_id, "SELF_BASKET") in frozen_ref_by_obs_kind:
                                self_scope = (
                                    "SELF_BASKET",
                                    frozen_ref_by_obs_kind[(obs_id, "SELF_BASKET")],
                                )
                            else:
                                if rule_id.startswith("ROTATION_"):
                                    rotation = (
                                        rotation_key_by_id_pit.get(
                                            (obs_pit, int(episode_id))
                                        )
                                        if episode_id and episode_id.isdigit()
                                        else None
                                    )
                                    if (
                                        rotation
                                        and rotation[0] == str(event_id)
                                        and rotation[1:]
                                        == (
                                            entity_type,
                                            entity_id.split(":", 1)[-1],
                                        )
                                    ):
                                        self_ref = f"ROTATION_EPISODE:{rotation[0]}"
                                    elif enrollment_kind == "DAILY_LANDMARK":
                                        # 后续DAILY_LANDMARK使用被观察板块当日T0完整M等权，与Producer一致。
                                        self_ref = f"{entity_type}:{entity_id.split(':', 1)[-1]}"
                                    else:
                                        self_ref = "ROTATION_UNRESOLVED"
                                else:
                                    self_ref = (
                                        f"{entity_type}:{entity_id.split(':', 1)[-1]}"
                                    )
                                self_scope = ("SELF_BASKET", self_ref)
                                unfrozen_scope_pits.setdefault(self_scope, set()).add(
                                    obs_pit
                                )
                            expected_scopes_by_observation[obs_id] = {self_scope}

                    benchmark_by_key: dict[
                        tuple[int, int, str, str],
                        tuple[date | None, int, str, int | None, int | None, list[str]],
                    ] = {}
                    scope_member_counts: dict[tuple[str, str], set[int]] = {}
                    for (
                        target_key,
                        horizon,
                        kind,
                        ref,
                        endpoint,
                        member_count,
                        quality,
                        cov_num,
                        cov_den,
                        reasons,
                    ) in benchmark_rows.get(t0, ()):
                        if horizon not in horizons:
                            benchmark_incomplete.append("BENCHMARK_HORIZON_INVALID")
                            continue
                        if not target_key.startswith("OBS:"):
                            benchmark_incomplete.append("BENCHMARK_TARGET_KEY_INVALID")
                            continue
                        try:
                            obs_id = int(target_key[4:])
                        except ValueError:
                            benchmark_incomplete.append("BENCHMARK_TARGET_KEY_INVALID")
                            continue
                        if obs_id not in benchmark_observation_ids:
                            continue
                        scope = (kind, ref)
                        benchmark_by_key[(obs_id, horizon, kind, ref)] = (
                            endpoint,
                            member_count,
                            quality,
                            cov_num,
                            cov_den,
                            reasons,
                        )
                        scope_member_counts.setdefault(scope, set()).add(member_count)

                    expected_benchmark_keys = {
                        (obs_id, horizon, kind, ref)
                        for obs_id, scopes in expected_scopes_by_observation.items()
                        for horizon in horizons
                        for kind, ref in scopes
                    }
                    benchmark_expected["stock.formal_forward_benchmarks"] = len(
                        expected_benchmark_keys
                    )
                    if set(benchmark_by_key) != expected_benchmark_keys:
                        benchmark_incomplete.append("BENCHMARK_KEYSET_INCOMPLETE")

                    non_pit_no_snapshot_cache: dict[tuple[str, str], bool] = {}

                    def _is_confirmed_honest_unknown_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        """核验独立 Oracle 已证无法冻结篮子的 scope 是否按合同诚实写入 0 成员与精确原因。"""
                        if scope in non_pit_no_snapshot_cache:
                            return non_pit_no_snapshot_cache[scope]
                        kind_s, ref_s = scope
                        if (
                            scope in frozen_valid_scopes
                            or t0_members_map.get(scope)
                            or benchmark_member_counts.get(t0, {}).get(scope, 0) != 0
                        ):
                            non_pit_no_snapshot_cache[scope] = False
                            return False
                        pit_flag = True in (unfrozen_scope_pits.get(scope) or {False})
                        oracle = _get_member_oracle(pit_flag)
                        expected_reasons: set[str] = set()
                        if kind_s == "MARKET":
                            if not oracle["universe_complete"] and oracle.get(
                                "upstream_progress_complete"
                            ):
                                expected_reasons = {"T0_RESEARCH_UNIVERSE_INCOMPLETE"}
                            elif (
                                oracle["universe_complete"]
                                and oracle.get("market_eligible") is False
                            ):
                                expected_reasons = {
                                    "COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE"
                                }
                            else:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                        elif kind_s == "PRIMARY_INDUSTRY" and ref_s == "UNRESOLVED":
                            expected_reasons = {"T0_PRIMARY_INDUSTRY_UNKNOWN"}
                        elif kind_s == "SUPPORT_CONCEPT" and ref_s == "UNRESOLVED":
                            expected_reasons = {
                                "T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT",
                                "T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                                "T0_LOO_SUPPORT_CONCEPT_FACT_MISSING",
                                "T0_LOO_CANDIDATE_SET_MISSING",
                                "T0_LOO_CANDIDATE_SET_INCOMPLETE_OR_CONFLICTED",
                                "T0_SUPPORT_CONCEPT_NOT_SELECTED_OR_UNKNOWN",
                            }
                        elif kind_s in {
                            "SELF_BASKET",
                            "PRIMARY_INDUSTRY",
                            "SUPPORT_CONCEPT",
                        }:
                            if kind_s == "SELF_BASKET" and ref_s.startswith(
                                "ROTATION_EPISODE:"
                            ):
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                            board_key_tuple: tuple[str, str] | None = None
                            if kind_s == "PRIMARY_INDUSTRY":
                                board_key_tuple = ("INDUSTRY", ref_s)
                            elif kind_s == "SUPPORT_CONCEPT":
                                board_key_tuple = ("CONCEPT", ref_s)
                            else:
                                b_kind, sep, b_id = ref_s.partition(":")
                                if sep and b_kind in {"INDUSTRY", "CONCEPT"}:
                                    board_key_tuple = (b_kind, b_id)
                            exp_m = (
                                oracle["tdx_members_by_board"].get(board_key_tuple)
                                if board_key_tuple is not None
                                else None
                            )
                            if exp_m is not None:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                            unavail_reason = (
                                oracle.get("tdx_board_unavailable_reason", {}).get(
                                    board_key_tuple
                                )
                                if board_key_tuple is not None
                                else None
                            )
                            if unavail_reason:
                                expected_reasons = {f"{kind_s}_{unavail_reason}"}
                            elif oracle.get("tdx_non_pit_only_confirmed") is True:
                                expected_reasons = {
                                    f"{kind_s}_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT"
                                }
                            else:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                        else:
                            non_pit_no_snapshot_cache[scope] = False
                            return False

                        scope_rows = [
                            (h_val, row_val)
                            for (
                                _o_id,
                                h_val,
                                k_val,
                                r_val,
                            ), row_val in benchmark_by_key.items()
                            if k_val == kind_s and r_val == ref_s
                        ]
                        if not scope_rows:
                            non_pit_no_snapshot_cache[scope] = False
                            return False
                        all_honest = True
                        for h_val, (
                            ep_val,
                            mc_val,
                            q_val,
                            _cn,
                            _cd,
                            rs_val,
                        ) in scope_rows:
                            exp_ep = endpoints[h_val]
                            due_flag = exp_ep is not None and exp_ep <= cutoff
                            reason_set = {str(x) for x in (rs_val or ())}
                            if mc_val != 0 or not (reason_set & expected_reasons):
                                all_honest = False
                                break
                            if due_flag:
                                if ep_val != exp_ep or q_val != "UNKNOWN":
                                    all_honest = False
                                    break
                            else:
                                if ep_val is not None or q_val != "NOT_DUE":
                                    all_honest = False
                                    break
                        non_pit_no_snapshot_cache[scope] = all_honest
                        return all_honest

                    def _is_confirmed_non_pit_no_t0_snapshot_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        return _is_confirmed_honest_unknown_scope(scope)

                    rotation_unresolved_cache: dict[tuple[str, str], bool] = {}

                    def _is_confirmed_rotation_unresolved_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        if scope in rotation_unresolved_cache:
                            return rotation_unresolved_cache[scope]
                        if scope != ("SELF_BASKET", "ROTATION_UNRESOLVED"):
                            rotation_unresolved_cache[scope] = False
                            return False
                        if (
                            scope in frozen_valid_scopes
                            or t0_members_map.get(scope)
                            or benchmark_member_counts.get(t0, {}).get(scope, 0) != 0
                        ):
                            rotation_unresolved_cache[scope] = False
                            return False
                        scope_rows = [
                            (h_val, row_val)
                            for (
                                _o_id,
                                h_val,
                                k_val,
                                r_val,
                            ), row_val in benchmark_by_key.items()
                            if (k_val, r_val) == scope
                        ]
                        if not scope_rows:
                            rotation_unresolved_cache[scope] = False
                            return False
                        all_honest = True
                        for h_val, (
                            ep_val,
                            mc_val,
                            q_val,
                            _cn,
                            _cd,
                            rs_val,
                        ) in scope_rows:
                            exp_ep = endpoints[h_val]
                            due_flag = exp_ep is not None and exp_ep <= cutoff
                            reason_set = {str(x) for x in (rs_val or ())}
                            if (
                                mc_val != 0
                                or "T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS"
                                not in reason_set
                            ):
                                all_honest = False
                                break
                            if due_flag:
                                if ep_val != exp_ep or q_val != "UNKNOWN":
                                    all_honest = False
                                    break
                            else:
                                if ep_val is not None or q_val != "NOT_DUE":
                                    all_honest = False
                                    break
                        rotation_unresolved_cache[scope] = all_honest
                        return all_honest

                    for (obs_id, horizon, kind, ref), (
                        endpoint,
                        _member_count,
                        quality,
                        _cov_num,
                        _cov_den,
                        reasons,
                    ) in benchmark_by_key.items():
                        expected_endpoint = endpoints[horizon]
                        is_due = (
                            expected_endpoint is not None
                            and expected_endpoint <= cutoff
                        )
                        if is_due and (
                            endpoint != expected_endpoint
                            or (
                                not _forward_output_is_complete(
                                    quality, reasons, benchmark_kind=kind
                                )
                                and not (
                                    quality == "UNKNOWN"
                                    and (
                                        _is_confirmed_non_pit_no_t0_snapshot_scope(
                                            (kind, ref)
                                        )
                                        or _is_confirmed_rotation_unresolved_scope(
                                            (kind, ref)
                                        )
                                    )
                                )
                            )
                        ):
                            benchmark_incomplete.append("BENCHMARK_DUE_KEY_NOT_MATURE")
                        if not is_due and not (
                            (endpoint is None and quality == "NOT_DUE")
                            or (
                                endpoint is not None
                                and endpoint > cutoff
                                and _forward_output_is_complete(
                                    quality, reasons, benchmark_kind=kind
                                )
                            )
                        ):
                            benchmark_incomplete.append(
                                "BENCHMARK_FUTURE_KEY_STATE_INVALID"
                            )

                    def _expected_member_fields(
                        member: Mapping[str, Any] | tuple[Any, ...],
                    ) -> tuple[Any, ...]:
                        if isinstance(member, tuple):
                            return member
                        p0 = member.get("p0")
                        if member.get("p0_quality") != "OBSERVED":
                            p0 = None
                        p0_pair = (
                            (p0.numerator, p0.denominator)
                            if isinstance(p0, Fraction)
                            else (None, None)
                        )
                        weight = member.get("weight")
                        weight_pair = (
                            (weight.numerator, weight.denominator)
                            if isinstance(weight, Fraction)
                            else (None, None)
                        )
                        return (
                            member.get("source_symbol"),
                            *p0_pair,
                            str(member.get("p0_quality") or "UNKNOWN"),
                            member.get("coordinate_id"),
                            str(member.get("coordinate_quality") or "UNKNOWN"),
                            member.get("price_source_capture_id"),
                            *weight_pair,
                        )

                    scopes_to_verify = (
                        {
                            scope
                            for scopes in expected_scopes_by_observation.values()
                            for scope in scopes
                        }
                        | set(scope_member_counts)
                        | set(t0_members_map)
                    )
                    member_oracle_complete = True
                    independent_member_total = 0
                    for scope in sorted(scopes_to_verify):
                        counts = scope_member_counts.get(scope, set())
                        if counts and len(counts) != 1:
                            benchmark_incomplete.append(
                                "BENCHMARK_T0_MEMBER_COUNT_CONFLICT"
                            )
                        actual_member_count = benchmark_member_counts.get(t0, {}).get(
                            scope, 0
                        )
                        if (
                            t0,
                            scope[0],
                            scope[1],
                        ) in duplicate_benchmark_member_scopes:
                            benchmark_incomplete.append(
                                "BENCHMARK_FIXED_MEMBER_DUPLICATE_ENTITY_KEY"
                            )
                        actual_members = t0_members_map.get(scope, {})
                        if (
                            scope in frozen_valid_scopes
                            and scope not in unfrozen_scope_pits
                        ):
                            # 已合法冻结的基准成员集：后继到期校验独立PG成员结构完整性、P0 齐备性与汇总计数一致。
                            if not _frozen_members_structurally_valid(
                                scope[0], actual_members
                            ):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            t0_suspended = suspended_symbols_by_t0.get(t0, ())
                            active_p0_quals = [
                                m[3]
                                for m in actual_members.values()
                                if str(m[0]) not in t0_suspended
                            ]
                            if not frozen_benchmark_members_have_complete_p0(
                                active_p0_quals
                            ):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FROZEN_MEMBER_T0_PRICE_INCOMPLETE"
                                )
                            if counts and next(iter(counts)) != actual_member_count:
                                benchmark_incomplete.append(
                                    "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                )
                            independent_member_total += actual_member_count
                            continue

                        scope_pits = unfrozen_scope_pits.get(scope) or {False}
                        # B4: 只要未冻结scope包含L/LATE观察，必须按严格PIT核验，绝不借H非PIT证据冒充L。
                        pit_for_scope = True in scope_pits
                        member_oracle = _get_member_oracle(pit_for_scope)
                        if scope == ("MARKET", "MARKET_UNIVERSE"):
                            if not member_oracle["universe_complete"]:
                                if not _is_confirmed_honest_unknown_scope(scope):
                                    benchmark_incomplete.append(
                                        "T0_MARKET_MEMBER_EXPECTED_ID_SET_UNVERIFIABLE"
                                    )
                                    expected_members = None
                                else:
                                    expected_members = None
                            else:
                                expected_members = member_oracle.get("market_members")
                        elif scope[0] == "PRIMARY_INDUSTRY":
                            expected_members = member_oracle[
                                "tdx_members_by_board"
                            ].get(("INDUSTRY", scope[1]))
                        elif scope[0] == "SUPPORT_CONCEPT":
                            if scope[1] == "UNRESOLVED":
                                expected_members = (
                                    {}
                                    if (
                                        confirmed_na_support_obs
                                        and not unfrozen_support_unresolved_obs
                                    )
                                    else None
                                )
                            else:
                                expected_members = member_oracle[
                                    "tdx_members_by_board"
                                ].get(("CONCEPT", scope[1]))
                        elif scope[0] == "SELF_BASKET":
                            expected_members = (
                                rotation_member_expected_by_scope_pit.get(
                                    (pit_for_scope, scope[0], scope[1])
                                )
                            )
                            if expected_members is None and not scope[1].startswith(
                                "ROTATION_EPISODE:"
                            ):
                                board_kind, separator, board_id = scope[1].partition(
                                    ":"
                                )
                                if separator and board_kind in {"INDUSTRY", "CONCEPT"}:
                                    expected_members = member_oracle[
                                        "tdx_members_by_board"
                                    ].get((board_kind, board_id))
                        else:
                            expected_members = None
                        if expected_members is None:
                            if _is_confirmed_non_pit_no_t0_snapshot_scope(
                                scope
                            ) or _is_confirmed_rotation_unresolved_scope(scope):
                                continue
                            member_oracle_complete = False
                            if scope[0] == "MARKET":
                                benchmark_incomplete.append(
                                    "MARKET_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                            elif scope[0] == "SELF_BASKET":
                                benchmark_incomplete.append(
                                    "SELF_BASKET_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                            else:
                                benchmark_incomplete.append(
                                    "STOCK_SECTOR_REFERENCE_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                        else:
                            expected_fields = {
                                str(entity_id): _expected_member_fields(member)
                                for entity_id, member in expected_members.items()
                            }
                            if set(actual_members) != set(expected_fields):
                                benchmark_incomplete.append(
                                    f"{scope[0]}_MEMBER_ENTITY_KEYSET_MISMATCH"
                                )
                            if actual_member_count != len(expected_fields):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            expected_cap_ids_for_scope = sorted(
                                {
                                    int(v[6])
                                    for v in expected_fields.values()
                                    if type(v[6]) is int and v[6] > 0
                                }
                            )
                            rebased_cap_ids_for_scope: set[int] = set()
                            if expected_cap_ids_for_scope:
                                cursor.execute(
                                    """SELECT capture_id
                                       FROM stock.source_captures
                                       WHERE capture_id=ANY(%s::bigint[])
                                         AND parser_contract='BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'""",
                                    (expected_cap_ids_for_scope,),
                                )
                                rebased_cap_ids_for_scope = {
                                    int(r[0]) for r in cursor.fetchall()
                                }
                            for entity_id in set(actual_members) & set(expected_fields):
                                actual = actual_members[entity_id]
                                actual_p0 = (
                                    _fast_fraction_pair(actual[1], actual[2])
                                    if actual[1] is not None and actual[2] is not None
                                    else (
                                        None
                                        if actual[1] is None and actual[2] is None
                                        else "INVALID"
                                    )
                                )
                                actual_weight = (
                                    _fast_fraction_pair(actual[7], actual[8])
                                    if actual[7] is not None and actual[8] is not None
                                    else None
                                )
                                expected = expected_fields[entity_id]
                                expected_p0 = (
                                    _fast_fraction_pair(expected[1], expected[2])
                                    if expected[1] is not None
                                    and expected[2] is not None
                                    else (
                                        None
                                        if expected[1] is None and expected[2] is None
                                        else "INVALID"
                                    )
                                )
                                expected_weight = (
                                    _fast_fraction_pair(expected[7], expected[8])
                                    if expected[7] is not None
                                    and expected[8] is not None
                                    else None
                                )
                                # 合法供应方除权换基后，原 T0 冻结成员表严格保留旧 T0 p0 与旧捕获 ID 不得篡改；
                                # 只要证券、权重与原冻结观测质量有效且当前 PG 捕获为合法换基捕获，即合法放行原冻结证据。
                                supplier_rebased_frozen_member = (
                                    actual[0] == expected[0]
                                    and actual[7:9] == expected[7:9]
                                    and actual_weight == expected_weight
                                    and actual[3] == "OBSERVED"
                                    and isinstance(actual_p0, Fraction)
                                    and actual_p0 > 0
                                    and expected[3] == "OBSERVED"
                                    and type(expected[6]) is int
                                    and expected[6] in rebased_cap_ids_for_scope
                                    and actual[6] != expected[6]
                                )
                                if not supplier_rebased_frozen_member and (
                                    actual[0] != expected[0]
                                    or actual[1:3] != expected[1:3]
                                    or actual[3:7] != expected[3:7]
                                    or actual_p0 != expected_p0
                                    or actual[7:9] != expected[7:9]
                                    or actual_weight != expected_weight
                                ):
                                    benchmark_incomplete.append(
                                        f"{scope[0]}_MEMBER_P0_COORDINATE_OR_WEIGHT_MISMATCH"
                                    )
                            independent_member_total += len(expected_fields)
                            if counts and next(iter(counts)) != len(expected_fields):
                                benchmark_incomplete.append(
                                    "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                )
                    benchmark_expected["stock.formal_forward_benchmark_members"] = (
                        independent_member_total if member_oracle_complete else -1
                    )

                    if any(
                        obs_id not in m5_observation_ids for obs_id in controls_by_obs
                    ):
                        benchmark_incomplete.append(
                            "M5_CONTROL_PRESENT_FOR_NON_STOCK_OBSERVATION"
                        )
                    if cohort_status != "AVAILABLE":
                        benchmark_incomplete.append(
                            cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                        )
                    unfrozen_m5_obs_ids = sorted(m5_observation_ids - frozen_m5_obs_ids)
                    expected_control_rows = sum(
                        len(controls_by_obs[obs_id]) for obs_id in frozen_m5_obs_ids
                    )
                    m5_oracle_complete = cohort_status == "AVAILABLE"
                    if unfrozen_m5_obs_ids:
                        from stock_a.domain.formal_forward_benchmarks import (
                            M5Candidate,
                            match_m5_controls_for_t0,
                        )

                        cursor.execute(
                            """SELECT id,rule_id,entity_id,source_symbol,
                                      t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                                      t0_rps20_num,t0_rps20_den,t0_rps20_quality,
                                      t0_pos60_num,t0_pos60_den,t0_pos60_quality,
                                      t0_amt20_num,t0_amt20_den,t0_amt20_quality,
                                      t0_industry_id,t0_board_type,t0_is_st,t0_safety_gate_passed,
                                      t0_industry_quality,t0_board_quality,t0_is_st_quality,
                                      t0_safety_gate_quality,time_lane
                               FROM stock.formal_research_observations
                               WHERE t0_session=%s AND entity_type='STOCK'
                                 AND id=ANY(%s::bigint[])
                               ORDER BY id""",
                            (t0, unfrozen_m5_obs_ids),
                        )
                        target_inputs_by_id = {
                            int(row[0]): row for row in cursor.fetchall()
                        }

                        def _fraction_pair(
                            num: Any, den: Any, quality: str
                        ) -> Fraction | None:
                            if quality != "OBSERVED" or num is None or den is None:
                                return None
                            return _fast_fraction_pair(num, den)

                        def _potential_unknown_m5_candidate(
                            target: M5Candidate,
                            candidate: M5Candidate,
                            *,
                            industry_snapshot_present: bool = False,
                        ) -> bool:
                            if (
                                candidate.entity_id == target.entity_id
                                or candidate.rule_state == "TRUE"
                            ):
                                return False
                            if candidate.safety_gate_passed is False:
                                return False
                            if (
                                target.board_type is not None
                                and candidate.board_type is not None
                                and candidate.board_type != target.board_type
                            ):
                                return False
                            if (
                                target.is_st is not None
                                and candidate.is_st is not None
                                and candidate.is_st != target.is_st
                            ):
                                return False
                            if (
                                target.industry_id is not None
                                and candidate.industry_id is not None
                                and candidate.industry_id != target.industry_id
                            ):
                                return False
                            if (
                                industry_snapshot_present
                                and target.industry_id is not None
                                and candidate.industry_id is None
                            ):
                                return False
                            if candidate.p0 is not None and candidate.p0 <= 0:
                                return False
                            if candidate.amt20 is not None and candidate.amt20 <= 0:
                                return False
                            if target.rps20 is not None and candidate.rps20 is not None:
                                if abs(candidate.rps20 - target.rps20) > Fraction(10):
                                    return False
                            if target.pos60 is not None and candidate.pos60 is not None:
                                if abs(candidate.pos60 - target.pos60) > Fraction(1, 5):
                                    return False
                            if (
                                target.amt20 is not None
                                and target.amt20 > 0
                                and candidate.amt20 is not None
                                and candidate.amt20 > 0
                            ):
                                ratio = candidate.amt20 / target.amt20
                                if ratio < Fraction(1, 2) or ratio > Fraction(2):
                                    return False
                            return (
                                candidate.rule_state != "FALSE"
                                or candidate.safety_gate_passed is not True
                                or candidate.board_type is None
                                or candidate.is_st is None
                                or candidate.industry_id is None
                                or candidate.p0 is None
                                or candidate.rps20 is None
                                or candidate.pos60 is None
                                or candidate.amt20 is None
                            )

                        def _observation_matches_source_candidate(
                            observation: tuple[Any, ...], candidate: Mapping[str, Any]
                        ) -> bool:
                            (
                                _obs_id,
                                _rule_id,
                                _entity_id,
                                _symbol,
                                p0_num,
                                p0_den,
                                p0_quality,
                                rps_num,
                                rps_den,
                                rps_quality,
                                pos_num,
                                pos_den,
                                pos_quality,
                                amt_num,
                                amt_den,
                                amt_quality,
                                industry_id,
                                board_type,
                                is_st,
                                safety,
                                industry_quality,
                                board_quality,
                                is_st_quality,
                                safety_quality,
                                _time_lane,
                            ) = observation
                            target_values = {
                                "p0": _fraction_pair(p0_num, p0_den, str(p0_quality)),
                                "rps20": _fraction_pair(
                                    rps_num, rps_den, str(rps_quality)
                                ),
                                "pos60": _fraction_pair(
                                    pos_num, pos_den, str(pos_quality)
                                ),
                                "amt20": _fraction_pair(
                                    amt_num, amt_den, str(amt_quality)
                                ),
                                "industry_id": (
                                    str(industry_id)
                                    if industry_quality in {"OBSERVED", "NON_PIT"}
                                    and industry_id is not None
                                    else None
                                ),
                                "board_type": (
                                    str(board_type)
                                    if board_quality == "OBSERVED"
                                    and board_type is not None
                                    else None
                                ),
                                "is_st": is_st if is_st_quality == "OBSERVED" else None,
                                "safety_gate_passed": (
                                    safety if safety_quality == "OBSERVED" else None
                                ),
                            }
                            qualities_match = (
                                (p0_quality == "OBSERVED")
                                == (candidate["p0_quality"] == "OBSERVED")
                                and (rps_quality == "OBSERVED")
                                == (candidate["rps20_quality"] == "OBSERVED")
                                and (pos_quality == "OBSERVED")
                                == (candidate["pos60_quality"] == "OBSERVED")
                                and (amt_quality == "OBSERVED")
                                == (candidate["amt20_quality"] == "OBSERVED")
                                and (industry_quality in {"OBSERVED", "NON_PIT"})
                                == (
                                    candidate["industry_quality"]
                                    in {"OBSERVED", "NON_PIT"}
                                )
                                and (board_quality == "OBSERVED")
                                == (candidate["board_quality"] == "OBSERVED")
                                and (is_st_quality == "OBSERVED")
                                == (candidate["is_st_quality"] == "OBSERVED")
                                and (safety_quality == "OBSERVED")
                                == (candidate["safety_quality"] == "OBSERVED")
                            )
                            return (
                                candidate["rule_state"] == "TRUE"
                                and qualities_match
                                and all(
                                    target_values[field] == candidate[field]
                                    for field in target_values
                                )
                            )

                        candidate_pool_by_pit_rule: dict[
                            tuple[bool, str], list[Any]
                        ] = {}
                        for obs_id in unfrozen_m5_obs_ids:
                            actual_rows = controls_by_obs.get(obs_id, ())
                            target_row = target_inputs_by_id.get(obs_id)
                            expected_rows: list[tuple[Any, ...]] | None = None
                            target_identity_valid = True
                            if target_row is None:
                                m5_oracle_complete = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_OBSERVATION_INPUTS_MISSING"
                                )
                                continue
                            obs_pit = str(target_row[24]) != "H"
                            member_oracle = _get_member_oracle(obs_pit)
                            if cohort_status == "AVAILABLE" and bool(
                                member_oracle["universe_complete"]
                            ):
                                member_oracle = _get_member_oracle(
                                    obs_pit, require_m5=True
                                )
                            obs_m5_oracle_ok = _m5_control_candidate_oracle_complete(
                                stock_observation_ids=(obs_id,),
                                universe_complete=bool(
                                    member_oracle["universe_complete"]
                                ),
                                m5_inputs_complete=bool(
                                    member_oracle.get("m5_inputs_complete")
                                ),
                                cohort_status=cohort_status,
                            )
                            if not obs_m5_oracle_ok:
                                # 若因当日存在未映射身份股导致研究总体未闭合，但上游进度完整且 Cohort 可用，
                                # 按 §11.9 生产端必须诚实落单行 (0, None, None, 'UNKNOWN', 0, None, None)。
                                if (
                                    not member_oracle["universe_complete"]
                                    and bool(
                                        member_oracle.get("upstream_progress_complete")
                                    )
                                    and cohort_status == "AVAILABLE"
                                ):
                                    expected_rows = [
                                        (0, None, None, "UNKNOWN", 0, None, None)
                                    ]
                                    actual_normalized_u: list[tuple[Any, ...]] = [
                                        (
                                            row[0],
                                            str(row[1]) if row[1] is not None else None,
                                            str(row[2]) if row[2] is not None else None,
                                            row[3],
                                            row[4],
                                            _fraction_pair(row[5], row[6], "OBSERVED")
                                            if row[5] is not None and row[6] is not None
                                            else None,
                                            _fraction_pair(row[7], row[8], "OBSERVED")
                                            if row[7] is not None and row[8] is not None
                                            else None,
                                        )
                                        for row in actual_rows
                                    ]
                                    if actual_normalized_u != expected_rows:
                                        benchmark_incomplete.append(
                                            "M5_CONTROL_RANK_ID_SYMBOL_DISTANCE_WEIGHT_OR_STATUS_MISMATCH"
                                        )
                                    expected_control_rows += len(expected_rows)
                                    continue
                                m5_oracle_complete = False
                                benchmark_incomplete.append(
                                    "M5_CANDIDATE_UNIVERSE_OR_STABLE_INPUTS_NOT_INDEPENDENTLY_REBUILT"
                                )
                                continue
                            (
                                _target_id,
                                rule_id,
                                target_entity_id,
                                target_symbol,
                                p0_num,
                                p0_den,
                                p0_quality,
                                rps_num,
                                rps_den,
                                rps_quality,
                                pos_num,
                                pos_den,
                                pos_quality,
                                amt_num,
                                amt_den,
                                amt_quality,
                                target_industry,
                                target_board,
                                target_is_st,
                                target_safety,
                                target_industry_quality,
                                target_board_quality,
                                target_is_st_quality,
                                target_safety_quality,
                                _obs_lane,
                            ) = target_row
                            target_entity_id = str(target_entity_id)
                            target_symbol = str(target_symbol or "")
                            if (
                                member_oracle["entity_by_symbol"].get(target_symbol)
                                != target_entity_id
                            ):
                                m5_oracle_complete = False
                                target_identity_valid = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_STABLE_IDENTITY_NOT_VERIFIED"
                                )
                            verified_industry = member_oracle[
                                "verified_industry_by_entity"
                            ].get(target_entity_id)
                            industry_id = (
                                str(target_industry)
                                if target_industry_quality in {"OBSERVED", "NON_PIT"}
                                and target_industry is not None
                                and verified_industry == str(target_industry)
                                else None
                            )
                            target = M5Candidate(
                                entity_id=target_entity_id,
                                source_symbol=target_symbol,
                                rule_state="TRUE",
                                safety_gate_passed=(
                                    target_safety
                                    if target_safety_quality == "OBSERVED"
                                    else None
                                ),
                                board_type=(
                                    str(target_board)
                                    if target_board_quality == "OBSERVED"
                                    and target_board is not None
                                    else None
                                ),
                                is_st=(
                                    target_is_st
                                    if target_is_st_quality == "OBSERVED"
                                    else None
                                ),
                                industry_id=industry_id,
                                p0=_fraction_pair(p0_num, p0_den, str(p0_quality)),
                                rps20=_fraction_pair(
                                    rps_num, rps_den, str(rps_quality)
                                ),
                                pos60=_fraction_pair(
                                    pos_num, pos_den, str(pos_quality)
                                ),
                                amt20=_fraction_pair(
                                    amt_num, amt_den, str(amt_quality)
                                ),
                            )
                            source_target = member_oracle[
                                "m5_evaluation_candidates"
                            ].get((str(rule_id), target_entity_id))
                            target_features_match = (
                                source_target is not None
                                and source_target["source_symbol"] == target_symbol
                                and _observation_matches_source_candidate(
                                    target_row, source_target
                                )
                            )
                            if not target_features_match:
                                m5_oracle_complete = False
                                target_identity_valid = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_FEATURES_DIFFER_FROM_INDEPENDENT_SOURCE_CANDIDATE"
                                )
                            pool_key = (obs_pit, str(rule_id))
                            candidate_pool = candidate_pool_by_pit_rule.get(pool_key)
                            if candidate_pool is None:
                                candidate_pool = [
                                    M5Candidate(
                                        **{
                                            field: candidate[field]
                                            for field in (
                                                "entity_id",
                                                "source_symbol",
                                                "rule_state",
                                                "safety_gate_passed",
                                                "board_type",
                                                "is_st",
                                                "industry_id",
                                                "p0",
                                                "rps20",
                                                "pos60",
                                                "amt20",
                                            )
                                        }
                                    )
                                    for (
                                        candidate_rule,
                                        _entity,
                                    ), candidate in member_oracle[
                                        "m5_evaluation_candidates"
                                    ].items()
                                    if candidate_rule == str(rule_id)
                                ]
                                candidate_pool_by_pit_rule[pool_key] = candidate_pool
                            obs_ind_snapshot_present = bool(
                                member_oracle.get("industry_snapshot_present")
                            )
                            kernel_match = match_m5_controls_for_t0(
                                target, candidate_pool
                            )
                            if any(
                                _potential_unknown_m5_candidate(
                                    target,
                                    candidate,
                                    industry_snapshot_present=obs_ind_snapshot_present,
                                )
                                for candidate in candidate_pool
                            ):
                                kernel_match = {
                                    "match_status": "UNKNOWN",
                                    "match_k": 0,
                                    "controls": [],
                                }
                            match_status = str(kernel_match["match_status"])
                            match_k = int(kernel_match["match_k"])
                            if match_status == "MATCHED":
                                expected_rows = [
                                    (
                                        int(control["rank"]),
                                        str(control["entity_id"]),
                                        str(control["source_symbol"]),
                                        match_status,
                                        match_k,
                                        control["distance"],
                                        control["weight"],
                                    )
                                    for control in kernel_match["controls"]
                                ]
                            else:
                                expected_rows = [
                                    (0, None, None, match_status, match_k, None, None)
                                ]
                            if not target_identity_valid:
                                expected_rows = None
                            if expected_rows is None:
                                benchmark_incomplete.append(
                                    "M5_CONTROL_MEMBER_IDS_NOT_INDEPENDENTLY_REBUILT_FROM_T0_CANDIDATES"
                                )
                                continue
                            actual_normalized: list[tuple[Any, ...]] = []
                            for row in actual_rows:
                                (
                                    rank,
                                    entity_id,
                                    symbol,
                                    status,
                                    match_k,
                                    dist_num,
                                    dist_den,
                                    weight_num,
                                    weight_den,
                                ) = row
                                distance = (
                                    _fraction_pair(dist_num, dist_den, "OBSERVED")
                                    if dist_num is not None and dist_den is not None
                                    else None
                                )
                                weight = (
                                    _fraction_pair(weight_num, weight_den, "OBSERVED")
                                    if weight_num is not None and weight_den is not None
                                    else None
                                )
                                actual_normalized.append(
                                    (
                                        rank,
                                        str(entity_id)
                                        if entity_id is not None
                                        else None,
                                        str(symbol) if symbol is not None else None,
                                        status,
                                        match_k,
                                        distance,
                                        weight,
                                    )
                                )
                            if actual_normalized != expected_rows:
                                benchmark_incomplete.append(
                                    "M5_CONTROL_RANK_ID_SYMBOL_DISTANCE_WEIGHT_OR_STATUS_MISMATCH"
                                )
                            expected_control_rows += len(expected_rows)
                    benchmark_expected["stock.formal_m5_matched_controls"] = (
                        expected_control_rows if m5_oracle_complete else -1
                    )

                    expected_m5_keys = {
                        (obs_id, horizon, variant)
                        for obs_id in m5_observation_ids
                        for horizon in due
                        for variant in variants
                    }
                    actual_m5 = m5_rows.get(t0, {})
                    actual_stock_m5 = {
                        key for key in actual_m5 if key[0] in m5_observation_ids
                    }
                    non_stock_m5 = {
                        key for key in actual_m5 if key[0] not in m5_observation_ids
                    }
                    actual_due_m5 = {key for key in actual_stock_m5 if key[1] in due}
                    actual_invalid_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] not in horizons or key[2] not in variants
                    }
                    later_mature_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] in horizons
                        and key[1] not in due
                        and key[2] in variants
                        and _forward_output_is_complete(
                            actual_m5[key][0], actual_m5[key][1]
                        )
                    }
                    actual_invalid_later_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] in horizons
                        and key[1] not in due
                        and key[2] in variants
                        and key not in later_mature_m5
                    }
                    if (
                        actual_due_m5 != expected_m5_keys
                        or non_stock_m5
                        or actual_invalid_m5
                        or actual_invalid_later_m5
                    ):
                        benchmark_incomplete.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                    for obs_id, horizon, _variant in expected_m5_keys:
                        outcome = actual_m5.get((obs_id, horizon, _variant))
                        is_due = (
                            endpoints[horizon] is not None
                            and endpoints[horizon] <= cutoff
                        )
                        quality = outcome[0] if outcome is not None else None
                        reasons = outcome[1] if outcome is not None else ()
                        if (
                            quality is None
                            or (
                                is_due
                                and not _forward_output_is_complete(quality, reasons)
                            )
                            or (not is_due and quality != "NOT_DUE")
                        ):
                            benchmark_incomplete.append(
                                "M5_OUTCOME_MATURITY_SCOPE_INCOMPLETE"
                            )
                    benchmark_expected["stock.formal_m5_control_outcomes"] = len(
                        expected_m5_keys
                    ) + len(later_mature_m5)

                structure_obs_ids = all_observation_ids
                expected_structure_keys = {
                    (obs_id, horizon)
                    for obs_id in structure_obs_ids
                    for horizon, endpoint in due.items()
                    if endpoint <= cutoff
                }
                actual_structure = structure_rows.get(t0, {})
                actual_due_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids and key[1] in due
                }
                invalid_structure_keys = {
                    key
                    for key in actual_structure
                    if key[0] not in structure_obs_ids or key[1] not in horizons
                }
                later_mature_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids
                    and key[1] in horizons
                    and key[1] not in due
                    and actual_structure.get(key) != "NOT_DUE"
                }
                invalid_later_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids
                    and key[1] in horizons
                    and key[1] not in due
                    and key not in later_mature_structure
                }
                if (
                    actual_due_structure != expected_structure_keys
                    or invalid_structure_keys
                    or invalid_later_structure
                    or any(
                        actual_structure.get(key) == "NOT_DUE"
                        for key in expected_structure_keys
                    )
                ):
                    structure_incomplete.append("STRUCTURE_DUE_KEYSET_INCOMPLETE")
                if cohort_status != "AVAILABLE":
                    structure_incomplete.append(
                        cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                    )
                structure_expected["stock.formal_structure_first_events"] = len(
                    expected_structure_keys
                ) + len(later_mature_structure)

                if benchmark_incomplete:
                    chunk_benchmark_work.append(t0)
                if structure_incomplete and due:
                    chunk_structure_work.append(t0)
                chunk_by_session[t0.isoformat()] = {
                    "due_horizons": tuple(sorted(due)),
                    "observation_count": len(all_observation_ids),
                    "benchmark_observation_count": len(benchmark_observation_ids),
                    "cohort_status": cohort_status,
                    "cohort_reason": cohort_reason,
                    "formal_benchmark_m5_complete": not benchmark_incomplete,
                    "formal_benchmark_m5_reason_codes": sorted(
                        set(benchmark_incomplete)
                    ),
                    "formal_benchmark_m5_expected_rows": benchmark_expected,
                    "formal_structure_events_complete": not structure_incomplete,
                    "formal_structure_events_reason_codes": sorted(
                        set(structure_incomplete)
                    ),
                    "formal_structure_events_expected_rows": structure_expected,
                    "empty_scope_unmapped_stock_count": unknown_stock_scope_rows,
                    "empty_scope_unknown_evaluation_count": unknown_cohort_evaluation_rows,
                }
            bw_set = set(chunk_benchmark_work)
            sw_set = set(chunk_structure_work)
            for day_item in chunk_days:
                chunk_results.append(
                    (
                        day_item,
                        day_item in bw_set,
                        day_item in sw_set,
                        chunk_by_session[day_item.isoformat()],
                    )
                )
            return chunk_results

        if len(t0_list) >= 4:
            num_workers = min(4, len(t0_list))
            day_buckets: list[list[date]] = [[] for _ in range(num_workers)]
            for idx_d, day_d in enumerate(t0_list):
                day_buckets[idx_d % num_workers].append(day_d)

            def _run_t0_bucket(
                days_part: list[date],
            ) -> list[tuple[date, bool, bool, dict[str, Any]]]:
                with source_raw._transaction(
                    config, write=False, statement_timeout_ms=90000
                ) as (_w_conn, w_cur, _w_id):
                    return _eval_t0_chunk(days_part, w_cur)

            per_day_out: dict[date, tuple[bool, bool, dict[str, Any]]] = {}
            with ThreadPoolExecutor(max_workers=num_workers) as pool:
                for part_res in pool.map(_run_t0_bucket, [b for b in day_buckets if b]):
                    for day_item, is_bw, is_sw, payload_item in part_res:
                        per_day_out[day_item] = (is_bw, is_sw, payload_item)
            for day_item in t0_list:
                is_bw, is_sw, payload_item = per_day_out[day_item]
                if is_bw:
                    benchmark_work.append(day_item)
                if is_sw:
                    structure_work.append(day_item)
                by_session[day_item.isoformat()] = payload_item
        else:
            for day_item, is_bw, is_sw, payload_item in _eval_t0_chunk(t0_list, cursor):
                if is_bw:
                    benchmark_work.append(day_item)
                if is_sw:
                    structure_work.append(day_item)
                by_session[day_item.isoformat()] = payload_item
        result = {
            "status": "AVAILABLE",
            "formal_benchmark_m5_work_sessions": tuple(benchmark_work),
            "formal_structure_events_work_sessions": tuple(structure_work),
            "by_session": by_session,
            "database_write_attempted": False,
        }
        if len(_MATURATION_SCOPE_MEM_CACHE) >= 8:
            _MATURATION_SCOPE_MEM_CACHE.clear()
        cached_copy = copy.deepcopy(result)
        _MATURATION_SCOPE_MEM_CACHE[mat_cache_key] = cached_copy
        _MATURATION_SCOPE_MEM_CACHE[early_mat_cache_key] = copy.deepcopy(cached_copy)
        return result


def read_formal_focus_expected_keys_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
) -> dict[str, Any]:
    """独立从完成D2 episode与既有活动Focus重建指定日应有队列键。"""
    completion = check_d2_lifecycle_day_completion_in_cursor(
        cursor,
        target_session=target_session,
        calendar_id=calendar_id,
        rule_identity=rule_identity,
    )
    if not completion.get("is_complete"):
        return {
            "status": "NOT_COMPUTED",
            "reason_code": completion.get("reason") or "D2_LIFECYCLE_NOT_COMPUTED",
            "expected_episode_ids": (),
            "actual_episode_ids": (),
        }
    cursor.execute(
        """SELECT s.episode_id,s.display_maturity,s.effective_eligibility_value,
                  s.effective_eligibility_quality,s.validity_value,s.validity_quality,
                  s.health_quality,s.tracking,s.exit_ordinal,s.exit_reason
           FROM stock.d2_episode_day_states s
           JOIN stock.d2_episodes e USING (episode_id)
           WHERE s.session_date=%s AND s.entity_type='STOCK'
             AND e.entity_type='STOCK' AND s.calendar_id=%s AND s.rule_identity=%s
           ORDER BY s.episode_id""",
        (target_session, calendar_id, rule_identity),
    )
    current_rows = cursor.fetchall()
    cursor.execute(
        """SELECT DISTINCT ON (episode_id) episode_id,tracking_status
           FROM stock.formal_focus_episode_day_facts
           WHERE target_session<%s
           ORDER BY episode_id,target_session DESC""",
        (target_session,),
    )
    previous_status = {str(row[0]): str(row[1]) for row in cursor.fetchall()}
    live_states = {"ACTIVE", "PAUSED_UNKNOWN", "PAUSED_NOT_QUALIFIED"}
    expected: set[str] = set()
    for row in current_rows:
        (
            episode_id,
            maturity,
            eligible,
            eligible_quality,
            validity,
            validity_quality,
            _health_quality,
            tracking,
            exit_ordinal,
            exit_reason,
        ) = row
        terminal = exit_ordinal is not None and exit_reason in {
            "INVALIDATED",
            "EXPIRED",
            "EXITED",
        }
        if terminal and str(exit_reason).upper() == "INVALIDATED":
            terminal = validity_quality == "OBSERVED" and validity == "INVALIDATED"
        quality_known = (
            eligible_quality == "OBSERVED" and validity_quality == "OBSERVED"
        )
        active = (
            quality_known
            and eligible is True
            and maturity in {"WARM", "CONFIRMED"}
            and tracking == "ACTIVE"
        )
        if terminal or active or previous_status.get(str(episode_id)) in live_states:
            expected.add(str(episode_id))
    # 已跟踪但当日缺少精确D2行的活动Episode，生产者会以PAUSED_UNKNOWN保留，期望键集合必须同步纳入。
    for prev_episode_id, prev_state in previous_status.items():
        if prev_state in live_states:
            expected.add(prev_episode_id)
    cursor.execute(
        """SELECT episode_id FROM stock.formal_focus_episode_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    actual = {str(row[0]) for row in cursor.fetchall()}
    cursor.execute(
        """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table='stock.formal_focus_episode_day_facts'
             AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                      AND p.expected_rows IS NULL)
           ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
           LIMIT 1""",
        (target_session,),
    )
    focus_progress = cursor.fetchone()
    progress_complete = bool(
        focus_progress is not None
        and focus_progress[0] in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
        and focus_progress[1] is not None
        and focus_progress[2] is not None
        and focus_progress[3] is not None
        and int(focus_progress[1]) == int(focus_progress[2])
        and len(actual) == int(focus_progress[1])
    )
    return {
        "status": "AVAILABLE" if expected == actual else "INCOMPLETE",
        "reason_code": None
        if expected == actual
        else "FORMAL_FOCUS_EPISODE_KEYSET_MISMATCH",
        "progress_complete": progress_complete,
        "expected_episode_ids": tuple(sorted(expected)),
        "actual_episode_ids": tuple(sorted(actual)),
        "expected_rows": len(expected),
        "actual_rows": len(actual),
    }


def read_formal_focus_expected_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
) -> dict[str, Any]:
    """在单一只读快照中重建并核对指定Focus日期的episode短键集合。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        return read_formal_focus_expected_keys_in_cursor(
            cursor,
            target_session=target_session,
            calendar_id=calendar_id,
            rule_identity=rule_identity,
        )


def read_formal_cohort_evaluation_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    rule_ids: Sequence[str],
) -> dict[str, Any]:
    """以已完成BaoStock名录/基础资料和TDX/R03板块目录独立重建Cohort评价短键。"""
    from datetime import datetime, timezone

    from stock_a.domain.formal_cohort_registration import (
        classify_code_level_stock_identity,
    )
    from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS
    from stock_a.storage.postgres.formal_cohort import (
        ALL_FORMAL_COHORT_RULES,
        FORMAL_SECTOR_RULES,
        FORMAL_STOCK_RULES,
    )

    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or not isinstance(rule_ids, Sequence)
        or isinstance(rule_ids, (str, bytes))
        or not rule_ids
        or any(
            not isinstance(rule, str) or rule not in ALL_FORMAL_COHORT_RULES
            for rule in rule_ids
        )
        or len(set(rule_ids)) != len(rule_ids)
    ):
        raise DataJobPgError(
            "FORMAL_COHORT_KEY_SCOPE_INVALID",
            "Cohort评价键核验须绑定截止内目标日及唯一注册规则切片",
        )
    rules = tuple(sorted(rule_ids))
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        expected_stock_entities: list[str] = []
        stock_roster_error: str | None = None
        if set(rules) & set(FORMAL_STOCK_RULES):
            cursor.execute(
                """SELECT d.source_capture_id, count(*)::bigint
                   FROM stock.source_baostock_session_directory d
                   JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                   WHERE d.session_date=%s
                     AND c.provider='BAOSTOCK'
                     AND c.range_start_session<=%s
                     AND c.range_end_session>=%s
                     AND c.range_end_session<=%s
                   GROUP BY d.source_capture_id""",
                (target_session, target_session, target_session, research_cutoff),
            )
            day_caps = [
                (int(r[0]), int(r[1]))
                for r in cursor.fetchall()
                if r[0] is not None and int(r[1]) > 0
            ]
            if not day_caps:
                stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
            elif len(day_caps) > 1:
                stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_CAPTURE_AMBIGUOUS"
            else:
                capture_id, day_actual_cnt = day_caps[0]
                day_verified = False
                # 1) 优先核验逐日完成证据（支持正常滚动窗口部分日期被后续合法捕获替换）
                cursor.execute(
                    """SELECT p.status,p.completed_at,p.expected_rows,p.verified_rows
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.source_baostock_session_directory'
                         AND p.source_capture_id=%s
                         AND NOT (
                             p.status='NO_CHANGE'
                             AND p.completed_at IS NULL
                             AND p.expected_rows IS NULL
                         )
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session, capture_id),
                )
                day_prog = cursor.fetchone()
                if (
                    day_prog is not None
                    and str(day_prog[0])
                    in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                    and day_prog[1] is not None
                    and day_prog[2] is not None
                    and day_prog[3] is not None
                    and int(day_prog[2]) == int(day_prog[3])
                    and int(day_prog[2]) == day_actual_cnt
                ):
                    day_verified = True
                else:
                    # 2) 兼容既有未被滚动替换的历史整窗累计完成证据
                    cursor.execute(
                        """SELECT p.target_session,p.status,p.completed_at,
                                  p.expected_rows,p.verified_rows
                           FROM stock.data_job_progress p
                           JOIN stock.data_jobs j ON j.job_id=p.job_id
                           WHERE p.target_session<=%s
                             AND p.business_table='stock.source_baostock_session_directory'
                             AND p.source_capture_id=%s
                             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                             AND p.completed_at IS NOT NULL
                             AND p.expected_rows IS NOT NULL
                             AND p.verified_rows=p.expected_rows
                           ORDER BY p.target_session DESC,
                                    COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                           LIMIT 1""",
                        (research_cutoff, capture_id),
                    )
                    win_prog = cursor.fetchone()
                    if win_prog is not None and win_prog[0] >= target_session:
                        cursor.execute(
                            """SELECT count(*)::bigint
                               FROM stock.source_baostock_session_directory
                               WHERE source_capture_id=%s AND session_date<=%s""",
                            (capture_id, win_prog[0]),
                        )
                        if int(cursor.fetchone()[0] or 0) == int(win_prog[3]):
                            day_verified = True
                if not day_verified:
                    stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
                else:
                    cursor.execute(
                        """SELECT source_symbol,market,board,session_code_name,trade_status
                           FROM stock.source_baostock_session_directory
                           WHERE source_capture_id=%s AND session_date=%s
                           ORDER BY source_symbol""",
                        (capture_id, target_session),
                    )
                    selected_directory = list(cursor.fetchall())
                    if (
                        not selected_directory
                        or len(selected_directory) != day_actual_cnt
                    ):
                        stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
                    else:
                        source_symbols = [str(row[0]) for row in selected_directory]
                        if len(set(source_symbols)) != len(source_symbols):
                            stock_roster_error = (
                                "BAOSTOCK_SESSION_DIRECTORY_DUPLICATE_SYMBOL"
                            )
                        else:
                            # 独立读取研究截止内已完成最近 stock_basic，按 §11.8 推导代码级身份键
                            def _ts_rank(val: Any) -> datetime:
                                if isinstance(val, datetime):
                                    return (
                                        val.astimezone(timezone.utc)
                                        if val.tzinfo is not None
                                        else val.replace(tzinfo=timezone.utc)
                                    )
                                return datetime.min.replace(tzinfo=timezone.utc)

                            cursor.execute(
                                """SELECT DISTINCT ON (p.source_capture_id)
                                          p.source_capture_id,p.expected_rows,p.verified_rows,p.status,
                                          p.completed_at,c.validated_at,c.range_end_session
                                   FROM stock.data_job_progress p
                                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                                   JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
                                   WHERE p.target_session<=%s
                                     AND p.business_table='stock.source_baostock_stock_basic'
                                     AND p.source_capture_id IS NOT NULL
                                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                                     AND p.completed_at IS NOT NULL
                                     AND c.provider='BAOSTOCK'
                                     AND c.range_end_session IS NOT NULL
                                     AND c.range_end_session<=%s
                                   ORDER BY p.source_capture_id,COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
                                (research_cutoff, research_cutoff),
                            )
                            basic_candidates = [
                                row
                                for row in cursor.fetchall()
                                if row[1] is not None and row[2] is not None
                            ]
                            basic_candidates.sort(
                                key=lambda r: (_ts_rank(r[5]), _ts_rank(r[4])),
                                reverse=True,
                            )
                            basic_by_symbol: dict[str, tuple[Any, ...]] = {}
                            for (
                                b_cap,
                                b_exp,
                                b_ver,
                                _b_st,
                                b_comp,
                                b_val,
                                _b_end,
                            ) in basic_candidates:
                                if int(b_exp) != int(b_ver) or b_comp is None:
                                    continue
                                cursor.execute(
                                    """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
                                       FROM stock.source_baostock_stock_basic
                                       WHERE source_capture_id=%s
                                       ORDER BY source_symbol""",
                                    (b_cap,),
                                )
                                b_rows = list(cursor.fetchall())
                                if len(b_rows) == int(b_exp):
                                    sel_rank = (_ts_rank(b_val), _ts_rank(b_comp))
                                    conflict = False
                                    for peer in basic_candidates:
                                        peer_rank = (
                                            _ts_rank(peer[5]),
                                            _ts_rank(peer[4]),
                                        )
                                        if peer[0] == b_cap or peer_rank != sel_rank:
                                            continue
                                        cursor.execute(
                                            """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
                                               FROM stock.source_baostock_stock_basic
                                               WHERE source_capture_id=%s
                                               ORDER BY source_symbol""",
                                            (peer[0],),
                                        )
                                        peer_rows = list(cursor.fetchall())
                                        if (
                                            len(peer_rows) == int(peer[1])
                                            and peer_rows != b_rows
                                        ):
                                            conflict = True
                                            break
                                    if not conflict:
                                        basic_by_symbol = {
                                            str(r[0]): tuple(r[1:]) for r in b_rows
                                        }
                                    break
                            for sym_v, mkt_v, brd_v, _nm, _ts in selected_directory:
                                _u_st, ent_id, _iq = classify_code_level_stock_identity(
                                    symbol=str(sym_v),
                                    market=str(mkt_v) if mkt_v is not None else None,
                                    board=str(brd_v) if brd_v is not None else None,
                                    basic=basic_by_symbol.get(str(sym_v)),
                                    target_session=target_session,
                                )
                                expected_stock_entities.append(ent_id)

        board_keys: list[tuple[str, str]] = []
        sector_roster_error: str | None = None
        if set(rules) & set(FORMAL_SECTOR_RULES):
            cursor.execute(
                """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                          p.expected_rows,p.verified_rows,p.completed_at
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.target_session=%s
                     AND p.business_table='stock.tdx_sector_members'
                     AND p.industry_snapshot_id IS NOT NULL
                     AND p.concept_snapshot_id IS NOT NULL
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND p.completed_at IS NOT NULL
                     AND p.expected_rows IS NOT NULL
                     AND p.verified_rows=p.expected_rows
                   ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                   LIMIT 1""",
                (target_session,),
            )
            sector_progress = cursor.fetchone()
            if sector_progress is None:
                # 初始化回看历史输出日时，TDX成员快照按研究截止日采集一次并由该日与历史日共用；
                # 仅回退到同截止日内已完整核验的最近一笔 COMPLETED TDX 进度（仍做成员总数读回核验）。
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                              p.expected_rows,p.verified_rows,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.business_table='stock.tdx_sector_members'
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, research_cutoff),
                )
                sector_progress = cursor.fetchone()
            if sector_progress is not None:
                industry_id, concept_id, expected_rows, verified_rows, _completed = (
                    sector_progress
                )
                snapshot_ids = [int(industry_id), int(concept_id)]
                cursor.execute(
                    """SELECT count(*) FROM stock.tdx_sector_members m
                       JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                       WHERE c.snapshot_id=ANY(%s::bigint[])""",
                    (snapshot_ids,),
                )
                if int(cursor.fetchone()[0] or 0) != int(expected_rows):
                    sector_roster_error = "TDX_SECTOR_ROSTER_READBACK_MISMATCH"
                else:
                    cursor.execute(
                        """SELECT DISTINCT board_kind,board_native_id
                           FROM stock.tdx_sector_catalog
                           WHERE snapshot_id=ANY(%s::bigint[])
                             AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))
                           ORDER BY board_kind,board_native_id""",
                        (snapshot_ids, sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)),
                    )
                    board_keys = [
                        (str(row[0]), str(row[1])) for row in cursor.fetchall()
                    ]
                    if not board_keys:
                        sector_roster_error = "R03_SECTOR_UNIVERSE_NOT_AVAILABLE"
            else:
                sector_roster_error = "COMPLETE_TDX_BOARD_CATALOG_NOT_PROVEN"

        expected_by_rule: dict[str, tuple[tuple[str, str, str], ...]] = {}
        status_by_rule: dict[str, str] = {}
        reason_by_rule: dict[str, str | None] = {}
        for rule_id in rules:
            if rule_id in FORMAL_STOCK_RULES:
                expected_by_rule[rule_id] = tuple(
                    (rule_id, "STOCK", ent_id) for ent_id in expected_stock_entities
                )
                if stock_roster_error:
                    status_by_rule[rule_id] = "NOT_COMPUTED"
                    reason_by_rule[rule_id] = stock_roster_error
            else:
                expected_by_rule[rule_id] = tuple(
                    (
                        rule_id,
                        "INDUSTRY" if board_kind == "INDUSTRY" else "CONCEPT",
                        board_id,
                    )
                    for board_kind, board_id in board_keys
                )
                if sector_roster_error:
                    status_by_rule[rule_id] = "NOT_COMPUTED"
                    reason_by_rule[rule_id] = sector_roster_error
        cursor.execute(
            """SELECT rule_id,entity_type,entity_id
               FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND rule_id=ANY(%s::text[])
               ORDER BY rule_id,entity_type,entity_id""",
            (target_session, list(rules)),
        )
        actual_by_rule: dict[str, list[tuple[str, str, str]]] = {
            rule_id: [] for rule_id in rules
        }
        for rule_id, entity_type, entity_id in cursor.fetchall():
            actual_by_rule[str(rule_id)].append(
                (str(rule_id), str(entity_type), str(entity_id))
            )
        expected_normalized = {
            rule_id: tuple(sorted(keys)) for rule_id, keys in expected_by_rule.items()
        }
        actual_normalized = {
            rule_id: tuple(sorted(keys)) for rule_id, keys in actual_by_rule.items()
        }
        for rule_id in rules:
            if rule_id in status_by_rule:
                continue
            status_by_rule[rule_id] = (
                "AVAILABLE"
                if actual_normalized[rule_id] == expected_normalized[rule_id]
                else "INCOMPLETE"
            )
            reason_by_rule[rule_id] = (
                None
                if status_by_rule[rule_id] == "AVAILABLE"
                else "FORMAL_COHORT_EVALUATION_KEYSET_MISMATCH"
            )
        available_count = sum(
            status == "AVAILABLE" for status in status_by_rule.values()
        )
        return {
            "status": "AVAILABLE"
            if available_count == len(rules)
            else "PARTIAL"
            if available_count
            else "NOT_COMPUTED",
            "reason_code": None
            if available_count == len(rules)
            else "RULE_SLICE_INCOMPLETE",
            "status_by_rule": status_by_rule,
            "reason_by_rule": reason_by_rule,
            "expected_keys_by_rule": expected_normalized,
            "actual_keys_by_rule": actual_normalized,
            "expected_rows_by_rule": {
                rule_id: len(keys) for rule_id, keys in expected_normalized.items()
            },
            "actual_rows_by_rule": {
                rule_id: len(keys) for rule_id, keys in actual_normalized.items()
            },
        }


def read_formal_cohort_event_subrow_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    rule_id: str,
    calendar_id: str,
    expected_evaluation_keys: Sequence[tuple[str, str, str]],
) -> dict[str, Any]:
    """从已闭合R04准入/父峰事实独立重建指定D0规则的子行短键。"""
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or rule_id not in ALL_FORMAL_COHORT_RULES
        or not isinstance(expected_evaluation_keys, Sequence)
        or isinstance(expected_evaluation_keys, (str, bytes))
        or any(
            not isinstance(item, tuple) or len(item) != 3 or item[0] != rule_id
            for item in expected_evaluation_keys
        )
    ):
        raise DataJobPgError(
            "FORMAL_COHORT_SUBROW_SCOPE_INVALID",
            "Cohort子行核验须绑定截止内目标日、单一注册规则及独立评价键集",
        )

    expected_eval = set(expected_evaluation_keys)
    expected_subrow_keys: set[tuple[str, str]] = set()
    stock_rule_to_scenario = {
        "STOCK_D0_LAUNCH_CONFIRM": "LAUNCH_CONFIRM",
        "STOCK_D0_RECOVERY_TURN": "RECOVERY_TURN",
        "STOCK_D0_STRONG_PULLBACK": "STRONG_PULLBACK",
        "STOCK_D0_TREND_CONTINUE": "TREND_CONTINUE",
    }
    scenario = stock_rule_to_scenario.get(rule_id)

    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        if rule_id in stock_rule_to_scenario:
            expected_entities = {
                str(key[2]) for key in expected_eval if key[1] == "STOCK"
            }
            symbol_to_entity: dict[str, str] = {}
            for entity in expected_entities:
                if entity.startswith("UNMAPPED:"):
                    sym_mapped = entity.removeprefix("UNMAPPED:")
                elif entity.startswith("EXCLUDED:"):
                    sym_mapped = entity.removeprefix("EXCLUDED:")
                else:
                    sym_mapped = entity
                if not sym_mapped or (
                    sym_mapped in symbol_to_entity
                    and symbol_to_entity[sym_mapped] != entity
                ):
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "FORMAL_COHORT_STABLE_ID_SOURCE_LINK_UNAVAILABLE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                symbol_to_entity[sym_mapped] = entity
            cursor.execute(
                """SELECT entity_id,source_symbol,universe_status
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s AND rule_id=%s AND entity_type='STOCK'
                   ORDER BY entity_id""",
                (target_session, rule_id),
            )
            evaluation_rows = cursor.fetchall()
            actual_eval = {(rule_id, "STOCK", str(row[0])) for row in evaluation_rows}
            if actual_eval != expected_eval:
                return {
                    "status": "INCOMPLETE",
                    "reason_code": "FORMAL_COHORT_EVALUATION_KEYS_CHANGED_DURING_SUBROW_READBACK",
                    "expected_keys": (),
                    "actual_keys": (),
                    "expected_rows": None,
                    "actual_rows": None,
                }
            entity_by_symbol: dict[str, tuple[str, str]] = {}
            for entity, symbol, universe_status in evaluation_rows:
                symbol_text = str(symbol) if symbol is not None else ""
                if not symbol_text or symbol_to_entity.get(symbol_text) != str(entity):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "FORMAL_COHORT_EVALUATION_SOURCE_IDENTITY_MISMATCH",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                entity_by_symbol[symbol_text] = (str(entity), str(universe_status))

            if scenario in {"LAUNCH_CONFIRM", "RECOVERY_TURN"}:
                cursor.execute(
                    """SELECT p.source_capture_id,p.expected_rows,p.verified_rows,
                              p.status,p.completed_at,c.range_end_session
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.source_d0_formal_admission_day_facts'
                         AND p.source_capture_id IS NOT NULL
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                         AND c.provider='BAOSTOCK'
                         AND c.range_end_session<=%s
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session, research_cutoff),
                )
                progress = cursor.fetchone()
                if progress is None:
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "FORMAL_ADMISSION_SOURCE_PROGRESS_NOT_COMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                (
                    capture_id,
                    expected_rows,
                    verified_rows,
                    _status,
                    completed_at,
                    _end,
                ) = progress
                cursor.execute(
                    """SELECT count(*)::bigint,
                              count(DISTINCT source_capture_id)::bigint,
                              min(source_capture_id)::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session,),
                )
                day_adm_total, day_adm_cap_cnt, day_adm_cap = cursor.fetchone()
                effective_capture_id = (
                    int(day_adm_cap)
                    if int(day_adm_cap_cnt or 0) == 1
                    and day_adm_cap is not None
                    and int(day_adm_total or 0) == int(expected_rows)
                    else capture_id
                )
                cursor.execute(
                    """SELECT count(*)::bigint,count(DISTINCT (source_symbol,scenario))::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session, effective_capture_id),
                )
                total_rows, distinct_rows = cursor.fetchone()
                if (
                    completed_at is None
                    or int(expected_rows) != int(verified_rows)
                    or int(total_rows) != int(expected_rows)
                    or int(distinct_rows) != int(expected_rows)
                ):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "FORMAL_ADMISSION_SOURCE_KEYSET_INCOMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": int(expected_rows),
                        "actual_rows": int(total_rows),
                    }
                cursor.execute(
                    """SELECT source_symbol,raw_role,raw_state,admission_status,event_id,
                              calendar_id
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s AND scenario=%s
                       ORDER BY source_symbol""",
                    (target_session, effective_capture_id, scenario),
                )
                admission_rows = cursor.fetchall()
                for (
                    symbol,
                    raw_role,
                    raw_state,
                    admission_status,
                    event_id,
                    admission_calendar_id,
                ) in admission_rows:
                    if admission_calendar_id != calendar_id:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_CALENDAR_ID_MISMATCH",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    symbol_text = str(symbol)
                    mapped = entity_by_symbol.get(symbol_text)
                    if mapped is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_SYMBOL_OUTSIDE_CLOSED_ROSTER",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    entity_id, universe_status = mapped
                    if admission_status != "READY":
                        continue
                    if raw_role != "FORMAL" or raw_state != "TRUE" or event_id is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_READY_EVENT_IDENTITY_INVALID",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    if universe_status == "EXCLUDED":
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_READY_FOR_EXCLUDED_ENTITY",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    expected_subrow_keys.add((entity_id, str(event_id)))
            else:
                cursor.execute(
                    """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.d0_parent_scenario_detail_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                detail_progress = cursor.fetchone()
                if detail_progress is None:
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "D0_PARENT_DETAIL_SOURCE_PROGRESS_NOT_COMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                cursor.execute(
                    """SELECT count(*)::bigint
                       FROM stock.d0_parent_scenario_detail_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                actual_detail_rows = int(cursor.fetchone()[0] or 0)
                expected_detail_rows = int(detail_progress[1])
                if (
                    detail_progress[0]
                    not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                    or detail_progress[3] is None
                    or int(detail_progress[2]) != expected_detail_rows
                    or actual_detail_rows != expected_detail_rows
                ):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "D0_PARENT_DETAIL_SOURCE_KEYSET_INCOMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": expected_detail_rows,
                        "actual_rows": actual_detail_rows,
                    }
                cursor.execute(
                    """SELECT source_symbol,parent_episode_id,peak_ordinal_key,event_id
                       FROM stock.d0_parent_scenario_detail_facts
                       WHERE target_session=%s AND scenario=%s
                       ORDER BY source_symbol,parent_episode_id,peak_ordinal_key,event_id""",
                    (target_session, scenario),
                )
                detail_rows = cursor.fetchall()
                for (
                    symbol,
                    parent_episode_id,
                    peak_ordinal_key,
                    event_id,
                ) in detail_rows:
                    symbol_text = str(symbol)
                    mapped = entity_by_symbol.get(symbol_text)
                    if mapped is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "D0_PARENT_DETAIL_SYMBOL_OUTSIDE_CLOSED_ROSTER",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    entity_id, universe_status = mapped
                    if universe_status == "EXCLUDED":
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "D0_PARENT_DETAIL_FOR_EXCLUDED_ENTITY",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    event_suffix = str(event_id) if event_id is not None else ""
                    expected_subrow_keys.add(
                        (
                            entity_id,
                            f"{parent_episode_id}:{int(peak_ordinal_key)}:{event_suffix}",
                        )
                    )

        cursor.execute(
            """SELECT s.entity_id,s.sub_event_key,e.rule_id,e.entity_type,e.entity_id
               FROM stock.formal_cohort_event_subrows s
               LEFT JOIN stock.formal_cohort_evaluations e ON e.id=s.evaluation_id
               WHERE s.target_session=%s AND s.rule_id=%s
               ORDER BY s.entity_id,s.sub_event_key""",
            (target_session, rule_id),
        )
        actual_rows = cursor.fetchall()
        if any(
            row[2] != rule_id or row[3] != "STOCK" or str(row[4]) != str(row[0])
            for row in actual_rows
        ):
            return {
                "status": "INCOMPLETE",
                "reason_code": "FORMAL_COHORT_SUBROW_EVALUATION_LINK_MISMATCH",
                "expected_keys": tuple(sorted(expected_subrow_keys)),
                "actual_keys": tuple(
                    sorted((str(row[0]), str(row[1])) for row in actual_rows)
                ),
                "expected_rows": len(expected_subrow_keys),
                "actual_rows": len(actual_rows),
            }
        actual_subrow_keys = {(str(row[0]), str(row[1])) for row in actual_rows}
        if actual_subrow_keys != expected_subrow_keys:
            return {
                "status": "INCOMPLETE",
                "reason_code": "FORMAL_COHORT_SUBROW_KEYSET_MISMATCH",
                "expected_keys": tuple(sorted(expected_subrow_keys)),
                "actual_keys": tuple(sorted(actual_subrow_keys)),
                "expected_rows": len(expected_subrow_keys),
                "actual_rows": len(actual_subrow_keys),
            }
    return {
        "status": "AVAILABLE",
        "reason_code": None,
        "expected_keys": tuple(sorted(expected_subrow_keys)),
        "actual_keys": tuple(sorted(actual_subrow_keys)),
        "expected_rows": len(expected_subrow_keys),
        "actual_rows": len(actual_subrow_keys),
    }


def read_business_table_count(
    cursor_or_conn: Any,
    *,
    business_table: str,
    target_session: date,
    research_cutoff: date | None = None,
    source_capture_id: int | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    producer_version: str | Sequence[str] | None = None,
    rule_ids: Sequence[str] | None = None,
    time_lane: str | None = None,
    calendar_revision: str | None = None,
    sector_snapshot_ids: Mapping[str, int] | None = None,
    followup_target_sessions: Sequence[date] | None = None,
) -> int:
    """按唯一有效业务日期与真实业务维度独立读回已提交行数。"""
    if (
        type(target_session) is not date
        or (
            research_cutoff is not None
            and (type(research_cutoff) is not date or target_session > research_cutoff)
        )
        or (
            rule_ids is not None
            and (
                not isinstance(rule_ids, Sequence)
                or isinstance(rule_ids, (str, bytes))
                or not rule_ids
                or any(
                    not isinstance(rule_id, str) or not rule_id for rule_id in rule_ids
                )
                or len(set(rule_ids)) != len(rule_ids)
            )
        )
        or (
            time_lane is not None
            and (
                business_table != "stock.formal_research_observations"
                or not isinstance(time_lane, str)
                or time_lane not in {"H", "L", "LATE"}
            )
        )
    ):
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_REQUIRED", "事实读回必须绑定不超过截止日的官方会话"
        )
    effective_cutoff = (
        research_cutoff if research_cutoff is not None else target_session
    )
    snapshots = [
        sector_snapshot_ids[kind]
        for kind in ("INDUSTRY", "CONCEPT")
        if isinstance(sector_snapshot_ids, Mapping)
        and type(sector_snapshot_ids.get(kind)) is int
    ]
    producer_versions = (
        [producer_version]
        if isinstance(producer_version, str)
        else list(producer_version or ())
    )
    queries = {
        "stock.source_captures": (
            """SELECT count(*) FROM stock.source_captures
               WHERE capture_id=%s AND provider IN ('BAOSTOCK','TDX')
                 AND range_end_session<=%s""",
            lambda: (source_capture_id, effective_cutoff),
        ),
        "stock.source_capture_requests": (
            """SELECT count(*) FROM stock.source_capture_requests
               WHERE capture_id=%s AND range_start_session<=%s
                 AND range_end_session>=%s AND range_end_session<=%s
                 AND EXISTS (
                     SELECT 1 FROM stock.source_captures c
                     WHERE c.capture_id=source_capture_requests.capture_id
                       AND c.provider='BAOSTOCK'
                 )""",
            lambda: (
                source_capture_id,
                target_session,
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.tdx_sector_source_snapshots": (
            "SELECT count(*) FROM stock.tdx_sector_source_snapshots WHERE snapshot_id=ANY(%s::bigint[])",
            lambda: (snapshots,),
        ),
        "stock.tdx_sector_catalog": (
            "SELECT count(*) FROM stock.tdx_sector_catalog WHERE snapshot_id=ANY(%s::bigint[])",
            lambda: (snapshots,),
        ),
        "stock.tdx_sector_members": (
            """SELECT count(*) FROM stock.tdx_sector_members m
               JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
               WHERE c.snapshot_id=ANY(%s::bigint[])""",
            lambda: (snapshots,),
        ),
        "stock.source_raw_daily": (
            """SELECT count(*) FROM stock.source_raw_daily d
               WHERE d.session_date=%s
                 AND d.session_date<=%s
                 AND (
                     %s::bigint IS NULL
                     OR d.source_capture_id=%s
                     OR d.raw_source_capture_id=%s
                     OR d.qfq_source_capture_id=%s
                 )
                 AND EXISTS (
                     SELECT 1 FROM stock.source_captures c
                     WHERE c.capture_id IN (
                         d.source_capture_id,
                         d.raw_source_capture_id,
                         d.qfq_source_capture_id
                     )
                       AND c.provider='BAOSTOCK'
                       AND c.range_end_session<=%s
                 )""",
            lambda: (
                target_session,
                effective_cutoff,
                source_capture_id,
                source_capture_id,
                source_capture_id,
                source_capture_id,
                effective_cutoff,
            ),
        ),
        "stock.source_symbol_price_profiles": (
            """SELECT count(*) FROM stock.source_symbol_price_profiles
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_scenario_day_facts": (
            """SELECT count(*) FROM stock.source_d0_scenario_day_facts
               WHERE target_session=%s
                 AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')""",
            lambda: (target_session,),
        ),
        "stock.source_pool_seed_day_facts": (
            """SELECT count(*) FROM stock.source_pool_seed_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_launch_day_facts": (
            """SELECT count(*) FROM stock.source_d0_launch_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d1_structure_day_facts": (
            """SELECT count(*) FROM stock.source_d1_structure_day_facts
               WHERE target_session=%s
                 AND (%s::int IS NULL OR d1_history_session_count=%s)""",
            lambda: (
                target_session,
                d1_history_session_count,
                d1_history_session_count,
            ),
        ),
        "stock.source_d1_material_anchor_day_facts": (
            """SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
               JOIN stock.source_d1_structure_day_facts d ON d.id=a.d1_structure_id
               WHERE d.target_session=%s
                 AND (%s::int IS NULL OR d.d1_history_session_count=%s)""",
            lambda: (
                target_session,
                d1_history_session_count,
                d1_history_session_count,
            ),
        ),
        "stock.source_research_enrollments": (
            """SELECT count(*) FROM stock.source_research_enrollments e
               JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
               WHERE d.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_formal_admission_day_facts": (
            """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
               WHERE target_session=%s
                 AND admission_contract='STOCK_A_D0_EVENT_ADMISSION_R1'
                 AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')""",
            lambda: (target_session,),
        ),
        "stock.source_t0_early_observation_facts": (
            """SELECT count(*)
               FROM stock.source_t0_early_observation_facts o
               WHERE o.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_rule_evaluations": (
            """SELECT count(*)
               FROM stock.source_rule_evaluations r
               WHERE r.target_session=%s
                 AND (%s=false OR r.rule_id=ANY(%s::text[]))""",
            lambda: (
                target_session,
                bool(rule_ids),
                list(rule_ids or ()),
            ),
        ),
        "stock.source_price_limit_day_facts": (
            """SELECT count(*) FROM stock.source_price_limit_day_facts
               WHERE target_session=%s
                 AND contract_version=%s AND calendar_revision=%s""",
            lambda: (
                target_session,
                producer_version,
                calendar_revision,
            ),
        ),
        "stock.source_limit_up_streak_day_facts": (
            """SELECT count(*) FROM stock.source_limit_up_streak_day_facts
               WHERE target_session=%s
                 AND contract_version=%s AND calendar_revision=%s""",
            lambda: (
                target_session,
                producer_version,
                calendar_revision,
            ),
        ),
        "stock.source_baostock_stock_basic": (
            """SELECT count(*) FROM stock.source_baostock_stock_basic
               WHERE source_capture_id=%s""",
            lambda: (source_capture_id,),
        ),
        "stock.source_baostock_session_directory": (
            """SELECT count(*) FROM stock.source_baostock_session_directory
               WHERE source_capture_id=%s AND session_date=%s""",
            lambda: (source_capture_id, target_session),
        ),
        "stock.source_market_index_daily": (
            """SELECT count(*) FROM stock.source_market_index_daily
               WHERE source_capture_id=%s AND session_date<=%s""",
            lambda: (source_capture_id, target_session),
        ),
        "stock.source_cross_section_day_facts": (
            """SELECT count(*) FROM stock.source_cross_section_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_cross_section_endpoints": (
            """SELECT count(*) FROM stock.source_cross_section_endpoints
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_index_day_facts": (
            """SELECT count(*) FROM stock.source_market_index_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_environment_day_facts": (
            """SELECT count(*) FROM stock.source_market_environment_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_forward_path_facts": (
            """SELECT count(*) FROM stock.source_forward_path_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_cohort_group_stats": (
            """SELECT count(*) FROM stock.source_cohort_group_stats
               WHERE target_session=%s AND research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.formal_focus_episode_day_facts": (
            "SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_cohort_evaluations": (
            """SELECT count(*) FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (target_session, bool(rule_ids), list(rule_ids or ())),
        ),
        "stock.formal_cohort_event_subrows": (
            """SELECT count(*) FROM stock.formal_cohort_event_subrows
               WHERE target_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (target_session, bool(rule_ids), list(rule_ids or ())),
        ),
        "stock.formal_research_observations": (
            """SELECT count(*) FROM stock.formal_research_observations
               WHERE t0_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))
                 AND (%s::text IS NULL OR time_lane=%s)""",
            lambda: (
                target_session,
                bool(rule_ids),
                list(rule_ids or ()),
                time_lane,
                time_lane,
            ),
        ),
        "stock.formal_forward_benchmark_members": (
            "SELECT count(*) FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_forward_target_outcomes": (
            "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_forward_benchmarks": (
            "SELECT count(*) FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_m5_matched_controls": (
            "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_m5_control_outcomes": (
            """SELECT count(*) FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=%s""",
            lambda: (target_session,),
        ),
        "stock.formal_structure_first_events": (
            "SELECT count(*) FROM stock.formal_structure_first_events WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.source_fep_baseline_facts": (
            """SELECT count(*) FROM stock.source_fep_baseline_facts
               WHERE (
                   %s=true AND (
                       (summary_scope='T0' AND target_session=ANY(%s::date[]))
                       OR (
                           summary_scope='EQUAL_DATE'
                           AND source_capture_id IS NULL
                           AND period_start_session=%s
                           AND period_end_session=%s
                       )
                   )
               ) OR (
                   %s=false AND research_cutoff=%s
               )""",
            lambda: (
                bool(followup_target_sessions),
                list(followup_target_sessions or ()),
                min(followup_target_sessions)
                if followup_target_sessions
                else target_session,
                max(followup_target_sessions)
                if followup_target_sessions
                else target_session,
                bool(followup_target_sessions),
                effective_cutoff,
            ),
        ),
        "stock.source_research_observation_segment_days": (
            """SELECT count(*) FROM stock.source_research_observation_segment_days
               WHERE t0_session=%s
                 AND observation_session<=%s
                 AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (
                target_session,
                effective_cutoff,
                bool(rule_ids),
                list(rule_ids or ()),
            ),
        ),
        "stock.source_market_breadth_days": (
            """SELECT count(*) FROM stock.source_market_breadth_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_rps_pulse_t0_change_facts": (
            """SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_breadth_change_days": (
            """SELECT count(*) FROM stock.source_market_breadth_change_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_breadth_symbols": (
            """SELECT count(*) FROM stock.source_market_breadth_symbols
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_formal_market_breadth_facts": (
            """SELECT count(*) FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_participation_days": (
            """SELECT count(*) FROM stock.source_market_participation_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_participation_unknown_reasons": (
            """SELECT count(*) FROM stock.source_market_participation_unknown_reasons r
               JOIN stock.source_market_participation_days d
                 ON d.id=r.participation_day_id
               WHERE d.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_native_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_native_day_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_rotation_board_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_rotation_board_day_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_rotation_day_states": (
            """SELECT count(*) FROM stock.r03_sector_rotation_day_states s
               WHERE s.trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_overlap_clusters": (
            """SELECT count(*) FROM stock.r03_sector_overlap_clusters
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_loo_support_facts": (
            """SELECT count(*) FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.d2_episode_day_states": (
            """SELECT count(*) FROM stock.d2_episode_day_states
               WHERE session_date=%s""",
            lambda: (target_session,),
        ),
        "stock.d2_primary_episode_day_facts": (
            """SELECT count(*) FROM stock.d2_primary_episode_day_facts
               WHERE session_date=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_risk_day_facts": (
            """SELECT count(*) FROM stock.stock_risk_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_priority_day_facts": (
            """SELECT count(*) FROM stock.stock_priority_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_radar_day_events": (
            """SELECT count(*) FROM stock.stock_radar_day_events
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_near_miss_day_facts": (
            """SELECT count(*) FROM stock.stock_near_miss_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.d0_parent_scenario_detail_facts": (
            """SELECT count(*) FROM stock.d0_parent_scenario_detail_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_sector_cross_period_pulse_facts": (
            """SELECT count(*) FROM stock.source_sector_cross_period_pulse_facts p
               WHERE p.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_sector_pulse_adjacent_transitions": (
            """SELECT count(*)
               FROM stock.source_sector_pulse_adjacent_transitions t
               JOIN stock.source_sector_cross_period_pulse_facts previous
                 ON previous.id=t.previous_pulse_id
               JOIN stock.source_sector_cross_period_pulse_facts target
                 ON target.id=t.target_pulse_id
               WHERE previous.target_session=%s AND target.target_session=%s""",
            lambda: (
                (followup_target_sessions or (target_session,))[0],
                target_session,
            ),
        ),
        "stock.source_sector_pulse_followup_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_followup_facts f
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id=f.pulse_fact_id
               WHERE p.target_session=%s
                 AND (%s=false OR f.target_session=ANY(%s::date[]))""",
            lambda: (
                target_session,
                bool(followup_target_sessions),
                list(followup_target_sessions or ()),
            ),
        ),
        "stock.source_sector_pulse_cohort_group_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts g
               WHERE g.t0_session=%s AND g.research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.source_sector_pulse_cohort_reason_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_cohort_reason_facts r
               JOIN stock.source_sector_pulse_cohort_group_facts g
                 ON g.id=r.cohort_group_fact_id
               WHERE g.t0_session=%s AND g.research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
    }
    selected = queries.get(business_table)
    if selected is None:
        raise DataJobPgError("DATA_JOB_TABLE_REJECTED", "业务表不在任务进度读回白名单")
    sql, parameters = selected
    if business_table in {
        "stock.source_captures",
        "stock.source_capture_requests",
        "stock.source_raw_daily",
    } and (type(source_capture_id) is not int or source_capture_id <= 0):
        raise DataJobPgError(
            "DATA_JOB_READBACK_KEY_REQUIRED", "读回事实缺少真实来源捕获数字键"
        )
    if business_table in {
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    } and (not isinstance(sector_snapshot_ids, Mapping) or not snapshots):
        raise DataJobPgError(
            "DATA_JOB_READBACK_KEY_REQUIRED", "板块读回缺少行业/GN快照键"
        )
    if isinstance(cursor_or_conn, Mapping):
        with source_raw._transaction(
            cursor_or_conn, write=False, statement_timeout_ms=45000
        ) as (
            _connection,
            cursor,
            _scope,
        ):
            cursor.execute(sql, parameters())
            return int(cursor.fetchone()[0])
    if hasattr(cursor_or_conn, "execute"):
        cursor_or_conn.execute(sql, parameters())
        return int(cursor_or_conn.fetchone()[0])
    with cursor_or_conn.cursor() as cursor:
        cursor.execute(sql, parameters())
        return int(cursor.fetchone()[0])


def set_job_source_capture(
    config: Mapping[str, Any], *, job_id: UUID, source_capture_id: int
) -> None:
    """将运行任务绑定到一条真实BaoStock或TDX通用来源捕获。"""
    if (
        not isinstance(job_id, UUID)
        or type(source_capture_id) is not int
        or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "来源捕获键必须是正整数和有效任务UUID"
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            "SELECT source_capture_id,status FROM stock.data_jobs WHERE job_id=%s FOR UPDATE",
            (job_id,),
        )
        row = cursor.fetchone()
        if row is None:
            raise DataJobPgError("DATA_JOB_NOT_FOUND", "任务主记录不存在")
        if row[1] != "RUNNING":
            raise DataJobPgError(
                "DATA_JOB_STATE_CONFLICT", "只有运行任务可绑定来源捕获"
            )
        if row[0] is not None and int(row[0]) != source_capture_id:
            raise DataJobPgError(
                "DATA_JOB_SOURCE_CAPTURE_CONFLICT",
                "同一任务已绑定不同来源捕获；拒绝混用并要求显式新任务",
            )
        cursor.execute(
            "SELECT provider FROM stock.source_captures WHERE capture_id=%s",
            (source_capture_id,),
        )
        capture = cursor.fetchone()
        if capture is None or capture[0] not in {"BAOSTOCK", "TDX"}:
            raise DataJobPgError(
                "DATA_JOB_SOURCE_CAPTURE_NOT_FOUND", "来源捕获不存在或提供方身份无效"
            )
        cursor.execute(
            """UPDATE stock.data_jobs
               SET source_capture_id=%s,
                   updated_at=clock_timestamp()
               WHERE job_id=%s AND status='RUNNING'
                 AND (source_capture_id IS NULL OR source_capture_id=%s)""",
            (source_capture_id, job_id, source_capture_id),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError(
                "DATA_JOB_STATE_CONFLICT", "来源捕获无法绑定到运行任务"
            )


def read_reset_preflight_fingerprint(
    config: Mapping[str, Any], *, job_id: UUID
) -> str | None:
    if not isinstance(job_id, UUID):
        raise DataJobPgError("DATA_JOB_ID_INVALID", "重置任务ID无效")
    with source_raw._transaction(config, write=False) as (_connection, cursor, _scope):
        cursor.execute(
            "SELECT reset_preflight_fingerprint FROM stock.data_jobs WHERE job_id=%s",
            (job_id,),
        )
        row = cursor.fetchone()
    if row is None:
        raise DataJobPgError("DATA_JOB_NOT_FOUND", "重置任务主记录不存在")
    return str(row[0]) if row[0] is not None else None


def bind_reset_preflight_fingerprint(
    config: Mapping[str, Any], *, job_id: UUID, fingerprint: str
) -> None:
    if (
        not isinstance(job_id, UUID)
        or not isinstance(fingerprint, str)
        or len(fingerprint) != 64
        or any(char not in "0123456789abcdef" for char in fingerprint)
    ):
        raise DataJobPgError(
            "RESET_PREFLIGHT_FINGERPRINT_INVALID", "重置输入预检指纹必须为SHA-256"
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_jobs
               SET reset_preflight_fingerprint=%s,updated_at=clock_timestamp()
               WHERE job_id=%s AND mode='INITIALIZE'
                 AND initialization_mode='RESET_ALL_BUSINESS_FACTS'
                 AND status='RUNNING' AND reset_preview_fingerprint IS NOT NULL
                 AND (reset_preflight_fingerprint IS NULL
                      OR reset_preflight_fingerprint=%s)""",
            (fingerprint, job_id, fingerprint),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError(
                "RESET_INPUT_IDENTITY_CONFLICT",
                "重置任务已绑定不同的来源输入，拒绝覆盖或混用。",
            )


def recover_interrupted_jobs(config: Mapping[str, Any]) -> dict[str, int]:
    """服务重启时将残留RUNNING任务与单元标记为INTERRUPTED以便幂等重试。"""
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status='INTERRUPTED',error_code='PROCESS_RESTARTED',
                   error_message='服务进程在阶段完成前退出；重试将从已核验单元继续。',
                   updated_at=clock_timestamp()
               WHERE status='RUNNING'"""
        )
        progress_count = cursor.rowcount
        cursor.execute(
            """UPDATE stock.data_jobs
               SET status='INTERRUPTED',last_error_code='PROCESS_RESTARTED',
                   last_error_message='服务进程在任务完成前退出；重试将从已核验单元继续。',
                   updated_at=clock_timestamp(),completed_at=clock_timestamp()
               WHERE status='RUNNING'"""
        )
        job_count = cursor.rowcount
    return {"interrupted_jobs": job_count, "interrupted_units": progress_count}


def create_or_resume_job(
    config: Mapping[str, Any],
    *,
    job: Mapping[str, Any],
    progress: Sequence[Mapping[str, Any]],
    can_reuse_completed: bool = True,
    incomplete_unit_keys: set[tuple[str, date, str]] | None = None,
) -> dict[str, Any]:
    """以同一业务输入复用任务记录，并拒绝第二个并行写入任务。"""
    required = {
        "job_id",
        "request_key",
        "mode",
        "target_session",
        "research_cutoff",
        "history_session_count",
        "d0_output_session_count",
        "d1_output_session_count",
        "operation",
        "selected_modules",
        "module_output_session_counts",
        "calendar_id",
        "calendar_revision",
        "planned_units",
    }
    if not required.issubset(job):
        raise DataJobPgError("DATA_JOB_INPUT_INVALID", "任务输入缺少必要字段")
    selected_modules = job["selected_modules"]
    output_counts = job["module_output_session_counts"]
    initialization_mode = job.get("initialization_mode", "REUSE_RAW")
    daily_mode = job.get("daily_mode", "CUSTOM")
    profile_history_session_count = job.get(
        "profile_history_session_count", job["history_session_count"]
    )
    reset_preview_fingerprint = job.get("reset_preview_fingerprint")
    compat_source_fingerprint = job.get("source_version_fingerprint")
    if (
        not isinstance(compat_source_fingerprint, str)
        or len(compat_source_fingerprint) != 64
        or any(c not in "0123456789abcdef" for c in compat_source_fingerprint)
    ):
        compat_source_fingerprint = "0" * 64
    if (
        not isinstance(selected_modules, (list, tuple))
        or any(not isinstance(item, str) or not item for item in selected_modules)
        or len(selected_modules) != len(set(selected_modules))
        or not isinstance(output_counts, (list, tuple))
        or len(output_counts) != len(selected_modules)
        or any(
            type(item) is not int or not 1 <= item <= 32767 for item in output_counts
        )
        or job["operation"]
        not in {
            "FILL_MISSING",
            "RECOMPUTE",
            "CLEAR_DERIVED",
            "CLEAR_AND_REGENERATE",
        }
        or not isinstance(initialization_mode, str)
        or not initialization_mode.strip()
        or not isinstance(daily_mode, str)
        or not daily_mode.strip()
        or type(profile_history_session_count) is not int
        or not 1 <= profile_history_session_count <= 32767
        or (
            reset_preview_fingerprint is not None
            and (
                not isinstance(reset_preview_fingerprint, str)
                or len(reset_preview_fingerprint) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in reset_preview_fingerprint
                )
            )
        )
        or (
            initialization_mode == "RESET_ALL_BUSINESS_FACTS"
            and reset_preview_fingerprint is None
        )
    ):
        raise DataJobPgError("DATA_JOB_INPUT_INVALID", "模块、输出范围或来源摘要无效")
    # 迁移54的模块CHECK尚未登记BAOSTOCK_PRICES；仅将本次精确来源组合映射为旧别名，
    # 迁移55会在核验唯一来源初始化任务后于同一事务内改回正式模块名。
    identity = config.get("application_identity")
    migration_version = (
        identity.get("migration_version") if isinstance(identity, Mapping) else None
    )
    if (
        migration_version == 54
        and job.get("mode") == "INITIALIZE"
        and initialization_mode == "RESET_ALL_BUSINESS_FACTS"
        and daily_mode == "CUSTOM"
        and set(selected_modules) == {"BAOSTOCK_PRICES", "TDX_SECTOR_MEMBERS"}
        and len(selected_modules) == 2
    ):
        selected_modules = [
            "BAOSTOCK" if module == "BAOSTOCK_PRICES" else module
            for module in selected_modules
        ]
    job_id = job["job_id"]
    if not isinstance(job_id, UUID):
        raise DataJobPgError("DATA_JOB_ID_INVALID", "任务ID必须为UUID")
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """SELECT job_id,status FROM stock.data_jobs
               WHERE request_key=%s FOR UPDATE""",
            (job["request_key"],),
        )
        existing = cursor.fetchone()
        if existing is not None:
            existing_id, existing_status = existing
            if existing_status == "RUNNING":
                return {
                    "job_id": existing_id,
                    "status": "RUNNING",
                    "reused": True,
                    "active": True,
                }
            if existing_status in {"COMPLETED", "NO_CHANGE"} and can_reuse_completed:
                return {
                    "job_id": existing_id,
                    "status": "ALREADY_COMPLETE",
                    "reused": True,
                }
            cursor.execute(
                """UPDATE stock.data_jobs
                   SET status='RUNNING',last_error_code=NULL,last_error_message=NULL,
                       started_at=clock_timestamp(),updated_at=clock_timestamp(),completed_at=NULL
                   WHERE job_id=%s""",
                (existing_id,),
            )
            if job["operation"] == "RECOMPUTE" and existing_status in {
                "COMPLETED",
                "NO_CHANGE",
            }:
                cursor.execute(
                    """UPDATE stock.data_job_progress
                       SET status='NOT_STARTED',planned_units=1,completed_units=0,
                           expected_rows=NULL,verified_rows=NULL,inserted_rows=0,
                           updated_rows=0,deleted_rows=0,profile_revision=NULL,
                           producer_version=NULL,profile_history_session_count=NULL,
                           d1_history_session_count=NULL,calendar_revision=NULL,
                           industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                           quality_status=NULL,error_code=NULL,error_message=NULL,
                           verified_at=NULL,updated_at=clock_timestamp(),completed_at=NULL
                       WHERE job_id=%s
                         AND status NOT IN ('NOT_DUE','SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')""",
                    (existing_id,),
                )
            else:
                cursor.execute(
                    """UPDATE stock.data_job_progress
                       SET status='NOT_STARTED',completed_units=0,expected_rows=NULL,
                           verified_rows=NULL,inserted_rows=0,updated_rows=0,deleted_rows=0,
                           profile_revision=NULL,producer_version=NULL,
                           profile_history_session_count=NULL,d1_history_session_count=NULL,
                           calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                           quality_status=NULL,error_code=NULL,error_message=NULL,
                           started_at=NULL,verified_at=NULL,updated_at=clock_timestamp(),completed_at=NULL
                       WHERE job_id=%s
                         AND status IN ('FAILED','INTERRUPTED','BLOCKED','INCOMPLETE')""",
                    (existing_id,),
                )
                if incomplete_unit_keys and job["operation"] != "RECOMPUTE":
                    for stage_code, sess, biz_table in sorted(incomplete_unit_keys):
                        cursor.execute(
                            """UPDATE stock.data_job_progress
                               SET status='NOT_STARTED',completed_units=0,expected_rows=NULL,
                                   verified_rows=NULL,inserted_rows=0,updated_rows=0,deleted_rows=0,
                                   profile_revision=NULL,producer_version=NULL,
                                   profile_history_session_count=NULL,d1_history_session_count=NULL,
                                   calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                                   quality_status=NULL,error_code=NULL,error_message=NULL,
                                   verified_at=NULL,updated_at=clock_timestamp(),completed_at=NULL
                               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                                 AND business_table=%s""",
                            (existing_id, stage_code, sess, biz_table),
                        )
            for unit in progress:
                unit_status = unit.get("status", "NOT_STARTED")
                unit_completed = int(
                    unit_status in {"SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}
                ) * int(unit.get("planned_units", 1))
                cursor.execute(
                    """INSERT INTO stock.data_job_progress
                       (job_id,stage_order,stage_code,target_session,business_table,
                        planned_units,completed_units,status,error_code,error_message,
                        updated_at,completed_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp(),
                               CASE WHEN %s IN ('SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                                    THEN clock_timestamp() ELSE NULL END)
                       ON CONFLICT (job_id,stage_code,target_session,business_table) DO NOTHING""",
                    (
                        existing_id,
                        unit["stage_order"],
                        unit["stage_code"],
                        unit["target_session"],
                        unit["business_table"],
                        unit.get("planned_units", 1),
                        unit_completed,
                        unit_status,
                        unit.get("error_code"),
                        unit.get("error_message"),
                        unit_status,
                    ),
                )
                if unit_status != "NOT_STARTED":
                    continue
                cursor.execute(
                    """UPDATE stock.data_job_progress
                       SET status='NOT_STARTED',error_code=NULL,error_message=NULL,
                           updated_at=clock_timestamp(),completed_at=NULL
                       WHERE job_id=%s AND stage_code=%s AND target_session=%s
                         AND business_table=%s AND status IN ('NOT_COMPUTED','BLOCKED')""",
                    (
                        existing_id,
                        unit["stage_code"],
                        unit["target_session"],
                        unit["business_table"],
                    ),
                )
            cursor.execute(
                """UPDATE stock.data_jobs j
                   SET planned_units=(
                       SELECT count(*)
                       FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                   ),
                   completed_units=(
                       SELECT coalesce(sum(p.completed_units),0)
                       FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                   ),updated_at=clock_timestamp()
                   WHERE j.job_id=%s""",
                (existing_id,),
            )
            cursor.execute(
                """SELECT count(*) FROM stock.data_job_progress
                   WHERE job_id=%s AND status IN ('RUNNING','NOT_STARTED')""",
                (existing_id,),
            )
            return {
                "job_id": existing_id,
                "status": "RUNNING",
                "reused": True,
                "active": False,
                "resumed": True,
                "remaining_units": int(cursor.fetchone()[0]),
            }

        cursor.execute(
            "SELECT job_id FROM stock.data_jobs WHERE status='RUNNING' LIMIT 1"
        )
        active = cursor.fetchone()
        if active is not None:
            raise DataJobPgError(
                "DATA_JOB_BUSY", "已有一项数据生产任务运行中；请先查看该任务进度。"
            )
        cursor.execute(
            """INSERT INTO stock.data_jobs
               (job_id,request_key,mode,initialization_mode,daily_mode,
                profile_history_session_count,reset_preview_fingerprint,
                target_session,research_cutoff,
                history_session_count,d0_output_session_count,d1_output_session_count,
                operation,selected_modules,module_output_session_counts,
                source_version_fingerprint,calendar_id,calendar_revision,
                status,planned_units,completed_units,
                created_at,started_at,updated_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'RUNNING',%s,0,
                       clock_timestamp(),clock_timestamp(),clock_timestamp())""",
            (
                job_id,
                job["request_key"],
                job["mode"],
                initialization_mode,
                daily_mode,
                profile_history_session_count,
                reset_preview_fingerprint,
                job["target_session"],
                job["research_cutoff"],
                job["history_session_count"],
                job["d0_output_session_count"],
                job["d1_output_session_count"],
                job["operation"],
                list(selected_modules),
                list(output_counts),
                compat_source_fingerprint,
                job["calendar_id"],
                job["calendar_revision"],
                job["planned_units"],
            ),
        )
        for unit in progress:
            unit_status = unit.get("status", "NOT_STARTED")
            unit_completed = int(
                unit_status in {"SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}
            ) * int(unit.get("planned_units", 1))
            cursor.execute(
                """INSERT INTO stock.data_job_progress
                   (job_id,stage_order,stage_code,target_session,business_table,
                    planned_units,completed_units,status,error_code,error_message,
                    updated_at,completed_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp(),
                           CASE WHEN %s IN ('SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                                THEN clock_timestamp() ELSE NULL END)
                   ON CONFLICT (job_id,stage_code,target_session,business_table) DO NOTHING""",
                (
                    job_id,
                    unit["stage_order"],
                    unit["stage_code"],
                    unit["target_session"],
                    unit["business_table"],
                    unit.get("planned_units", 1),
                    unit_completed,
                    unit_status,
                    unit.get("error_code"),
                    unit.get("error_message"),
                    unit_status,
                ),
            )
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                   SELECT count(*) FROM stock.data_job_progress p
                   WHERE p.job_id=j.job_id
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                      'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
               )
               WHERE j.job_id=%s""",
            (job_id,),
        )
    return {
        "job_id": job_id,
        "status": "RUNNING",
        "reused": False,
        "active": False,
    }


def register_dynamic_progress_units(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    units: Sequence[Mapping[str, Any]],
) -> int:
    """为运行中的同一任务动态补充或复位因上游换基失效而需重算的阶段单元。"""
    if not units:
        return 0
    with source_raw._transaction(config, write=True, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        changed = 0
        for unit in units:
            cursor.execute(
                """INSERT INTO stock.data_job_progress
                   (job_id,stage_order,stage_code,target_session,business_table,
                    planned_units,completed_units,status,error_code,error_message,
                    updated_at,completed_at)
                   VALUES (%s,%s,%s,%s,%s,%s,0,'NOT_STARTED',NULL,NULL,clock_timestamp(),NULL)
                   ON CONFLICT (job_id,stage_code,target_session,business_table) DO UPDATE
                   SET status='NOT_STARTED',
                       completed_units=0,
                       expected_rows=NULL,
                       verified_rows=NULL,
                       inserted_rows=0,
                       updated_rows=0,
                       quality_status=NULL,
                       error_code=NULL,
                       error_message=NULL,
                       updated_at=clock_timestamp(),
                       completed_at=NULL,
                       verified_at=NULL""",
                (
                    job_id,
                    int(unit["stage_order"]),
                    str(unit["stage_code"]),
                    unit["target_session"],
                    str(unit["business_table"]),
                    int(unit.get("planned_units", 1)),
                ),
            )
            changed += 1
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET planned_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                   ),
                   completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   updated_at=clock_timestamp()
               WHERE j.job_id=%s""",
            (job_id,),
        )
        return changed


def mark_progress_running(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
    source_capture_id: int | None = None,
    profile_revision: str | None = None,
    producer_version: str | None = None,
    calendar_revision: str | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
) -> bool:
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "开始进度的来源捕获ID无效"
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status='RUNNING',attempt_count=attempt_count+1,
                   started_at=coalesce(started_at,clock_timestamp()),
                   updated_at=clock_timestamp(),error_code=NULL,error_message=NULL,
                   source_capture_id=coalesce(%s,source_capture_id),
                   profile_revision=coalesce(%s,profile_revision),
                   producer_version=coalesce(%s,producer_version),
                   calendar_revision=coalesce(%s,calendar_revision),
                   industry_snapshot_id=coalesce(%s,industry_snapshot_id),
                   concept_snapshot_id=coalesce(%s,concept_snapshot_id),
                   deleted_rows=CASE WHEN coalesce(deleted_rows,0)>0 THEN deleted_rows ELSE 0 END
               WHERE job_id=%s AND stage_code=%s AND target_session=%s AND business_table=%s
                 AND (
                     status IN ('NOT_STARTED','FAILED','INTERRUPTED','INCOMPLETE','CLEARED')
                     OR (status='NO_CHANGE' AND verified_at IS NULL)
                 )""",
            (
                source_capture_id,
                profile_revision,
                producer_version,
                calendar_revision,
                industry_snapshot_id,
                concept_snapshot_id,
                job_id,
                stage_code,
                target_session,
                business_table,
            ),
        )
        if cursor.rowcount != 1:
            cursor.execute(
                """SELECT status FROM stock.data_job_progress
                   WHERE job_id=%s AND stage_code=%s AND target_session=%s
                     AND business_table=%s""",
                (job_id, stage_code, target_session, business_table),
            )
            row = cursor.fetchone()
            if row is not None and row[0] in _COMPLETE_PROGRESS_STATUSES:
                return False
            if row is not None and row[0] == "RUNNING":
                return True
            raise DataJobPgError(
                "DATA_JOB_PROGRESS_CONFLICT", "任务进度单元状态不允许开始或已被并行执行"
            )
    return True


def mark_progress_running_batch(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    units: Sequence[Mapping[str, Any]],
) -> None:
    """在一个状态事务中标记本阶段全部实际执行表为RUNNING并保留精确分区键。"""
    if not units:
        return
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        for unit in units:
            capture_id = unit.get("source_capture_id")
            if capture_id is not None and (
                type(capture_id) is not int or capture_id <= 0
            ):
                raise DataJobPgError(
                    "DATA_JOB_SOURCE_CAPTURE_INVALID", "批量开始进度含无效来源捕获ID"
                )
            key_cols = (
                "source_capture_id",
                "profile_revision",
                "producer_version",
                "calendar_revision",
                "industry_snapshot_id",
                "concept_snapshot_id",
            )
            overwrite_nulls = bool(unit.get("overwrite_nulls", False))
            set_exprs = []
            key_vals: list[Any] = []
            for col in key_cols:
                val = capture_id if col == "source_capture_id" else unit.get(col)
                if overwrite_nulls or col in unit:
                    set_exprs.append(f"{col}=%s")
                else:
                    set_exprs.append(f"{col}=coalesce(%s,{col})")
                key_vals.append(val)
            cursor.execute(
                f"""UPDATE stock.data_job_progress
                   SET status='RUNNING',attempt_count=attempt_count+1,
                       started_at=coalesce(started_at,clock_timestamp()),
                       updated_at=clock_timestamp(),error_code=NULL,error_message=NULL,
                       {", ".join(set_exprs)},
                       deleted_rows=CASE WHEN coalesce(deleted_rows,0)>0 THEN deleted_rows ELSE 0 END
                   WHERE job_id=%s AND stage_code=%s AND target_session=%s
                     AND business_table=%s
                     AND (
                         status IN ('NOT_STARTED','FAILED','INTERRUPTED','INCOMPLETE','CLEARED')
                         OR (status='NO_CHANGE' AND verified_at IS NULL)
                     )""",
                (
                    *key_vals,
                    job_id,
                    unit["stage_code"],
                    unit["target_session"],
                    unit["business_table"],
                ),
            )
            if cursor.rowcount == 1:
                continue
            cursor.execute(
                """SELECT status FROM stock.data_job_progress
                   WHERE job_id=%s AND stage_code=%s AND target_session=%s
                     AND business_table=%s""",
                (
                    job_id,
                    unit["stage_code"],
                    unit["target_session"],
                    unit["business_table"],
                ),
            )
            row = cursor.fetchone()
            if row is None or row[0] not in {
                "RUNNING",
                *_COMPLETE_PROGRESS_STATUSES,
            }:
                raise DataJobPgError(
                    "DATA_JOB_PROGRESS_CONFLICT",
                    "任务阶段批量开始时遇到不可执行的表进度状态。",
                )


def mark_progress_verified(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
    verified_rows: int,
    inserted_rows: int,
    updated_rows: int,
    expected_rows: int | None,
    quality_status: str | None,
    source_capture_id: int | None = None,
    profile_revision: str | None = None,
    producer_version: str | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    calendar_revision: str | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    rule_ids: Sequence[str] | None = None,
    followup_target_sessions: Sequence[date] | None = None,
    no_change: bool = False,
    warning_code: str | None = None,
    warning_message: str | None = None,
) -> None:
    """独立读回后，仅按真实来源捕获数字键登记提交进度。"""
    counts = (verified_rows, inserted_rows, updated_rows)
    if any(type(value) is not int or value < 0 for value in counts):
        raise DataJobPgError("DATA_JOB_ROW_COUNT_INVALID", "读回行数必须为非负整数")
    if expected_rows is not None and (
        type(expected_rows) is not int or expected_rows < 0
    ):
        raise DataJobPgError(
            "DATA_JOB_ROW_COUNT_INVALID", "预期行数必须为非负整数或未知"
        )
    if (warning_code is None) != (warning_message is None) or (
        warning_code is not None
        and (
            not isinstance(warning_code, str)
            or not warning_code.strip()
            or not isinstance(warning_message, str)
            or not warning_message.strip()
        )
    ):
        raise DataJobPgError(
            "DATA_JOB_WARNING_INVALID", "完成阶段的告警代码与说明必须同时有效"
        )
    for field_name, value in (
        ("source_capture_id", source_capture_id),
        ("industry_snapshot_id", industry_snapshot_id),
        ("concept_snapshot_id", concept_snapshot_id),
    ):
        if value is not None and (type(value) is not int or value <= 0):
            raise DataJobPgError(
                "DATA_JOB_OUTPUT_IDENTITY_INVALID",
                f"阶段来源身份字段{field_name}必须为正整数或空值",
            )
    if rule_ids is not None and (
        not isinstance(rule_ids, Sequence)
        or isinstance(rule_ids, (str, bytes))
        or not rule_ids
        or any(
            not isinstance(rule_id, str) or not rule_id.strip() for rule_id in rule_ids
        )
        or len(set(rule_ids)) != len(rule_ids)
    ):
        raise DataJobPgError(
            "DATA_JOB_OUTPUT_IDENTITY_INVALID", "规则进度范围必须是唯一非空规则ID集合"
        )
    if followup_target_sessions is not None and (
        not isinstance(followup_target_sessions, Sequence)
        or isinstance(followup_target_sessions, (str, bytes))
        or not followup_target_sessions
        or any(type(session) is not date for session in followup_target_sessions)
        or len(set(followup_target_sessions)) != len(followup_target_sessions)
    ):
        raise DataJobPgError(
            "DATA_JOB_OUTPUT_IDENTITY_INVALID", "后继进度范围必须是唯一交易日集合"
        )
    for field_name, value in (
        ("profile_history_session_count", profile_history_session_count),
        ("d1_history_session_count", d1_history_session_count),
    ):
        if value is not None and (type(value) is not int or value < 1):
            raise DataJobPgError(
                "DATA_JOB_OUTPUT_IDENTITY_INVALID",
                f"阶段窗口字段{field_name}必须为正整数或空值",
            )
    for field_name, value in (
        ("profile_revision", profile_revision),
        ("producer_version", producer_version),
        ("calendar_revision", calendar_revision),
    ):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise DataJobPgError(
                "DATA_JOB_OUTPUT_IDENTITY_INVALID",
                f"阶段版本字段{field_name}必须为非空文本或空值",
            )
    progress_fact_tables = set().union(*_MODULE_PROGRESS_TABLES.values())
    capture_optional_fact_tables = {
        "stock.source_symbol_price_profiles",
        "stock.source_cross_section_day_facts",
        "stock.source_cross_section_endpoints",
        "stock.source_market_breadth_days",
        "stock.source_market_breadth_symbols",
        "stock.source_market_breadth_change_days",
        "stock.r03_formal_market_breadth_facts",
        "stock.r03_sector_native_day_facts",
        "stock.r03_sector_rotation_board_day_facts",
        "stock.r03_sector_overlap_clusters",
        "stock.r03_sector_loo_support_facts",
    }
    if (
        business_table in progress_fact_tables
        and business_table not in _SECTOR_SNAPSHOT_PROGRESS_TABLES
        and business_table not in capture_optional_fact_tables
        and (type(source_capture_id) is not int or source_capture_id <= 0)
    ):
        raise DataJobPgError(
            "DATA_JOB_OUTPUT_IDENTITY_INVALID",
            "来源及派生结果完成状态必须绑定真实source_capture_id",
        )
    if business_table in _SECTOR_SNAPSHOT_PROGRESS_TABLES and (
        industry_snapshot_id is None or concept_snapshot_id is None
    ):
        raise DataJobPgError(
            "DATA_JOB_OUTPUT_IDENTITY_INVALID",
            "行业/GN概念成员源状态必须绑定同次双快照ID",
        )
    status = (
        "NO_CHANGE"
        if no_change and inserted_rows == 0 and updated_rows == 0
        else "COMPLETED"
    )
    if expected_rows is not None and verified_rows != expected_rows:
        status = "INCOMPLETE"
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,planned_units=1,completed_units=1,
                   expected_rows=%s,verified_rows=%s,inserted_rows=%s,updated_rows=%s,
                   source_capture_id=%s,
                   profile_revision=%s,producer_version=%s,
                   profile_history_session_count=%s,d1_history_session_count=%s,
                   calendar_revision=%s,industry_snapshot_id=%s,concept_snapshot_id=%s,
                   rule_ids=%s,followup_target_sessions=%s,
                   quality_status=%s,error_code=%s,error_message=%s,
                   verified_at=clock_timestamp(),
                   completed_at=clock_timestamp(),updated_at=clock_timestamp()
               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                 AND business_table=%s AND status='RUNNING'""",
            (
                status,
                expected_rows,
                verified_rows,
                inserted_rows,
                updated_rows,
                source_capture_id,
                profile_revision,
                producer_version,
                profile_history_session_count,
                d1_history_session_count,
                calendar_revision,
                industry_snapshot_id,
                concept_snapshot_id,
                list(rule_ids) if rule_ids is not None else None,
                list(followup_target_sessions)
                if followup_target_sessions is not None
                else None,
                quality_status,
                warning_code,
                warning_message,
                job_id,
                stage_code,
                target_session,
                business_table,
            ),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError(
                "DATA_JOB_PROGRESS_CONFLICT", "提交读回进度更新与任务单元状态不一致"
            )
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   source_capture_id=CASE
                       WHEN %s=ANY(ARRAY[
                           'stock.source_baostock_stock_basic'::text,
                           'stock.source_baostock_session_directory'::text,
                           'stock.source_market_index_daily'::text
                       ]) THEN j.source_capture_id
                       ELSE coalesce(j.source_capture_id,%s)
                   END,

                   updated_at=clock_timestamp()
               WHERE j.job_id=%s AND j.status='RUNNING'""",
            (business_table, source_capture_id, job_id),
        )
    clear_watermark_caches()


def mark_progress_cleared(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
    deleted_rows: int,
    regenerate: bool = False,
    rule_ids: Sequence[str] | None = None,
) -> None:
    """读回派生表目标日期为零行后，记录清理任务的真实删除数。"""
    cleanup_tables = {
        table for spec in _CLEANUP_MODULES.values() for table in spec["progress_tables"]
    }
    if (
        not isinstance(job_id, UUID)
        or not isinstance(stage_code, str)
        or not stage_code.strip()
        or type(target_session) is not date
        or business_table not in cleanup_tables
        or type(deleted_rows) is not int
        or deleted_rows < 0
        or rule_ids is not None
        and (
            business_table
            not in {
                "stock.formal_cohort_evaluations",
                "stock.formal_cohort_event_subrows",
                "stock.formal_research_observations",
            }
            or isinstance(rule_ids, (str, bytes))
            or not isinstance(rule_ids, Sequence)
            or not rule_ids
            or any(not isinstance(item, str) or not item for item in rule_ids)
            or len(set(rule_ids)) != len(rule_ids)
        )
        or type(regenerate) is not bool
    ):
        raise DataJobPgError(
            "DATA_JOB_CLEANUP_PROGRESS_INVALID", "清理进度读回键或删除行数无效"
        )
    count_queries = {
        "stock.formal_focus_episode_day_facts": (
            "SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.formal_cohort_evaluations": (
            "SELECT count(*) FROM stock.formal_cohort_evaluations WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.formal_cohort_event_subrows": (
            "SELECT count(*) FROM stock.formal_cohort_event_subrows WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.formal_research_observations": (
            "SELECT count(*) FROM stock.formal_research_observations WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.formal_forward_benchmark_members": (
            "SELECT count(*) FROM stock.formal_forward_benchmark_members WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.formal_forward_target_outcomes": (
            "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.formal_forward_benchmarks": (
            "SELECT count(*) FROM stock.formal_forward_benchmarks WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.formal_m5_matched_controls": (
            "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.formal_m5_control_outcomes": (
            "SELECT count(*) FROM stock.formal_m5_control_outcomes o JOIN stock.formal_research_observations ob ON ob.id=o.observation_id WHERE ob.t0_session=%s AND ob.t0_session<=%s",
        ),
        "stock.formal_structure_first_events": (
            "SELECT count(*) FROM stock.formal_structure_first_events WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.source_symbol_price_profiles": (
            "SELECT count(*) FROM stock.source_symbol_price_profiles WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_d0_formal_admission_day_facts": (
            "SELECT count(*) FROM stock.source_d0_formal_admission_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_d0_scenario_day_facts": (
            "SELECT count(*) FROM stock.source_d0_scenario_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_pool_seed_day_facts": (
            "SELECT count(*) FROM stock.source_pool_seed_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_d0_launch_day_facts": (
            "SELECT count(*) FROM stock.source_d0_launch_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_research_enrollments": (
            """SELECT count(DISTINCT e.id)
               FROM stock.source_research_enrollments e
               JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
               WHERE d.target_session=%s AND d.target_session<=%s""",
        ),
        "stock.r03_sector_native_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_native_day_facts
               WHERE trade_date=%s AND trade_date<=%s""",
        ),
        "stock.r03_sector_rotation_board_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_rotation_board_day_facts
               WHERE trade_date=%s AND trade_date<=%s""",
        ),
        "stock.r03_sector_rotation_day_states": (
            """SELECT count(*) FROM stock.r03_sector_rotation_day_states s
               WHERE s.trade_date=%s AND s.trade_date<=%s""",
        ),
        "stock.r03_sector_overlap_clusters": (
            """SELECT count(*) FROM stock.r03_sector_overlap_clusters
               WHERE trade_date=%s AND trade_date<=%s""",
        ),
        "stock.r03_sector_loo_support_facts": (
            """SELECT count(*) FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND trade_date<=%s""",
        ),
        "stock.source_sector_cross_period_pulse_facts": (
            "SELECT count(*) FROM stock.source_sector_cross_period_pulse_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_sector_pulse_adjacent_transitions": (
            """SELECT count(*) FROM stock.source_sector_pulse_adjacent_transitions t
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id=t.target_pulse_id
               WHERE p.target_session=%s AND p.target_session<=%s""",
        ),
        "stock.source_sector_pulse_followup_facts": (
            "SELECT count(*) FROM stock.source_sector_pulse_followup_facts WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.source_sector_pulse_cohort_group_facts": (
            "SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.source_sector_pulse_cohort_reason_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_cohort_reason_facts r
               JOIN stock.source_sector_pulse_cohort_group_facts g
                 ON g.id=r.cohort_group_fact_id
               WHERE g.t0_session=%s AND g.t0_session<=%s""",
        ),
        "stock.source_price_limit_day_facts": (
            "SELECT count(*) FROM stock.source_price_limit_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_limit_up_streak_day_facts": (
            "SELECT count(*) FROM stock.source_limit_up_streak_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_baostock_stock_basic": (
            "SELECT count(*) FROM stock.source_baostock_stock_basic WHERE %s<=%s",
        ),
        "stock.source_baostock_session_directory": (
            "SELECT count(*) FROM stock.source_baostock_session_directory WHERE session_date=%s AND session_date<=%s",
        ),
        "stock.source_market_index_daily": (
            "SELECT count(*) FROM stock.source_market_index_daily WHERE session_date=%s AND session_date<=%s",
        ),
        "stock.source_cross_section_day_facts": (
            "SELECT count(*) FROM stock.source_cross_section_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_cross_section_endpoints": (
            "SELECT count(*) FROM stock.source_cross_section_endpoints WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_index_day_facts": (
            "SELECT count(*) FROM stock.source_market_index_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_environment_day_facts": (
            "SELECT count(*) FROM stock.source_market_environment_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_forward_path_facts": (
            "SELECT count(*) FROM stock.source_forward_path_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_cohort_group_stats": (
            "SELECT count(*) FROM stock.source_cohort_group_stats WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_fep_baseline_facts": (
            "SELECT count(*) FROM stock.source_fep_baseline_facts WHERE research_cutoff=%s AND research_cutoff<=%s",
        ),
        "stock.source_research_observation_segment_days": (
            "SELECT count(*) FROM stock.source_research_observation_segment_days WHERE t0_session=%s AND t0_session<=%s",
        ),
        "stock.source_market_breadth_days": (
            "SELECT count(*) FROM stock.source_market_breadth_days WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_breadth_change_days": (
            "SELECT count(*) FROM stock.source_market_breadth_change_days WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_breadth_symbols": (
            "SELECT count(*) FROM stock.source_market_breadth_symbols WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_d1_structure_day_facts": (
            "SELECT count(*) FROM stock.source_d1_structure_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_d1_material_anchor_day_facts": (
            """SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
               JOIN stock.source_d1_structure_day_facts d ON d.id=a.d1_structure_id
               WHERE d.target_session=%s AND d.target_session<=%s""",
        ),
        "stock.source_rule_evaluations": (
            "SELECT count(*) FROM stock.source_rule_evaluations WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_t0_early_observation_facts": (
            "SELECT count(*) FROM stock.source_t0_early_observation_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_rps_pulse_t0_change_facts": (
            "SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_participation_days": (
            "SELECT count(*) FROM stock.source_market_participation_days WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.source_market_participation_unknown_reasons": (
            """SELECT count(*) FROM stock.source_market_participation_unknown_reasons r
               JOIN stock.source_market_participation_days d
                 ON d.id=r.participation_day_id
               WHERE d.target_session=%s AND d.target_session<=%s""",
        ),
        "stock.r03_formal_market_breadth_facts": (
            "SELECT count(*) FROM stock.r03_formal_market_breadth_facts WHERE trade_date=%s AND trade_date<=%s",
        ),
        "stock.d2_episode_day_states": (
            "SELECT count(*) FROM stock.d2_episode_day_states WHERE session_date=%s AND session_date<=%s",
        ),
        "stock.d2_primary_episode_day_facts": (
            "SELECT count(*) FROM stock.d2_primary_episode_day_facts WHERE session_date=%s AND session_date<=%s",
        ),
        "stock.stock_risk_day_facts": (
            "SELECT count(*) FROM stock.stock_risk_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.stock_priority_day_facts": (
            "SELECT count(*) FROM stock.stock_priority_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.stock_radar_day_events": (
            "SELECT count(*) FROM stock.stock_radar_day_events WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.stock_near_miss_day_facts": (
            "SELECT count(*) FROM stock.stock_near_miss_day_facts WHERE target_session=%s AND target_session<=%s",
        ),
        "stock.d0_parent_scenario_detail_facts": (
            "SELECT count(*) FROM stock.d0_parent_scenario_detail_facts WHERE target_session=%s AND target_session<=%s",
        ),
    }
    status = (
        "CLEARED"
        if deleted_rows > 0 or regenerate or rule_ids is not None
        else "NO_CHANGE"
    )
    quality_status = status
    error_code = "DERIVED_RESULT_CLEARED" if status == "CLEARED" else None
    error_message = (
        "目标日期派生表已独立读回零行；Raw来源行未修改。"
        if status == "CLEARED"
        else None
    )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            "SELECT status,research_cutoff FROM stock.data_jobs WHERE job_id=%s FOR UPDATE",
            (job_id,),
        )
        job = cursor.fetchone()
        if job is None or job[0] != "RUNNING" or target_session > job[1]:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_PROGRESS_SCOPE_INVALID",
                "清理进度任务未运行或目标会话超过任务截止；未登记完成",
            )
        count_sql = count_queries[business_table][0]
        count_params: tuple[Any, ...] = (target_session, job[1])
        if rule_ids is not None:
            date_column = (
                "t0_session"
                if business_table == "stock.formal_research_observations"
                else "target_session"
            )
            count_sql = (
                f"SELECT count(*) FROM {business_table} WHERE {date_column}=%s "
                f"AND {date_column}<=%s AND rule_id=ANY(%s::text[])"
            )
            if business_table == "stock.formal_cohort_event_subrows":
                count_sql = """SELECT count(*) FROM stock.formal_cohort_event_subrows
                    WHERE target_session=%s AND target_session<=%s AND rule_id=ANY(%s::text[])"""
            count_params = (target_session, job[1], list(rule_ids))
        cursor.execute(count_sql, count_params)
        rem_count = int(cursor.fetchone()[0])
        if rem_count != 0:
            raise DataJobPgError(
                "DATA_JOB_CLEANUP_READBACK_NOT_EMPTY",
                "派生表仍有目标日结果；清理进度不能标记完成",
            )
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,
                   planned_units=1,completed_units=1,
                   expected_rows=0,verified_rows=0,inserted_rows=0,updated_rows=0,
                   source_capture_id=NULL,
                   profile_revision=NULL,producer_version=NULL,
                   profile_history_session_count=NULL,d1_history_session_count=NULL,
                   calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                   rule_ids=%s,
                   deleted_rows=%s,
                   quality_status=%s,error_code=%s,error_message=%s,
                   verified_at=clock_timestamp(),completed_at=clock_timestamp(),
                   updated_at=clock_timestamp()
               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                 AND business_table=%s AND status IN ('NOT_STARTED','RUNNING')""",
            (
                status,
                list(rule_ids) if rule_ids is not None else None,
                deleted_rows,
                quality_status,
                error_code,
                error_message,
                job_id,
                stage_code,
                target_session,
                business_table,
            ),
        )
        if cursor.rowcount != 1:
            cursor.execute(
                """SELECT status,deleted_rows,verified_rows FROM stock.data_job_progress
                   WHERE job_id=%s AND stage_code=%s AND target_session=%s
                     AND business_table=%s""",
                (job_id, stage_code, target_session, business_table),
            )
            previous = cursor.fetchone()
            if previous != (status, deleted_rows, 0):
                raise DataJobPgError(
                    "DATA_JOB_CLEANUP_PROGRESS_CONFLICT",
                    "清理进度单元不存在或与PG读回行数冲突",
                )
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),updated_at=clock_timestamp()
               WHERE j.job_id=%s AND j.status='RUNNING'""",
            (job_id,),
        )
    clear_watermark_caches()


def mark_business_reset_progress(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    target_session: date,
    business_table: str,
    deleted_rows: int,
) -> dict[str, Any]:
    """核验全业务重置后的空表，并记录保留的当前任务状态。"""
    allowed_tables = {
        f"stock.{table}" for table in business_reset._business_fact_tables(config)
    }
    if (
        not isinstance(job_id, UUID)
        or type(target_session) is not date
        or not isinstance(business_table, str)
        or not business_table.startswith("stock.")
        or not all(
            character.islower() or character.isdigit() or character in "_."
            for character in business_table
        )
        or type(deleted_rows) is not int
        or deleted_rows < 0
        or business_table not in allowed_tables
    ):
        raise DataJobPgError(
            "DATA_JOB_RESET_PROGRESS_INVALID", "整库重置进度表名、任务键或行数无效"
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            "SELECT status,research_cutoff FROM stock.data_jobs WHERE job_id=%s FOR UPDATE",
            (job_id,),
        )
        job = cursor.fetchone()
        if job is None or job[0] != "RUNNING" or target_session > job[1]:
            raise DataJobPgError(
                "DATA_JOB_RESET_PROGRESS_SCOPE_INVALID",
                "整库重置进度任务未运行或目标日期超过研究截止",
            )
        cursor.execute("SELECT to_regclass(%s)::text", (business_table,))
        if cursor.fetchone()[0] is None:
            raise DataJobPgError(
                "DATA_JOB_RESET_TABLE_MISSING",
                f"整库重置目标表不存在：{business_table}",
            )
        if business_table == "stock.data_jobs":
            cursor.execute(
                """SELECT count(*),count(*) FILTER (WHERE job_id=%s)
                   FROM stock.data_jobs""",
                (job_id,),
            )
            total_rows, current_rows = (int(value) for value in cursor.fetchone())
            expected_rows = 1
            if total_rows != 1 or current_rows != 1:
                raise DataJobPgError(
                    "DATA_JOB_RESET_READBACK_NOT_CLOSED",
                    "整库重置后data_jobs必须只保留当前重置任务一行",
                )
        elif business_table == "stock.data_job_progress":
            cursor.execute(
                """SELECT count(*),count(*) FILTER (WHERE job_id=%s)
                   FROM stock.data_job_progress""",
                (job_id,),
            )
            total_rows, current_rows = (int(value) for value in cursor.fetchone())
            expected_rows = current_rows
            if total_rows != current_rows or current_rows < 1:
                raise DataJobPgError(
                    "DATA_JOB_RESET_READBACK_NOT_CLOSED",
                    "整库重置后data_job_progress只能保留当前任务的阶段记录",
                )
        else:
            cursor.execute(f"SELECT count(*) FROM {business_table}")
            expected_rows = int(cursor.fetchone()[0])
            if expected_rows != 0:
                raise DataJobPgError(
                    "DATA_JOB_RESET_READBACK_NOT_EMPTY",
                    f"整库重置后业务表仍有{expected_rows}行：{business_table}",
                )
        cursor.execute(
            """SELECT status,deleted_rows,expected_rows,verified_rows
               FROM stock.data_job_progress
               WHERE job_id=%s AND stage_code='BUSINESS_RESET'
                 AND target_session=%s AND business_table=%s FOR UPDATE""",
            (job_id, target_session, business_table),
        )
        progress = cursor.fetchone()
        if progress is None:
            raise DataJobPgError(
                "DATA_JOB_RESET_PROGRESS_CONFLICT",
                "整库重置阶段/表进度记录不存在",
            )
        if progress[0] == "CLEARED":
            if progress != ("CLEARED", deleted_rows, expected_rows, expected_rows):
                raise DataJobPgError(
                    "DATA_JOB_RESET_PROGRESS_CONFLICT",
                    "已清理进度与独立PG读回或提交删除数不一致",
                )
        elif progress[0] in {"NOT_STARTED", "RUNNING"}:
            cursor.execute(
                """UPDATE stock.data_job_progress
                   SET status='CLEARED',planned_units=1,completed_units=1,
                       expected_rows=%s,verified_rows=%s,inserted_rows=0,updated_rows=0,
                       deleted_rows=%s,source_capture_id=NULL,
                       profile_revision=NULL,producer_version=NULL,
                       profile_history_session_count=NULL,d1_history_session_count=NULL,
                       calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                       quality_status='CLEARED',error_code=NULL,error_message=NULL,
                       verified_at=clock_timestamp(),completed_at=clock_timestamp(),
                       updated_at=clock_timestamp()
                   WHERE job_id=%s AND stage_code='BUSINESS_RESET'
                     AND target_session=%s AND business_table=%s
                     AND status IN ('NOT_STARTED','RUNNING')""",
                (
                    expected_rows,
                    expected_rows,
                    deleted_rows,
                    job_id,
                    target_session,
                    business_table,
                ),
            )
            if cursor.rowcount != 1:
                raise DataJobPgError(
                    "DATA_JOB_RESET_PROGRESS_CONFLICT",
                    "整库重置阶段/表进度记录与并发更新冲突",
                )
        else:
            raise DataJobPgError(
                "DATA_JOB_RESET_PROGRESS_CONFLICT",
                "整库重置阶段/表进度记录已处于不可覆盖状态",
            )
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                   SELECT count(*) FROM stock.data_job_progress p
                   WHERE p.job_id=j.job_id
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                      'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
               ),updated_at=clock_timestamp()
               WHERE j.job_id=%s AND j.status='RUNNING'""",
            (job_id,),
        )
    clear_watermark_caches()
    return {
        "business_table": business_table,
        "deleted_rows": deleted_rows,
        "expected_rows": expected_rows,
        "verified_rows": expected_rows,
        "status": "CLEARED",
    }


def mark_progress_error(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
    status: str,
    error_code: str,
    error_message: str,
    source_capture_id: int | None = None,
) -> None:
    if status not in {"FAILED", "INTERRUPTED", "BLOCKED", "NOT_COMPUTED", "INCOMPLETE"}:
        raise DataJobPgError("DATA_JOB_STATUS_INVALID", "任务进度错误状态不在允许范围")
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "失败进度的来源捕获ID无效"
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,error_code=%s,error_message=%s,

                   source_capture_id=coalesce(%s,source_capture_id),
                   profile_revision=NULL,producer_version=NULL,
                   profile_history_session_count=NULL,d1_history_session_count=NULL,
                   calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                   updated_at=clock_timestamp(),completed_at=NULL
               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                 AND business_table=%s""",
            (
                status,
                error_code,
                error_message,
                source_capture_id,
                job_id,
                stage_code,
                target_session,
                business_table,
            ),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError(
                "DATA_JOB_PROGRESS_MISSING", "任务阶段/表进度记录不存在"
            )
        cursor.execute(
            """UPDATE stock.data_jobs
               SET status=CASE WHEN %s IN ('BLOCKED','INCOMPLETE') THEN 'INCOMPLETE' ELSE 'FAILED' END,
                   last_error_code=%s,last_error_message=%s,updated_at=clock_timestamp(),
                   completed_at=clock_timestamp()
               WHERE job_id=%s AND status='RUNNING'""",
            (status, error_code, error_message, job_id),
        )
    clear_watermark_caches()


def mark_progress_unavailable(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_code: str,
    target_session: date,
    business_table: str,
    status: str,
    error_code: str,
    error_message: str,
    source_capture_id: int | None = None,
    profile_revision: str | None = None,
    producer_version: str | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    rule_ids: Sequence[str] | None = None,
) -> None:
    """将有局部输入缺口的表单元留为未计算。"""
    if status not in {"NOT_COMPUTED", "NOT_DUE", "BLOCKED", "INCOMPLETE"}:
        raise DataJobPgError("DATA_JOB_STATUS_INVALID", "局部未计算状态不在允许范围")
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "未计算进度的来源捕获ID无效"
        )
    if rule_ids is not None and (
        isinstance(rule_ids, (str, bytes))
        or not isinstance(rule_ids, Sequence)
        or not rule_ids
        or any(
            not isinstance(rule_id, str) or not rule_id.strip() for rule_id in rule_ids
        )
        or len(set(rule_ids)) != len(rule_ids)
    ):
        raise DataJobPgError(
            "DATA_JOB_OUTPUT_IDENTITY_INVALID",
            "未计算进度规则范围必须为唯一非空规则ID集合",
        )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,error_code=%s,error_message=%s,
                   source_capture_id=coalesce(%s,source_capture_id),
                   profile_revision=coalesce(%s,profile_revision),
                   producer_version=coalesce(%s,producer_version),
                   profile_history_session_count=NULL,d1_history_session_count=NULL,
                   calendar_revision=NULL,
                   rule_ids=%s,
                   industry_snapshot_id=coalesce(%s,industry_snapshot_id),
                   concept_snapshot_id=coalesce(%s,concept_snapshot_id),
                   updated_at=clock_timestamp(),completed_at=NULL
               WHERE job_id=%s AND stage_code=%s AND target_session=%s
                 AND business_table=%s AND status IN ('NOT_STARTED','RUNNING')""",
            (
                status,
                error_code,
                error_message,
                source_capture_id,
                profile_revision,
                producer_version,
                list(rule_ids) if rule_ids is not None else None,
                industry_snapshot_id,
                concept_snapshot_id,
                job_id,
                stage_code,
                target_session,
                business_table,
            ),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError(
                "DATA_JOB_PROGRESS_MISSING",
                "局部进度记录键未命中："
                f"{stage_code}/{target_session.isoformat()}/{business_table}"
                f"，任务{job_id}",
            )
    clear_watermark_caches()


def mark_progress_unavailable_batch(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    units: Sequence[Mapping[str, Any]],
    status: str,
    error_code: str,
    error_message: str,
    source_capture_id: int | None = None,
    profile_revision: str | None = None,
    producer_version: str | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
) -> int:
    """在单事务中批量将仍处于 NOT_STARTED/RUNNING 的进度单元标记为未完成，避免数千单元逐条开事务耗时数分钟。"""
    if not units:
        return 0
    if status not in {"NOT_COMPUTED", "NOT_DUE", "BLOCKED", "INCOMPLETE"}:
        raise DataJobPgError("DATA_JOB_STATUS_INVALID", "局部未计算状态不在允许范围")
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise DataJobPgError(
            "DATA_JOB_SOURCE_CAPTURE_INVALID", "未计算进度的来源捕获ID无效"
        )
    plain_stages: list[str] = []
    plain_sessions: list[date] = []
    plain_tables: list[str] = []
    ruled_params: list[tuple[Any, ...]] = []
    for unit in units:
        rule_ids = unit.get("rule_ids")
        if rule_ids is not None:
            if (
                isinstance(rule_ids, (str, bytes))
                or not isinstance(rule_ids, Sequence)
                or not rule_ids
                or any(
                    not isinstance(rule_id, str) or not rule_id.strip()
                    for rule_id in rule_ids
                )
                or len(set(rule_ids)) != len(rule_ids)
            ):
                raise DataJobPgError(
                    "DATA_JOB_OUTPUT_IDENTITY_INVALID",
                    "未计算进度规则范围必须为唯一非空规则ID集合",
                )
            ruled_params.append(
                (
                    status,
                    error_code,
                    error_message,
                    source_capture_id,
                    profile_revision,
                    producer_version,
                    list(rule_ids),
                    industry_snapshot_id,
                    concept_snapshot_id,
                    job_id,
                    str(unit["stage_code"]),
                    unit["target_session"],
                    str(unit["business_table"]),
                )
            )
        else:
            plain_stages.append(str(unit["stage_code"]))
            plain_sessions.append(unit["target_session"])
            plain_tables.append(str(unit["business_table"]))
    updated_count = 0
    with source_raw._transaction(config, write=True, statement_timeout_ms=60000) as (
        _connection,
        cursor,
        _scope,
    ):
        if plain_stages:
            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status=%s,error_code=%s,error_message=%s,
                       source_capture_id=coalesce(%s,p.source_capture_id),
                       profile_revision=coalesce(%s,p.profile_revision),
                       producer_version=coalesce(%s,p.producer_version),
                       profile_history_session_count=NULL,d1_history_session_count=NULL,
                       calendar_revision=NULL,
                       rule_ids=NULL,
                       industry_snapshot_id=coalesce(%s,p.industry_snapshot_id),
                       concept_snapshot_id=coalesce(%s,p.concept_snapshot_id),
                       updated_at=clock_timestamp(),completed_at=NULL
                   FROM unnest(%s::text[], %s::date[], %s::text[])
                        AS u(stage_code, target_session, business_table)
                   WHERE p.job_id=%s
                     AND p.stage_code=u.stage_code
                     AND p.target_session=u.target_session
                     AND p.business_table=u.business_table
                     AND p.status IN ('NOT_STARTED','RUNNING')""",
                (
                    status,
                    error_code,
                    error_message,
                    source_capture_id,
                    profile_revision,
                    producer_version,
                    industry_snapshot_id,
                    concept_snapshot_id,
                    plain_stages,
                    plain_sessions,
                    plain_tables,
                    job_id,
                ),
            )
            updated_count += max(0, int(cursor.rowcount or 0))
        for params in ruled_params:
            cursor.execute(
                """UPDATE stock.data_job_progress
                   SET status=%s,error_code=%s,error_message=%s,
                       source_capture_id=coalesce(%s,source_capture_id),
                       profile_revision=coalesce(%s,profile_revision),
                       producer_version=coalesce(%s,producer_version),
                       profile_history_session_count=NULL,d1_history_session_count=NULL,
                       calendar_revision=NULL,
                       rule_ids=%s,
                       industry_snapshot_id=coalesce(%s,industry_snapshot_id),
                       concept_snapshot_id=coalesce(%s,concept_snapshot_id),
                       updated_at=clock_timestamp(),completed_at=NULL
                   WHERE job_id=%s AND stage_code=%s AND target_session=%s
                     AND business_table=%s AND status IN ('NOT_STARTED','RUNNING')""",
                params,
            )
            updated_count += max(0, int(cursor.rowcount or 0))
    clear_watermark_caches()
    return updated_count


def finish_job(config: Mapping[str, Any], *, job_id: UUID) -> dict[str, Any]:
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """SELECT count(*),
                      count(*) FILTER (
                          WHERE status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED')),
                      count(*) FILTER (WHERE status='NO_CHANGE'),
                      count(*) FILTER (WHERE status='NOT_DUE'),
                      count(*) FILTER (WHERE status='SKIPPED_BY_USER'),
                      count(*) FILTER (WHERE status='SKIPPED_NOT_IMPLEMENTED'),
                      count(*) FILTER (WHERE status='FAILED'),
                      count(*) FILTER (
                          WHERE status IN ('INCOMPLETE','BLOCKED','NOT_COMPUTED','INTERRUPTED','RUNNING','NOT_STARTED'))
               FROM stock.data_job_progress WHERE job_id=%s""",
            (job_id,),
        )
        (
            total,
            succeeded,
            no_change,
            not_due,
            skipped_by_user,
            skipped_not_impl,
            failed,
            incomplete,
        ) = (int(value) for value in cursor.fetchone())
        closed_for_display = succeeded + not_due + skipped_by_user
        if failed > 0:
            status = "FAILED"
        elif incomplete > 0 or skipped_not_impl > 0 or closed_for_display != total:
            status = "INCOMPLETE"
        elif (
            total > 0
            and (no_change + not_due + skipped_by_user) == total
            and succeeded == no_change
        ):
            status = "NO_CHANGE"
        else:
            status = "COMPLETED"
        cursor.execute(
            """UPDATE stock.data_jobs
               SET status=%s,planned_units=%s,completed_units=%s,
                   updated_at=clock_timestamp(),completed_at=clock_timestamp()
               WHERE job_id=%s AND status='RUNNING'""",
            (status, total, closed_for_display, job_id),
        )
        if cursor.rowcount != 1:
            raise DataJobPgError("DATA_JOB_STATE_CONFLICT", "任务无法完成状态转换")
    clear_watermark_caches()
    return {
        "job_id": job_id,
        "status": status,
        "planned_units": total,
        "completed_units": closed_for_display,
        "succeeded_units": succeeded,
        "no_change_units": no_change,
        "not_due_units": not_due,
        "skipped_units": skipped_by_user + skipped_not_impl,
        "failed_units": failed,
        "incomplete_units": incomplete,
    }


def fail_job(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    status: str,
    error_code: str,
    error_message: str,
) -> None:
    if status not in _TERMINAL_JOB_STATUSES:
        raise DataJobPgError("DATA_JOB_STATUS_INVALID", "任务终态不在允许范围")
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,error_code=%s,error_message=%s,

                   profile_revision=NULL,producer_version=NULL,
                   profile_history_session_count=NULL,d1_history_session_count=NULL,
                   calendar_revision=NULL,industry_snapshot_id=NULL,concept_snapshot_id=NULL,
                   updated_at=clock_timestamp(),completed_at=NULL
               WHERE job_id=%s AND status='RUNNING'""",
            (status, error_code, error_message, job_id),
        )
        cursor.execute(
            """UPDATE stock.data_jobs
               SET status=%s,last_error_code=%s,last_error_message=%s,
                   updated_at=clock_timestamp(),completed_at=clock_timestamp()
               WHERE job_id=%s AND status='RUNNING'""",
            (status, error_code, error_message, job_id),
        )
    clear_watermark_caches()


def invalidate_derived_for_raw_price_changes(
    config: Mapping[str, Any],
    *,
    changed_sessions: Sequence[date],
    raw_changed_sessions: Sequence[date] | None = None,
    changed_symbols: Sequence[str] | None = None,
    cutoff: date,
    current_job_id: UUID | None = None,
    preserve_frozen_t0_before: date | None = None,
) -> dict[str, Any]:
    """Raw/QFQ价格或捕获发生业务变化时，按公式窗口与真实依赖失效下游派生事实与任务进度。"""
    changed_set = {d for d in changed_sessions if type(d) is date and d <= cutoff}
    if not changed_set:
        return {
            "deleted_by_table": {},
            "invalidated_tables": [],
            "invalidated_sessions": [],
            "recompute_sessions_by_table": {},
        }
    with source_raw._transaction(config, write=True, statement_timeout_ms=300000) as (
        _conn,
        cursor,
        _scope,
    ):
        result = invalidate_derived_for_raw_price_changes_in_cursor(
            cursor,
            changed_sessions=changed_sessions,
            raw_changed_sessions=raw_changed_sessions,
            changed_symbols=changed_symbols,
            cutoff=cutoff,
            current_job_id=current_job_id,
            preserve_frozen_t0_before=preserve_frozen_t0_before,
        )
    clear_watermark_caches()
    return result


def invalidate_derived_for_raw_price_changes_in_cursor(
    cursor: Any,
    *,
    changed_sessions: Sequence[date],
    raw_changed_sessions: Sequence[date] | None = None,
    changed_symbols: Sequence[str] | None = None,
    cutoff: date,
    current_job_id: UUID | None = None,
    preserve_frozen_t0_before: date | None = None,
) -> dict[str, Any]:
    """在既有PG写事务cursor内执行Raw/QFQ价格变化后的下游派生事实与任务进度失效。

    当 preserve_frozen_t0_before 指定（例如除权定向换基触发）时：
    - 严禁删除早于 preserve_frozen_t0_before 的已合法冻结历史 T0 证据
      （d2_episodes、d2_episode_day_states(<boundary)、formal_cohort_evaluations、
       formal_cohort_event_subrows、formal_research_observations、
       formal_forward_benchmark_members、formal_m5_matched_controls）；
    - 对历史受影响窗口的 Profile/CrossSection/Breadth/Env/D0/D1/R03 以及跨越换基日的
      历史到期 Forward 结果表精确失效重算；
    - 对 >= preserve_frozen_t0_before 的日期正常全链失效重算。
    """
    changed_set = {d for d in changed_sessions if type(d) is date and d <= cutoff}
    if not changed_set:
        return {
            "deleted_by_table": {},
            "invalidated_tables": [],
            "invalidated_sessions": [],
            "recompute_sessions_by_table": {},
        }
    raw_changed_set = {
        d
        for d in (
            raw_changed_sessions
            if raw_changed_sessions is not None
            else changed_sessions
        )
        if type(d) is date and d <= cutoff
    }
    symbol_list = sorted({str(s) for s in (changed_symbols or ()) if s})
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    # 除权定向换基模式（仅 QFQ 换基、未复权未变、有明确除权股清单）：
    # 除权日前历史区间 QFQ 同乘常数因子，收益率/相对强弱/横截面/市场宽度/板块排名在数学上不变，
    # 严禁整日失效历史全市场；全市场类派生表仅收敛到 >= preserve_cutoff，历史跨除权日前瞻仅定向收敛至除权股。
    ex_dividend_targeted = (
        preserve_cutoff is not None and not raw_changed_set and bool(symbol_list)
    )
    ex_div_from_days: set[date] = set()
    if ex_dividend_targeted:
        assert preserve_cutoff is not None
        ex_div_from_days = {d for d in changed_set if d >= preserve_cutoff}
        if preserve_cutoff <= cutoff:
            ex_div_from_days.add(preserve_cutoff)

    from stock_a.application.data_jobs import _load_official_sessions
    from stock_a.storage.postgres.research_facts import (
        _invalidate_downstream_stats_in_cursor,
    )

    _cal_id, _cal_rev, official_sessions = _load_official_sessions(cutoff)
    sess_index = {d: idx for idx, d in enumerate(official_sessions)}

    def _window_forward(base_days: set[date], max_offset: int) -> set[date]:
        out: set[date] = set()
        for base in base_days:
            out.add(base)
            idx = sess_index.get(base)
            if idx is None:
                continue
            for off in range(1, max_offset + 1):
                if idx + off < len(official_sessions):
                    cand = official_sessions[idx + off]
                    if cand <= cutoff:
                        out.add(cand)
        return out

    price_limit_sessions = _window_forward(raw_changed_set, 1)
    streak_min_day = min(raw_changed_set) if raw_changed_set else None
    market_scope_base_days = ex_div_from_days if ex_dividend_targeted else changed_set
    breadth_sessions: set[date] = set()
    for base in market_scope_base_days:
        breadth_sessions.add(base)
        idx = sess_index.get(base)
        if idx is not None:
            for off in (1, 3, 4):
                if idx + off < len(official_sessions):
                    cand = official_sessions[idx + off]
                    if cand <= cutoff:
                        breadth_sessions.add(cand)

    changed_sorted = sorted(changed_set)
    market_scope_sorted = sorted(market_scope_base_days)
    cs_candidates = sorted(_window_forward(market_scope_base_days, 23))

    deleted_by_table: dict[str, int] = {}
    affected_by_table_sessions: dict[str, set[date]] = {}
    recompute_sessions_by_table: dict[str, set[date]] = {}

    def _mark(
        tbl: str,
        days: Sequence[date] | set[date],
        count: int = 0,
        *,
        actual_deleted_days: Sequence[date] | set[date] | None = None,
    ) -> None:
        if count:
            deleted_by_table[tbl] = deleted_by_table.get(tbl, 0) + int(count)
        bucket = affected_by_table_sessions.setdefault(tbl, set())
        for d in days:
            if type(d) is date and d <= cutoff:
                bucket.add(d)
        if actual_deleted_days is not None:
            rec_bucket = recompute_sessions_by_table.setdefault(tbl, set())
            for d in actual_deleted_days:
                if type(d) is date and d <= cutoff:
                    rec_bucket.add(d)
        elif count > 0:
            rec_bucket = recompute_sessions_by_table.setdefault(tbl, set())
            for d in days:
                if type(d) is date and d <= cutoff:
                    rec_bucket.add(d)

    if True:
        min_changed = min(changed_sorted)
        max_changed = max(changed_sorted)
        if ex_dividend_targeted:
            # 除权定向换基：不整日失效早于 preserve_cutoff 的历史全市场画像与横截面，仅收敛到 >= preserve_cutoff。
            profile_sessions = set(ex_div_from_days)
            if cs_candidates:
                cursor.execute(
                    """SELECT target_session
                       FROM stock.source_cross_section_day_facts
                       WHERE target_session = ANY(%s::date[])
                       UNION
                       SELECT DISTINCT target_session
                       FROM stock.source_cross_section_endpoints
                       WHERE target_session >= %s AND target_session <= %s
                         AND endpoint_date = ANY(%s::date[])""",
                    (cs_candidates, preserve_cutoff, cutoff, market_scope_sorted),
                )
                cs_sessions = {row[0] for row in cursor.fetchall()} | ex_div_from_days
            else:
                cs_sessions = set(ex_div_from_days)
            profile_sessions = profile_sessions | cs_sessions
        else:
            cursor.execute(
                """SELECT DISTINCT target_session
                   FROM stock.source_symbol_price_profiles
                   WHERE target_session >= %s AND target_session <= %s
                     AND history_window_start <= %s
                     AND history_window_end >= %s
                     AND EXISTS (
                         SELECT 1 FROM unnest(%s::date[]) AS ch(d)
                         WHERE history_window_start <= ch.d AND ch.d <= history_window_end
                     )""",
                (
                    min_changed,
                    cutoff,
                    max_changed,
                    min_changed,
                    changed_sorted,
                ),
            )
            profile_sessions = {row[0] for row in cursor.fetchall()} | changed_set

            cursor.execute(
                """SELECT target_session
                   FROM stock.source_cross_section_day_facts
                   WHERE target_session = ANY(%s::date[])
                   UNION
                   SELECT DISTINCT target_session
                   FROM stock.source_cross_section_endpoints
                   WHERE target_session <= %s
                     AND endpoint_date = ANY(%s::date[])""",
                (cs_candidates, cutoff, changed_sorted),
            )
            cs_sessions = {row[0] for row in cursor.fetchall()} | changed_set
            profile_sessions = profile_sessions | cs_sessions

        d1_scan_min = (
            max(min_changed, preserve_cutoff)
            if preserve_cutoff is not None
            else min_changed
        )
        d1_candidate_days = [d for d in official_sessions if d1_scan_min <= d <= cutoff]
        d1_sessions = set(profile_sessions) | set(cs_sessions)
        if d1_candidate_days:
            cursor.execute(
                """SELECT s.d, COALESCE(f.d1_history_session_count, 20)
                   FROM unnest(%s::date[]) AS s(d)
                   JOIN LATERAL (
                       SELECT d1_history_session_count
                       FROM stock.source_d1_structure_day_facts
                       WHERE target_session = s.d
                       LIMIT 1
                   ) f ON TRUE""",
                (d1_candidate_days,),
            )
            for d1_day, d1_win in cursor.fetchall():
                d1_idx = sess_index.get(d1_day)
                if d1_idx is None:
                    continue
                win_start_idx = max(0, d1_idx - int(d1_win) + 1)
                win_start = official_sessions[win_start_idx]
                if any(win_start <= ch <= d1_day for ch in changed_sorted):
                    d1_sessions.add(d1_day)

        d0_focus_sessions = set(profile_sessions) | set(cs_sessions)
        participation_sessions = set(profile_sessions) | set(breadth_sessions)

        if raw_changed_set and streak_min_day is not None:
            cursor.execute(
                """DELETE FROM stock.source_limit_up_streak_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                     AND (%s::text[] IS NULL OR source_symbol = ANY(%s::text[]))
                   RETURNING target_session""",
                (streak_min_day, cutoff, symbol_list or None, symbol_list or None),
            )
            streak_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_limit_up_streak_day_facts",
                streak_days | raw_changed_set,
                len(streak_days),
            )
            pl_list = sorted(price_limit_sessions)
            cursor.execute(
                """DELETE FROM stock.source_price_limit_day_facts
                   WHERE target_session = ANY(%s::date[])
                     AND (%s::text[] IS NULL OR source_symbol = ANY(%s::text[]))
                   RETURNING target_session""",
                (pl_list, symbol_list or None, symbol_list or None),
            )
            pl_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_price_limit_day_facts",
                pl_days | price_limit_sessions,
                len(pl_days),
            )

        cs_list = sorted(cs_sessions)
        if cs_list:
            cursor.execute(
                """WITH del AS (
                       DELETE FROM stock.source_cross_section_endpoints
                       WHERE target_session = ANY(%s::date[])
                       RETURNING target_session
                   )
                   SELECT target_session, count(*)::bigint FROM del GROUP BY target_session""",
                (cs_list,),
            )
            cse_agg = cursor.fetchall()
            cse_days = {row[0] for row in cse_agg if type(row[0]) is date}
            _mark(
                "stock.source_cross_section_endpoints",
                cse_days | cs_sessions,
                sum(int(row[1]) for row in cse_agg),
                actual_deleted_days=cse_days,
            )
            csd_days: set[date] = set()
            csd_deleted_total = 0
            # source_cross_section_day_facts 含大体积 TOAST 行，按单交易日分批 DELETE 避免单条 SQL 触发 statement_timeout。
            for cs_day in cs_list:
                cursor.execute(
                    """DELETE FROM stock.source_cross_section_day_facts
                       WHERE target_session = %s""",
                    (cs_day,),
                )
                if cursor.rowcount:
                    csd_days.add(cs_day)
                    csd_deleted_total += int(cursor.rowcount)
            _mark(
                "stock.source_cross_section_day_facts",
                csd_days | cs_sessions,
                csd_deleted_total,
                actual_deleted_days=csd_days,
            )

        br_list = sorted(breadth_sessions)
        if br_list:
            cursor.execute(
                """DELETE FROM stock.source_market_breadth_change_days
                   WHERE target_session = ANY(%s::date[])
                      OR before_session = ANY(%s::date[])
                   RETURNING target_session""",
                (br_list, br_list),
            )
            mbc_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_market_breadth_change_days",
                breadth_sessions,
                len(mbc_days),
                actual_deleted_days=mbc_days,
            )
            cursor.execute(
                """DELETE FROM stock.source_market_breadth_symbols s
                   USING stock.source_market_breadth_days d
                   WHERE s.breadth_day_id = d.id AND d.target_session = ANY(%s::date[])
                   RETURNING d.target_session""",
                (br_list,),
            )
            mbs_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_market_breadth_symbols",
                breadth_sessions,
                len(mbs_days),
                actual_deleted_days=mbs_days,
            )
            cursor.execute(
                """DELETE FROM stock.source_market_breadth_days
                   WHERE target_session = ANY(%s::date[])
                   RETURNING target_session""",
                (br_list,),
            )
            bd_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_market_breadth_days",
                bd_days | breadth_sessions,
                len(bd_days),
                actual_deleted_days=bd_days,
            )
            cursor.execute(
                """DELETE FROM stock.r03_formal_market_breadth_facts
                   WHERE trade_date = ANY(%s::date[])
                   RETURNING trade_date""",
                (br_list,),
            )
            formal_br_days = sorted({row[0] for row in cursor.fetchall()})
            _mark(
                "stock.r03_formal_market_breadth_facts",
                set(formal_br_days) | breadth_sessions,
                len(formal_br_days),
                actual_deleted_days=formal_br_days,
            )
            if formal_br_days:
                env_del, _env_inv, deleted_env_days = (
                    _cascade_invalidate_market_environment_for_formal_breadth(
                        cursor,
                        deleted_formal_sessions=formal_br_days,
                        cutoff=cutoff,
                        current_job_id=current_job_id,
                        error_code="UPSTREAM_SOURCE_CHANGED",
                        return_sessions=True,
                    )
                )
                if env_del:
                    deleted_by_table["stock.source_market_environment_day_facts"] = (
                        deleted_by_table.get(
                            "stock.source_market_environment_day_facts", 0
                        )
                        + env_del
                    )
                    recompute_sessions_by_table.setdefault(
                        "stock.source_market_environment_day_facts", set()
                    ).update(
                        d for d in deleted_env_days if type(d) is date and d <= cutoff
                    )

        part_list = sorted(participation_sessions)
        if part_list:
            cursor.execute(
                """DELETE FROM stock.source_market_participation_unknown_reasons r
                   USING stock.source_market_participation_days d
                   WHERE r.participation_day_id = d.id AND d.target_session = ANY(%s::date[])""",
                (part_list,),
            )
            cursor.execute(
                """DELETE FROM stock.source_market_participation_days
                   WHERE target_session = ANY(%s::date[])
                   RETURNING target_session""",
                (part_list,),
            )
            part_days = {row[0] for row in cursor.fetchall()}
            _mark(
                "stock.source_market_participation_days",
                part_days | participation_sessions,
                len(part_days),
                actual_deleted_days=part_days,
            )

        # 除权换基模式下保护早于除权日的历史 D0 登记、正式准入、冻结规则评价、
        # T0 早期观察、D1 冻结锚与历史锚点观察，绝不因正常除权撤销已合法产生的历史事件。
        if preserve_cutoff is not None:
            d0_focus_sessions = {d for d in d0_focus_sessions if d >= preserve_cutoff}
            d1_sessions = {d for d in d1_sessions if d >= preserve_cutoff}
            if preserve_cutoff <= cutoff:
                d0_focus_sessions.add(preserve_cutoff)
                d1_sessions.add(preserve_cutoff)
        d0_list = sorted(d0_focus_sessions)
        d1_list = sorted(d1_sessions)
        if d0_list:
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session = ANY(%s::date[])
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_d0_formal_admission_day_facts",
                d0_focus_sessions,
                cursor.rowcount,
            )
            cursor.execute(
                """WITH protected AS (
                       SELECT rule_fact_id AS id
                       FROM stock.source_research_enrollments
                       WHERE rule_fact_id IS NOT NULL
                       UNION
                       SELECT previous_rule_fact_id AS id
                       FROM stock.source_research_enrollments
                       WHERE previous_rule_fact_id IS NOT NULL
                       UNION
                       SELECT rule_fact_id AS id
                       FROM stock.source_t0_early_observation_facts
                       WHERE rule_fact_id IS NOT NULL
                       UNION
                       SELECT anchor_rule_fact_id AS id
                       FROM stock.source_research_observation_segment_days
                       WHERE anchor_rule_fact_id IS NOT NULL
                       UNION
                       SELECT evidence_rule_fact_id AS id
                       FROM stock.source_research_observation_segment_days
                       WHERE evidence_rule_fact_id IS NOT NULL
                       UNION
                       SELECT rule_fact_id AS id
                       FROM stock.source_rps_pulse_t0_change_facts
                       WHERE rule_fact_id IS NOT NULL
                   )
                   DELETE FROM stock.source_rule_evaluations r
                   WHERE r.target_session = ANY(%s::date[])
                     AND (
                         r.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR r.source_symbol = ANY(%s::text[])
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM protected p WHERE p.id = r.id
                     )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark("stock.source_rule_evaluations", d0_focus_sessions, cursor.rowcount)

        if d1_list:
            d1_ma_deleted = 0
            d1_struct_deleted = 0
            for d1_day in d1_list:
                cursor.execute(
                    """DELETE FROM stock.source_d1_material_anchor_day_facts a
                       USING stock.source_d1_structure_day_facts d
                       WHERE a.d1_structure_id = d.id AND d.target_session = %s
                         AND (
                             d.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR d.source_symbol = ANY(%s::text[])
                         )""",
                    (d1_day, cs_list, symbol_list or None, symbol_list or None),
                )
                d1_ma_deleted += int(cursor.rowcount or 0)
                cursor.execute(
                    """DELETE FROM stock.source_d1_structure_day_facts
                       WHERE target_session = %s
                         AND (
                             target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR source_symbol = ANY(%s::text[])
                         )""",
                    (d1_day, cs_list, symbol_list or None, symbol_list or None),
                )
                d1_struct_deleted += int(cursor.rowcount or 0)
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchor_day_observations
                       WHERE target_session = %s
                         AND (
                             target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR source_symbol = ANY(%s::text[])
                         )""",
                    (d1_day, cs_list, symbol_list or None, symbol_list or None),
                )
            _mark(
                "stock.source_d1_material_anchor_day_facts",
                d1_sessions,
                d1_ma_deleted,
            )
            _mark("stock.source_d1_structure_day_facts", d1_sessions, d1_struct_deleted)
            cursor.execute(
                """DELETE FROM stock.source_d1_anchors a
                   WHERE a.created_session = ANY(%s::date[])
                     AND (%s::date IS NULL OR a.created_session >= %s)
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.source_d1_anchor_day_observations o
                         WHERE o.anchor_id = a.id
                     )""",
                (d1_list, preserve_cutoff, preserve_cutoff),
            )

        r04_affected = sorted(set(d0_list) | set(d1_list))
        if preserve_cutoff is not None:
            # 除权换基模式下保护早于除权日的历史已冻结 d2_episodes 与历史日状态，仅失效并重算 >= 除权日
            r04_affected = [d for d in r04_affected if d >= preserve_cutoff]
            if preserve_cutoff <= cutoff:
                r04_affected = sorted(set(r04_affected) | {preserve_cutoff})
        if r04_affected:
            r04_min_day = min(r04_affected)
            cursor.execute(
                """SELECT DISTINCT session_date FROM stock.d2_episode_day_states
                   WHERE session_date >= %s AND session_date <= %s""",
                (r04_min_day, cutoff),
            )
            d2_existing_days = {row[0] for row in cursor.fetchall()}
            r04_max_day = max(d2_existing_days | {cutoff})
            d2_del_days = sorted(d2_existing_days | set(r04_affected))
            for tbl, date_col in (
                ("stock.d0_parent_scenario_detail_facts", "target_session"),
                ("stock.stock_near_miss_day_facts", "target_session"),
                ("stock.stock_radar_day_events", "target_session"),
                ("stock.stock_priority_day_facts", "target_session"),
                ("stock.stock_risk_day_facts", "target_session"),
                ("stock.d2_primary_episode_day_facts", "session_date"),
                ("stock.d2_episode_day_states", "session_date"),
                ("stock.d2_parent_peak_events", "peak_session"),
            ):
                cursor.execute(
                    f"DELETE FROM {tbl} WHERE {date_col} >= %s AND {date_col} <= %s RETURNING {date_col}",
                    (r04_min_day, r04_max_day),
                )
                del_rows_d2 = cursor.fetchall()
                del_days_d2 = {row[0] for row in del_rows_d2 if type(row[0]) is date}
                if tbl in (
                    "stock.d2_episode_day_states",
                    "stock.d2_primary_episode_day_facts",
                    "stock.stock_risk_day_facts",
                    "stock.stock_priority_day_facts",
                    "stock.stock_radar_day_events",
                    "stock.stock_near_miss_day_facts",
                    "stock.d0_parent_scenario_detail_facts",
                ):
                    _mark(
                        tbl,
                        d2_del_days,
                        len(del_rows_d2),
                        actual_deleted_days=del_days_d2,
                    )
                elif del_rows_d2:
                    deleted_by_table[tbl] = deleted_by_table.get(tbl, 0) + len(
                        del_rows_d2
                    )
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (r04_min_day, r04_max_day),
            )
            cursor.execute(
                """DELETE FROM stock.formal_focus_episode_day_facts
                   WHERE target_session=ANY(%s::date[])
                   RETURNING target_session""",
                (d2_del_days,),
            )
            ff_rows = cursor.fetchall()
            _mark(
                "stock.formal_focus_episode_day_facts",
                d2_del_days,
                len(ff_rows),
                actual_deleted_days={r[0] for r in ff_rows if type(r[0]) is date},
            )
            cursor.execute(
                """DELETE FROM stock.source_d0_scenario_day_facts
                   WHERE target_session >= %s AND target_session <= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (r04_min_day, r04_max_day),
            )
            cursor.execute(
                """DELETE FROM stock.d2_episodes e
                   WHERE e.birth_session >= %s AND e.birth_session <= %s
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.d2_episode_day_states s
                         WHERE s.episode_id = e.episode_id
                     )""",
                (r04_min_day, r04_max_day),
            )

        if d0_list:
            cursor.execute(
                """WITH RECURSIVE seed_enrollments AS (
                       SELECT e.id
                       FROM stock.source_research_enrollments e
                       JOIN stock.source_d0_launch_day_facts d
                         ON (e.d0_fact_id = d.id OR e.adjacent_d0_fact_id = d.id)
                       WHERE d.target_session = ANY(%s::date[])
                         AND (%s::date IS NULL OR d.target_session >= %s)
                         AND (
                             d.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR d.source_symbol = ANY(%s::text[])
                         )
                       UNION
                       SELECT child.id
                       FROM stock.source_research_enrollments child
                       JOIN seed_enrollments parent
                         ON child.parent_enrollment_id = parent.id
                   )
                   SELECT id FROM seed_enrollments""",
                (
                    d0_list,
                    preserve_cutoff,
                    preserve_cutoff,
                    cs_list,
                    symbol_list or None,
                    symbol_list or None,
                ),
            )
            enrollment_ids = [int(row[0]) for row in cursor.fetchall()]
            if enrollment_ids:
                cursor.execute(
                    """DELETE FROM stock.source_rps_pulse_t0_change_facts
                       WHERE enrollment_id = ANY(%s::bigint[])""",
                    (enrollment_ids,),
                )
                _mark(
                    "stock.source_rps_pulse_t0_change_facts",
                    d0_focus_sessions,
                    cursor.rowcount,
                )
                cursor.execute(
                    """DELETE FROM stock.source_research_observation_segment_days
                       WHERE source_enrollment_id = ANY(%s::bigint[])
                          OR parent_enrollment_id = ANY(%s::bigint[])
                          OR linked_enrollment_id = ANY(%s::bigint[])""",
                    (enrollment_ids, enrollment_ids, enrollment_ids),
                )
                _mark(
                    "stock.source_research_observation_segment_days",
                    d0_focus_sessions,
                    cursor.rowcount,
                )
                cursor.execute(
                    """DELETE FROM stock.source_t0_early_observation_facts
                       WHERE enrollment_id = ANY(%s::bigint[])""",
                    (enrollment_ids,),
                )
                _mark(
                    "stock.source_t0_early_observation_facts",
                    d0_focus_sessions,
                    cursor.rowcount,
                )
                cursor.execute(
                    """DELETE FROM stock.source_research_enrollments
                       WHERE id = ANY(%s::bigint[])""",
                    (enrollment_ids,),
                )
                _mark(
                    "stock.source_research_enrollments",
                    d0_focus_sessions,
                    cursor.rowcount,
                )
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts t
                   WHERE EXISTS (
                       SELECT 1 FROM stock.source_d0_launch_day_facts d
                       WHERE d.id = t.d0_fact_id
                         AND d.target_session = ANY(%s::date[])
                         AND (
                             d.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR d.source_symbol = ANY(%s::text[])
                         )
                   )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_t0_early_observation_facts",
                d0_focus_sessions,
                cursor.rowcount,
            )
            # 删除受影响的登记与早期观察后，补清已解除外键保护的 source_rule_evaluations 残留行
            cursor.execute(
                """WITH protected AS (
                       SELECT rule_fact_id AS id
                       FROM stock.source_research_enrollments
                       WHERE rule_fact_id IS NOT NULL
                       UNION
                       SELECT previous_rule_fact_id AS id
                       FROM stock.source_research_enrollments
                       WHERE previous_rule_fact_id IS NOT NULL
                       UNION
                       SELECT rule_fact_id AS id
                       FROM stock.source_t0_early_observation_facts
                       WHERE rule_fact_id IS NOT NULL
                       UNION
                       SELECT anchor_rule_fact_id AS id
                       FROM stock.source_research_observation_segment_days
                       WHERE anchor_rule_fact_id IS NOT NULL
                       UNION
                       SELECT evidence_rule_fact_id AS id
                       FROM stock.source_research_observation_segment_days
                       WHERE evidence_rule_fact_id IS NOT NULL
                       UNION
                       SELECT rule_fact_id AS id
                       FROM stock.source_rps_pulse_t0_change_facts
                       WHERE rule_fact_id IS NOT NULL
                   )
                   DELETE FROM stock.source_rule_evaluations r
                   WHERE r.target_session = ANY(%s::date[])
                     AND (
                         r.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR r.source_symbol = ANY(%s::text[])
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM protected p WHERE p.id = r.id
                     )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            if cursor.rowcount:
                _mark(
                    "stock.source_rule_evaluations", d0_focus_sessions, cursor.rowcount
                )
            cursor.execute(
                """DELETE FROM stock.source_d0_launch_day_facts d
                   WHERE d.target_session = ANY(%s::date[])
                     AND (
                         d.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR d.source_symbol = ANY(%s::text[])
                     )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_d0_launch_day_facts", d0_focus_sessions, cursor.rowcount
            )
            cursor.execute(
                """DELETE FROM stock.source_rps_pulse_t0_change_facts r
                   WHERE EXISTS (
                       SELECT 1 FROM stock.source_pool_seed_day_facts s
                       WHERE s.id = r.previous_seed_fact_id
                         AND s.target_session = ANY(%s::date[])
                         AND (
                             s.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR s.source_symbol = ANY(%s::text[])
                         )
                   )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_rps_pulse_t0_change_facts",
                d0_focus_sessions,
                cursor.rowcount,
            )
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts t
                   WHERE EXISTS (
                       SELECT 1 FROM stock.source_pool_seed_day_facts s
                       WHERE s.id = t.seed_fact_id
                         AND s.target_session = ANY(%s::date[])
                         AND (
                             s.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR s.source_symbol = ANY(%s::text[])
                         )
                   )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_t0_early_observation_facts",
                d0_focus_sessions,
                cursor.rowcount,
            )
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts a
                   WHERE EXISTS (
                       SELECT 1 FROM stock.source_pool_seed_day_facts s
                       WHERE s.id = a.seed_fact_id
                         AND s.target_session = ANY(%s::date[])
                         AND (
                             s.target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR s.source_symbol = ANY(%s::text[])
                         )
                   )""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            _mark(
                "stock.source_d0_formal_admission_day_facts",
                d0_focus_sessions,
                cursor.rowcount,
            )
            cursor.execute(
                """DELETE FROM stock.source_pool_seed_day_facts s
                   WHERE s.target_session = ANY(%s::date[])
                     AND (
                         s.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR s.source_symbol = ANY(%s::text[])
                     )
                   RETURNING s.target_session""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            seed_del_rows = cursor.fetchall()
            _mark(
                "stock.source_pool_seed_day_facts",
                d0_focus_sessions,
                len(seed_del_rows),
                actual_deleted_days={r[0] for r in seed_del_rows},
            )
            cursor.execute(
                """DELETE FROM stock.source_d0_scenario_day_facts
                   WHERE target_session = ANY(%s::date[])
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )
                   RETURNING target_session""",
                (d0_list, cs_list, symbol_list or None, symbol_list or None),
            )
            d0s_del_rows = cursor.fetchall()
            _mark(
                "stock.source_d0_scenario_day_facts",
                d0_focus_sessions,
                len(d0s_del_rows),
                actual_deleted_days={r[0] for r in d0s_del_rows},
            )

        prof_list = sorted(profile_sessions)
        if prof_list:
            prof_days: set[date] = set()
            prof_deleted_total = 0
            for prof_day in prof_list:
                cursor.execute(
                    """DELETE FROM stock.source_symbol_price_profiles
                       WHERE target_session = %s
                         AND (
                             target_session = ANY(%s::date[])
                             OR %s::text[] IS NULL
                             OR source_symbol = ANY(%s::text[])
                         )""",
                    (prof_day, cs_list, symbol_list or None, symbol_list or None),
                )
                if cursor.rowcount:
                    prof_days.add(prof_day)
                    prof_deleted_total += int(cursor.rowcount)
            _mark(
                "stock.source_symbol_price_profiles",
                prof_days | profile_sessions,
                prof_deleted_total,
                actual_deleted_days=prof_days,
            )

        # R05观察受D2后继状态递推影响：从最早允许重建T0会话起清理后续T0 Cohort/篮子；
        # 当 preserve_cutoff 生效（除权换基）时，早于除权日的历史已冻结 T0 Cohort/观察/成员/对照组严格保留，
        # 仅按官方期限清理被换基路径覆盖的结果表并重算。
        if changed_set:
            first_changed_session = (
                preserve_cutoff if preserve_cutoff is not None else min(changed_set)
            )
            cursor.execute(
                """SELECT target_session FROM stock.formal_cohort_evaluations
                   WHERE target_session >= %s AND target_session <= %s
                   UNION SELECT target_session FROM stock.formal_cohort_event_subrows
                   WHERE target_session >= %s AND target_session <= %s
                   UNION SELECT t0_session FROM stock.formal_research_observations
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT t0_session FROM stock.formal_forward_benchmarks
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT t0_session FROM stock.formal_m5_matched_controls
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT t0_session FROM stock.formal_structure_first_events
                   WHERE t0_session >= %s AND t0_session <= %s
                   UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
                   JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
                   WHERE ob.t0_session >= %s AND ob.t0_session <= %s
                   ORDER BY 1""",
                (first_changed_session, cutoff) * 9,
            )
            full_t0_seed = (
                {d for d in changed_set if d >= first_changed_session}
                if preserve_cutoff is not None
                else set(changed_set)
            )
            t0_changed = sorted(full_t0_seed | {row[0] for row in cursor.fetchall()})
            cursor.execute(
                """SELECT DISTINCT target_session
                   FROM stock.data_job_progress
                   WHERE target_session >= %s AND target_session <= %s
                     AND business_table=ANY(%s::text[])
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                   ORDER BY target_session""",
                (
                    first_changed_session,
                    cutoff,
                    [
                        "stock.formal_cohort_evaluations",
                        "stock.formal_cohort_event_subrows",
                        "stock.formal_research_observations",
                        "stock.formal_forward_benchmark_members",
                        "stock.formal_forward_target_outcomes",
                        "stock.formal_forward_benchmarks",
                        "stock.formal_m5_matched_controls",
                        "stock.formal_m5_control_outcomes",
                        "stock.formal_structure_first_events",
                    ],
                ),
            )
            t0_changed = sorted(set(t0_changed) | {row[0] for row in cursor.fetchall()})
            t0_changed_set = set(t0_changed)
            cursor.execute(
                """SELECT DISTINCT id,t0_session
                   FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[]) ORDER BY t0_session,id""",
                (t0_changed,),
            )
            changed_t0_observations = cursor.fetchall()
            observation_ids_by_t0: dict[date, list[int]] = {}
            for observation_id, t0_session in changed_t0_observations:
                observation_ids_by_t0.setdefault(t0_session, []).append(
                    int(observation_id)
                )

            for t0_session in t0_changed:
                observation_ids = observation_ids_by_t0.get(t0_session, [])
                if observation_ids:
                    for table, query in (
                        (
                            "stock.formal_structure_first_events",
                            "DELETE FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.formal_m5_control_outcomes",
                            "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.formal_m5_matched_controls",
                            "DELETE FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.formal_forward_target_outcomes",
                            "DELETE FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                        ),
                    ):
                        cursor.execute(query, (observation_ids,))
                        _mark(
                            table,
                            [t0_session],
                            cursor.rowcount,
                        )
                cursor.execute(
                    """DELETE FROM stock.formal_cohort_event_subrows
                       WHERE target_session=%s RETURNING target_session""",
                    (t0_session,),
                )
                cursor.fetchall()
                _mark(
                    "stock.formal_cohort_event_subrows", [t0_session], cursor.rowcount
                )
                cursor.execute(
                    """DELETE FROM stock.formal_cohort_evaluations
                       WHERE target_session=%s
                       RETURNING rule_id, entity_type, entity_id""",
                    (t0_session,),
                )
                deleted_raw_eval_rows = cursor.fetchall()
                _mark(
                    "stock.formal_cohort_evaluations",
                    [t0_session],
                    len(deleted_raw_eval_rows),
                )
                deleted_raw_stock_pairs = [
                    (str(row[0]), str(row[2]))
                    for row in deleted_raw_eval_rows
                    if str(row[1]) == "STOCK"
                ]
                if deleted_raw_stock_pairs:
                    from stock_a.storage.postgres.formal_cohort import (
                        invalidate_prior_m5_clean_outcomes_in_cursor,
                    )

                    prior_clean_deleted = invalidate_prior_m5_clean_outcomes_in_cursor(
                        cursor,
                        changed_session=t0_session,
                        rule_entity_pairs=deleted_raw_stock_pairs,
                    )
                    for prior_t0, deleted_cnt in prior_clean_deleted.items():
                        _mark(
                            "stock.formal_m5_control_outcomes",
                            [prior_t0],
                            deleted_cnt,
                        )
                # FK cascade removes observation-keyed target/M5/structure outcomes.
                cursor.execute(
                    """DELETE FROM stock.formal_research_observations
                       WHERE t0_session=%s RETURNING t0_session""",
                    (t0_session,),
                )
                cursor.fetchall()
                _mark(
                    "stock.formal_research_observations", [t0_session], cursor.rowcount
                )
                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmarks
                       WHERE t0_session=%s""",
                    (t0_session,),
                )
                _mark(
                    "stock.formal_forward_benchmarks",
                    [t0_session],
                    cursor.rowcount,
                )
                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmark_members
                       WHERE t0_session=%s""",
                    (t0_session,),
                )
                _mark(
                    "stock.formal_forward_benchmark_members",
                    [t0_session],
                    cursor.rowcount,
                )

            horizon_by_t0: dict[date, set[int]] = {}
            t0_for_endpoint_only: dict[date, set[int]] = {}
            horizon_scan_days = (
                market_scope_sorted if ex_dividend_targeted else changed_sorted
            )
            for changed_day in horizon_scan_days:
                endpoint_index = sess_index.get(changed_day)
                if endpoint_index is None:
                    continue
                if (
                    not ex_dividend_targeted
                    and preserve_cutoff is not None
                    and changed_day < preserve_cutoff
                ):
                    # 早于除权日但自身被换基刷新了 T0 坐标：该 T0 所有已到期期限均需按供应方同新坐标重算，
                    # 严禁删除其冻结观察/成员/对照组！
                    if changed_day not in t0_changed_set:
                        for h_cand in (1, 3, 5, 10, 20):
                            if endpoint_index + h_cand < len(official_sessions):
                                ep_d = official_sessions[endpoint_index + h_cand]
                                if ep_d <= cutoff:
                                    t0_for_endpoint_only.setdefault(
                                        changed_day, set()
                                    ).add(h_cand)
                                    horizon_by_t0.setdefault(changed_day, set()).add(
                                        h_cand
                                    )
                for offset in range(1, 21):
                    t0_index = endpoint_index - offset
                    if t0_index < 0:
                        break
                    t0_session = official_sessions[t0_index]
                    if t0_session in t0_changed_set:
                        continue
                    horizon = offset
                    t0_for_endpoint_only.setdefault(t0_session, set()).add(horizon)
                    horizon_by_t0.setdefault(t0_session, set()).update(
                        candidate
                        for candidate in (1, 3, 5, 10, 20)
                        if candidate >= offset
                    )

            for t0_session, horizons_at_t0 in horizon_by_t0.items():
                horizons = sorted(horizons_at_t0)
                endpoint_horizons = sorted(t0_for_endpoint_only.get(t0_session, set()))
                if ex_dividend_targeted:
                    # 除权定向收敛：早于 preserve_cutoff 的跨除权日 T0 仅定向清理已到期（endpoint <= cutoff）的
                    # 除权股自身观测与含除权股的对照组，绝不误删未到期 NOT_DUE 占位行或全市场无关行。
                    t0_idx_cur = sess_index.get(t0_session)
                    due_cross_horizons = [
                        h
                        for h in horizons
                        if t0_idx_cur is not None
                        and t0_idx_cur + h < len(official_sessions)
                        and official_sessions[t0_idx_cur + h] <= cutoff
                    ]
                    if not due_cross_horizons:
                        continue
                    cursor.execute(
                        """SELECT id FROM stock.formal_research_observations
                           WHERE t0_session=%s AND source_symbol=ANY(%s::text[])
                           ORDER BY id""",
                        (t0_session, symbol_list),
                    )
                    target_obs_ids = [int(row[0]) for row in cursor.fetchall()]
                    cursor.execute(
                        """SELECT DISTINCT observation_id
                           FROM stock.formal_m5_matched_controls
                           WHERE t0_session=%s AND control_symbol=ANY(%s::text[])""",
                        (t0_session, symbol_list),
                    )
                    m5_obs_ids = sorted(
                        set(target_obs_ids) | {int(row[0]) for row in cursor.fetchall()}
                    )
                    if target_obs_ids:
                        cursor.execute(
                            """DELETE FROM stock.formal_forward_target_outcomes
                               WHERE observation_id=ANY(%s::bigint[])
                                 AND horizon=ANY(%s::smallint[])""",
                            (target_obs_ids, due_cross_horizons),
                        )
                        if cursor.rowcount:
                            _mark(
                                "stock.formal_forward_target_outcomes",
                                [t0_session],
                                cursor.rowcount,
                            )
                    if m5_obs_ids:
                        cursor.execute(
                            """DELETE FROM stock.formal_m5_control_outcomes
                               WHERE observation_id=ANY(%s::bigint[])
                                 AND horizon=ANY(%s::smallint[])""",
                            (m5_obs_ids, due_cross_horizons),
                        )
                        if cursor.rowcount:
                            _mark(
                                "stock.formal_m5_control_outcomes",
                                [t0_session],
                                cursor.rowcount,
                            )
                    if target_obs_ids:
                        target_keys = [
                            f"OBS:{observation_id}" for observation_id in target_obs_ids
                        ]
                        cursor.execute(
                            """DELETE FROM stock.formal_forward_benchmarks
                               WHERE t0_session=%s AND target_key=ANY(%s::text[])
                                 AND horizon=ANY(%s::smallint[])""",
                            (t0_session, target_keys, due_cross_horizons),
                        )
                        if cursor.rowcount:
                            _mark(
                                "stock.formal_forward_benchmarks",
                                [t0_session],
                                cursor.rowcount,
                            )
                        cursor.execute(
                            """DELETE FROM stock.formal_structure_first_events
                               WHERE observation_id=ANY(%s::bigint[])
                                 AND horizon=ANY(%s::smallint[])""",
                            (target_obs_ids, due_cross_horizons),
                        )
                        if cursor.rowcount:
                            _mark(
                                "stock.formal_structure_first_events",
                                [t0_session],
                                cursor.rowcount,
                            )
                    continue

                cursor.execute(
                    """SELECT id FROM stock.formal_research_observations
                       WHERE t0_session=%s ORDER BY id""",
                    (t0_session,),
                )
                observation_ids = [int(row[0]) for row in cursor.fetchall()]
                if not observation_ids:
                    continue
                if endpoint_horizons:
                    cursor.execute(
                        """DELETE FROM stock.formal_forward_target_outcomes
                           WHERE observation_id=ANY(%s::bigint[])
                             AND horizon=ANY(%s::smallint[])""",
                        (observation_ids, endpoint_horizons),
                    )
                    _mark(
                        "stock.formal_forward_target_outcomes",
                        [t0_session],
                        cursor.rowcount,
                    )
                    cursor.execute(
                        """DELETE FROM stock.formal_m5_control_outcomes
                           WHERE observation_id=ANY(%s::bigint[])
                             AND horizon=ANY(%s::smallint[])""",
                        (observation_ids, endpoint_horizons),
                    )
                    _mark(
                        "stock.formal_m5_control_outcomes",
                        [t0_session],
                        cursor.rowcount,
                    )
                target_keys = [
                    f"OBS:{observation_id}" for observation_id in observation_ids
                ]
                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmarks
                       WHERE t0_session=%s AND target_key=ANY(%s::text[])
                         AND horizon=ANY(%s::smallint[])""",
                    (t0_session, target_keys, horizons),
                )
                _mark(
                    "stock.formal_forward_benchmarks",
                    [t0_session],
                    cursor.rowcount,
                )
                cursor.execute(
                    """DELETE FROM stock.formal_structure_first_events
                       WHERE observation_id=ANY(%s::bigint[])
                         AND horizon=ANY(%s::smallint[])""",
                    (observation_ids, horizons),
                )
                _mark(
                    "stock.formal_structure_first_events",
                    [t0_session],
                    cursor.rowcount,
                )

        if symbol_list:
            fwd_changed_days = (
                market_scope_sorted if ex_dividend_targeted else changed_sorted
            )
            cursor.execute(
                """DELETE FROM stock.source_forward_path_facts f
                   WHERE f.source_symbol = ANY(%s::text[])
                     AND EXISTS (
                         SELECT 1
                         FROM unnest(%s::date[]) AS ch(d)
                         WHERE f.target_session <= ch.d
                           AND ch.d <= f.endpoint_session
                     )
                   RETURNING f.target_session, f.horizon""",
                (symbol_list, fwd_changed_days),
            )
            fwd_rows = list(cursor.fetchall())
            fwd_existing_pairs: set[tuple[date, int]] = set()
            if not ex_dividend_targeted:
                # 若为新补入股票（在 source_forward_path_facts 原本无行），上述 DELETE 返回 0 行；
                # 仍需定位被补采日期覆盖的历史已有 Forward (t0, horizon) 并失效其进度与下游统计。
                fwd_candidate_t0s: set[date] = set(changed_set)
                for ch_d in changed_sorted:
                    ch_idx = sess_index.get(ch_d)
                    if ch_idx is None:
                        continue
                    for off in range(1, 21):
                        if ch_idx - off >= 0:
                            fwd_candidate_t0s.add(official_sessions[ch_idx - off])
                if fwd_candidate_t0s:
                    cursor.execute(
                        """SELECT DISTINCT f.target_session, f.horizon
                           FROM stock.source_forward_path_facts f
                           WHERE f.target_session = ANY(%s::date[])
                             AND EXISTS (
                                 SELECT 1
                                 FROM unnest(%s::date[]) AS ch(d)
                                 WHERE f.target_session <= ch.d
                                   AND ch.d <= f.endpoint_session
                             )""",
                        (sorted(fwd_candidate_t0s), changed_sorted),
                    )
                    fwd_existing_pairs = {
                        (row[0], int(row[1]))
                        for row in cursor.fetchall()
                        if type(row[0]) is date
                    }
            all_fwd_pairs = {(r[0], int(r[1])) for r in fwd_rows} | fwd_existing_pairs
            if all_fwd_pairs:
                fwd_affected_days = {p[0] for p in all_fwd_pairs}
                _mark(
                    "stock.source_forward_path_facts",
                    fwd_affected_days,
                    len(fwd_rows),
                    actual_deleted_days=fwd_affected_days,
                )
                for fwd_t0, fwd_h in sorted(all_fwd_pairs):
                    _invalidate_downstream_stats_in_cursor(
                        cursor,
                        target_session=fwd_t0,
                        horizon=int(fwd_h),
                        invalidate_s2_t1=(int(fwd_h) == 1),
                    )

        # B1: 若 Raw 变化实际删除了市场宽度、规则评价或研究登记，确保对应日期的 FEP T0 及覆盖 EQUAL_DATE 一并失效
        fep_upstream_invalidated_days: set[date] = set()
        for up_tbl in (
            "stock.source_market_breadth_days",
            "stock.source_rule_evaluations",
            "stock.source_research_enrollments",
        ):
            fep_upstream_invalidated_days.update(
                affected_by_table_sessions.get(up_tbl, set())
            )
        for up_day in sorted(fep_upstream_invalidated_days):
            _invalidate_downstream_stats_in_cursor(
                cursor,
                target_session=up_day,
                fep_only=True,
            )

        r03_versions: list[tuple[str, list[dict[str, Any]]]] = []
        if prof_list:
            r03_versions.append(
                (
                    "CORE_PROFILE",
                    [{"target_session": d, "version_key": {}} for d in prof_list],
                )
            )
        if cs_list:
            r03_versions.append(
                (
                    "CROSS_SECTION",
                    [{"target_session": d, "version_key": {}} for d in cs_list],
                )
            )
        r03_invalidated_job_ids: set[Any] = set()
        for r03_mod, versions_arg in r03_versions:
            r03_plan = _resolve_r03_upstream_cascade_plan(
                cursor,
                module_code=r03_mod,
                versions=versions_arg,
                cutoff=cutoff,
                preserve_frozen_t0_before=preserve_cutoff,
            )
            if (
                r03_plan["sector_sessions"]
                or r03_plan["rotation_episode_cutoffs"]
                or r03_plan["market_sessions"]
            ):
                cnts, sess_set, inv_rows, sess_by_tbl = (
                    apply_r03_upstream_cascade_invalidation(
                        cursor,
                        r03_plan=r03_plan,
                        cutoff=cutoff,
                        current_job_id=current_job_id,
                        error_code="UPSTREAM_SOURCE_CHANGED",
                        error_message="上游Raw/QFQ价格或捕获发生业务变化，R03后继需重算。",
                        preserve_frozen_t0_before=preserve_cutoff,
                        return_sessions_by_table=True,
                    )
                )
                for k, v in cnts.items():
                    if v:
                        deleted_by_table[k] = deleted_by_table.get(k, 0) + int(v)
                for k, d_set in sess_by_tbl.items():
                    valid_days = {d for d in d_set if type(d) is date and d <= cutoff}
                    if valid_days:
                        recompute_sessions_by_table.setdefault(k, set()).update(
                            valid_days
                        )
                for jid, _tbl in inv_rows:
                    r03_invalidated_job_ids.add(jid)

        invalidated_job_ids: set[Any] = set(r03_invalidated_job_ids)
        for tbl, days_set in affected_by_table_sessions.items():
            if not days_set:
                continue
            cursor.execute(
                """UPDATE stock.data_job_progress AS p
                   SET status='NOT_COMPUTED', completed_units=0, expected_rows=NULL,
                       verified_rows=NULL, inserted_rows=0, updated_rows=0,
                       quality_status=NULL, error_code='UPSTREAM_SOURCE_CHANGED',
                       error_message='上游Raw/QFQ价格或捕获发生业务变化，下游派生结果已失效。',
                       deleted_rows=0, updated_at=clock_timestamp(),
                       completed_at=NULL, verified_at=NULL
                   WHERE p.business_table=%s
                     AND p.target_session = ANY(%s::date[])
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND (%s::uuid IS NULL OR p.job_id<>%s)
                   RETURNING p.job_id, p.target_session""",
                (tbl, sorted(days_set), current_job_id, current_job_id),
            )
            for jid_v, ts_v in cursor.fetchall():
                invalidated_job_ids.add(jid_v)
                if type(ts_v) is date and ts_v <= cutoff:
                    recompute_sessions_by_table.setdefault(tbl, set()).add(ts_v)

        for jid in invalidated_job_ids:
            cursor.execute(
                """UPDATE stock.data_jobs j
                   SET status='INCOMPLETE',
                       completed_units=(
                           SELECT count(*) FROM stock.data_job_progress p
                           WHERE p.job_id=j.job_id
                             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                              'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                       ),
                       last_error_code='UPSTREAM_SOURCE_CHANGED',
                       last_error_message='上游Raw/QFQ价格或捕获发生业务变化，下游任务进度失效。',
                       updated_at=clock_timestamp(), completed_at=clock_timestamp()
                   WHERE job_id=%s AND status IN ('COMPLETED','NO_CHANGE')""",
                (jid,),
            )

    return {
        "deleted_by_table": deleted_by_table,
        "invalidated_tables": sorted(affected_by_table_sessions),
        "invalidated_sessions": sorted(
            d.isoformat() for days in affected_by_table_sessions.values() for d in days
        ),
        "recompute_sessions_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(recompute_sessions_by_table.items())
            if days
        },
    }


def read_forward_path_due_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    due_horizons: Sequence[int],
) -> bool:
    """核对T0全部已到期期限在source_forward_path_facts中是否按合法研究总体与业务键完整落库。"""
    if not due_horizons:
        return True
    batch = read_forward_path_due_complete_batch(
        config,
        due_horizons_by_session={target_session: tuple(int(h) for h in due_horizons)},
    )
    return bool(batch.get(target_session, False))


def read_cohort_stats_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    expected_rules: Sequence[str] | None = None,
) -> bool:
    """核对指定目标日与截止日下全部选定规则与5个期限的Cohort统计是否均已完整落库。"""
    from stock_a.application.source_cohort_stats import _COHORT_RULE_IDS

    rules = tuple(expected_rules) if expected_rules is not None else _COHORT_RULE_IDS
    expected_rows = len(rules) * 5 * 6
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT count(*), count(DISTINCT rule_id)
               FROM stock.source_cohort_group_stats
               WHERE target_session=%s AND research_cutoff=%s
                 AND rule_id=ANY(%s)""",
            (target_session, research_cutoff, list(rules)),
        )
        row = cursor.fetchone()
        actual_rows = int(row[0] or 0)
        actual_rules = int(row[1] or 0)
    return actual_rows == expected_rows and actual_rules == len(rules)


def read_sector_followup_due_complete(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    due_target_sessions: Sequence[date],
) -> bool:
    """核对T0板块脉冲在全部已到期跟踪目标日是否均已完整落库；严格区分缺上游Pulse与合法零脉冲。"""
    ordered_due = tuple(sorted(set(due_target_sessions)))
    if not ordered_due:
        return True
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT p.expected_rows, p.verified_rows
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.stage_code='SECTOR_PULSE'
                 AND p.target_session=%s
                 AND p.business_table='stock.source_sector_cross_period_pulse_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC
               LIMIT 1""",
            (t0_session,),
        )
        pulse_progress = cursor.fetchone()
        cursor.execute(
            """SELECT count(*)
               FROM stock.source_sector_cross_period_pulse_facts
               WHERE target_session=%s""",
            (t0_session,),
        )
        pulse_cnt = int(cursor.fetchone()[0] or 0)
        if pulse_cnt <= 0:
            # 仅当上游 SECTOR_PULSE 确实已完成且预期/核验均为合法 0 行时才可判完成；
            # 缺上游 Pulse 或预期 > 0 但事实被删时一律未完成，严禁假合法零。
            if pulse_progress is None:
                return False
            exp_rows = pulse_progress[0]
            ver_rows = pulse_progress[1]
            return exp_rows == 0 and ver_rows == 0
        if (
            pulse_progress is not None
            and pulse_progress[0] is not None
            and int(pulse_progress[0]) > pulse_cnt
        ):
            return False
        cursor.execute(
            """SELECT f.target_session, count(DISTINCT f.pulse_fact_id)
               FROM stock.source_sector_pulse_followup_facts f
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id=f.pulse_fact_id
               WHERE p.target_session=%s
                 AND f.target_session=ANY(%s::date[])
               GROUP BY f.target_session""",
            (t0_session, list(ordered_due)),
        )
        counts = {row[0]: int(row[1]) for row in cursor.fetchall()}
    return all(counts.get(day, 0) == pulse_cnt for day in ordered_due)


def read_forward_path_due_complete_batch(
    config: Mapping[str, Any],
    *,
    due_horizons_by_session: Mapping[date, Sequence[int]],
) -> dict[date, bool]:
    """批量核对多个T0全部已到期期限在source_forward_path_facts中是否按合法研究总体与业务键完整落库。"""
    result: dict[date, bool] = {}
    need_check: dict[date, tuple[int, ...]] = {}
    all_horizons: set[int] = set()
    for sess, horizons in due_horizons_by_session.items():
        ordered_h = tuple(int(h) for h in horizons)
        if not ordered_h:
            result[sess] = True
        else:
            need_check[sess] = ordered_h
            all_horizons.update(ordered_h)
    if not need_check:
        return result
    sessions_list = sorted(need_check)
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """WITH qfq_universe AS MATERIALIZED (
                   SELECT raw.session_date, raw.source_symbol
                   FROM stock.source_raw_daily raw
                   WHERE raw.session_date = ANY(%s::date[])
                     AND raw.qfq_source_capture_id IS NOT NULL
                     AND raw.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
               ),
               qfq_cnt AS (
                   SELECT session_date, count(*)::bigint AS expected_cnt
                   FROM qfq_universe
                   GROUP BY session_date
               ),
               fp_agg AS (
                   SELECT f.target_session,
                          f.horizon,
                          count(*)::bigint AS total_cnt,
                          count(*) FILTER (
                              WHERE q.source_symbol IS NOT NULL
                          )::bigint AS matched_cnt
                   FROM stock.source_forward_path_facts f
                   LEFT JOIN qfq_universe q
                     ON q.session_date = f.target_session
                    AND q.source_symbol = f.source_symbol
                   WHERE f.target_session = ANY(%s::date[])
                     AND f.horizon = ANY(%s::smallint[])
                     AND f.price_coordinate = 'FORWARD_ADJUSTED'
                     AND f.scope = 'NON_PIT_EXPLORATORY'
                   GROUP BY f.target_session, f.horizon
               )
               SELECT qc.session_date,
                      qc.expected_cnt,
                      fa.horizon,
                      COALESCE(fa.total_cnt, 0)::bigint,
                      COALESCE(fa.matched_cnt, 0)::bigint
               FROM qfq_cnt qc
               LEFT JOIN fp_agg fa
                 ON fa.target_session = qc.session_date""",
            (sessions_list, sessions_list, sorted(all_horizons)),
        )
        expected_by_sess: dict[date, int] = {}
        fp_stats: dict[tuple[date, int], tuple[int, int]] = {}
        for sess_d, exp_c, h_val, tot_c, match_c in cursor.fetchall():
            expected_by_sess[sess_d] = int(exp_c or 0)
            if h_val is not None:
                fp_stats[(sess_d, int(h_val))] = (int(tot_c or 0), int(match_c or 0))
    for sess, ordered_h in need_check.items():
        exp_cnt = expected_by_sess.get(sess, 0)
        if exp_cnt <= 0:
            result[sess] = False
        else:
            result[sess] = all(
                fp_stats.get((sess, h), (0, 0)) == (exp_cnt, exp_cnt) for h in ordered_h
            )
    return result


def read_sector_followup_due_complete_batch(
    config: Mapping[str, Any],
    *,
    due_targets_by_t0: Mapping[date, Sequence[date]],
) -> dict[date, bool]:
    """批量核对多个T0板块脉冲在全部已到期跟踪目标日是否均已完整落库。"""
    result: dict[date, bool] = {}
    need_check: dict[date, tuple[date, ...]] = {}
    all_due_targets: set[date] = set()
    for t0_sess, due_targets in due_targets_by_t0.items():
        ordered_due = tuple(sorted(set(due_targets)))
        if not ordered_due:
            result[t0_sess] = True
        else:
            need_check[t0_sess] = ordered_due
            all_due_targets.update(ordered_due)
    if not need_check:
        return result
    t0_list = sorted(need_check)
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session)
                      p.target_session, p.expected_rows, p.verified_rows
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.stage_code='SECTOR_PULSE'
                 AND p.target_session=ANY(%s::date[])
                 AND p.business_table='stock.source_sector_cross_period_pulse_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY p.target_session,
                        COALESCE(p.updated_at, j.updated_at) DESC,
                        p.job_id DESC""",
            (t0_list,),
        )
        pulse_progress_by_t0 = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
        cursor.execute(
            """SELECT target_session, count(*)
               FROM stock.source_sector_cross_period_pulse_facts
               WHERE target_session=ANY(%s::date[])
               GROUP BY target_session""",
            (t0_list,),
        )
        pulse_cnt_by_t0 = {row[0]: int(row[1] or 0) for row in cursor.fetchall()}
        active_t0_list = [t0 for t0 in t0_list if pulse_cnt_by_t0.get(t0, 0) > 0]
        followup_counts: dict[tuple[date, date], int] = {}
        if active_t0_list and all_due_targets:
            cursor.execute(
                """SELECT p.target_session, f.target_session,
                          count(DISTINCT f.pulse_fact_id)
                   FROM stock.source_sector_pulse_followup_facts f
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON p.id=f.pulse_fact_id
                   WHERE p.target_session=ANY(%s::date[])
                     AND f.target_session=ANY(%s::date[])
                   GROUP BY p.target_session, f.target_session""",
                (active_t0_list, sorted(all_due_targets)),
            )
            followup_counts = {
                (row[0], row[1]): int(row[2] or 0) for row in cursor.fetchall()
            }
    for t0_sess, ordered_due in need_check.items():
        pulse_progress = pulse_progress_by_t0.get(t0_sess)
        pulse_cnt = pulse_cnt_by_t0.get(t0_sess, 0)
        if pulse_cnt <= 0:
            if pulse_progress is None:
                result[t0_sess] = False
            else:
                exp_rows, ver_rows = pulse_progress
                result[t0_sess] = exp_rows == 0 and ver_rows == 0
            continue
        if (
            pulse_progress is not None
            and pulse_progress[0] is not None
            and int(pulse_progress[0]) > pulse_cnt
        ):
            result[t0_sess] = False
            continue
        result[t0_sess] = all(
            followup_counts.get((t0_sess, day), 0) == pulse_cnt for day in ordered_due
        )
    return result
