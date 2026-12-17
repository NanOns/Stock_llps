"""数据任务头与进度单元唯一 PG 持久化读写入口（M02）。

从 storage/postgres/data_jobs.py 按真实职责迁出，保持锁、事务边界、首捕获有限展示语义与
DataJobPgError 身份完全一致。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
import json
from typing import Any
from uuid import UUID

from . import business_reset, source_raw
from .data_job_completion import (
    DataJobPgError,
    _COMPLETE_PROGRESS_STATUSES,
    _MODULE_PROGRESS_TABLES,
    _SECTOR_SNAPSHOT_PROGRESS_TABLES,
    _TERMINAL_JOB_STATUSES,
    clear_watermark_caches,
)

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
                       ORDER BY GREATEST(created_at, COALESCE(started_at, created_at), COALESCE(updated_at, created_at)) DESC,created_at DESC,job_id DESC LIMIT 1""",
                    (mode,),
                )
            else:
                cursor.execute(
                    """SELECT job_id FROM stock.data_jobs
                       ORDER BY GREATEST(created_at, COALESCE(started_at, created_at), COALESCE(updated_at, created_at)) DESC,created_at DESC,job_id DESC LIMIT 1"""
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
               ORDER BY GREATEST(created_at, COALESCE(started_at, created_at), COALESCE(updated_at, created_at)) DESC,created_at DESC,job_id DESC LIMIT 1"""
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
                   ORDER BY GREATEST(created_at, COALESCE(started_at, created_at), COALESCE(updated_at, created_at)) DESC,created_at DESC,job_id DESC LIMIT %s""",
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
                   ORDER BY GREATEST(created_at, COALESCE(started_at, created_at), COALESCE(updated_at, created_at)) DESC,created_at DESC,job_id DESC LIMIT %s""",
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


def set_job_source_capture(
    config: Mapping[str, Any], *, job_id: UUID, source_capture_id: int
) -> None:
    """S09：记录运行任务的首个合法来源捕获作为任务头有限展示参考，解除错误单捕获阻断门槛。

    真实逐事实/逐请求/逐进度行的来源捕获与业务坐标归属保存在各自事实表与进度表中；
    任务头仅在为空时记录首个观测捕获 ID，既不因跨段/续跑多捕获抛冲突阻断，也不以最后捕获覆盖冒充整任务唯一来源。
    """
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
        cursor.execute(
            "SELECT provider FROM stock.source_captures WHERE capture_id=%s",
            (source_capture_id,),
        )
        capture = cursor.fetchone()
        if capture is None or capture[0] not in {"BAOSTOCK", "TDX"}:
            raise DataJobPgError(
                "DATA_JOB_SOURCE_CAPTURE_NOT_FOUND", "来源捕获不存在或提供方身份无效"
            )
        if row[0] is not None:
            # 任务头已记录首个合法捕获展示锚，多段/多捕获场景保留首锚、不覆盖、不阻断。
            return
        cursor.execute(
            """UPDATE stock.data_jobs
               SET source_capture_id=%s,
                   updated_at=clock_timestamp()
               WHERE job_id=%s AND status='RUNNING'
                 AND source_capture_id IS NULL""",
            (source_capture_id, job_id),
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
                if unit_status == "NO_CHANGE":
                    cursor.execute(
                        """UPDATE stock.data_job_progress
                           SET status='NO_CHANGE',
                               completed_units=planned_units,
                               error_code=NULL,error_message=NULL,
                               updated_at=clock_timestamp(),
                               completed_at=NULL
                           WHERE job_id=%s AND stage_code=%s AND target_session=%s
                             AND business_table=%s AND status='NOT_STARTED'""",
                        (
                            existing_id,
                            unit["stage_code"],
                            unit["target_session"],
                            unit["business_table"],
                        ),
                    )
                    continue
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
                       verified_at=NULL
                   WHERE stock.data_job_progress.status <> 'RUNNING'""",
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
                     status IN ('NOT_STARTED','NOT_COMPUTED','FAILED','INTERRUPTED','INCOMPLETE','CLEARED')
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
                         status IN ('NOT_STARTED','NOT_COMPUTED','FAILED','INTERRUPTED','INCOMPLETE','CLEARED')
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
    followup_arr = (
        list(followup_target_sessions) if followup_target_sessions is not None else None
    )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress
               SET status=%s,planned_units=1,completed_units=1,
                   expected_rows=%s,verified_rows=%s,inserted_rows=%s,updated_rows=%s,
                   source_capture_id=%s,
                   profile_revision=%s,producer_version=%s,
                   profile_history_session_count=%s,d1_history_session_count=%s,
                   calendar_revision=%s,industry_snapshot_id=%s,concept_snapshot_id=%s,
                   rule_ids=%s,
                   followup_target_sessions=CASE
                       WHEN (
                           (stage_code='SOURCE_BAOSTOCK_PRICES'
                            AND business_table='stock.source_raw_daily')
                           OR (
                               stage_code='SOURCE_BAOSTOCK_UNIVERSE'
                               AND business_table IN (
                                   'stock.source_baostock_stock_basic',
                                   'stock.source_baostock_session_directory'
                               )
                           )
                           OR (
                               stage_code='SOURCE_BAOSTOCK_MARKET_INDICES'
                               AND business_table='stock.source_market_index_daily'
                           )
                           OR stage_code IN (
                               'PRICE_LIMITS',
                               'LIMIT_UP_LADDER',
                               'FORMAL_BENCHMARK_M5',
                               'LIMIT_RESEARCH_EVENTS'
                           )
                           OR LEFT(stage_code, 14) = 'FORMAL_COHORT:'
                       )
                       THEN CASE
                           WHEN %s::date[] IS NULL
                           THEN CASE
                               WHEN %s IN ('COMPLETED', 'NO_CHANGE')
                               THEN COALESCE(followup_target_sessions, ARRAY[]::date[])
                               ELSE followup_target_sessions
                           END
                           WHEN followup_target_sessions IS NULL
                           THEN %s::date[]
                           ELSE (
                               SELECT ARRAY(
                                   SELECT DISTINCT d
                                   FROM unnest(followup_target_sessions || %s::date[]) AS u(d)
                                   ORDER BY d
                               )
                           )
                       END
                       ELSE %s::date[]
                   END,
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
                followup_arr,
                status,
                followup_arr,
                followup_arr,
                followup_arr,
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
        # TASK-05：已删除此处粗略进度映射；派生模块完整度统一由各真实业务 Writer 在其写事务内同事务维护，
        # 严禁将单张业务表或任务进度 COMPLETED 直接等同于整个派生模块 COMPLETE。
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
        if source_raw.has_applied_migration(config, 126):
            if business_table in {
                "stock.r03_sector_native_day_facts",
                "stock.r03_sector_rotation_board_day_facts",
            }:
                from .limit_research import refresh_limit_board_dependencies

                refresh_limit_board_dependencies(cursor, session=target_session)

            if business_table in {
                "stock.source_d1_structure_day_facts",
                "stock.source_symbol_price_profiles",
                "stock.d2_primary_episode_day_facts",
            }:
                from .limit_research import refresh_limit_birth_label_dependencies

                refresh_limit_birth_label_dependencies(cursor, session=target_session)

            if business_table in {
                "stock.stock_risk_day_facts",
                "stock.stock_radar_day_events",
            }:
                from .limit_research import refresh_limit_radar_dependencies

                refresh_limit_radar_dependencies(cursor, session=target_session)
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
        if source_raw.has_applied_migration(config, 126):
            if business_table in {
                "stock.r03_sector_native_day_facts",
                "stock.r03_sector_rotation_board_day_facts",
            }:
                from .limit_research import refresh_limit_board_dependencies

                refresh_limit_board_dependencies(cursor, session=target_session)

            if business_table in {
                "stock.source_d1_structure_day_facts",
                "stock.source_symbol_price_profiles",
                "stock.d2_primary_episode_day_facts",
            }:
                from .limit_research import refresh_limit_birth_label_dependencies

                refresh_limit_birth_label_dependencies(cursor, session=target_session)

            if business_table in {
                "stock.stock_risk_day_facts",
                "stock.stock_radar_day_events",
            }:
                from .limit_research import refresh_limit_radar_dependencies

                refresh_limit_radar_dependencies(cursor, session=target_session)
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
    allow_from_completed: bool = False,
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
    allowed_prev_statuses = (
        "('NOT_STARTED','RUNNING','NO_CHANGE','COMPLETED')"
        if allow_from_completed
        else "('NOT_STARTED','RUNNING')"
    )
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            f"""UPDATE stock.data_job_progress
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
                 AND business_table=%s AND status IN {allowed_prev_statuses}""",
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


def mark_progress_no_change_batch(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    units: Sequence[Mapping[str, Any]],
) -> int:
    """在单事务中批量将仍处于 NOT_STARTED 的已完成复用单元同步标记为 NO_CHANGE。"""
    if not units:
        return 0
    stages: list[str] = []
    sessions: list[date] = []
    tables: list[str] = []
    for unit in units:
        ts = unit.get("target_session")
        sess = date.fromisoformat(ts) if isinstance(ts, str) else ts
        if not isinstance(sess, date):
            continue
        stages.append(str(unit.get("stage_code") or ""))
        sessions.append(sess)
        tables.append(str(unit.get("business_table") or ""))
    if not stages:
        return 0
    updated = 0
    with source_raw._transaction(config, write=True) as (_connection, cursor, _scope):
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NO_CHANGE',
                   completed_units=p.planned_units,
                   error_code=NULL,
                   error_message=NULL,
                   updated_at=clock_timestamp(),
                   completed_at=NULL
               FROM unnest(%s::text[], %s::date[], %s::text[])
                 AS k(stage_code, target_session, business_table)
               WHERE p.job_id=%s
                 AND p.stage_code=k.stage_code
                 AND p.target_session=k.target_session
                 AND p.business_table=k.business_table
                 AND p.status='NOT_STARTED'""",
            (stages, sessions, tables, job_id),
        )
        updated = int(cursor.rowcount or 0)
    if updated > 0:
        clear_watermark_caches()
    return updated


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
