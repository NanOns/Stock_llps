"""初始化与手动日更任务的typed PostgreSQL状态。"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
from typing import Any
from uuid import UUID

from . import business_reset, source_raw


from .data_job_completion import (
    _COMPLETE_PROGRESS_STATUSES,
    _MODULE_PROGRESS_TABLES,
    _SECTOR_SNAPSHOT_PROGRESS_TABLES,
    _TERMINAL_JOB_STATUSES,
    DataJobPgError,
    _FACT_DATE_COUNT_QUERIES,
    _MULTI_SLICE_FACT_TABLES,
    _WATERMARK_REQUEST_CACHE,
    _compute_module_completion_watermarks,
    _compute_module_completion_watermarks_in_cursor,
    check_d2_lifecycle_day_completion_in_cursor,
    clear_raw_coverage_caches,
    clear_watermark_caches,
    read_module_completion_watermarks,
    read_raw_coverage,
    read_raw_symbols_by_session,
    readonly_watermark_cache,
)
from .data_job_formal_completion import (
    _fast_fraction_from_scalar,
    _fast_fraction_pair,
    _formal_t0_forward_member_inputs_in_cursor,
    _m5_control_candidate_oracle_complete,
    _populate_formal_t0_m5_candidates_in_cursor,
    read_business_table_count,
    read_cohort_stats_complete,
    read_formal_cohort_evaluation_keys,
    read_formal_cohort_event_subrow_keys,
    read_formal_focus_expected_keys,
    read_formal_focus_expected_keys_in_cursor,
    read_forward_path_due_complete,
    read_forward_path_due_complete_batch,
    read_sector_followup_due_complete,
    read_sector_followup_due_complete_batch,
)
from .data_job_formal_scope import (
    _read_formal_maturation_work_scope_incremental_locked,
    read_formal_maturation_work_scope,
)
from .data_job_formal_scope_full import (
    _read_formal_maturation_work_scope_locked,
)
from .data_job_progress import (
    _CLEANUP_MODULES,
    _job_row,
    _progress_rows,
    bind_reset_preflight_fingerprint,
    create_or_resume_job,
    fail_job,
    finish_job,
    mark_business_reset_progress,
    mark_progress_cleared,
    mark_progress_error,
    mark_progress_no_change_batch,
    mark_progress_running,
    mark_progress_running_batch,
    mark_progress_unavailable,
    mark_progress_unavailable_batch,
    mark_progress_verified,
    read_job,
    read_progress_unit,
    read_recent_jobs,
    read_reset_preflight_fingerprint,
    read_running_job,
    recover_interrupted_jobs,
    register_dynamic_progress_units,
    set_job_source_capture,
)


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
    scan_ceiling: date | None = None,
) -> dict[str, Any]:
    """按官方日历窗口偏移与状态机后继解析受影响的 R03 板块日期与正式市场宽度日期。

    当 preserve_frozen_t0_before 指定（例如除权换基）时，严禁将早于该边界的
    历史 R03 板块状态、Rotation Episode 与冻结篮子纳入清理计划，仅清理 >= 边界的受影响后继。
    当 scan_ceiling 指定且晚于 cutoff 时，允许按官方日历定位晚于 cutoff 的已存受影响 R03 事实，
    仅用于物理删除与失效，不提升本次研究计算 cutoff。
    """
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    eff_scan_ceiling = (
        max(cutoff, scan_ceiling) if type(scan_ceiling) is date else cutoff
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

    _cal_id, _cal_rev, official_sessions = _load_official_sessions(eff_scan_ceiling)
    sess_index = {d: idx for idx, d in enumerate(official_sessions)}

    sector_sessions: set[date] = set()
    rotation_episode_cutoffs: dict[int, date] = {}
    market_sessions: set[date] = set()

    def _add_offset_days(
        base_day: date, offsets: tuple[int, ...], dest: set[date]
    ) -> None:
        if base_day <= eff_scan_ceiling:
            dest.add(base_day)
        idx = sess_index.get(base_day)
        if idx is None:
            return
        for off in offsets:
            if idx + off < len(official_sessions):
                cand = official_sessions[idx + off]
                if cand <= eff_scan_ceiling:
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
                if v_day <= s <= eff_scan_ceiling:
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
            # R03 板块轮动为跨日状态机：仅凭已存业务键向后清理全部已存后继（含晚于本次 cutoff 的已存结果），
            # 不读取截止外行情，避免较早 cutoff 修订遗留陈旧后继。
            cursor.execute(
                """SELECT DISTINCT d FROM (
                       SELECT trade_date AS d FROM stock.r03_sector_native_day_facts
                       WHERE trade_date >= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_loo_support_facts
                       WHERE trade_date >= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_overlap_clusters
                       WHERE trade_date >= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_rotation_board_day_facts
                       WHERE trade_date >= %s
                       UNION
                       SELECT trade_date AS d FROM stock.r03_sector_rotation_day_states
                       WHERE trade_date >= %s
                       UNION
                       SELECT target_session AS d FROM stock.data_job_progress
                       WHERE target_session >= %s
                         AND business_table = ANY(%s)
                         AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                   ) sub
                   ORDER BY d""",
                (
                    hit_min_day,
                    hit_min_day,
                    hit_min_day,
                    hit_min_day,
                    hit_min_day,
                    hit_min_day,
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
                         AND t0_session >= %s""",
                    (sorted(ep_frontier), preserve_cutoff),
                )
            else:
                cursor.execute(
                    """SELECT id, t0_session
                       FROM stock.r03_sector_rotation_episodes
                       WHERE parent_episode_id = ANY(%s)""",
                    (sorted(ep_frontier),),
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
                   WHERE episode_id = %s AND trade_date >= %s""",
                (ep_i, min_ep_d),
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
               WHERE s.trade_date >= ep.min_d""",
            (ep_ids, ep_dates),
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
                       AND (ep.eid IS NULL OR s.trade_date < ep.min_d)
                 )""",
            (ep_ids, preserve_cutoff, preserve_cutoff, ep_ids, ep_dates),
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
                       AND (ep.eid IS NULL OR s.trade_date < ep.min_d)
                 )""",
            (ep_ids, preserve_cutoff, preserve_cutoff, ep_ids, ep_dates),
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
    # 正式市场宽度是复合市场环境滞后前态的直接输入；较早 cutoff 修订必须一并清理晚于 cutoff 的已存市场环境，
    # 不读取截止外真实行情，仅凭已存业务键物理删除并同步失效台账。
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
    cursor.execute(
        """UPDATE stock.module_session_completeness
           SET completeness_status='STALE',
               due_cutoff_session=NULL,
               verified_research_cutoff=NULL,
               invalidated_reason=%s,
               updated_at=clock_timestamp()
           WHERE module_code='MARKET_INDICES_ENV'
             AND target_session >= %s""",
        (error_code, min_day),
    )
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
    preserve_frozen_evidence_before: date | None = None,
    return_sessions_by_table: bool = False,
) -> tuple[Any, ...]:
    """根据 _resolve_r03_upstream_cascade_plan 的结果事务删除受影响 R03 事实并失效对应 data_job_progress。"""
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    frozen_ev_cutoff = (
        preserve_frozen_evidence_before
        if type(preserve_frozen_evidence_before) is date
        else preserve_cutoff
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
                 AND (%s::date IS NULL OR s.trade_date>=%s)
               RETURNING s.trade_date""",
            (ep_ids, ep_dates, preserve_cutoff, preserve_cutoff),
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
               WHERE bm.episode_id = e.id AND bm.episode_id = ANY(%s::bigint[])
                 AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=bm.episode_id)
               RETURNING e.t0_session""",
            (ep_ids, frozen_ev_cutoff, frozen_ev_cutoff),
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
                     WHERE pe.id = e.parent_episode_id AND (%s::date IS NULL OR pe.t0_session >= %s)
                 )
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=e.parent_episode_id)""",
            (ep_ids, frozen_ev_cutoff, frozen_ev_cutoff),
        )
        cursor.execute(
            """DELETE FROM stock.r03_sector_rotation_episodes e
               WHERE e.id = ANY(%s::bigint[]) AND (%s::date IS NULL OR e.t0_session >= %s)
                 AND NOT EXISTS (SELECT 1 FROM stock.r03_sector_rotation_day_states s WHERE s.episode_id=e.id)
               RETURNING e.t0_session""",
            (ep_ids, frozen_ev_cutoff, frozen_ev_cutoff),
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
            if type(inv_ts) is date:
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
            if type(inv_ts) is date:
                r03_sessions_by_table.setdefault(str(inv_tbl), set()).add(inv_ts)

    from stock_a.storage.postgres import completeness_ledger

    if sector_sessions:
        r03_ledger_days = sorted(
            set(sector_sessions)
            | {
                d
                for tbl, d_set in r03_sessions_by_table.items()
                if tbl != "stock.r03_formal_market_breadth_facts"
                and tbl != "stock.source_market_environment_day_facts"
                for d in d_set
                if type(d) is date
            }
        )
        for r03_mod in (
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_ROTATION",
            "R03_SECTOR_OVERLAP",
            "R03_SECTOR_LOO",
        ):
            completeness_ledger.invalidate_module_session_completeness_in_cursor(
                cursor,
                module_code=r03_mod,
                target_sessions=r03_ledger_days,
                status="STALE",
                invalidated_reason=error_code,
            )
    if market_sessions:
        formal_breadth_days = sorted(
            set(market_sessions)
            | {
                d
                for d in r03_sessions_by_table.get(
                    "stock.r03_formal_market_breadth_facts", ()
                )
                if type(d) is date
            }
        )
        for sk in ("FORMAL_R03", "DEFAULT"):
            completeness_ledger.invalidate_module_session_completeness_in_cursor(
                cursor,
                module_code="MARKET_BREADTH",
                target_sessions=formal_breadth_days,
                status="STALE",
                scope_key=sk,
                invalidated_reason=error_code,
            )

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

    # 同步处理实际存在的 SECTOR_PULSE / SECTOR_TRANSITION / SECTOR_FOLLOWUP（>= target_session，含晚于 cutoff 的已存依赖；
    # 严格保留 < target_session 的历史快照、历史日事实与已冻结 T0 篮子）。
    cursor.execute(
        """SELECT id, target_session
           FROM stock.source_sector_cross_period_pulse_facts
           WHERE target_session >= %s""",
        (target_session,),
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

    # Cohort Reason / Group 均按 t0_session >= target_session 精准删除（含晚于 cutoff 的已存依赖），使用真实外键列 cohort_group_fact_id。
    cursor.execute(
        """DELETE FROM stock.source_sector_pulse_cohort_reason_facts r
           USING stock.source_sector_pulse_cohort_group_facts g
           WHERE r.cohort_group_fact_id = g.id
             AND g.t0_session >= %s""",
        (target_session,),
    )
    if cursor.rowcount:
        deleted_counts["stock.source_sector_pulse_cohort_reason_facts"] = int(
            cursor.rowcount
        )

    cursor.execute(
        """DELETE FROM stock.source_sector_pulse_cohort_group_facts
           WHERE t0_session >= %s
           RETURNING t0_session""",
        (target_session,),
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
           WHERE p.target_session >= %s
             AND p.business_table=ANY(%s)
             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
             AND (%s::uuid IS NULL OR p.job_id<>%s)
           RETURNING p.job_id, p.business_table""",
        (
            error_code,
            error_message,
            target_session,
            pulse_prog_tables,
            current_job_id,
            current_job_id,
        ),
    )
    invalidated_progress.extend(cursor.fetchall())

    from stock_a.storage.postgres import completeness_ledger

    cursor.execute(
        """UPDATE stock.module_session_completeness
           SET completeness_status='STALE',
               due_cutoff_session=NULL,
               verified_research_cutoff=NULL,
               invalidated_reason=%s,
               updated_at=clock_timestamp()
           WHERE module_code IN ('SECTOR_PULSE', 'SECTOR_TRANSITION', 'SECTOR_FOLLOWUP')
             AND target_session >= %s""",
        (error_code, target_session),
    )
    if transition_sessions:
        completeness_ledger.invalidate_module_session_completeness_in_cursor(
            cursor,
            module_code="SECTOR_TRANSITION",
            target_sessions=sorted(transition_sessions),
            status="STALE",
            invalidated_reason=error_code,
        )
    if t0_obs_sessions:
        for sk in ("EARLY", "DEFAULT"):
            completeness_ledger.invalidate_module_session_completeness_in_cursor(
                cursor,
                module_code="FOCUS_RESEARCH_CONTEXT",
                target_sessions=sorted(t0_obs_sessions),
                status="STALE",
                scope_key=sk,
                invalidated_reason=error_code,
            )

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
    specialty_ready: bool,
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
    limit_preview_counts: dict[str, int] = {}
    limit_preview_counts_by_table_session: dict[str, dict[str, int]] = {}
    limit_preview_affected_sessions_by_table: dict[str, set[date]] = {}
    limit_preview_cov_days: set[date] = set()
    if specialty_ready:
        from stock_a.storage.postgres.limit_research import (
            limit_schema_ready_in_cursor,
            preview_limit_day_dependencies_in_cursor,
            preview_limit_formal_dependencies_in_cursor,
        )

        if limit_schema_ready_in_cursor(cursor):
            lp: dict[str, Any] | None = None
            if module_code in {"PRICE_LIMITS", "LIMIT_UP_LADDER"}:
                lp = preview_limit_day_dependencies_in_cursor(
                    cursor,
                    sessions=sessions,
                    include_outcomes=(module_code == "PRICE_LIMITS"),
                )
            elif module_code in {"FORMAL_COHORT", "FORMAL_BENCHMARK_M5"}:
                from stock_a.storage.postgres.formal_cohort import (
                    ALL_FORMAL_COHORT_RULES,
                )

                scoped_preview_clear = (
                    module_code == "FORMAL_COHORT"
                    and cohort_rules is not None
                    and cohort_rules != tuple(sorted(ALL_FORMAL_COHORT_RULES))
                )
                all_disc_rows: list[tuple[date, str, str]] = []
                all_industry_scopes: list[tuple[date, Sequence[str] | None]] = []
                for version in versions:
                    v_session = version["target_session"]
                    dep_ids = version.get("dependent_ids", {})
                    if module_code == "FORMAL_BENCHMARK_M5":
                        all_industry_scopes.append((v_session, None))
                    else:
                        disc_rows, ind_syms = _resolve_limit_formal_cleanup_inputs(
                            cursor,
                            session=v_session,
                            observation_ids=list(dep_ids.get("observation_ids", ())),
                            evaluation_ids=list(dep_ids.get("evaluation_ids", ())),
                            benchmark_only=False,
                        )
                        all_disc_rows.extend(disc_rows)
                        all_industry_scopes.append(
                            (
                                v_session,
                                None if not scoped_preview_clear else ind_syms,
                            )
                        )
                lp = preview_limit_formal_dependencies_in_cursor(
                    cursor,
                    discovery_rows=all_disc_rows,
                    industry_scopes=all_industry_scopes,
                )
            if lp is not None:
                for ltbl, lcnt in lp["counts_by_table"].items():
                    if int(lcnt or 0) > 0:
                        limit_preview_counts[ltbl] = limit_preview_counts.get(
                            ltbl, 0
                        ) + int(lcnt)
                for ltbl, day_map in (lp.get("counts_by_table_session") or {}).items():
                    target_day_map = limit_preview_counts_by_table_session.setdefault(
                        str(ltbl), {}
                    )
                    for d_iso, d_cnt in day_map.items():
                        if int(d_cnt or 0) > 0:
                            target_day_map[str(d_iso)] = target_day_map.get(
                                str(d_iso), 0
                            ) + int(d_cnt)
                for ltbl, d_set in (lp.get("affected_sessions_by_table") or {}).items():
                    valid_d = {d for d in d_set if type(d) is date}
                    if valid_d:
                        limit_preview_affected_sessions_by_table.setdefault(
                            str(ltbl), set()
                        ).update(valid_d)
                limit_preview_cov_days.update(
                    lp["affected_sessions_by_table"].get(
                        "stock.limit_research_coverage_day", ()
                    )
                )
                affected_sessions.update(lp["affected_sessions"])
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
    for ltbl, lcnt in limit_preview_counts.items():
        if lcnt > 0:
            if ltbl not in tables:
                tables.append(ltbl)
            rows_by_table[ltbl] = rows_by_table.get(ltbl, 0) + int(lcnt)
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
                "relation": (
                    "依赖清理会话的涨停专题可再生子行同步物理清理"
                    if table in limit_preview_counts
                    else "纳入本次精确模块清理顺序"
                ),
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
    if limit_preview_cov_days:
        dependency_rows.append(
            {
                "table": "stock.limit_research_coverage_day",
                "relation": "保护真实T0事件，对应出生覆盖日标记为待重核",
                "rows": len(limit_preview_cov_days),
                "handled": True,
            }
        )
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
        "limit_preview_counts": dict(sorted(limit_preview_counts.items())),
        "limit_preview_counts_by_table_session": {
            tbl: dict(sorted(day_map.items()))
            for tbl, day_map in sorted(limit_preview_counts_by_table_session.items())
            if day_map
        },
        "limit_preview_affected_sessions_by_table": {
            tbl: [d.isoformat() for d in sorted(days)]
            for tbl, days in sorted(limit_preview_affected_sessions_by_table.items())
            if days
        },
        "limit_preview_cov_days": [
            d.isoformat() for d in sorted(limit_preview_cov_days)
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
            specialty_ready=source_raw.has_applied_migration(config, 126),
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


def _resolve_limit_formal_cleanup_inputs(
    cursor: Any,
    *,
    session: date,
    observation_ids: Sequence[int] | None = None,
    evaluation_ids: Sequence[int] | None = None,
    benchmark_only: bool = False,
) -> tuple[list[tuple[date, str, str]], list[str]]:
    """预览与执行共用：在删除 formal 行前定位实际关联的涨停专题发现记录与行业受影响股票。"""
    from .formal_cohort import FORMAL_STOCK_RULES

    discovery_rows: list[tuple[date, str, str]] = []
    industry_symbols: list[str] = []
    if not benchmark_only:
        cursor.execute(
            """
            SELECT DISTINCT t0_session, source_symbol, rule_id, enrollment_kind
            FROM stock.formal_research_observations
            WHERE t0_session = %s AND entity_type = 'STOCK'
              AND source_symbol IS NOT NULL AND entity_id = source_symbol
              AND (%s::bigint[] IS NULL OR id = ANY(%s::bigint[]))
            """,
            (session, observation_ids, observation_ids),
        )
        removed = cursor.fetchall()
        discovery_rows = [
            (day, symbol, rule)
            for day, symbol, rule, kind in removed
            if kind in {"ENTRY", "REENTRY"}
        ]
        industry_symbols = sorted({row[1] for row in removed})
        cursor.execute(
            """
            SELECT DISTINCT target_session, source_symbol, rule_id
            FROM stock.formal_cohort_evaluations
            WHERE target_session = %s AND entity_type = 'STOCK'
              AND source_symbol IS NOT NULL AND entity_id = source_symbol
              AND universe_status = 'ELIGIBLE' AND state = 'FALSE'
              AND rule_id = ANY(%s::text[])
              AND (%s::bigint[] IS NULL OR id = ANY(%s::bigint[]))
            """,
            (session, list(FORMAL_STOCK_RULES), evaluation_ids, evaluation_ids),
        )
        discovery_rows.extend(cursor.fetchall())
    return discovery_rows, industry_symbols


def _invalidate_limit_before_formal_cleanup(
    cursor: Any,
    *,
    session: date,
    observation_ids: Sequence[int] | None = None,
    evaluation_ids: Sequence[int] | None = None,
    all_industry: bool = True,
    benchmark_only: bool = False,
) -> dict[str, Any]:
    from .formal_cohort import invalidate_limit_from_cohort_changes

    discovery_rows, industry_symbols = _resolve_limit_formal_cleanup_inputs(
        cursor,
        session=session,
        observation_ids=observation_ids,
        evaluation_ids=evaluation_ids,
        benchmark_only=benchmark_only,
    )
    return invalidate_limit_from_cohort_changes(
        cursor,
        discovery_rows=discovery_rows,
        industry_session=session,
        industry_symbols=None if all_industry else industry_symbols,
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
            specialty_ready=source_raw.has_applied_migration(config, 126),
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

        limit_cleanup_reports: list[dict[str, Any]] = []

        def record_limit_cleanup_report(rep: Mapping[str, Any] | None) -> None:
            if not isinstance(rep, Mapping):
                return
            del_counts = rep.get("deleted_by_table") or {}
            del_days_map = rep.get("deleted_days_by_table") or {}
            del_counts_by_day_map = rep.get("deleted_counts_by_table_session") or {}
            inv_days_map = rep.get("invalidated_days_by_table") or {}
            if not (
                del_counts or del_days_map or del_counts_by_day_map or inv_days_map
            ):
                return
            limit_cleanup_reports.append(dict(rep))
            for tbl, cnt in del_counts.items():
                c_int = int(cnt or 0)
                if c_int <= 0:
                    continue
                tbl_str = str(tbl)
                deleted_rows[tbl_str] = deleted_rows.get(tbl_str, 0) + c_int
                per_day = del_counts_by_day_map.get(tbl)
                if isinstance(per_day, Mapping) and per_day:
                    for d_obj, d_cnt in sorted(per_day.items()):
                        d_int = int(d_cnt or 0)
                        if d_int <= 0:
                            continue
                        s_iso = (
                            d_obj.isoformat() if isinstance(d_obj, date) else str(d_obj)
                        )
                        day_counts = deleted_by_session.setdefault(
                            s_iso, {name: 0 for name in cleanup_count_tables}
                        )
                        day_counts[tbl_str] = day_counts.get(tbl_str, 0) + d_int
                    continue
                d_days = sorted(
                    {d for d in (del_days_map.get(tbl) or ()) if type(d) is date}
                )
                if len(d_days) == 1:
                    s_iso = d_days[0].isoformat()
                    day_counts = deleted_by_session.setdefault(
                        s_iso, {name: 0 for name in cleanup_count_tables}
                    )
                    day_counts[tbl_str] = day_counts.get(tbl_str, 0) + c_int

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
                record_limit_cleanup_report(
                    _invalidate_limit_before_formal_cleanup(
                        cursor,
                        session=target_session,
                        observation_ids=observation_ids,
                        evaluation_ids=evaluation_ids,
                        all_industry=not scoped_cohort_clear,
                    )
                )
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
                record_limit_cleanup_report(
                    _invalidate_limit_before_formal_cleanup(
                        cursor,
                        session=target_session,
                        benchmark_only=True,
                    )
                )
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
                       WHERE target_session=%s
                       RETURNING source_symbol, structure_type, generation_state, anchor_created_session""",
                    (target_session,),
                )
                removed_structures = cursor.fetchall()
                deleted_rows["stock.source_d1_structure_day_facts"] += len(
                    removed_structures
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d1_structure_day_facts"
                ] += len(removed_structures)
                cursor.execute(
                    """DELETE FROM stock.source_d1_anchor_day_observations
                       WHERE target_session=%s
                       RETURNING target_session, source_symbol, anchor_id""",
                    (target_session,),
                )
                removed_d1_observations = cursor.fetchall()
                deleted_rows["stock.source_d1_anchor_day_observations"] += len(
                    removed_d1_observations
                )
                deleted_by_session[target_session.isoformat()][
                    "stock.source_d1_anchor_day_observations"
                ] += len(removed_d1_observations)
                from stock_a.storage.postgres.limit_research import (
                    refresh_limit_structure_changes,
                    refresh_limit_structure_dependencies,
                )

                if source_raw.has_applied_migration(config, 126):
                    refresh_limit_structure_dependencies(
                        cursor, changes=removed_d1_observations, cutoff=cutoff
                    )
                    removed_platforms = {
                        symbol
                        for symbol, kind, state, created in removed_structures
                        if kind == "BREAKOUT_PLATFORM"
                        and state == "GENERATED"
                        and created == target_session
                    }
                    if removed_platforms:
                        refresh_limit_structure_changes(
                            cursor,
                            session=target_session,
                            symbols=sorted(removed_platforms),
                        )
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
                radar_days = set()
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
                    removed_rows = cursor.fetchall()
                    record_d2_deletes(tbl, removed_rows)
                    if tbl in {
                        "stock.stock_radar_day_events",
                        "stock.stock_risk_day_facts",
                    }:
                        radar_days.update(day for (day,) in removed_rows)
                if radar_days and source_raw.has_applied_migration(config, 126):
                    from .limit_research import refresh_limit_radar_changes

                    for day in sorted(radar_days):
                        refresh_limit_radar_changes(cursor, session=day)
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
                from stock_a.storage.postgres.limit_research import (
                    invalidate_limit_day_dependencies,
                )

                if source_raw.has_applied_migration(config, 126):
                    record_limit_cleanup_report(
                        invalidate_limit_day_dependencies(
                            cursor,
                            session=target_session,
                            cutoff=cutoff,
                            relimit_symbols=None,
                        )
                    )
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
                from stock_a.storage.postgres.limit_research import (
                    invalidate_limit_day_dependencies,
                )

                if source_raw.has_applied_migration(config, 126):
                    record_limit_cleanup_report(
                        invalidate_limit_day_dependencies(
                            cursor, session=target_session, cutoff=cutoff
                        )
                    )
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
                          )
                       RETURNING summary_scope,target_session,period_start_session,
                                 period_end_session,rule_id,lane,horizon""",
                    (target_session, target_session, target_session),
                )
                from stock_a.storage.postgres.fep_baseline import (
                    invalidate_fep_scopes_in_cursor,
                )

                deleted_fep = cursor.fetchall()
                invalidate_fep_scopes_in_cursor(cursor, deleted_fep)
                deleted_rows["stock.source_fep_baseline_facts"] += len(deleted_fep)
                deleted_by_session[target_session.isoformat()][
                    "stock.source_fep_baseline_facts"
                ] += len(deleted_fep)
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
                if cursor.rowcount and source_raw.has_applied_migration(config, 126):
                    from .limit_research import refresh_limit_rps_changes

                    refresh_limit_rps_changes(cursor, session=target_session)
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
                record_limit_cleanup_report(
                    _invalidate_limit_before_formal_cleanup(cursor, session=t0_session)
                )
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
                       RETURNING summary_scope,target_session,period_start_session,
                                 period_end_session,rule_id,lane,horizon""",
                    (list(fep_ids),),
                )
                from stock_a.storage.postgres.fep_baseline import (
                    invalidate_fep_scopes_in_cursor,
                )

                deleted_fep = cursor.fetchall()
                invalidate_fep_scopes_in_cursor(cursor, deleted_fep)
                for row in deleted_fep:
                    table = "stock.source_fep_baseline_facts"
                    deleted_rows[table] += 1
                    sess_key = (row[1] or row[3]).isoformat()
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
                   RETURNING summary_scope,target_session,period_start_session,
                             period_end_session,rule_id,lane,horizon""",
                (list(target_ids["fep_baseline_ids"]),),
            )
            from stock_a.storage.postgres.fep_baseline import (
                invalidate_fep_scopes_in_cursor,
            )

            deleted_fep = cursor.fetchall()
            invalidate_fep_scopes_in_cursor(cursor, deleted_fep)
            for row in deleted_fep:
                record_deletion("stock.source_fep_baseline_facts", 1, row[1] or row[3])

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
                   WHERE session_date >= %s
                   UNION
                   SELECT target_session
                   FROM stock.data_job_progress
                   WHERE target_session >= %s
                     AND business_table=ANY(%s::text[])
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                   ORDER BY 1""",
                (
                    min_r04_day,
                    min_r04_day,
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
                    f"DELETE FROM {tbl} WHERE {date_col} >= %s",
                    (min_r04_day,),
                )
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session >= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (min_r04_day,),
            )
            cursor.execute(
                """DELETE FROM stock.source_d0_scenario_day_facts
                   WHERE target_session >= %s
                     AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')""",
                (min_r04_day,),
            )
            cursor.execute(
                """DELETE FROM stock.d2_episodes e
                   WHERE e.birth_session >= %s
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.d2_episode_day_states s
                         WHERE s.episode_id = e.episode_id
                     )""",
                (min_r04_day,),
            )
            r04_progress_days = sorted(set(d2_subsequent_days) | set(sessions))
            cursor.execute(
                """UPDATE stock.module_session_completeness
                   SET completeness_status='STALE',
                       due_cutoff_session=NULL,
                       verified_research_cutoff=NULL,
                       invalidated_reason='DERIVED_RESULT_CLEARED',
                       updated_at=clock_timestamp()
                   WHERE module_code IN ('D2_LIFECYCLE', 'FOCUS_FORMAL', 'D0')
                     AND target_session >= %s""",
                (min_r04_day,),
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
                record_limit_cleanup_report(
                    _invalidate_limit_before_formal_cleanup(
                        cursor, session=target_session
                    )
                )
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

        from stock_a.storage.postgres import completeness_ledger

        _source_mods = frozenset(
            {
                "BAOSTOCK_PRICES",
                "BAOSTOCK_UNIVERSE",
                "BAOSTOCK_MARKET_INDICES",
                "TDX_SECTOR_MEMBERS",
            }
        )
        _tbl_to_mods: dict[str, set[str]] = {}
        for _mc, _tbls in _MODULE_PROGRESS_TABLES.items():
            if _mc not in _source_mods:
                for _t in _tbls:
                    _tbl_to_mods.setdefault(_t, set()).add(_mc)
        _ledger_sessions_by_table: dict[str, set[date]] = {}
        for _s_iso, _tbl_counts in deleted_by_session.items():
            _s_day = date.fromisoformat(_s_iso)
            for _tbl_name, _cnt in _tbl_counts.items():
                if int(_cnt or 0) > 0:
                    _ledger_sessions_by_table.setdefault(_tbl_name, set()).add(_s_day)
        if not scoped_cohort_clear:
            for _tbl_name in cleanup_count_tables:
                _ledger_sessions_by_table.setdefault(_tbl_name, set()).update(
                    invalidated_sessions
                )
        if module_code in r05_upstream_clear_modules and r05_invalidated_sessions:
            for _tbl_name in r05_progress_tables:
                _ledger_sessions_by_table.setdefault(_tbl_name, set()).update(
                    r05_invalidated_sessions
                )
        if module_code == "FORWARD_PATH" and invalidated_sessions:
            completeness_ledger.invalidate_fep_covering_sessions_in_cursor(
                cursor,
                target_sessions=invalidated_sessions,
                invalidated_reason="DERIVED_RESULT_CLEARED",
            )
        if scoped_cohort_clear:
            completeness_ledger.invalidate_module_scope_prefixes_in_cursor(
                cursor,
                module_code="FORMAL_COHORT",
                target_sessions=invalidated_sessions,
                scope_prefixes=cohort_rules,
                invalidated_reason="DERIVED_RESULT_CLEARED",
            )
            completeness_ledger.invalidate_derived_tables_completeness_in_cursor(
                cursor,
                sessions_by_table=_ledger_sessions_by_table,
                table_to_modules=_tbl_to_mods,
                invalidated_reason="DERIVED_RESULT_CLEARED",
                skip_modules=("FORMAL_COHORT",),
            )
        else:
            completeness_ledger.invalidate_derived_tables_completeness_in_cursor(
                cursor,
                sessions_by_table=_ledger_sessions_by_table,
                table_to_modules=_tbl_to_mods,
                invalidated_reason="DERIVED_RESULT_CLEARED",
            )
            if module_code == "FEP_BASELINE":
                completeness_ledger.invalidate_fep_covering_sessions_in_cursor(
                    cursor,
                    target_sessions=invalidated_sessions,
                    invalidated_reason="DERIVED_RESULT_CLEARED",
                )
            elif module_code in completeness_ledger.DERIVED_MODULE_REQUIRED_TABLES:
                completeness_ledger.invalidate_module_session_completeness_in_cursor(
                    cursor,
                    module_code=module_code,
                    target_sessions=invalidated_sessions,
                    invalidated_reason="DERIVED_RESULT_CLEARED",
                )

        limit_invalidation_report: dict[str, Any] | None = None
        if limit_cleanup_reports:
            from stock_a.storage.postgres.data_jobs_invalidation import (
                finalize_limit_invalidation_in_cursor,
            )

            limit_invalidation_report = finalize_limit_invalidation_in_cursor(
                cursor,
                limit_reports=limit_cleanup_reports,
                cutoff=cutoff,
                current_job_id=current_job_id,
                max_unconfirmed_invalidation_days=None,
                reason_message="上游派生模块已显式清理，受影响涨停专题结果已同步清理并失效。",
            )

        result = {
            **preview,
            "status": "CLEARED"
            if preview["affected_rows"]
            or r05_cascade_changed
            or bool(
                limit_invalidation_report
                and limit_invalidation_report.get("deleted_by_table")
            )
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
            "limit_invalidation": limit_invalidation_report,
            "database_write_attempted": True,
            "source_io_attempted": False,
        }
    clear_raw_coverage_caches()
    return result


def invalidate_derived_for_raw_price_changes(
    config: Mapping[str, Any],
    *,
    changed_sessions: Sequence[date],
    cutoff: date,
    **kwargs: Any,
) -> dict[str, Any]:
    """Raw/QFQ价格或捕获发生业务变化时，按公式窗口与真实依赖失效下游派生事实与任务进度。"""
    if not any(type(d) is date and d <= cutoff for d in changed_sessions):
        return {
            "deleted_by_table": {},
            "invalidated_tables": [],
            "invalidated_sessions": [],
            "recompute_sessions_by_table": {},
            "ex_dividend_targeted": False,
        }
    with source_raw._transaction(config, write=True, statement_timeout_ms=300000) as (
        _conn,
        cursor,
        _scope,
    ):
        result = invalidate_derived_for_raw_price_changes_in_cursor(
            cursor, changed_sessions=changed_sessions, cutoff=cutoff, **kwargs
        )
    clear_watermark_caches()
    return result


def invalidate_derived_for_raw_price_changes_in_cursor(
    cursor: Any, *, changed_sessions: Sequence[date], cutoff: date, **kwargs: Any
) -> dict[str, Any]:
    """委托 data_jobs_invalidation 在既有写事务 cursor 内执行精准派生失效。"""
    from stock_a.storage.postgres.data_jobs_invalidation import (
        invalidate_derived_for_raw_price_changes_in_cursor as _impl,
    )

    return _impl(cursor, changed_sessions=changed_sessions, cutoff=cutoff, **kwargs)
