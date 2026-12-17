"""13 类正式 Cohort 评价、事件子行、T0 冻结观察登记的 PG 存储与读取（ALG-34 / §11.8）。"""

from __future__ import annotations

from datetime import date
from fractions import Fraction
from statistics import median
from typing import Any, Mapping, Sequence
from uuid import UUID

from stock_a.domain.formal_cohort_registration import (
    ObservationBusinessKey,
    PriorEnrollment,
    RegistrationCandidate,
    build_observation_key_manifest,
    d0_admission_observation_subkey,
    d0_parent_detail_observation_subkey,
    d2_cohort_episode_keys,
    merge_preserved_frozen_observation_row,
    parse_qfq_capture_id_from_coordinate,
    resolve_enrollment_transition,
    resolve_event_enrollment_transition,
    resolve_parent_scenario_cohort_state,
    resolve_primary_enrollment_transition,
)
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.storage.postgres import completeness_ledger
from stock_a.storage.postgres.source_raw import _transaction


def count_prior_m5_clean_outcomes_in_cursor(
    cursor: Any,
    *,
    changed_sessions: Sequence[date],
    rule_entity_pairs_by_session: Mapping[date, Sequence[tuple[str, str]]],
    exclude_t0_sessions: Sequence[date] = (),
) -> int:
    """只读预估后继股票规则评价清理将级联失效的更早 T0 M5 CLEAN_SENSITIVITY 唯一行数。"""
    excluded = set(exclude_t0_sessions)
    matched_outcome_ids: set[tuple[int, int]] = set()
    for changed_session in changed_sessions:
        unique_pairs = sorted(
            {
                (str(rule_id), str(entity_id))
                for rule_id, entity_id in rule_entity_pairs_by_session.get(
                    changed_session, ()
                )
                if rule_id and entity_id
            }
        )
        if not unique_pairs:
            continue
        _, _, _, sessions = _load_calendar(changed_session)
        if changed_session not in sessions:
            continue
        changed_idx = sessions.index(changed_session)
        prior_t0_dates: list[date] = []
        min_horizons: list[int] = []
        for offset in range(1, 21):
            t0_idx = changed_idx - offset
            if t0_idx < 0:
                break
            t0_day = sessions[t0_idx]
            if t0_day in excluded:
                continue
            prior_t0_dates.append(t0_day)
            min_horizons.append(offset)
        if not prior_t0_dates:
            continue
        rule_ids, entity_ids = map(list, zip(*unique_pairs))
        cursor.execute(
            """WITH affected_t0(t0_session, min_horizon) AS (
                   SELECT * FROM unnest(%s::date[], %s::smallint[])
               ),
               changed_keys(rule_id, control_entity_id) AS (
                   SELECT * FROM unnest(%s::text[], %s::text[])
               )
               SELECT DISTINCT o.observation_id, o.horizon
               FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_m5_matched_controls c ON o.observation_id = c.observation_id
               JOIN affected_t0 a ON c.t0_session = a.t0_session
               JOIN changed_keys k
                 ON c.rule_id = k.rule_id
                AND c.control_entity_id = k.control_entity_id
               WHERE o.variant = 'CLEAN_SENSITIVITY'
                 AND c.match_status = 'MATCHED'
                 AND c.control_rank > 0
                 AND o.horizon >= a.min_horizon""",
            (prior_t0_dates, min_horizons, rule_ids, entity_ids),
        )
        for obs_id, horizon in cursor.fetchall():
            matched_outcome_ids.add((int(obs_id), int(horizon)))
    return len(matched_outcome_ids)


def invalidate_prior_m5_clean_outcomes_in_cursor(
    cursor: Any,
    *,
    changed_session: date,
    rule_entity_pairs: Sequence[tuple[str, str]],
) -> dict[date, int]:
    """当后继交易日股票 Cohort 规则状态修订/清理时，仅使更早 T0 受影响的 CLEAN_SENSITIVITY 期限失效。

    严格保持：
    - 原 ITT 成员、权重与 ITT 收益不变；
    - 原观察 ID、无关规则、无关控制成员、无关 T0 与不受影响期限（horizon < offset）不变。
    """
    unique_pairs = sorted(
        {
            (str(rule_id), str(entity_id))
            for rule_id, entity_id in rule_entity_pairs
            if rule_id and entity_id
        }
    )
    if not unique_pairs:
        return {}
    _, _, _, sessions = _load_calendar(changed_session)
    if changed_session not in sessions:
        return {}
    changed_idx = sessions.index(changed_session)
    prior_t0_dates: list[date] = []
    min_horizons: list[int] = []
    for offset in range(1, 21):
        t0_idx = changed_idx - offset
        if t0_idx < 0:
            break
        prior_t0_dates.append(sessions[t0_idx])
        min_horizons.append(offset)
    if not prior_t0_dates:
        return {}
    rule_ids, entity_ids = map(list, zip(*unique_pairs))
    cursor.execute(
        """WITH affected_t0(t0_session, min_horizon) AS (
               SELECT * FROM unnest(%s::date[], %s::smallint[])
           ),
           changed_keys(rule_id, control_entity_id) AS (
               SELECT * FROM unnest(%s::text[], %s::text[])
           )
           DELETE FROM stock.formal_m5_control_outcomes o
           USING stock.formal_m5_matched_controls c, affected_t0 a, changed_keys k
           WHERE o.observation_id = c.observation_id
             AND o.variant = 'CLEAN_SENSITIVITY'
             AND c.t0_session = a.t0_session
             AND c.match_status = 'MATCHED'
             AND c.control_rank > 0
             AND c.rule_id = k.rule_id
             AND c.control_entity_id = k.control_entity_id
             AND o.horizon >= a.min_horizon
           RETURNING c.t0_session""",
        (prior_t0_dates, min_horizons, rule_ids, entity_ids),
    )
    deleted_by_t0: dict[date, int] = {}
    for (t0_day,) in cursor.fetchall():
        deleted_by_t0[t0_day] = deleted_by_t0.get(t0_day, 0) + 1
    if deleted_by_t0:
        from stock_a.storage.postgres import completeness_ledger

        completeness_ledger.invalidate_module_session_completeness_in_cursor(
            cursor,
            module_code="FORMAL_BENCHMARK_M5",
            target_sessions=sorted(deleted_by_t0),
            invalidated_reason="M5_CLEAN_UPSTREAM_EVALUATION_CHANGED",
        )
    return deleted_by_t0


FORMAL_STOCK_RULES = (
    "STOCK_SEED",
    "STOCK_WARM",
    "STOCK_CONFIRMED",
    "STOCK_D0_LAUNCH_CONFIRM",
    "STOCK_D0_RECOVERY_TURN",
    "STOCK_D0_STRONG_PULLBACK",
    "STOCK_D0_TREND_CONTINUE",
)
FORMAL_SECTOR_RULES = (
    "SECTOR_PREWATCH",
    "SECTOR_WARM",
    "SECTOR_CONFIRMED_RAW",
    "ROTATION_ACCEPTED",
    "ROTATION_EXPANDING",
    "ROTATION_REACCELERATING",
)
ALL_FORMAL_COHORT_RULES = FORMAL_STOCK_RULES + FORMAL_SECTOR_RULES

_EVAL_COLUMNS = (
    "target_session",
    "rule_id",
    "entity_type",
    "entity_id",
    "source_symbol",
    "board_kind",
    "is_st",
    "universe_status",
    "state",
    "reasons",
    "event_count",
    "source_capture_id",
    "calendar_revision",
    "research_mode",
)

_SUBROW_COLUMNS = (
    "evaluation_id",
    "target_session",
    "rule_id",
    "entity_id",
    "sub_event_key",
    "parent_episode_id",
    "peak_event_id",
    "event_id",
    "linked_anchor_id",
    "sub_state",
    "admission_status",
    "reasons",
    "failure_level_numerator",
    "failure_level_denominator",
    "failure_coordinate",
)

_OBS_COLUMNS = (
    "t0_session",
    "time_lane",
    "rule_id",
    "entity_type",
    "entity_id",
    "observation_sub_key",
    "source_symbol",
    "enrollment_kind",
    "parent_observation_id",
    "episode_id",
    "event_id",
    "linked_anchor_id",
    "t0_p0_numerator",
    "t0_p0_denominator",
    "t0_qfq_coordinate_id",
    "t0_rps20_num",
    "t0_rps20_den",
    "t0_pos60_num",
    "t0_pos60_den",
    "t0_amt20_num",
    "t0_amt20_den",
    "t0_industry_id",
    "t0_board_type",
    "t0_is_st",
    "t0_safety_gate_passed",
    "source_available_at",
    "first_captured_at",
    "reason_codes",
    "t0_p0_quality",
    "t0_qfq_coordinate_quality",
    "t0_rps20_quality",
    "t0_pos60_quality",
    "t0_amt20_quality",
    "t0_industry_quality",
    "t0_safety_gate_quality",
    "t0_identity_quality",
    "t0_board_quality",
    "t0_is_st_quality",
    "t0_failure_level_numerator",
    "t0_failure_level_denominator",
    "t0_failure_level_coordinate",
    "t0_failure_level_quality",
)


_FORMAL_COHORT_PROGRESS_TABLES = (
    "stock.formal_cohort_evaluations",
    "stock.formal_cohort_event_subrows",
    "stock.formal_research_observations",
)


def _cohort_ledger_key(rule_id: str, time_lane: str) -> str:
    return rule_id if time_lane == "H" else f"{rule_id}:{time_lane}"


def _formal_cohort_output_status_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    rule_id: str | None = None,
    time_lane: str = "H",
) -> tuple[str, str | None]:
    """按规则切片进度及实际行数区分未计算、完整空与缺行（复用批量核验实现）。"""
    rules = (rule_id,) if rule_id is not None else ALL_FORMAL_COHORT_RULES
    if any(item not in ALL_FORMAL_COHORT_RULES for item in rules):
        return "NOT_COMPUTED", "FORMAL_COHORT_RULE_UNKNOWN"
    statuses = read_formal_cohort_rule_completion_statuses_in_cursor(
        cursor,
        target_session=target_session,
        rule_ids=rules,
        time_lane=time_lane,
    )
    if all(
        statuses[item] == ("NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED")
        for item in rules
    ):
        return "NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED"
    for item in rules:
        st, reason = statuses[item]
        if st == "NOT_COMPUTED":
            return "INCOMPLETE", "FORMAL_COHORT_PROGRESS_MISSING"
        if st != "AVAILABLE":
            return st, reason
    return "AVAILABLE", None


def read_formal_cohort_rule_completion_statuses_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    rule_ids: Sequence[str],
    time_lane: str = "H",
) -> dict[str, tuple[str, str | None]]:
    """在既有只读/写游标内批量核验指定日各正式Cohort规则切片的真实完成状态。"""
    rules = tuple(dict.fromkeys(str(item) for item in rule_ids))
    if not rules:
        return {}
    result: dict[str, tuple[str, str | None]] = {}
    valid_rules = [item for item in rules if item in ALL_FORMAL_COHORT_RULES]
    for item in rules:
        if item not in ALL_FORMAL_COHORT_RULES:
            result[item] = ("NOT_COMPUTED", "FORMAL_COHORT_RULE_UNKNOWN")
    if not valid_rules:
        return result
    from stock_a.storage.postgres import completeness_ledger

    ledger = completeness_ledger.read_module_session_completeness_in_cursor(
        cursor,
        module_code="FORMAL_COHORT",
        sessions=(target_session,),
    )
    for rule in tuple(valid_rules):
        record = ledger.get((_cohort_ledger_key(rule, time_lane), target_session))
        if record is not None:
            status = record["completeness_status"]
            result[rule] = (
                ("AVAILABLE", None)
                if status == "COMPLETE" and record["expected_row_count"] is not None
                else (
                    status if status != "COMPLETE" else "INCOMPLETE",
                    record["invalidated_reason"] or "FORMAL_COHORT_SCOPE_UNVERIFIED",
                )
            )
            valid_rules.remove(rule)
    if not valid_rules:
        return result
    cursor.execute(
        """SELECT DISTINCT ON (p.stage_code,p.business_table)
                  p.stage_code,p.business_table,p.status,p.expected_rows,
                  p.verified_rows,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table=ANY(%s::text[])
             AND p.stage_code=ANY(%s::text[])
             AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                      AND p.expected_rows IS NULL)
           ORDER BY p.stage_code,p.business_table,
                    COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
        (
            target_session,
            list(_FORMAL_COHORT_PROGRESS_TABLES),
            [f"FORMAL_COHORT:{rule}" for rule in valid_rules],
        ),
    )
    progress_by_rule_table: dict[tuple[str, str], tuple[Any, ...]] = {}
    for (
        stage_code,
        table,
        status,
        expected,
        verified,
        completed_at,
    ) in cursor.fetchall():
        selected_rule = str(stage_code).removeprefix("FORMAL_COHORT:")
        progress_by_rule_table[(selected_rule, str(table))] = (
            status,
            expected,
            verified,
            completed_at,
        )

    cursor.execute(
        """SELECT rule_id, count(*)::bigint
           FROM stock.formal_cohort_evaluations
           WHERE target_session=%s AND rule_id=ANY(%s::text[])
           GROUP BY rule_id""",
        (target_session, valid_rules),
    )
    eval_counts = {str(r[0]): int(r[1] or 0) for r in cursor.fetchall()}
    cursor.execute(
        """SELECT rule_id, count(*)::bigint
           FROM stock.formal_cohort_event_subrows
           WHERE target_session=%s AND rule_id=ANY(%s::text[])
           GROUP BY rule_id""",
        (target_session, valid_rules),
    )
    subrow_counts = {str(r[0]): int(r[1] or 0) for r in cursor.fetchall()}
    cursor.execute(
        """SELECT rule_id, count(*)::bigint
           FROM stock.formal_research_observations
           WHERE t0_session=%s AND rule_id=ANY(%s::text[]) AND time_lane=%s
           GROUP BY rule_id""",
        (target_session, valid_rules, time_lane),
    )
    obs_counts = {str(r[0]): int(r[1] or 0) for r in cursor.fetchall()}
    actual_by_table = {
        "stock.formal_cohort_evaluations": eval_counts,
        "stock.formal_cohort_event_subrows": subrow_counts,
        "stock.formal_research_observations": obs_counts,
    }
    for selected_rule in valid_rules:
        rule_entries = [
            progress_by_rule_table.get((selected_rule, tbl))
            for tbl in _FORMAL_COHORT_PROGRESS_TABLES
        ]
        if all(entry is None for entry in rule_entries):
            result[selected_rule] = ("NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED")
            continue
        if any(entry is None for entry in rule_entries):
            result[selected_rule] = ("INCOMPLETE", "FORMAL_COHORT_PROGRESS_MISSING")
            continue
        status_out: tuple[str, str | None] = ("AVAILABLE", None)
        for tbl in _FORMAL_COHORT_PROGRESS_TABLES:
            status, expected, verified, completed_at = progress_by_rule_table[
                (selected_rule, tbl)
            ]
            if (
                status not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                or expected is None
                or verified is None
                or completed_at is None
                or int(expected) != int(verified)
            ):
                status_out = ("INCOMPLETE", "FORMAL_COHORT_PROGRESS_NOT_COMPLETE")
                break
            actual = actual_by_table[tbl].get(selected_rule, 0)
            if actual != int(expected):
                status_out = ("INCOMPLETE", "FORMAL_COHORT_FACT_COUNT_MISMATCH")
                break
        result[selected_rule] = status_out
    return result


def read_formal_cohort_rule_completion_statuses(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rule_ids: Sequence[str],
    time_lane: str = "H",
) -> dict[str, tuple[str, str | None]]:
    """一次只读事务批量核验指定日各正式Cohort规则切片的完成状态。"""
    rules = tuple(dict.fromkeys(str(item) for item in rule_ids))
    if not rules:
        return {}
    valid_rules = [item for item in rules if item in ALL_FORMAL_COHORT_RULES]
    if not valid_rules:
        return {item: ("NOT_COMPUTED", "FORMAL_COHORT_RULE_UNKNOWN") for item in rules}
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        return read_formal_cohort_rule_completion_statuses_in_cursor(
            cursor,
            target_session=target_session,
            rule_ids=rules,
            time_lane=time_lane,
        )


def invalidate_limit_from_cohort_changes(
    cursor: Any,
    *,
    discovery_rows: Sequence[tuple[date, str, str]],
    industry_session: date | None = None,
    industry_symbols: Sequence[str] | None = None,
    physical_delete: bool = False,
) -> dict[str, Any]:
    """衔接已部署专题，使用上游实际变更的股票与日期，返回合并后的真实失效报告。"""
    from .limit_research import (
        _merge_limit_inval_reports,
        _new_limit_inval_report,
        invalidate_limit_discovery,
        invalidate_limit_industry,
        limit_schema_ready_in_cursor,
    )

    if not limit_schema_ready_in_cursor(cursor):
        return _new_limit_inval_report()
    reports: list[dict[str, Any]] = []
    reports.append(
        invalidate_limit_discovery(
            cursor,
            changes={
                (day, symbol)
                for day, symbol, rule in discovery_rows
                if rule in FORMAL_STOCK_RULES
            },
            physical_delete=physical_delete,
        )
    )
    if industry_session is not None:
        reports.append(
            invalidate_limit_industry(
                cursor,
                session=industry_session,
                symbols=industry_symbols,
                physical_delete=physical_delete,
            )
        )
    return _merge_limit_inval_reports(reports)


def persist_formal_cohort_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    evaluations: Sequence[tuple[Any, ...]],
    subrows_by_eval_key: Mapping[tuple[str, str, str], Sequence[tuple[Any, ...]]],
    observations: Sequence[tuple[Any, ...]],
    time_lane: str = "H",
    selected_rules: Sequence[str] | None = None,
    research_cutoff: date | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
) -> dict[str, Any]:
    """按短业务键幂等替换指定规则，复用评价和T0观察的稳定ID。"""
    effective_cutoff = (
        research_cutoff if research_cutoff is not None else target_session
    )
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    supplied_rules = (
        tuple(selected_rules)
        if selected_rules is not None
        else tuple(dict.fromkeys(row[1] for row in evaluations))
    )
    if len(set(supplied_rules)) != len(supplied_rules):
        raise ValueError("正式Cohort持久化规则不得重复")
    if time_lane not in {"H", "L", "LATE"}:
        raise ValueError("正式Cohort time_lane必须为H/L/LATE")
    rules = tuple(supplied_rules)
    if not rules or any(rule not in ALL_FORMAL_COHORT_RULES for rule in rules):
        raise ValueError("正式Cohort持久化范围必须是已注册且非空的规则集合")
    if any(len(row) != len(_EVAL_COLUMNS) for row in evaluations):
        raise ValueError("正式Cohort评价行字段数与存储合同不一致")
    eval_keys = [(str(row[1]), str(row[2]), str(row[3])) for row in evaluations]
    if len(set(eval_keys)) != len(eval_keys):
        raise ValueError("正式Cohort评价输入包含重复业务键")
    if any(rule not in rules for rule, _, _ in eval_keys):
        raise ValueError("正式Cohort评价包含本次未授权重算的规则")
    eval_key_set = set(eval_keys)
    subrow_business_keys: set[tuple[str, str, str]] = set()
    for key, items in subrows_by_eval_key.items():
        normalized_key = (str(key[0]), str(key[1]), str(key[2]))
        if normalized_key[0] not in rules or normalized_key not in eval_key_set:
            raise ValueError("正式Cohort子事件缺少本次规则范围内的父评价")
        for item in items:
            if (
                len(item) != len(_SUBROW_COLUMNS) - 1
                or item[0] != target_session
                or str(item[1]) != normalized_key[0]
                or str(item[2]) != normalized_key[2]
            ):
                raise ValueError("正式Cohort子事件行与父评价或字段合同不一致")
            subkey = (normalized_key[0], normalized_key[2], str(item[3]))
            if subkey in subrow_business_keys:
                raise ValueError("正式Cohort子事件输入包含重复业务键")
            subrow_business_keys.add(subkey)
    if any(
        len(row) != len(_OBS_COLUMNS)
        or row[0] != target_session
        or row[1] != time_lane
        or str(row[2]) not in rules
        for row in observations
    ):
        raise ValueError("正式Cohort观察包含越范围Lane、规则、日期或字段数")
    observation_keys = [
        (str(row[2]), str(row[3]), str(row[4]), str(row[5])) for row in observations
    ]
    if len(set(observation_keys)) != len(observation_keys):
        raise ValueError("正式Cohort观察输入包含重复业务键")
    with _transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        changed_rules: set[str] = set()
        stock_state_changed_keys: set[tuple[str, str]] = set()
        basket_inputs_changed = False
        cursor.execute(
            f"""SELECT {", ".join(_EVAL_COLUMNS)}
               FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND rule_id=ANY(%s::text[])""",
            (target_session, list(rules)),
        )
        old_eval_by_key = {
            (str(row[1]), str(row[2]), str(row[3])): row for row in cursor.fetchall()
        }
        incoming_eval_by_key = {
            (str(row[1]), str(row[2]), str(row[3])): row for row in evaluations
        }
        cursor.execute(
            """SELECT rule_id, entity_id, source_symbol, board_kind, is_st, universe_status
               FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND entity_type='STOCK'
                 AND NOT (rule_id=ANY(%s::text[]))""",
            (target_session, list(rules)),
        )
        other_stock_universe_by_rule: dict[str, set[tuple[Any, ...]]] = {}
        for r_id, e_id, sym, b_kind, st_flag, u_status in cursor.fetchall():
            other_stock_universe_by_rule.setdefault(str(r_id), set()).add(
                (str(e_id), sym, b_kind, st_flag, u_status)
            )
        incoming_stock_universe_by_rule: dict[str, set[tuple[Any, ...]]] = {}
        for row in evaluations:
            if row[2] == "STOCK":
                incoming_stock_universe_by_rule.setdefault(str(row[1]), set()).add(
                    (str(row[3]), row[4], row[5], row[6], row[7])
                )
        other_universe_sets = list(other_stock_universe_by_rule.values())
        other_universe_consistent = bool(other_universe_sets) and all(
            s == other_universe_sets[0] for s in other_universe_sets[1:]
        )
        other_universe_ref = (
            other_universe_sets[0] if other_universe_consistent else None
        )

        discovery_rows: list[tuple[date, str, str]] = []
        compare_eval_fields = (4, 5, 6, 7, 8, 9, 10, 12)
        for key in set(old_eval_by_key) | set(incoming_eval_by_key):
            old_row = old_eval_by_key.get(key)
            new_row = incoming_eval_by_key.get(key)
            if key[0] in FORMAL_STOCK_RULES and key[1] == "STOCK":
                old_basis = (
                    tuple(old_row[i] for i in compare_eval_fields) if old_row else None
                )
                new_basis = (
                    tuple(new_row[i] for i in compare_eval_fields) if new_row else None
                )
                if old_basis != new_basis:
                    discovery_rows.extend(
                        (target_session, row[4], key[0])
                        for row in (old_row, new_row)
                        if row
                        and row[4] == key[2]
                        and row[7] == "ELIGIBLE"
                        and row[8] == "FALSE"
                    )
            if old_row is None or new_row is None:
                changed_rules.add(key[0])
                row = new_row if new_row is not None else old_row
                if row is not None and row[2] == "STOCK":
                    # 仅当删除旧评价或新增评价与同T0其他已存股票规则总体不一致时失效收益；
                    # 若整日旧评价已被前置失效清空待重产（old_row is None 且无旧评价冲突），
                    # 仅失效非冻结收益 formal_forward_benchmarks，不误删已保留的 T0 冻结篮子成员。
                    is_single_rule_backfill = (
                        old_row is None
                        and new_row is not None
                        and other_universe_ref is not None
                        and incoming_stock_universe_by_rule.get(key[0])
                        == other_universe_ref
                    )
                    if not is_single_rule_backfill:
                        basket_inputs_changed = True
                    stock_state_changed_keys.add((key[0], key[2]))
                continue
            if any(old_row[index] != new_row[index] for index in compare_eval_fields):
                changed_rules.add(key[0])
                if old_row[2] == "STOCK" and any(
                    old_row[index] != new_row[index] for index in (4, 5, 6, 7)
                ):
                    basket_inputs_changed = True
                if old_row[2] == "STOCK" and old_row[8] != new_row[8]:
                    stock_state_changed_keys.add((key[0], key[2]))

        cursor.execute(
            f"""SELECT id,{", ".join(_OBS_COLUMNS)}
               FROM stock.formal_research_observations
               WHERE t0_session=%s AND time_lane=%s AND rule_id=ANY(%s::text[])""",
            (target_session, time_lane, list(rules)),
        )
        old_obs_by_key = {
            (str(row[3]), str(row[4]), str(row[5]), str(row[6])): row
            for row in cursor.fetchall()
        }
        # G01：批量核验本次写入坐标中哪些来自合法供应方除权换基捕获，不依赖进程内 plan。
        candidate_rebase_caps: set[int] = set()
        for row in observations:
            obs_k = (str(row[2]), str(row[3]), str(row[4]), str(row[5]))
            if obs_k not in old_obs_by_key:
                continue
            new_cap = parse_qfq_capture_id_from_coordinate(row[14])
            if new_cap is not None:
                candidate_rebase_caps.add(new_cap)
        supplier_rebase_capture_ids: set[int] = set()
        if candidate_rebase_caps:
            cursor.execute(
                """SELECT capture_id FROM stock.source_captures
                   WHERE capture_id = ANY(%s::bigint[])
                     AND parser_contract = 'BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'
                     AND unit_contract_version IS NOT NULL
                     AND unit_contract_version <> ''""",
                (sorted(candidate_rebase_caps),),
            )
            supplier_rebase_capture_ids = {int(r[0]) for r in cursor.fetchall()}

        effective_observations: list[tuple[Any, ...]] = []
        rebase_preserved_obs_keys: set[tuple[str, str, str, str]] = set()
        for row in observations:
            obs_k = (str(row[2]), str(row[3]), str(row[4]), str(row[5]))
            old_row = old_obs_by_key.get(obs_k)
            if old_row is None:
                effective_observations.append(tuple(row))
                continue
            old_values = old_row[1:]
            old_cap = parse_qfq_capture_id_from_coordinate(old_row[15])
            new_cap = parse_qfq_capture_id_from_coordinate(row[14])
            is_rebase_coord = (
                new_cap is not None
                and new_cap in supplier_rebase_capture_ids
                and (old_cap is None or new_cap != old_cap)
            )
            if (
                is_rebase_coord
                and len(old_values) >= 42
                and old_values[28] == "OBSERVED"
                and old_values[12] is not None
                and old_values[13] is not None
            ):
                rebase_preserved_obs_keys.add(obs_k)
            effective_observations.append(
                merge_preserved_frozen_observation_row(
                    old_values,
                    row,
                    time_lane=time_lane,
                    new_coord_is_supplier_rebase=is_rebase_coord,
                )
            )
        observations = effective_observations
        incoming_obs_by_key = {
            (str(row[2]), str(row[3]), str(row[4]), str(row[5])): row
            for row in observations
        }
        obs_keys_that_changed: set[tuple[str, str, str, str]] = set()
        member_basis_fields = (4, 6, 12, 13, 14, 22, 24, 28, 29, 34, 35, 36)
        old_member_basis_by_symbol: dict[str, set[tuple[Any, ...]]] = {}
        new_member_basis_by_symbol: dict[str, set[tuple[Any, ...]]] = {}
        for row in old_obs_by_key.values():
            values = row[1:]
            if values[3] == "STOCK" and values[6] is not None:
                old_member_basis_by_symbol.setdefault(str(values[6]), set()).add(
                    tuple(values[index] for index in member_basis_fields)
                )
        for row in observations:
            if row[3] == "STOCK" and row[6] is not None:
                new_member_basis_by_symbol.setdefault(str(row[6]), set()).add(
                    tuple(row[index] for index in member_basis_fields)
                )
        for symbol in (
            old_member_basis_by_symbol.keys() & new_member_basis_by_symbol.keys()
        ):
            if old_member_basis_by_symbol[symbol] != new_member_basis_by_symbol[symbol]:
                # 局部观察价格/特征变化仅失效非冻结收益，严禁整日删除已冻结篮子成员及权重。
                basket_inputs_changed = True
        # 仅比较金融与身份实质字段；纯溯源时钟(source_available_at/first_captured_at)与说明(reason_codes)不触发后继失效。
        non_financial_obs_indexes = {25, 26, 27}
        financial_obs_indexes = tuple(
            idx
            for idx in range(len(_OBS_COLUMNS))
            if idx not in non_financial_obs_indexes
        )
        for key in set(old_obs_by_key) | set(incoming_obs_by_key):
            old_row = old_obs_by_key.get(key)
            new_row = incoming_obs_by_key.get(key)
            if old_row is None or new_row is None:
                if time_lane in {"L", "LATE"} and new_row is None:
                    continue
                obs_keys_that_changed.add(key)
                continue
            old_values = old_row[1:]
            old_financial = tuple(old_values[idx] for idx in financial_obs_indexes)
            new_financial = tuple(new_row[idx] for idx in financial_obs_indexes)
            if old_financial != new_financial:
                obs_keys_that_changed.add(key)
                changed_rules.add(key[0])

        industry_symbols: set[str] = set()
        for key in obs_keys_that_changed:
            if key[1] != "STOCK":
                continue
            old_row = old_obs_by_key.get(key)
            for row in (old_row[1:] if old_row else None, incoming_obs_by_key.get(key)):
                if row and row[6] == key[2]:
                    if row[7] in {"ENTRY", "REENTRY"}:
                        discovery_rows.append((target_session, row[6], key[0]))
                    industry_symbols.add(row[6])
        for key in old_obs_by_key.keys() & incoming_obs_by_key.keys():
            old = old_obs_by_key[key][1:]
            new = incoming_obs_by_key[key]
            if (
                key[1] == "STOCK"
                and key[0] in FORMAL_STOCK_RULES
                and new[6] == key[2]
                and new[7] in {"ENTRY", "REENTRY"}
                and (old[25] != new[25] or (old[26] is None and new[26] is not None))
            ):
                discovery_rows.append((target_session, new[6], key[0]))

        changed_obs_ids = {
            int(old_obs_by_key[key][0])
            for key in obs_keys_that_changed
            if key in old_obs_by_key
        }
        # 仅允许 H 通道非换基保护的普通错值纠正/删除触发 H 后代递归清理与 M5 对照组重选；
        # 真实 L/LATE 冻结观察及换基保护观察严禁间接删除后代观察或合法固定 M5 对照组。
        h_non_rebase_changed_obs_ids = (
            {
                int(old_obs_by_key[key][0])
                for key in obs_keys_that_changed
                if key in old_obs_by_key and key not in rebase_preserved_obs_keys
            }
            if time_lane == "H"
            else set()
        )
        descendant_ids: set[int] = set()
        affected_session_by_id: dict[int, date] = {}
        cohort_limit_reports: list[dict[str, Any]] = []
        if h_non_rebase_changed_obs_ids:
            current_existing_ids = {
                int(old_obs_by_key[key][0])
                for key in incoming_obs_by_key
                if key in old_obs_by_key
            }
            cursor.execute(
                """WITH RECURSIVE affected(id,t0_session) AS (
                       SELECT o.id,o.t0_session
                       FROM stock.formal_research_observations o
                       WHERE o.id=ANY(%s::bigint[]) AND o.time_lane='H'
                       UNION
                       SELECT child.id,child.t0_session
                       FROM stock.formal_research_observations child
                       JOIN affected parent ON child.parent_observation_id=parent.id
                       WHERE child.time_lane='H'
                   )
                   SELECT id,t0_session FROM affected ORDER BY id""",
                (sorted(h_non_rebase_changed_obs_ids),),
            )
            affected_rows = cursor.fetchall()
            affected_session_by_id = {int(row[0]): row[1] for row in affected_rows}
            descendant_ids = (
                set(affected_session_by_id)
                - h_non_rebase_changed_obs_ids
                - current_existing_ids
            )
        if descendant_ids:
            cursor.execute(
                """DELETE FROM stock.formal_research_observations
                       WHERE id=ANY(%s::bigint[]) AND time_lane='H'
                       RETURNING t0_session, source_symbol, rule_id, entity_type, enrollment_kind""",
                (sorted(descendant_ids),),
            )
            descendant_industry: dict[date, set[str]] = {}
            for day, symbol, rule, entity_type, kind in cursor.fetchall():
                if symbol and entity_type == "STOCK":
                    if kind in {"ENTRY", "REENTRY"}:
                        discovery_rows.append((day, symbol, rule))
                    descendant_industry.setdefault(day, set()).add(symbol)
            for day, symbols in descendant_industry.items():
                rep = invalidate_limit_from_cohort_changes(
                    cursor,
                    discovery_rows=(),
                    industry_session=day,
                    industry_symbols=sorted(symbols),
                )
                if rep.get("deleted_by_table") or rep.get("invalidated_days_by_table"):
                    cohort_limit_reports.append(rep)
        eval_id_by_key: dict[tuple[str, str, str], int] = {}
        eval_placeholders = ", ".join(["%s"] * len(_EVAL_COLUMNS))
        eval_cols_sql = ", ".join(_EVAL_COLUMNS)
        eval_updates = ", ".join(
            f"{column}=EXCLUDED.{column}"
            for column in _EVAL_COLUMNS
            if column not in {"target_session", "rule_id", "entity_type", "entity_id"}
        )
        eval_material_cols = [_EVAL_COLUMNS[i] for i in compare_eval_fields]
        eval_changed_sql = (
            "ROW("
            + ", ".join(f"stored.{c}" for c in eval_material_cols)
            + ") IS DISTINCT FROM ROW("
            + ", ".join(f"EXCLUDED.{c}" for c in eval_material_cols)
            + ")"
        )
        if evaluations:
            eval_upsert_sql = f"""INSERT INTO stock.formal_cohort_evaluations AS stored ({eval_cols_sql})
                VALUES ({eval_placeholders})
                ON CONFLICT (target_session,rule_id,entity_type,entity_id)
                DO UPDATE SET {eval_updates},updated_at=CASE WHEN {eval_changed_sql}
                    THEN clock_timestamp() ELSE stored.updated_at END"""
            for start in range(0, len(evaluations), 5000):
                cursor.executemany(eval_upsert_sql, evaluations[start : start + 5000])
            cursor.execute(
                """SELECT id, rule_id, entity_type, entity_id
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s AND rule_id=ANY(%s::text[])""",
                (target_session, list(rules)),
            )
            for eid, r_id, e_type, e_id in cursor.fetchall():
                eval_id_by_key[(str(r_id), str(e_type), str(e_id))] = int(eid)

        subrow_count = 0
        subrow_keys: list[tuple[str, str, str]] = []
        if subrows_by_eval_key:
            sub_cols_sql = ", ".join(_SUBROW_COLUMNS)
            sub_placeholders = ", ".join(["%s"] * len(_SUBROW_COLUMNS))
            sub_rows_flat: list[tuple[Any, ...]] = []
            sub_updates = ", ".join(
                f"{column}=EXCLUDED.{column}"
                for column in _SUBROW_COLUMNS
                if column
                not in {
                    "evaluation_id",
                    "target_session",
                    "rule_id",
                    "entity_id",
                    "sub_event_key",
                }
            )
            for key, items in subrows_by_eval_key.items():
                eid = eval_id_by_key.get(key)
                if eid is None:
                    continue
                for item in items:
                    sub_rows_flat.append((eid, *item))
                    subrow_keys.append((str(item[1]), str(item[2]), str(item[3])))
            if sub_rows_flat:
                cursor.executemany(
                    f"""INSERT INTO stock.formal_cohort_event_subrows ({sub_cols_sql})
                        VALUES ({sub_placeholders})
                        ON CONFLICT (target_session,rule_id,entity_id,sub_event_key)
                        DO UPDATE SET evaluation_id=EXCLUDED.evaluation_id,
                                      {sub_updates}""",
                    sub_rows_flat,
                )
                subrow_count = len(sub_rows_flat)

        obs_keys: list[tuple[str, str, str, str]] = []
        obs_count = 0
        if observations:
            obs_cols_sql = ", ".join(_OBS_COLUMNS)
            obs_placeholders = ", ".join(["%s"] * len(_OBS_COLUMNS))
            obs_updates = ", ".join(
                (
                    "first_captured_at=COALESCE(stock.formal_research_observations.first_captured_at,EXCLUDED.first_captured_at)"
                    if column == "first_captured_at"
                    else f"{column}=EXCLUDED.{column}"
                )
                for column in _OBS_COLUMNS
                if column
                not in {
                    "t0_session",
                    "time_lane",
                    "rule_id",
                    "entity_type",
                    "entity_id",
                    "observation_sub_key",
                }
            )
            obs_material_cols = [_OBS_COLUMNS[i] for i in (*financial_obs_indexes, 25)]
            obs_changed_sql = (
                "ROW("
                + ", ".join(
                    f"stock.formal_research_observations.{c}" for c in obs_material_cols
                )
                + ") IS DISTINCT FROM ROW("
                + ", ".join(f"EXCLUDED.{c}" for c in obs_material_cols)
                + ")"
            )
            cursor.executemany(
                f"""INSERT INTO stock.formal_research_observations ({obs_cols_sql})
                    VALUES ({obs_placeholders})
                    ON CONFLICT (t0_session,time_lane,rule_id,entity_type,entity_id,observation_sub_key)
                    DO UPDATE SET {obs_updates},updated_at=CASE WHEN {obs_changed_sql}
                        OR (stock.formal_research_observations.first_captured_at IS NULL
                            AND EXCLUDED.first_captured_at IS NOT NULL)
                        THEN clock_timestamp() ELSE stock.formal_research_observations.updated_at END""",
                observations,
            )
            obs_count = len(observations)
            obs_keys = [
                (str(row[2]), str(row[3]), str(row[4]), str(row[5]))
                for row in observations
            ]

        # 只回收本次已完整重算规则下不再成立的派生键；其它规则/日期/Lane保留。
        rule_array = list(rules)
        eval_rule_keys = [
            (str(row[1]), str(row[2]), str(row[3])) for row in evaluations
        ]
        if eval_rule_keys:
            eval_rule_ids, eval_entity_types, eval_entity_ids = map(
                list, zip(*eval_rule_keys)
            )
            cursor.execute(
                """DELETE FROM stock.formal_cohort_evaluations e
                   WHERE e.target_session=%s AND e.rule_id=ANY(%s::text[])
                     AND NOT EXISTS (
                         SELECT 1 FROM unnest(%s::text[],%s::text[],%s::text[])
                           AS k(rule_id,entity_type,entity_id)
                         WHERE (k.rule_id,k.entity_type,k.entity_id)=
                               (e.rule_id,e.entity_type,e.entity_id)
                     )""",
                (
                    target_session,
                    rule_array,
                    eval_rule_ids,
                    eval_entity_types,
                    eval_entity_ids,
                ),
            )
        else:
            cursor.execute(
                "DELETE FROM stock.formal_cohort_evaluations WHERE target_session=%s AND rule_id=ANY(%s::text[])",
                (target_session, rule_array),
            )
        deleted_evals = cursor.rowcount

        if subrow_keys:
            sub_rule_ids, sub_entity_ids, sub_event_keys = map(list, zip(*subrow_keys))
            cursor.execute(
                """DELETE FROM stock.formal_cohort_event_subrows s
                   WHERE s.target_session=%s AND s.rule_id=ANY(%s::text[])
                     AND NOT EXISTS (
                         SELECT 1 FROM unnest(%s::text[],%s::text[],%s::text[])
                           AS k(rule_id,entity_id,sub_event_key)
                         WHERE (k.rule_id,k.entity_id,k.sub_event_key)=
                               (s.rule_id,s.entity_id,s.sub_event_key)
                     )""",
                (
                    target_session,
                    rule_array,
                    sub_rule_ids,
                    sub_entity_ids,
                    sub_event_keys,
                ),
            )
        else:
            cursor.execute(
                "DELETE FROM stock.formal_cohort_event_subrows WHERE target_session=%s AND rule_id=ANY(%s::text[])",
                (target_session, rule_array),
            )

        if time_lane == "H":
            if obs_keys:
                obs_rule_ids, obs_entity_types, obs_entity_ids, obs_subkeys = map(
                    list, zip(*obs_keys)
                )
                cursor.execute(
                    """DELETE FROM stock.formal_research_observations o
                       WHERE o.t0_session=%s AND o.time_lane=%s AND o.rule_id=ANY(%s::text[])
                         AND NOT EXISTS (
                             SELECT 1 FROM unnest(%s::text[],%s::text[],%s::text[],%s::text[])
                               AS k(rule_id,entity_type,entity_id,observation_sub_key)
                             WHERE (k.rule_id,k.entity_type,k.entity_id,k.observation_sub_key)=
                                   (o.rule_id,o.entity_type,o.entity_id,o.observation_sub_key)
                         )""",
                    (
                        target_session,
                        time_lane,
                        rule_array,
                        obs_rule_ids,
                        obs_entity_types,
                        obs_entity_ids,
                        obs_subkeys,
                    ),
                )
            else:
                cursor.execute(
                    "DELETE FROM stock.formal_research_observations WHERE t0_session=%s AND time_lane=%s AND rule_id=ANY(%s::text[])",
                    (target_session, time_lane, rule_array),
                )

        from stock_a.storage.postgres.formal_due_completion import (
            INVALIDATE_BENCHMARK_VALUES,
        )

        if basket_inputs_changed:
            cursor.execute(
                INVALIDATE_BENCHMARK_VALUES
                + " WHERE b.t0_session=%s AND b.outcome_quality<>'NOT_DUE'",
                (target_session,),
            )

        # B1: 后继交易日股票 Cohort 规则状态变化时，仅定向撤销更早 T0 包含该控制成员的受影响 CLEAN_SENSITIVITY 期限。
        invalidated_prior_clean_by_t0: dict[date, int] = {}
        if stock_state_changed_keys:
            invalidated_prior_clean_by_t0 = (
                invalidate_prior_m5_clean_outcomes_in_cursor(
                    cursor,
                    changed_session=target_session,
                    rule_entity_pairs=sorted(stock_state_changed_keys),
                )
            )

        # G01/G02：仅失效非冻结 M5 收益统计，严禁按 changed_rules 整规则删除未受损观察的冻结 M5 对照成员。
        if changed_rules:
            cursor.execute(
                """DELETE FROM stock.formal_m5_control_outcomes o
                   USING stock.formal_research_observations obs
                   WHERE o.observation_id=obs.id
                     AND obs.t0_session=%s AND obs.rule_id=ANY(%s::text[])""",
                (target_session, sorted(changed_rules)),
            )

        affected_ids = set(changed_obs_ids) | set(descendant_ids)
        if affected_ids:
            ids = sorted(affected_ids)
            cursor.execute(
                INVALIDATE_BENCHMARK_VALUES
                + " WHERE b.target_key=ANY(%s::text[]) AND b.outcome_quality<>'NOT_DUE'",
                ([f"OBS:{observation_id}" for observation_id in ids],),
            )
            cursor.execute(
                "DELETE FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                (ids,),
            )
            cursor.execute(
                "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                (ids,),
            )
            cursor.execute(
                "DELETE FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                (ids,),
            )
        descendant_sessions = sorted(
            {
                affected_session_by_id[observation_id]
                for observation_id in descendant_ids
            }
        )
        if descendant_sessions:
            cursor.execute(
                """SELECT DISTINCT t0_session FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[])""",
                (descendant_sessions,),
            )
            remaining_t0_sessions = {row[0] for row in cursor.fetchall()}
            unused_descendant_sessions = [
                session
                for session in descendant_sessions
                if session not in remaining_t0_sessions
            ]
            if unused_descendant_sessions:
                cursor.execute(
                    "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=ANY(%s::date[])",
                    (unused_descendant_sessions,),
                )
                cursor.execute(
                    "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=ANY(%s::date[])",
                    (unused_descendant_sessions,),
                )

        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM stock.formal_research_observations WHERE t0_session=%s)",
            (target_session,),
        )
        if not bool(cursor.fetchone()[0]):
            # 共享篮子在该T0已无任何观察消费者时才一并回收。
            cursor.execute(
                "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
                (target_session,),
            )
            cursor.execute(
                "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
                (target_session,),
            )
        from stock_a.storage.postgres import completeness_ledger

        invalidated_downstream_sessions: list[str] = []
        if changed_rules or affected_ids or basket_inputs_changed:
            downstream_days = tuple(sorted({target_session, *descendant_sessions}))
            invalidated_downstream_sessions = [d.isoformat() for d in downstream_days]
            for module in ("FORMAL_BENCHMARK_M5", "FORMAL_STRUCTURE_EVENTS"):
                completeness_ledger.invalidate_module_session_completeness_in_cursor(
                    cursor,
                    module_code=module,
                    target_sessions=downstream_days,
                    invalidated_reason="FORMAL_COHORT_INPUT_RESTATED",
                )
        rule_array = list(rules)
        cursor.execute(
            """SELECT rule_id,entity_type,entity_id FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND rule_id=ANY(%s::text[])""",
            (target_session, rule_array),
        )
        actual_eval = set(cursor.fetchall())
        cursor.execute(
            """SELECT rule_id,entity_id,sub_event_key FROM stock.formal_cohort_event_subrows
               WHERE target_session=%s AND rule_id=ANY(%s::text[])""",
            (target_session, rule_array),
        )
        actual_subrows = set(cursor.fetchall())
        cursor.execute(
            """SELECT rule_id,entity_type,entity_id,observation_sub_key
               FROM stock.formal_research_observations
               WHERE t0_session=%s AND time_lane=%s AND rule_id=ANY(%s::text[])""",
            (target_session, time_lane, rule_array),
        )
        actual_obs = set(cursor.fetchall())
        expected_obs = set(incoming_obs_by_key)
        if time_lane != "H":
            expected_obs.update(old_obs_by_key)
        if (
            actual_eval != eval_key_set
            or actual_subrows != subrow_business_keys
            or actual_obs != expected_obs
        ):
            raise ValueError("Cohort评价、子事件或观察键写事务读回不一致")
        for rule in rules:
            counts = sum(
                row[0] == rule
                for scope in (actual_eval, actual_subrows, actual_obs)
                for row in scope
            )
            completeness_ledger.upsert_module_session_completeness_in_cursor(
                cursor,
                module_code="FORMAL_COHORT",
                target_session=target_session,
                scope_key=_cohort_ledger_key(rule, time_lane),
                completeness_status="COMPLETE",
                row_count=counts,
                expected_row_count=counts,
            )

        limit_invalidation: dict[str, Any] | None = None
        final_limit_reports: list[dict[str, Any]] = list(cohort_limit_reports)
        if discovery_rows or basket_inputs_changed or industry_symbols:
            rep = invalidate_limit_from_cohort_changes(
                cursor,
                discovery_rows=discovery_rows,
                industry_session=target_session
                if basket_inputs_changed or industry_symbols
                else None,
                industry_symbols=None
                if basket_inputs_changed
                else sorted(industry_symbols),
            )
            if rep.get("deleted_by_table") or rep.get("invalidated_days_by_table"):
                final_limit_reports.append(rep)
        if final_limit_reports:
            from stock_a.storage.postgres.data_jobs_invalidation import (
                finalize_limit_invalidation_in_cursor,
            )

            cohort_changed_symbols = sorted(
                {str(sym).strip().upper() for _, sym, _ in discovery_rows if sym}
                | {str(sym).strip().upper() for sym in industry_symbols if sym}
            )
            if not cohort_changed_symbols:
                cohort_changed_symbols = [
                    f"COHORT:{target_session.isoformat()}:{rule}"
                    for rule in sorted(set(rules))
                ]
            limit_invalidation = finalize_limit_invalidation_in_cursor(
                cursor,
                limit_reports=final_limit_reports,
                cutoff=effective_cutoff,
                current_job_id=current_job_id,
                changed_symbols=cohort_changed_symbols,
                max_unconfirmed_invalidation_days=effective_guard_days,
                confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                reason_message="正式 Cohort 成员或行业基准引用发生变化，涨停专题派生结果已失效。",
            )

    return {
        "target_session": target_session.isoformat(),
        "time_lane": time_lane,
        "deleted_evaluations": deleted_evals,
        "inserted_evaluations": len(eval_id_by_key),
        "inserted_subrows": subrow_count,
        "inserted_observations": obs_count,
        "status": "PERSISTED",
        "limit_invalidation": limit_invalidation,
        "invalidated_downstream_sessions": invalidated_downstream_sessions,
    }


def read_formal_cohort_observation_manifest(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    rule_ids: Sequence[str],
    expected_eval_keys_by_rule: Mapping[str, Sequence[tuple[str, str, str]] | None],
    calendar_id: str,
    calendar_revision: str,
    d2_rule_identity: str,
    previous_session: date | None,
    time_lane: str = "H",
) -> dict[str, Any]:
    """独立从已验证Eval、typed事件与Enrollment历史重建Observation键并PG读回。

    `expected_eval_keys_by_rule`由Coordinator独立从完整证券名录/TDX roster重建；
    每个键的形式为`(rule_id, entity_type, entity_id)`，`None`代表该规则分母未闭合。
    本函数不读取Producer返回的manifest，也不以当前Observation行构造expected候选。
    """
    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or time_lane not in {"H", "L", "LATE"}
        or not isinstance(calendar_id, str)
        or not calendar_id
        or not isinstance(calendar_revision, str)
        or not calendar_revision
        or not isinstance(rule_ids, Sequence)
        or isinstance(rule_ids, (str, bytes))
        or not rule_ids
        or any(rule not in ALL_FORMAL_COHORT_RULES for rule in rule_ids)
        or len(set(rule_ids)) != len(rule_ids)
        or not isinstance(expected_eval_keys_by_rule, Mapping)
        or set(expected_eval_keys_by_rule) != set(rule_ids)
    ):
        raise ValueError("FORMAL_COHORT_OBSERVATION_ORACLE_SCOPE_INVALID")
    rules = tuple(sorted(rule_ids))
    result_by_rule: dict[str, dict[str, Any]] = {
        rule: {
            "status": "NOT_COMPUTED",
            "reason_codes": [],
            "expected_keys": (),
            "actual_keys": (),
            "expected_descriptors": (),
        }
        for rule in rules
    }

    def block(rule_id: str, reason: str, *, status: str = "NOT_COMPUTED") -> None:
        if rule_id not in result_by_rule:
            return
        current = result_by_rule[rule_id]
        if current["status"] == "AVAILABLE":
            current["status"] = status
        elif current["status"] == "NOT_COMPUTED" and status == "INCOMPLETE":
            current["status"] = "INCOMPLETE"
        current["reason_codes"] = sorted(set(current["reason_codes"]) | {reason})

    with _transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT rule_id,entity_type,entity_id,source_symbol,state,
                      universe_status,reasons
               FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND rule_id=ANY(%s::text[])
               ORDER BY rule_id,entity_type,entity_id""",
            (target_session, list(rules)),
        )
        eval_rows_by_rule: dict[str, list[tuple[Any, ...]]] = {
            rule: [] for rule in rules
        }
        actual_eval_keys: dict[str, set[tuple[str, str, str]]] = {
            rule: set() for rule in rules
        }
        for (
            rule_id,
            entity_type,
            entity_id,
            symbol,
            state,
            universe_status,
            reasons,
        ) in cursor.fetchall():
            rule_id = str(rule_id)
            eval_rows_by_rule[rule_id].append(
                (
                    rule_id,
                    str(entity_type),
                    str(entity_id),
                    str(symbol) if symbol is not None else None,
                    str(state),
                    str(universe_status),
                    tuple(reasons or ()),
                )
            )
            actual_eval_keys[rule_id].add((rule_id, str(entity_type), str(entity_id)))

        eval_scope_valid: set[str] = set()
        for rule_id in rules:
            expected = expected_eval_keys_by_rule.get(rule_id)
            if expected is None:
                block(rule_id, "FORMAL_COHORT_EVALUATION_DENOMINATOR_NOT_CLOSED")
                continue
            expected_set = set(expected)
            if (
                any(
                    not isinstance(key, tuple)
                    or len(key) != 3
                    or key[0] != rule_id
                    or any(not isinstance(value, str) or not value for value in key)
                    for key in expected_set
                )
                or actual_eval_keys[rule_id] != expected_set
            ):
                block(
                    rule_id,
                    "FORMAL_COHORT_EVALUATION_KEYSET_MISMATCH",
                    status="INCOMPLETE",
                )
                continue
            if any(
                row[4] not in {"TRUE", "FALSE", "UNKNOWN"}
                for row in eval_rows_by_rule[rule_id]
            ):
                block(
                    rule_id,
                    "FORMAL_COHORT_EVALUATION_STATE_INVALID",
                    status="INCOMPLETE",
                )
                continue
            eval_scope_valid.add(rule_id)
            result_by_rule[rule_id]["status"] = "AVAILABLE"

        candidate_inputs: dict[str, set[str]] = {rule: set() for rule in rules}
        source_candidates_by_rule: dict[str, list[dict[str, Any]]] = {
            rule: [] for rule in rules
        }

        def rule_block(rule_id: str, reason: str, status: str = "NOT_COMPUTED") -> None:
            block(rule_id, reason, status=status)

        d2_required_rules = set(rules) & {
            "STOCK_WARM",
            "STOCK_CONFIRMED",
            "STOCK_D0_STRONG_PULLBACK",
            "STOCK_D0_TREND_CONTINUE",
        }
        d2_day_complete = False
        if d2_required_rules:
            from stock_a.storage.postgres.data_jobs import (
                check_d2_lifecycle_day_completion_in_cursor,
            )

            completion = check_d2_lifecycle_day_completion_in_cursor(
                cursor,
                target_session=target_session,
                calendar_id=calendar_id,
                rule_identity=d2_rule_identity,
            )
            d2_day_complete = bool(completion.get("is_complete"))
            if not d2_day_complete:
                for rule_id in d2_required_rules:
                    rule_block(
                        rule_id,
                        completion.get("reason") or "D2_LIFECYCLE_NOT_COMPLETE",
                    )

        pb_cont_rules = set(rules) & {
            "STOCK_D0_STRONG_PULLBACK",
            "STOCK_D0_TREND_CONTINUE",
        }
        seed_complete = False
        pb_cont_seed_symbols: list[str] = []
        seed_state_by_symbol: dict[str, str] = {}
        pb_cont_roster_complete = False
        if "STOCK_SEED" in rules or pb_cont_rules:
            d0_ledger_blocked = (
                completeness_ledger.get_module_session_read_state_in_cursor(
                    cursor,
                    module_code="D0",
                    target_session=target_session,
                    legacy_readback=True,
                )["blocked"]
            )
            seed_progress = None
            if not d0_ledger_blocked:
                cursor.execute(
                    """SELECT p.expected_rows,p.verified_rows,p.status,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.source_pool_seed_day_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                seed_progress = cursor.fetchone()
            if (
                seed_progress is not None
                and seed_progress[0] is not None
                and int(seed_progress[0]) == int(seed_progress[1] or -1)
                and seed_progress[3] is not None
            ):
                cursor.execute(
                    """SELECT source_symbol, formal_seed_state
                       FROM stock.source_pool_seed_day_facts
                       WHERE target_session=%s
                         AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'
                       ORDER BY source_symbol""",
                    (target_session,),
                )
                seed_rows_fetched = cursor.fetchall()
                pb_cont_seed_symbols = [str(row[0]) for row in seed_rows_fetched]
                seed_state_by_symbol = {
                    str(row[0]): str(row[1] or "UNKNOWN") for row in seed_rows_fetched
                }
                seed_complete = len(pb_cont_seed_symbols) == int(seed_progress[0])
                pb_cont_roster_complete = seed_complete and len(
                    set(pb_cont_seed_symbols)
                ) == len(pb_cont_seed_symbols)
            if "STOCK_SEED" in rules and not seed_complete:
                rule_block("STOCK_SEED", "SOURCE_POOL_SEED_SCOPE_NOT_COMPLETE")

        d0_rules = set(rules) & {
            "STOCK_D0_LAUNCH_CONFIRM",
            "STOCK_D0_RECOVERY_TURN",
            "STOCK_D0_STRONG_PULLBACK",
            "STOCK_D0_TREND_CONTINUE",
        }
        admission_capture_id: int | None = None
        admission_rows: list[tuple[Any, ...]] = []
        admission_complete = False
        if d0_rules:
            focus_formal_blocked = (
                completeness_ledger.get_module_session_read_state_in_cursor(
                    cursor,
                    module_code="FOCUS_FORMAL",
                    target_session=target_session,
                    legacy_readback=True,
                )["blocked"]
            )
            admission_progress = None
            if not focus_formal_blocked:
                cursor.execute(
                    """SELECT p.source_capture_id,p.expected_rows,p.verified_rows
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.source_d0_formal_admission_day_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.source_capture_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                admission_progress = cursor.fetchone()
            if admission_progress is not None:
                candidate_capture = int(admission_progress[0])
                cursor.execute(
                    """SELECT count(*)::bigint,
                              count(DISTINCT source_capture_id)::bigint,
                              min(source_capture_id)::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session,),
                )
                day_adm_count, day_adm_cap_cnt, day_adm_cap = cursor.fetchone()
                effective_adm_cap = (
                    int(day_adm_cap)
                    if int(day_adm_cap_cnt or 0) == 1
                    and day_adm_cap is not None
                    and int(day_adm_count or 0) == int(admission_progress[1])
                    else candidate_capture
                )
                cursor.execute(
                    """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session, effective_adm_cap),
                )
                admission_complete = int(cursor.fetchone()[0] or 0) == int(
                    admission_progress[1]
                )
                if admission_complete:
                    admission_capture_id = effective_adm_cap
                    cursor.execute(
                        """SELECT source_symbol,scenario,raw_state,admission_status,
                                  admission_reason,event_id,linked_anchor_id,
                                  failure_level_numerator,failure_level_denominator,
                                  failure_coordinate,prior_episode_id
                           FROM stock.source_d0_formal_admission_day_facts
                           WHERE target_session=%s AND source_capture_id=%s
                           ORDER BY source_symbol,scenario,event_id""",
                        (target_session, effective_adm_cap),
                    )
                    admission_rows = cursor.fetchall()
            if not admission_complete:
                for rule_id in d0_rules:
                    rule_block(rule_id, "D0_FORMAL_ADMISSION_SCOPE_NOT_COMPLETE")

        pb_cont_scenario_by_key: dict[tuple[str, str], tuple[str, str | None]] = {}
        pb_cont_admission_by_key: dict[tuple[str, str], tuple[Any, ...]] = {}
        if pb_cont_rules:
            target_calendar, _, _, _ = _load_calendar(target_session)
            pb_d0_blocked = completeness_ledger.get_module_session_read_state_in_cursor(
                cursor,
                module_code="D0",
                target_session=target_session,
                legacy_readback=True,
            )["blocked"]
            pb_scenario_progress = None
            if not pb_d0_blocked:
                cursor.execute(
                    """SELECT p.source_capture_id,p.expected_rows,p.verified_rows,
                              p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.stage_code='STATIC_RESEARCH'
                         AND p.business_table='stock.source_d0_scenario_day_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.source_capture_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                         AND p.completed_at IS NOT NULL
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                pb_scenario_progress = cursor.fetchone()
            pb_scenario_capture_id = (
                int(pb_scenario_progress[0])
                if pb_scenario_progress is not None
                and type(pb_scenario_progress[0]) is int
                and pb_scenario_progress[0] > 0
                else None
            )
            pb_scenario_expected_rows = (
                int(pb_scenario_progress[1])
                if pb_scenario_progress is not None
                and pb_scenario_progress[1] is not None
                else None
            )
            pb_scenario_progress_complete = False
            if (
                pb_scenario_capture_id is not None
                and pb_scenario_expected_rows is not None
                and pb_scenario_progress[2] is not None
                and int(pb_scenario_progress[2]) == pb_scenario_expected_rows
                and pb_scenario_progress[3] is not None
                and pb_cont_roster_complete
            ):
                cursor.execute(
                    """SELECT count(*) FROM stock.source_d0_scenario_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session, pb_scenario_capture_id),
                )
                pb_total_scenario_rows = int(cursor.fetchone()[0] or 0)
                cursor.execute(
                    """SELECT provider,range_start_session,range_end_session,
                              price_coordinates,source_time_quality,source_clock_role,
                              source_available_at,unit_contract_version
                       FROM stock.source_captures
                       WHERE capture_id=%s AND range_end_session<=%s""",
                    (pb_scenario_capture_id, research_cutoff),
                )
                pb_capture = cursor.fetchone()
                cursor.execute(
                    """SELECT id,source_symbol,scenario,source_count,
                              source_capture_id,scenario_state,scenario_reason,
                              source_time_quality,source_clock_role,
                              source_available_at,price_coordinate,calendar_id,
                              calendar_revision,research_mode
                       FROM stock.source_d0_scenario_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('STRONG_PULLBACK','TREND_CONTINUE')
                       ORDER BY source_symbol,scenario""",
                    (target_session, pb_scenario_capture_id),
                )
                pb_scenario_rows = cursor.fetchall()
                actual_pb_keys = {
                    (str(row[1]), str(row[2])) for row in pb_scenario_rows
                }
                expected_pb_keys = {
                    (symbol, scenario)
                    for symbol in pb_cont_seed_symbols
                    for scenario in ("STRONG_PULLBACK", "TREND_CONTINUE")
                }
                pb_scenario_progress_complete = bool(
                    pb_capture is not None
                    and pb_capture[0] == "BAOSTOCK"
                    and pb_capture[1] is not None
                    and pb_capture[1] <= target_session
                    and pb_capture[2] is not None
                    and pb_capture[2] >= target_session
                    and "FORWARD_ADJUSTED" in (pb_capture[3] or ())
                    and set(pb_capture[3] or ())
                    <= {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
                    and pb_capture[4] == "NON_PIT_OBSERVED"
                    and pb_capture[5] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
                    and pb_capture[6] is None
                    and bool(pb_capture[7])
                    and pb_total_scenario_rows == pb_scenario_expected_rows
                    and len(actual_pb_keys) == len(pb_scenario_rows)
                    and actual_pb_keys == expected_pb_keys
                    and all(
                        row[2] in {"STRONG_PULLBACK", "TREND_CONTINUE"}
                        and type(row[4]) is int
                        and row[4] == pb_scenario_capture_id
                        and int(row[3]) == len(pb_cont_seed_symbols)
                        and row[5] in {"TRUE", "FALSE", "UNKNOWN"}
                        and row[7] == "NON_PIT_OBSERVED"
                        and row[8] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
                        and row[9] is None
                        and row[10] == "FORWARD_ADJUSTED"
                        and row[11] == calendar_id
                        and row[12] == target_calendar["revision"]
                        and row[13] == "NON_PIT_EXPLORATORY"
                        for row in pb_scenario_rows
                    )
                )
            if not pb_scenario_progress_complete:
                for rule_id in pb_cont_rules:
                    rule_block(rule_id, "PB_CONT_SCENARIO_SOURCE_PROGRESS_NOT_COMPLETE")
            elif not d2_day_complete:
                for rule_id in pb_cont_rules:
                    rule_block(rule_id, "D2_PARENT_PEAK_SCOPE_NOT_COMPLETE")
            elif not pb_cont_roster_complete:
                for rule_id in pb_cont_rules:
                    rule_block(rule_id, "PB_CONT_SEED_ROSTER_NOT_COMPLETE")
            else:
                raw_id_by_scenario_key = {
                    (str(row[1]), str(row[2])): int(row[0]) for row in pb_scenario_rows
                }
                pb_scenario_state_by_key = {
                    (str(row[1]), str(row[2])): (
                        str(row[5]),
                        str(row[6]) if row[6] is not None else None,
                    )
                    for row in pb_scenario_rows
                }
                cursor.execute(
                    """SELECT raw_fact_id,source_symbol,scenario,source_capture_id,
                              raw_state,admission_status,admission_reason,event_id,
                              linked_anchor_id,failure_level_numerator,
                              failure_level_denominator,failure_coordinate,
                              prior_episode_id
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('STRONG_PULLBACK','TREND_CONTINUE')
                       ORDER BY source_symbol,scenario""",
                    (target_session, pb_scenario_capture_id),
                )
                pb_formal_rows = cursor.fetchall()
                expected_admission_keys = {
                    (raw_id_by_scenario_key[key], key[0], key[1])
                    for key in raw_id_by_scenario_key
                }
                actual_admission_keys = {
                    (int(row[0]), str(row[1]), str(row[2])) for row in pb_formal_rows
                }
                pb_admission_scope_complete = (
                    len(actual_admission_keys) == len(pb_formal_rows)
                    and actual_admission_keys == expected_admission_keys
                    and all(
                        row[3] == pb_scenario_capture_id
                        and row[4]
                        == pb_scenario_state_by_key[(str(row[1]), str(row[2]))][0]
                        and (
                            row[4] == "TRUE"
                            and row[5] in {"READY", "BLOCKED", "NOT_READY"}
                            or row[4] == "FALSE"
                            and row[5] == "NOT_REQUIRED"
                            or row[4] == "UNKNOWN"
                            and row[5] == "NOT_READY"
                        )
                        for row in pb_formal_rows
                    )
                )
                if not pb_admission_scope_complete:
                    for rule_id in pb_cont_rules:
                        rule_block(
                            rule_id, "PB_CONT_FORMAL_ADMISSION_KEYSET_NOT_CLOSED"
                        )
                else:
                    for row in pb_formal_rows:
                        key = (str(row[1]), str(row[2]))
                        pb_cont_scenario_by_key[key] = pb_scenario_state_by_key[key]
                        pb_cont_admission_by_key[key] = (
                            row[1],
                            row[2],
                            row[4],
                            row[5],
                            row[6],
                            row[7],
                            row[8],
                            row[9],
                            row[10],
                            row[11],
                            row[12],
                        )

        d2_states_by_symbol: dict[str, list[tuple[Any, ...]]] = {}
        d2_primary_by_symbol: dict[str, tuple[Any, ...]] = {}
        d2_meta_by_id: dict[str, tuple[Any, ...]] = {}
        if (d2_day_complete and d2_required_rules) or d0_rules:
            if d2_day_complete and d2_required_rules:
                cursor.execute(
                    """SELECT entity_id, primary_status, primary_reason, primary_episode_id
                       FROM stock.d2_primary_episode_day_facts
                       WHERE session_date=%s AND entity_type='STOCK'
                         AND calendar_id=%s AND rule_identity=%s""",
                    (target_session, calendar_id, d2_rule_identity),
                )
                for row in cursor.fetchall():
                    sym_k = str(row[0]).split(":", 1)[-1]
                    d2_primary_by_symbol[sym_k] = tuple(row)
            cursor.execute(
                """SELECT entity_id,episode_id,effective_eligibility_value,
                          effective_eligibility_quality,effective_bucket,display_maturity,
                          tracking,exit_ordinal,exit_reason,validity_value,
                          validity_quality,health_quality
                   FROM stock.d2_episode_day_states
                   WHERE session_date=%s AND entity_type='STOCK'
                     AND calendar_id=%s AND rule_identity=%s
                   ORDER BY entity_id,episode_id""",
                (target_session, calendar_id, d2_rule_identity),
            )
            episode_rows = cursor.fetchall()
            episode_ids: set[str] = set()
            for row in episode_rows:
                symbol = str(row[0]).split(":", 1)[-1]
                d2_states_by_symbol.setdefault(symbol, []).append(tuple(row))
                episode_ids.add(str(row[1]))
            if episode_ids:
                cursor.execute(
                    """SELECT episode_id,entity_id,event_id,parent_episode_id,
                              linked_anchor_id,birth_session,scenario
                       FROM stock.d2_episodes
                       WHERE episode_id=ANY(%s::text[])
                       ORDER BY episode_id""",
                    (sorted(episode_ids),),
                )
                d2_meta_by_id = {str(row[0]): tuple(row) for row in cursor.fetchall()}

        sector_rules = set(rules) & set(FORMAL_SECTOR_RULES)
        tdx_board_keys: list[tuple[str, str]] = []
        tdx_roster_complete = not sector_rules
        if sector_rules:
            cursor.execute(
                """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                          p.expected_rows,p.verified_rows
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
            tdx_progress = cursor.fetchone()
            if tdx_progress is None:
                # 初始化回看历史输出日时，TDX成员快照按研究截止日采集一次并由该日与历史日共用；
                # 仅回退到同截止日内已完整核验的最近一笔 COMPLETED TDX 进度（仍做快照配对与成员总数读回核验）。
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                              p.expected_rows,p.verified_rows
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.business_table='stock.tdx_sector_members'
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, research_cutoff),
                )
                tdx_progress = cursor.fetchone()
            if tdx_progress is not None:
                snapshot_ids = [int(tdx_progress[0]), int(tdx_progress[1])]
                cursor.execute(
                    """SELECT snapshot_id,source_kind
                       FROM stock.tdx_sector_source_snapshots
                       WHERE snapshot_id=ANY(%s::bigint[])""",
                    (snapshot_ids,),
                )
                snapshot_kinds = {int(row[0]): str(row[1]) for row in cursor.fetchall()}
                snapshot_pair_valid = snapshot_ids[0] != snapshot_ids[
                    1
                ] and snapshot_kinds == {
                    snapshot_ids[0]: "TDX_TDXHY_CFG",
                    snapshot_ids[1]: "TDX_INFOHARBOR_BLOCK_DAT",
                }
                cursor.execute(
                    """SELECT count(*) FROM stock.tdx_sector_members m
                       JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                       WHERE c.snapshot_id=ANY(%s::bigint[])""",
                    (snapshot_ids,),
                )
                member_rows = int(cursor.fetchone()[0] or 0)
                if snapshot_pair_valid and member_rows == int(tdx_progress[2]) == int(
                    tdx_progress[3]
                ):
                    from stock_a.sources.tdx.sector_members import (
                        EXCLUDED_NON_CONCEPT_GN_BOARD_IDS,
                    )

                    cursor.execute(
                        """SELECT DISTINCT board_kind,board_native_id
                           FROM stock.tdx_sector_catalog
                           WHERE snapshot_id=ANY(%s::bigint[])
                             AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))
                           ORDER BY board_kind,board_native_id""",
                        (snapshot_ids, sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)),
                    )
                    tdx_board_keys = [
                        (str(row[0]), str(row[1])) for row in cursor.fetchall()
                    ]
                    tdx_roster_complete = bool(tdx_board_keys)
            if not tdx_roster_complete:
                for rule_id in sector_rules:
                    block(rule_id, "COMPLETE_TDX_BOARD_CATALOG_NOT_PROVEN")

        def typed_day_complete(table: str, date_column: str) -> bool:
            if (table, date_column) not in {
                ("stock.source_pool_seed_day_facts", "target_session"),
                ("stock.r03_sector_native_day_facts", "trade_date"),
                ("stock.r03_sector_rotation_board_day_facts", "trade_date"),
            }:
                raise ValueError("FORMAL_COHORT_TYPED_COMPLETION_TABLE_INVALID")
            _tbl_to_mod = {
                "stock.source_d0_launch_day_facts": "D0",
                "stock.source_d0_scenario_day_facts": "D0",
                "stock.r03_sector_native_day_facts": "R03_SECTOR_NATIVE",
                "stock.r03_sector_rotation_board_day_facts": "R03_SECTOR_ROTATION",
            }
            _req_mod = _tbl_to_mod.get(table)
            if (
                _req_mod
                and completeness_ledger.get_module_session_read_state_in_cursor(
                    cursor,
                    module_code=_req_mod,
                    target_session=target_session,
                    legacy_readback=True,
                )["blocked"]
            ):
                return False
            cursor.execute(
                """SELECT p.expected_rows,p.verified_rows,p.status,p.completed_at
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.target_session=%s AND p.business_table=%s
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND p.completed_at IS NOT NULL
                   ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                   LIMIT 1""",
                (target_session, table),
            )
            progress = cursor.fetchone()
            if (
                progress is None
                or progress[0] is None
                or progress[1] is None
                or int(progress[0]) != int(progress[1])
                or progress[3] is None
            ):
                return False
            cursor.execute(
                f"SELECT count(*) FROM {table} WHERE {date_column}=%s",
                (target_session,),
            )
            return int(cursor.fetchone()[0] or 0) == int(progress[0])

        native_complete = (
            typed_day_complete("stock.r03_sector_native_day_facts", "trade_date")
            if sector_rules
            else False
        )
        rotation_complete = (
            typed_day_complete(
                "stock.r03_sector_rotation_board_day_facts", "trade_date"
            )
            if sector_rules
            else False
        )
        for rule_id in sector_rules:
            if (
                rule_id in {"SECTOR_PREWATCH", "SECTOR_WARM", "SECTOR_CONFIRMED_RAW"}
                and not native_complete
            ):
                block(rule_id, "R03_NATIVE_FACT_NOT_COMPLETE")
            if rule_id.startswith("ROTATION_") and not rotation_complete:
                block(rule_id, "R03_ROTATION_FACT_NOT_COMPLETE")

        detail_rows_by_symbol_scenario: dict[
            tuple[str, str], list[tuple[Any, ...]]
        ] = {}
        if d2_day_complete and d0_rules:
            cursor.execute(
                """SELECT source_symbol,scenario,parent_episode_id,peak_event_id,
                          peak_ordinal_key,raw_state,admission_status,admission_reason,
                          event_id,linked_anchor_id
                   FROM stock.d0_parent_scenario_detail_facts
                   WHERE target_session=%s
                   ORDER BY source_symbol,scenario,parent_episode_id,peak_ordinal_key""",
                (target_session,),
            )
            for row in cursor.fetchall():
                detail_rows_by_symbol_scenario.setdefault(
                    (str(row[0]), str(row[1])), []
                ).append(tuple(row))

        previous_state_by_key: dict[tuple[str, str, str], str | None] = {}
        previous_eval_rules: set[str] = set()
        cursor.execute(
            """SELECT DISTINCT ON (rule_id,entity_type,entity_id)
                      rule_id,entity_type,entity_id,state,target_session
               FROM stock.formal_cohort_evaluations
               WHERE target_session<%s AND rule_id=ANY(%s::text[])
               ORDER BY rule_id,entity_type,entity_id,target_session DESC""",
            (target_session, list(rules)),
        )
        for rule_id, entity_type, entity_id, state, state_day in cursor.fetchall():
            if previous_session is not None and state_day == previous_session:
                previous_eval_rules.add(str(rule_id))
            previous_state_by_key[(str(rule_id), str(entity_type), str(entity_id))] = (
                str(state)
                if previous_session is not None and state_day == previous_session
                else "UNKNOWN"
            )
        for rule_id in previous_eval_rules:
            previous_status, previous_reason = _formal_cohort_output_status_in_cursor(
                cursor,
                target_session=previous_session,
                rule_id=rule_id,
            )
            if previous_status != "AVAILABLE":
                block(
                    rule_id,
                    f"PRIOR_EVALUATION_SLICE_NOT_COMPLETE:{previous_reason or 'UNKNOWN'}",
                )

        cursor.execute(
            """WITH latest AS (
                   SELECT DISTINCT ON (rule_id,entity_type,entity_id,observation_sub_key)
                          id,t0_session,time_lane,rule_id,entity_type,entity_id,
                          observation_sub_key,enrollment_kind,episode_id,event_id,
                          linked_anchor_id,source_symbol
                   FROM stock.formal_research_observations
                   WHERE t0_session<%s AND time_lane=%s
                   ORDER BY rule_id,entity_type,entity_id,observation_sub_key,t0_session DESC
               ), roots AS (
                   SELECT DISTINCT ON (rule_id,entity_type,entity_id,observation_sub_key)
                          id,t0_session,time_lane,rule_id,entity_type,entity_id,
                          observation_sub_key
                   FROM stock.formal_research_observations
                   WHERE t0_session<%s AND time_lane=%s
                     AND enrollment_kind IN ('ENTRY','REENTRY','FIRST_OBSERVED_LEFT_CENSORED')
                   ORDER BY rule_id,entity_type,entity_id,observation_sub_key,t0_session DESC
               )
               SELECT l.id,l.t0_session,l.time_lane,l.rule_id,l.entity_type,l.entity_id,
                      l.observation_sub_key,l.enrollment_kind,r.id,r.t0_session,
                      l.episode_id,l.event_id,l.linked_anchor_id,l.source_symbol
               FROM latest l LEFT JOIN roots r
                 USING (rule_id,entity_type,entity_id,observation_sub_key)
               ORDER BY l.rule_id,l.entity_type,l.entity_id,l.observation_sub_key""",
            (
                target_session,
                time_lane,
                target_session,
                time_lane,
            ),
        )
        prior_by_key: dict[tuple[str, str, str, str], PriorEnrollment] = {}
        prior_by_episode_rule: dict[tuple[str, str, str, str], set[int]] = {}
        prior_by_episode: dict[tuple[str, str, str], set[int]] = {}
        active_history_by_entity: dict[tuple[str, str, str], list[PriorEnrollment]] = {}
        prior_parent_episode_ids: set[str] = set()
        for row in cursor.fetchall():
            (
                observation_id,
                prior_day,
                prior_lane,
                rule_id,
                entity_type,
                entity_id,
                subkey,
                enrollment_kind,
                root_id,
                root_day,
                episode_id,
                event_id,
                anchor_id,
                source_symbol,
            ) = row
            key = ObservationBusinessKey(
                prior_day,
                str(prior_lane),
                str(rule_id),
                str(entity_type),
                str(entity_id),
                str(subkey),
            )
            root_key = (
                ObservationBusinessKey(
                    root_day,
                    str(prior_lane),
                    str(rule_id),
                    str(entity_type),
                    str(entity_id),
                    str(subkey),
                )
                if root_id is not None and root_day is not None
                else None
            )
            prior = PriorEnrollment(
                observation_id=int(observation_id),
                key=key,
                enrollment_kind=str(enrollment_kind),
                root_observation_id=int(root_id) if root_id is not None else None,
                root_key=root_key,
                episode_id=str(episode_id) if episode_id is not None else None,
                event_id=str(event_id) if event_id is not None else None,
                linked_anchor_id=str(anchor_id) if anchor_id is not None else None,
                source_symbol=str(source_symbol) if source_symbol is not None else None,
            )
            prior_by_key[
                (str(rule_id), str(entity_type), str(entity_id), str(subkey))
            ] = prior
            if prior.root_observation_id is not None:
                active_history_by_entity.setdefault(
                    (str(rule_id), str(entity_type), str(entity_id)), []
                ).append(prior)
                if prior.episode_id is not None:
                    prior_by_episode_rule.setdefault(
                        (
                            str(rule_id),
                            str(entity_type),
                            str(entity_id),
                            prior.episode_id,
                        ),
                        set(),
                    ).add(prior.root_observation_id)
                    prior_by_episode.setdefault(
                        (str(entity_type), str(entity_id), prior.episode_id), set()
                    ).add(prior.root_observation_id)
                    prior_parent_episode_ids.add(prior.episode_id)
        for prior_day, prior_rule in sorted(
            {
                (prior.key.t0_session, prior.key.rule_id)
                for prior in prior_by_key.values()
            }
        ):
            prior_status, prior_reason = _formal_cohort_output_status_in_cursor(
                cursor,
                target_session=prior_day,
                rule_id=prior_rule,
            )
            if prior_status != "AVAILABLE":
                block(
                    prior_rule,
                    f"PRIOR_ENROLLMENT_HISTORY_NOT_COMPLETE:{prior_reason or 'UNKNOWN'}",
                    status="INCOMPLETE",
                )
        active_history_by_entity = {
            entity_key: [
                prior for prior in histories if prior.enrollment_kind != "EXIT_PROVED"
            ]
            for entity_key, histories in active_history_by_entity.items()
        }
        root_by_episode_rule = {
            key: next(iter(ids))
            for key, ids in prior_by_episode_rule.items()
            if len(ids) == 1
        }
        root_by_episode = {
            key: next(iter(ids))
            for key, ids in prior_by_episode.items()
            if len(ids) == 1
        }
        if prior_parent_episode_ids - set(d2_meta_by_id):
            missing_episode_ids = sorted(prior_parent_episode_ids - set(d2_meta_by_id))
            cursor.execute(
                """SELECT episode_id,entity_id,event_id,parent_episode_id,
                          linked_anchor_id,birth_session,scenario
                   FROM stock.d2_episodes
                   WHERE episode_id=ANY(%s::text[])""",
                (missing_episode_ids,),
            )
            d2_meta_by_id.update({str(row[0]): tuple(row) for row in cursor.fetchall()})

        d2_meta_by_event_sym: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        for _meta in d2_meta_by_id.values():
            if _meta[2] is not None:
                d2_meta_by_event_sym.setdefault(
                    (str(_meta[2]), str(_meta[1]).split(":", 1)[-1]), []
                ).append(_meta)

        scenario_to_rule = {
            "LAUNCH_CONFIRM": "STOCK_D0_LAUNCH_CONFIRM",
            "RECOVERY_TURN": "STOCK_D0_RECOVERY_TURN",
            "STRONG_PULLBACK": "STOCK_D0_STRONG_PULLBACK",
            "TREND_CONTINUE": "STOCK_D0_TREND_CONTINUE",
            "CORE_EARLY": "STOCK_WARM",
        }
        source_parent_episode_ids = {
            str(row[10]) for row in admission_rows if row[10] is not None
        }
        source_parent_episode_ids.update(
            str(row[2])
            for rows in detail_rows_by_symbol_scenario.values()
            for row in rows
            if row[2] is not None
        )
        source_parent_episode_ids.update(
            str(meta[3]) for meta in d2_meta_by_id.values() if meta[3] is not None
        )
        scenario_by_episode: dict[str, str] = {}
        all_episode_ids = sorted(
            set(d2_meta_by_id) | prior_parent_episode_ids | source_parent_episode_ids
        )
        if all_episode_ids:
            cursor.execute(
                """SELECT episode_id,scenario FROM stock.d2_episodes
                   WHERE episode_id=ANY(%s::text[])""",
                (all_episode_ids,),
            )
            scenario_by_episode = {
                str(episode_id): str(scenario)
                for episode_id, scenario in cursor.fetchall()
            }

        def parent_root_for_episode(
            *, rule_id: str, entity_type: str, entity_id: str, episode_id: Any
        ) -> int | None:
            if episode_id is None:
                return None
            episode_key = str(episode_id)
            parent_rule = scenario_to_rule.get(scenario_by_episode.get(episode_key, ""))
            if parent_rule is not None:
                found = root_by_episode_rule.get(
                    (parent_rule, entity_type, entity_id, episode_key)
                )
                if found is not None:
                    return found
            found = root_by_episode_rule.get(
                (rule_id, entity_type, entity_id, episode_key)
            )
            if found is not None:
                return found
            return root_by_episode.get((entity_type, entity_id, episode_key))

        native_state_by_board: dict[tuple[str, str], tuple[Any, ...]] = {}
        if native_complete and sector_rules:
            cursor.execute(
                """SELECT board_kind,board_id,prewatch_raw_state,warm_raw_state,
                          confirmed_raw_state,prewatch_raw_reason,warm_raw_reason,
                          confirmed_raw_reason
                   FROM stock.r03_sector_native_day_facts
                   WHERE trade_date=%s ORDER BY board_kind,board_id""",
                (target_session,),
            )
            native_state_by_board = {
                (str(row[0]), str(row[1])): tuple(row) for row in cursor.fetchall()
            }

        rotation_state_by_board: dict[tuple[str, str], tuple[Any, ...]] = {}
        rotation_meta_by_id: dict[int, tuple[Any, ...]] = {}
        rotation_prior_state_by_id: dict[int, tuple[str, bool, str | None]] = {}
        if rotation_complete and sector_rules:
            cursor.execute(
                """SELECT board_kind,board_id,episode_id,rotation_state,reason_code
                   FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date=%s ORDER BY board_kind,board_id""",
                (target_session,),
            )
            rotation_state_by_board = {
                (str(row[0]), str(row[1])): tuple(row) for row in cursor.fetchall()
            }
            rotation_ids = sorted(
                {
                    int(row[2])
                    for row in rotation_state_by_board.values()
                    if row[2] is not None
                }
            )
            if rotation_ids:
                cursor.execute(
                    """SELECT id,episode_key,board_kind,board_id,t0_session,
                              parent_episode_id,left_censored
                       FROM stock.r03_sector_rotation_episodes
                       WHERE id=ANY(%s::bigint[]) ORDER BY id""",
                    (rotation_ids,),
                )
                rotation_meta_by_id = {
                    int(row[0]): tuple(row) for row in cursor.fetchall()
                }
            prior_rotation_ids = sorted(
                {
                    int(prior.episode_id)
                    for histories in active_history_by_entity.values()
                    for prior in histories
                    if prior.key.rule_id.startswith("ROTATION_")
                    and prior.episode_id is not None
                    and prior.episode_id.isascii()
                    and prior.episode_id.isdecimal()
                }
            )
            if prior_rotation_ids:
                cursor.execute(
                    """SELECT episode_id,rotation_state,stale,reason_code
                       FROM stock.r03_sector_rotation_day_states
                       WHERE trade_date=%s AND episode_id=ANY(%s::bigint[])
                       ORDER BY episode_id""",
                    (target_session, prior_rotation_ids),
                )
                rotation_prior_state_by_id = {
                    int(row[0]): (str(row[1]), bool(row[2]), row[3])
                    for row in cursor.fetchall()
                }

        expected_candidates: list[RegistrationCandidate] = []
        source_candidates_by_rule: dict[str, set[str]] = {
            rule_id: set() for rule_id in rules
        }

        def add_candidate(
            *,
            rule_id: str,
            entity_type: str,
            entity_id: str,
            subkey: str,
            enrollment_kind: str,
            parent_id: int | None,
            source_symbol: str | None,
            episode_id: str | None,
            event_id: str | None,
            anchor_id: str | None,
            origin_kind: str,
            origin_key: Sequence[str],
        ) -> None:
            expected_candidates.append(
                RegistrationCandidate(
                    key=ObservationBusinessKey(
                        target_session,
                        time_lane,
                        rule_id,
                        entity_type,
                        entity_id,
                        subkey,
                    ),
                    enrollment_kind=enrollment_kind,
                    parent_observation_id=parent_id,
                    source_symbol=source_symbol,
                    episode_id=episode_id,
                    event_id=event_id,
                    linked_anchor_id=anchor_id,
                    origin_kind=origin_kind,
                    origin_key=tuple(origin_key),
                )
            )
            source_candidates_by_rule[rule_id].add(
                f"{entity_type}:{entity_id}:{subkey}"
            )

        current_eval_by_key = {
            (row[0], row[1], row[2]): row
            for rows in eval_rows_by_rule.values()
            for row in rows
        }
        current_eval_by_symbol_rule = {
            (row[0], row[3]): row
            for rows in eval_rows_by_rule.values()
            for row in rows
            if row[3] is not None
        }
        current_candidate_subkeys: dict[tuple[str, str, str], set[str]] = {}
        stock_d0_admission_scenarios = {
            "STOCK_D0_LAUNCH_CONFIRM": "LAUNCH_CONFIRM",
            "STOCK_D0_RECOVERY_TURN": "RECOVERY_TURN",
        }
        stock_parent_detail_scenarios = {
            "STOCK_D0_STRONG_PULLBACK": "STRONG_PULLBACK",
            "STOCK_D0_TREND_CONTINUE": "TREND_CONTINUE",
        }

        admission_by_symbol_scenario: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        for adm_row in admission_rows:
            admission_by_symbol_scenario.setdefault(
                (str(adm_row[0]), str(adm_row[1])), []
            ).append(adm_row)

        def add_stock_event_candidate(
            *,
            rule_id: str,
            eval_row: tuple[Any, ...],
            subkey: str,
            episode_id: str | None,
            event_id: str | None,
            parent_episode_id: Any,
            anchor_id: str | None,
            event_birth: bool,
            origin_kind: str,
            origin_key: Sequence[str],
        ) -> None:
            (
                _rule,
                entity_type,
                entity_id,
                source_symbol,
                state,
                universe_status,
                _reasons,
            ) = eval_row
            if universe_status not in {"ELIGIBLE", "UNMAPPED_UNKNOWN", "EXCLUDED"}:
                block(rule_id, "STOCK_IDENTITY_SCOPE_NOT_PROVEN")
                return
            identity_quality = (
                "OBSERVED" if universe_status == "ELIGIBLE" else "UNKNOWN"
            )
            if universe_status == "ELIGIBLE" and state != "TRUE":
                return
            key = (rule_id, entity_type, entity_id, subkey)
            prior = prior_by_key.get(key)
            parent_root = parent_root_for_episode(
                rule_id=rule_id,
                entity_type=entity_type,
                entity_id=entity_id,
                episode_id=parent_episode_id,
            )
            kind, parent_id, _reasons = resolve_event_enrollment_transition(
                identity_quality=identity_quality,
                state="TRUE",
                previous_state=previous_state_by_key.get(
                    (rule_id, entity_type, entity_id)
                ),
                prior_kind=prior.enrollment_kind if prior is not None else None,
                prior_root_observation_id=(
                    prior.root_observation_id if prior is not None else None
                ),
                event_birth=event_birth,
                episode_id=episode_id,
                event_id=event_id,
                parent_episode_id=(
                    str(parent_episode_id) if parent_episode_id is not None else None
                ),
                parent_episode_root_observation_id=parent_root,
            )
            current_candidate_subkeys.setdefault(
                (rule_id, entity_type, entity_id), set()
            ).add(subkey)
            if kind is not None:
                add_candidate(
                    rule_id=rule_id,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    subkey=subkey,
                    enrollment_kind=kind,
                    parent_id=parent_id,
                    source_symbol=source_symbol,
                    episode_id=episode_id,
                    event_id=event_id,
                    anchor_id=anchor_id,
                    origin_kind=origin_kind,
                    origin_key=origin_key,
                )

        # Current STOCK candidate keys come from independently typed event/episode facts.
        for rule_id in rules:
            if (
                rule_id not in FORMAL_STOCK_RULES
                or result_by_rule[rule_id]["status"] != "AVAILABLE"
            ):
                continue
            if rule_id in stock_parent_detail_scenarios and not d2_day_complete:
                block(rule_id, "D2_PARENT_PEAK_SCOPE_NOT_COMPLETE")
                continue
            if (
                rule_id in {"STOCK_D0_LAUNCH_CONFIRM", "STOCK_D0_RECOVERY_TURN"}
                and not admission_complete
            ):
                block(rule_id, "D0_FORMAL_ADMISSION_SCOPE_NOT_COMPLETE")
                continue
            if rule_id in {"STOCK_WARM", "STOCK_CONFIRMED"} and not d2_day_complete:
                block(rule_id, "D2_LIFECYCLE_NOT_COMPLETE")
                continue

            for eval_row in eval_rows_by_rule[rule_id]:
                (
                    _rule,
                    entity_type,
                    entity_id,
                    source_symbol,
                    state,
                    universe_status,
                    _reasons,
                ) = eval_row
                if entity_type != "STOCK":
                    block(
                        rule_id,
                        "STOCK_EVALUATION_ENTITY_TYPE_INVALID",
                        status="INCOMPLETE",
                    )
                    continue
                if universe_status not in {"ELIGIBLE", "UNMAPPED_UNKNOWN", "EXCLUDED"}:
                    block(rule_id, "STOCK_IDENTITY_SCOPE_NOT_PROVEN")
                    continue
                if universe_status == "EXCLUDED":
                    if state != "FALSE":
                        block(
                            rule_id,
                            "EXCLUDED_STOCK_EVALUATION_NOT_FALSE",
                            status="INCOMPLETE",
                        )
                    continue
                if universe_status == "UNMAPPED_UNKNOWN":
                    if state == "TRUE":
                        block(
                            rule_id,
                            "UNMAPPED_STOCK_EVALUATION_NOT_UNKNOWN",
                            status="INCOMPLETE",
                        )
                        continue
                    if state == "FALSE":
                        continue
                    if "STABLE_SECURITY_ID_NOT_VERIFIED" not in set(_reasons):
                        continue
                elif (
                    not source_symbol
                    or entity_id != source_symbol
                    or entity_id.startswith(("UNMAPPED:", "EXCLUDED:"))
                ):
                    block(
                        rule_id,
                        "ELIGIBLE_STOCK_IDENTITY_INVALID",
                        status="INCOMPLETE",
                    )
                    continue

                symbol = str(
                    source_symbol
                    or entity_id.removeprefix("UNMAPPED:").removeprefix("EXCLUDED:")
                )
                if rule_id == "STOCK_SEED":
                    typed_seed_state = seed_state_by_symbol.get(symbol, "UNKNOWN")
                    expected_seed_state = (
                        "UNKNOWN"
                        if universe_status == "UNMAPPED_UNKNOWN"
                        and typed_seed_state == "TRUE"
                        else typed_seed_state
                    )
                    if state != expected_seed_state:
                        block(
                            rule_id,
                            "COHORT_EVAL_STATE_NOT_BACKED_BY_TYPED_UPSTREAM",
                            status="INCOMPLETE",
                        )
                        continue
                    if universe_status == "ELIGIBLE" and state == "TRUE":
                        add_stock_event_candidate(
                            rule_id=rule_id,
                            eval_row=eval_row,
                            subkey="PRIMARY",
                            episode_id=None,
                            event_id=None,
                            parent_episode_id=None,
                            anchor_id=None,
                            event_birth=False,
                            origin_kind="SOURCE_POOL_SEED",
                            origin_key=(symbol,),
                        )
                elif rule_id in {"STOCK_WARM", "STOCK_CONFIRMED"}:
                    eps = d2_states_by_symbol.get(symbol, ())
                    primary = d2_primary_by_symbol.get(symbol)
                    matched = d2_cohort_episode_keys(
                        rule_id=rule_id,
                        episode_state_rows=eps,
                    )
                    if (
                        primary is None
                        or primary[1] == "UNKNOWN"
                        or (primary[1] == "SELECTED" and not eps)
                    ):
                        source_d2_state = "UNKNOWN"
                    elif matched:
                        if all(str(ep[1]) in d2_meta_by_id for ep in matched):
                            source_d2_state = "TRUE"
                        else:
                            source_d2_state = "UNKNOWN"
                    else:
                        unknown_eps = [
                            e
                            for e in eps
                            if e[3] != "OBSERVED"
                            or e[2] is None
                            or (e[2] is True and e[4] is None)
                            or e[10] != "OBSERVED"
                            or e[9] not in {"VALID", "INVALIDATED"}
                            or e[6] not in {"ACTIVE", "PAUSED", "CLOSED", "FOLLOWUP"}
                            or e[5]
                            not in {"SEED", "PREWATCH", "WARM", "CONFIRMED", "NONE"}
                        ]
                        source_d2_state = "UNKNOWN" if unknown_eps else "FALSE"
                    expected_d2_state = (
                        "UNKNOWN"
                        if universe_status == "UNMAPPED_UNKNOWN"
                        and source_d2_state == "TRUE"
                        else source_d2_state
                    )
                    if state != expected_d2_state:
                        block(
                            rule_id,
                            "COHORT_EVAL_STATE_NOT_BACKED_BY_TYPED_UPSTREAM",
                            status="INCOMPLETE",
                        )
                        continue
                    if (universe_status == "ELIGIBLE" and state == "TRUE") or (
                        universe_status == "UNMAPPED_UNKNOWN"
                        and source_d2_state == "TRUE"
                    ):
                        for episode_state in matched:
                            meta = d2_meta_by_id.get(str(episode_state[1]))
                            if meta is None:
                                block(
                                    rule_id,
                                    "D2_EPISODE_IDENTITY_NOT_PROVEN",
                                    status="INCOMPLETE",
                                )
                                continue
                            episode_id = str(meta[0])
                            add_stock_event_candidate(
                                rule_id=rule_id,
                                eval_row=eval_row,
                                subkey=episode_id,
                                episode_id=episode_id,
                                event_id=str(meta[2]) if meta[2] is not None else None,
                                parent_episode_id=meta[3],
                                anchor_id=str(meta[4]) if meta[4] is not None else None,
                                event_birth=meta[5] == target_session,
                                origin_kind="D2_EPISODE",
                                origin_key=(episode_id,),
                            )
                elif rule_id in stock_parent_detail_scenarios:
                    scenario = stock_parent_detail_scenarios[rule_id]
                    scenario_summary = pb_cont_scenario_by_key.get((symbol, scenario))
                    total_admission = pb_cont_admission_by_key.get((symbol, scenario))
                    if scenario_summary is None or total_admission is None:
                        block(rule_id, "PB_CONT_TYPED_TOTAL_OR_ADMISSION_MISSING")
                        continue
                    total_raw_state = scenario_summary[0]
                    total_admission_status = str(total_admission[3])
                    details = detail_rows_by_symbol_scenario.get((symbol, scenario), ())
                    resolution = resolve_parent_scenario_cohort_state(
                        total_raw_state=total_raw_state,
                        total_admission_status=total_admission_status,
                        detail_facts=[
                            (str(detail[5]), str(detail[6])) for detail in details
                        ],
                    )
                    if resolution.incomplete:
                        block(
                            rule_id,
                            "PB_CONT_PARENT_DETAIL_OR_TOTAL_SCOPE_MISMATCH",
                            status="INCOMPLETE",
                        )
                    source_state = resolution.evaluation_state
                    expected_eval_state = (
                        "FALSE"
                        if universe_status == "EXCLUDED"
                        else (
                            "UNKNOWN"
                            if universe_status == "UNMAPPED_UNKNOWN"
                            and source_state == "TRUE"
                            else source_state
                        )
                    )
                    if (
                        "PB_CONT_DETAIL_ADMISSION_STATE_INVALID"
                        in resolution.reason_codes
                        or state != expected_eval_state
                    ):
                        block(
                            rule_id,
                            "PB_CONT_EVALUATION_STATE_OR_PARENT_DETAIL_MISMATCH",
                            status="INCOMPLETE",
                        )
                        continue
                    if result_by_rule[rule_id]["status"] != "AVAILABLE":
                        continue
                    for detail in details:
                        if (
                            str(detail[5]) != "TRUE"
                            or str(detail[6]) != "READY"
                            or total_raw_state != "TRUE"
                            or total_admission_status != "READY"
                        ):
                            continue
                        parent_episode_id = str(detail[2])
                        peak_ordinal_key = detail[4]
                        event_id = str(detail[8]) if detail[8] is not None else None
                        episode_matches = [
                            meta
                            for meta in (
                                d2_meta_by_event_sym.get((str(event_id), symbol), ())
                                if event_id is not None
                                else ()
                            )
                            if str(meta[3]) == parent_episode_id
                        ]
                        child_episode = (
                            episode_matches[0] if len(episode_matches) == 1 else None
                        )
                        episode_id = (
                            str(child_episode[0]) if child_episode is not None else None
                        )
                        if episode_id is None and event_id is None:
                            continue
                        add_stock_event_candidate(
                            rule_id=rule_id,
                            eval_row=eval_row,
                            subkey=d0_parent_detail_observation_subkey(
                                parent_episode_id, peak_ordinal_key, event_id
                            ),
                            episode_id=episode_id,
                            event_id=event_id,
                            parent_episode_id=parent_episode_id,
                            anchor_id=(
                                str(detail[9]) if detail[9] is not None else None
                            ),
                            event_birth=(
                                child_episode[5] == target_session
                                if child_episode is not None
                                else True
                            ),
                            origin_kind="D0_PARENT_SCENARIO_DETAIL",
                            origin_key=(
                                symbol,
                                scenario,
                                parent_episode_id,
                                str(peak_ordinal_key),
                                event_id or "",
                            ),
                        )
                elif rule_id in stock_d0_admission_scenarios:
                    scenario = stock_d0_admission_scenarios[rule_id]
                    sym_adms = admission_by_symbol_scenario.get((symbol, scenario), ())
                    raw_states = {str(row[2]) for row in sym_adms}
                    raw_state = (
                        next(iter(raw_states)) if len(raw_states) == 1 else "UNKNOWN"
                    )
                    if not sym_adms:
                        source_adm_state = (
                            "FALSE" if raw_state == "FALSE" else "UNKNOWN"
                        )
                    else:
                        adm_sub_states: list[str] = []
                        for adm in sym_adms:
                            adm_status = str(adm[3])
                            if adm_status == "READY":
                                adm_sub_states.append("TRUE")
                            elif (
                                adm_status == "NOT_REQUIRED" and raw_state == "FALSE"
                            ) or adm_status == "BLOCKED":
                                adm_sub_states.append("FALSE")
                            else:
                                adm_sub_states.append("UNKNOWN")
                        if "TRUE" in adm_sub_states:
                            source_adm_state = "TRUE"
                        elif "UNKNOWN" in adm_sub_states:
                            source_adm_state = "UNKNOWN"
                        else:
                            source_adm_state = "FALSE"
                    expected_adm_state = (
                        "UNKNOWN"
                        if universe_status == "UNMAPPED_UNKNOWN"
                        and source_adm_state == "TRUE"
                        else source_adm_state
                    )
                    if state != expected_adm_state:
                        block(
                            rule_id,
                            "COHORT_EVAL_STATE_NOT_BACKED_BY_TYPED_UPSTREAM",
                            status="INCOMPLETE",
                        )
                        continue
                    for admission in sym_adms:
                        if str(admission[3]) != "READY":
                            continue
                        event_id = (
                            str(admission[5]) if admission[5] is not None else None
                        )
                        if event_id is None:
                            continue
                        matches = [
                            meta
                            for meta in d2_meta_by_event_sym.get((event_id, symbol), ())
                            if admission[10] is None or meta[3] == admission[10]
                        ]
                        episode = matches[0] if len(matches) == 1 else None
                        episode_id = str(episode[0]) if episode is not None else None
                        parent_episode_id = (
                            episode[3] if episode is not None else admission[10]
                        )
                        add_stock_event_candidate(
                            rule_id=rule_id,
                            eval_row=eval_row,
                            subkey=d0_admission_observation_subkey(event_id),
                            episode_id=episode_id,
                            event_id=event_id,
                            parent_episode_id=parent_episode_id,
                            anchor_id=(
                                str(admission[6]) if admission[6] is not None else None
                            ),
                            event_birth=(
                                episode[5] == target_session
                                if episode is not None
                                else True
                            ),
                            origin_kind="D0_FORMAL_ADMISSION",
                            origin_key=(symbol, scenario, event_id),
                        )

        # 未被本日事件集合覆盖的有效Enrollment键仍由当前Eval/D2状态延续；
        # ELIGIBLE 合法身份下按当日 FALSE / D2 明确退出产出 EXIT_PROVED，UNKNOWN 保持 UNKNOWN_PAUSED；
        # 非 ELIGIBLE 身份只允许 UNKNOWN_PAUSED，不伪造退出。
        for rule_id in rules:
            if (
                rule_id not in FORMAL_STOCK_RULES
                or result_by_rule[rule_id]["status"] != "AVAILABLE"
            ):
                continue
            for eval_row in eval_rows_by_rule[rule_id]:
                (
                    _rule,
                    entity_type,
                    entity_id,
                    source_symbol,
                    state,
                    universe_status,
                    _reasons,
                ) = eval_row
                if universe_status not in {"ELIGIBLE", "UNMAPPED_UNKNOWN", "EXCLUDED"}:
                    continue
                current_subkeys = current_candidate_subkeys.get(
                    (rule_id, entity_type, entity_id), set()
                )
                symbol = str(
                    source_symbol
                    or entity_id.removeprefix("UNMAPPED:").removeprefix("EXCLUDED:")
                )
                d2_state_map = {
                    str(row[1]): row for row in d2_states_by_symbol.get(symbol, ())
                }
                detail_state_map: dict[str, str] = {}
                if rule_id in stock_parent_detail_scenarios:
                    scen = stock_parent_detail_scenarios[rule_id]
                    scenario_summary = pb_cont_scenario_by_key.get((symbol, scen))
                    total_admission = pb_cont_admission_by_key.get((symbol, scen))
                    details = detail_rows_by_symbol_scenario.get((symbol, scen), ())
                    if scenario_summary is not None and total_admission is not None:
                        res_detail = resolve_parent_scenario_cohort_state(
                            total_raw_state=scenario_summary[0],
                            total_admission_status=str(total_admission[3]),
                            detail_facts=[(str(d[5]), str(d[6])) for d in details],
                        )
                        for d_row, d_state in zip(
                            details, res_detail.detail_states, strict=True
                        ):
                            d_sub = d0_parent_detail_observation_subkey(
                                d_row[2],
                                d_row[4],
                                str(d_row[8]) if d_row[8] is not None else None,
                            )
                            detail_state_map[d_sub] = d_state
                for prior in active_history_by_entity.get(
                    (rule_id, entity_type, entity_id), ()
                ):
                    subkey = prior.key.observation_sub_key
                    if subkey in current_subkeys:
                        continue
                    if universe_status != "ELIGIBLE" or state == "UNKNOWN":
                        prior_kind = "UNKNOWN_PAUSED"
                    else:
                        ep_state = (
                            d2_state_map.get(str(prior.episode_id))
                            if prior.episode_id is not None
                            else None
                        )
                        explicit_exit = (
                            bool(
                                ep_state
                                and ep_state[7] is not None
                                and ep_state[8] in {"INVALIDATED", "EXPIRED", "EXITED"}
                                and ep_state[10] == "OBSERVED"
                            )
                            or detail_state_map.get(subkey) == "FALSE"
                        )
                        if state == "FALSE" or explicit_exit:
                            prior_kind = "EXIT_PROVED"
                        else:
                            prior_kind = "UNKNOWN_PAUSED"
                    add_candidate(
                        rule_id=rule_id,
                        entity_type=entity_type,
                        entity_id=entity_id,
                        subkey=subkey,
                        enrollment_kind=prior_kind,
                        parent_id=prior.root_observation_id,
                        source_symbol=source_symbol,
                        episode_id=prior.episode_id,
                        event_id=prior.event_id,
                        anchor_id=prior.linked_anchor_id,
                        origin_kind="PRIOR_ENROLLMENT_HISTORY",
                        origin_key=(
                            prior.key.t0_session.isoformat(),
                            str(prior.observation_id),
                            subkey,
                        ),
                    )

        rotation_state_codes = frozenset(
            {"PULSE", "IN", "ACCEPTED", "EXPANDING", "REACCELERATING", "FAILED", "OUT"}
        )
        current_rotation_subkey_by_board: dict[tuple[str, str], str] = {}
        for rule_id in sector_rules:
            if result_by_rule[rule_id]["status"] != "AVAILABLE":
                continue
            if rule_id.startswith("ROTATION_") and not rotation_complete:
                block(rule_id, "R03_ROTATION_FACT_NOT_COMPLETE")
                continue
            if rule_id in FORMAL_SECTOR_RULES[:3] and not native_complete:
                block(rule_id, "R03_NATIVE_FACT_NOT_COMPLETE")
                continue
            for eval_row in eval_rows_by_rule[rule_id]:
                (
                    _rule,
                    entity_type,
                    board_id,
                    _symbol,
                    eval_state,
                    _universe_status,
                    _reasons,
                ) = eval_row
                board_key = (entity_type, board_id)
                previous_state = previous_state_by_key.get(
                    (rule_id, entity_type, board_id)
                )
                subkey = "PRIMARY"
                episode_id: str | None = None
                event_id: str | None = None
                parent_episode_id: int | None = None
                event_birth = False
                typed_state = "UNKNOWN"
                if rule_id in {
                    "SECTOR_PREWATCH",
                    "SECTOR_WARM",
                    "SECTOR_CONFIRMED_RAW",
                }:
                    native = native_state_by_board.get(board_key)
                    state_index = {
                        "SECTOR_PREWATCH": 2,
                        "SECTOR_WARM": 3,
                        "SECTOR_CONFIRMED_RAW": 4,
                    }[rule_id]
                    typed_state = (
                        str(native[state_index] or "UNKNOWN") if native else "UNKNOWN"
                    )
                else:
                    rotation = rotation_state_by_board.get(board_key)
                    if rotation is None or str(rotation[3]) == "UNKNOWN":
                        typed_state = "UNKNOWN"
                    else:
                        rotation_id = (
                            int(rotation[2]) if rotation[2] is not None else None
                        )
                        expected_rotation_state = rule_id.removeprefix("ROTATION_")
                        if str(rotation[3]) == expected_rotation_state:
                            meta = (
                                rotation_meta_by_id.get(rotation_id)
                                if rotation_id is not None
                                else None
                            )
                            if meta is None:
                                typed_state = "UNKNOWN"
                            else:
                                typed_state = "TRUE"
                        else:
                            typed_state = "FALSE"
                        if (
                            rotation_id is not None
                            and rotation_id in rotation_meta_by_id
                        ):
                            meta = rotation_meta_by_id[rotation_id]
                            subkey = str(rotation_id)
                            episode_id = str(rotation_id)
                            event_id = str(meta[1])
                            parent_episode_id = (
                                int(meta[5]) if meta[5] is not None else None
                            )
                            event_birth = (
                                typed_state == "TRUE"
                                and meta[4] == target_session
                                and not bool(meta[6])
                            )
                    current_rotation_subkey_by_board[board_key] = subkey
                if typed_state != eval_state:
                    block(
                        rule_id,
                        "COHORT_EVAL_STATE_NOT_BACKED_BY_TYPED_UPSTREAM",
                        status="INCOMPLETE",
                    )
                    continue
                prior = prior_by_key.get((rule_id, entity_type, board_id, subkey))
                kind, parent_id, _transition_reasons = resolve_enrollment_transition(
                    state=typed_state,
                    previous_state=previous_state,
                    last_kind=prior.enrollment_kind if prior is not None else None,
                    root_observation_id=(
                        prior.root_observation_id if prior is not None else None
                    ),
                    event_birth=event_birth,
                )
                if parent_episode_id is not None and kind in {
                    "ENTRY",
                    "REENTRY",
                    "FIRST_OBSERVED_LEFT_CENSORED",
                }:
                    parent_root = parent_root_for_episode(
                        rule_id=rule_id,
                        entity_type=entity_type,
                        entity_id=board_id,
                        episode_id=parent_episode_id,
                    )
                    if parent_root is None:
                        kind, parent_id = "UNKNOWN_PAUSED", None
                    else:
                        parent_id = parent_root
                if kind is not None:
                    add_candidate(
                        rule_id=rule_id,
                        entity_type=entity_type,
                        entity_id=board_id,
                        subkey=subkey,
                        enrollment_kind=kind,
                        parent_id=parent_id,
                        source_symbol=None,
                        episode_id=episode_id,
                        event_id=event_id,
                        anchor_id=None,
                        origin_kind=(
                            "R03_ROTATION_EPISODE"
                            if rule_id.startswith("ROTATION_")
                            else "R03_NATIVE_BOARD"
                        ),
                        origin_key=(entity_type, board_id, subkey),
                    )

            if rule_id.startswith("ROTATION_"):
                for entity_key, histories in active_history_by_entity.items():
                    hist_rule, entity_type, board_id = entity_key
                    if hist_rule != rule_id:
                        continue
                    current_subkey = current_rotation_subkey_by_board.get(
                        (entity_type, board_id), "PRIMARY"
                    )
                    for prior in histories:
                        if prior.key.observation_sub_key == current_subkey:
                            continue
                        if (
                            prior.episode_id is None
                            or not prior.episode_id.isascii()
                            or not prior.episode_id.isdecimal()
                        ):
                            continue
                        day_state = rotation_prior_state_by_id.get(
                            int(prior.episode_id)
                        )
                        if (
                            day_state is not None
                            and not day_state[1]
                            and day_state[0] in rotation_state_codes
                        ):
                            prior_state = (
                                "TRUE"
                                if day_state[0] == rule_id.removeprefix("ROTATION_")
                                else "FALSE"
                            )
                        else:
                            prior_state = "UNKNOWN"
                        prior_kind, prior_parent, _reasons = (
                            resolve_enrollment_transition(
                                state=prior_state,
                                previous_state=None,
                                last_kind=prior.enrollment_kind,
                                root_observation_id=prior.root_observation_id,
                                event_birth=False,
                            )
                        )
                        if prior_kind is not None:
                            add_candidate(
                                rule_id=rule_id,
                                entity_type=entity_type,
                                entity_id=board_id,
                                subkey=prior.key.observation_sub_key,
                                enrollment_kind=prior_kind,
                                parent_id=prior_parent,
                                source_symbol=None,
                                episode_id=prior.episode_id,
                                event_id=prior.event_id,
                                anchor_id=prior.linked_anchor_id,
                                origin_kind="PRIOR_ROTATION_ENROLLMENT",
                                origin_key=(
                                    prior.key.t0_session.isoformat(),
                                    str(prior.observation_id),
                                    prior.key.observation_sub_key,
                                ),
                            )

        oracle_rules = tuple(
            rule_id
            for rule_id in rules
            if result_by_rule[rule_id]["status"] == "AVAILABLE"
        )
        manifest = build_observation_key_manifest(
            expected_candidates,
            list(prior_by_key.values()),
            expected_rule_ids=oracle_rules,
        )
        for rule_id, reasons in manifest.incomplete_reasons_by_rule.items():
            for reason in reasons:
                block(rule_id, reason, status="INCOMPLETE")

        cursor.execute(
            """SELECT id,t0_session,time_lane,rule_id,entity_type,entity_id,
                      observation_sub_key,enrollment_kind,parent_observation_id
               FROM stock.formal_research_observations
               WHERE t0_session=%s AND time_lane=%s AND rule_id=ANY(%s::text[])
               ORDER BY rule_id,entity_type,entity_id,observation_sub_key""",
            (target_session, time_lane, list(rules)),
        )
        actual_observations_by_rule: dict[str, list[tuple[Any, ...]]] = {
            rule_id: [] for rule_id in rules
        }
        for row in cursor.fetchall():
            actual_observations_by_rule[str(row[3])].append(tuple(row))

        descriptors_by_rule = manifest.descriptors_by_rule
        for rule_id in rules:
            if result_by_rule[rule_id]["status"] != "AVAILABLE":
                continue
            expected_descriptors = descriptors_by_rule.get(rule_id)
            if expected_descriptors is None:
                block(rule_id, "OBSERVATION_EXPECTED_KEYSET_NOT_CLOSED")
                continue
            expected_by_key = {
                tuple(descriptor["key"]): descriptor
                for descriptor in expected_descriptors
            }
            actual_rows = actual_observations_by_rule[rule_id]
            actual_by_key: dict[tuple[str, ...], tuple[Any, ...]] = {}
            duplicate_actual = False
            for row in actual_rows:
                key = (
                    row[1].isoformat(),
                    str(row[2]),
                    str(row[3]),
                    str(row[4]),
                    str(row[5]),
                    str(row[6]),
                )
                if key in actual_by_key:
                    duplicate_actual = True
                actual_by_key[key] = row
            if duplicate_actual or set(actual_by_key) != set(expected_by_key):
                block(
                    rule_id,
                    "FORMAL_COHORT_OBSERVATION_KEYSET_MISMATCH",
                    status="INCOMPLETE",
                )
                result_by_rule[rule_id]["expected_keys"] = tuple(
                    sorted(expected_by_key)
                )
                result_by_rule[rule_id]["actual_keys"] = tuple(sorted(actual_by_key))
                continue

            parent_ids = sorted(
                {int(row[8]) for row in actual_rows if row[8] is not None}
            )
            actual_parent_key_by_id: dict[int, tuple[str, ...]] = {}
            if parent_ids:
                cursor.execute(
                    """SELECT id,t0_session,time_lane,rule_id,entity_type,entity_id,
                              observation_sub_key
                       FROM stock.formal_research_observations
                       WHERE id=ANY(%s::bigint[])""",
                    (parent_ids,),
                )
                actual_parent_key_by_id = {
                    int(row[0]): (
                        row[1].isoformat(),
                        str(row[2]),
                        str(row[3]),
                        str(row[4]),
                        str(row[5]),
                        str(row[6]),
                    )
                    for row in cursor.fetchall()
                }
            parent_mismatch = False
            relationship_reason = "FORMAL_COHORT_PARENT_BUSINESS_KEY_MISMATCH"
            for key, descriptor in expected_by_key.items():
                if str(actual_by_key[key][7]) != str(descriptor["enrollment_kind"]):
                    parent_mismatch = True
                    relationship_reason = "FORMAL_COHORT_ENROLLMENT_KIND_MISMATCH"
                    break
                actual_parent_id = actual_by_key[key][8]
                expected_parent_id = descriptor.get("parent_observation_id")
                if actual_parent_id != expected_parent_id:
                    parent_mismatch = True
                    break
                expected_parent_key = descriptor.get("parent_key")
                actual_parent_key = (
                    actual_parent_key_by_id.get(int(actual_parent_id))
                    if actual_parent_id is not None
                    else None
                )
                if actual_parent_key != (
                    tuple(expected_parent_key)
                    if expected_parent_key is not None
                    else None
                ):
                    parent_mismatch = True
                    break
            if parent_mismatch:
                block(
                    rule_id,
                    relationship_reason,
                    status="INCOMPLETE",
                )
            else:
                result_by_rule[rule_id]["expected_keys"] = tuple(
                    sorted(expected_by_key)
                )
                result_by_rule[rule_id]["actual_keys"] = tuple(sorted(actual_by_key))
                result_by_rule[rule_id]["expected_descriptors"] = tuple(
                    expected_descriptors
                )

        available_count = sum(
            item["status"] == "AVAILABLE" for item in result_by_rule.values()
        )
        incomplete_count = sum(
            item["status"] == "INCOMPLETE" for item in result_by_rule.values()
        )
        overall_status = (
            "AVAILABLE"
            if available_count == len(rules)
            else "PARTIAL"
            if available_count
            else "INCOMPLETE"
            if incomplete_count
            else "NOT_COMPUTED"
        )
        return {
            "status": overall_status,
            "target_session": target_session.isoformat(),
            "time_lane": time_lane,
            "status_by_rule": {
                rule: value["status"] for rule, value in result_by_rule.items()
            },
            "reason_codes_by_rule": {
                rule: tuple(value["reason_codes"])
                for rule, value in result_by_rule.items()
            },
            "expected_keys_by_rule": {
                rule: tuple(value["expected_keys"])
                for rule, value in result_by_rule.items()
            },
            "actual_keys_by_rule": {
                rule: tuple(value["actual_keys"])
                for rule, value in result_by_rule.items()
            },
            "expected_descriptors_by_rule": {
                rule: tuple(value["expected_descriptors"])
                for rule, value in result_by_rule.items()
            },
            "database_write_attempted": False,
        }


def _formal_cohort_completed_rules_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    rule_id: str | None = None,
    time_lane: str = "H",
) -> tuple[str, str | None, list[str], dict[str, str]]:
    """按规则切片逐一判定完成态，返回 (overall_status, reason, completed_rules, incomplete_rules)。"""
    rules = (rule_id,) if rule_id is not None else ALL_FORMAL_COHORT_RULES
    if any(item not in ALL_FORMAL_COHORT_RULES for item in rules):
        return (
            "NOT_COMPUTED",
            "FORMAL_COHORT_RULE_UNKNOWN",
            [],
            {item: "FORMAL_COHORT_RULE_UNKNOWN" for item in rules},
        )
    states = read_formal_cohort_rule_completion_statuses_in_cursor(
        cursor,
        target_session=target_session,
        rule_ids=rules,
        time_lane=time_lane,
    )
    complete = [rule for rule, (status, _) in states.items() if status == "AVAILABLE"]
    incomplete = {
        rule: reason or "FORMAL_COHORT_SCOPE_UNVERIFIED"
        for rule, (status, reason) in states.items()
        if status != "AVAILABLE"
    }
    if not incomplete:
        return "AVAILABLE", None, complete, {}
    status = (
        "NOT_COMPUTED"
        if all(state[0] == "NOT_COMPUTED" for state in states.values())
        else "INCOMPLETE"
    )
    return status, next(iter(incomplete.values())), complete, incomplete


def read_formal_cohort_summary(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rule_id: str | None = None,
    entity_type: str | None = None,
) -> dict[str, Any]:
    """只读查询 13 类正式 Cohort 评价汇总（区分 MATCH/NO_MATCH/UNKNOWN 及隔离未映射分母；未完成规则仅局部展示已完成规则）。"""
    if rule_id is not None and rule_id not in ALL_FORMAL_COHORT_RULES:
        raise ValueError(f"正式Cohort规则枚举无效：{rule_id}")
    if entity_type is not None and entity_type not in {
        "STOCK",
        "INDUSTRY",
        "CONCEPT",
        "SECTOR",
    }:
        raise ValueError(f"正式Cohort实体类型枚举无效：{entity_type}")
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        (
            output_status,
            output_reason,
            completed_rules,
            incomplete_rules,
        ) = _formal_cohort_completed_rules_in_cursor(
            cursor, target_session=target_session, rule_id=rule_id
        )
        if output_status == "NOT_COMPUTED" or not completed_rules:
            return {
                "status": output_status,
                "reason_code": output_reason,
                "target_session": target_session.isoformat(),
                "total_rule_count": len(ALL_FORMAL_COHORT_RULES)
                if rule_id is None
                else 1,
                "completed_rules": completed_rules,
                "incomplete_rules": incomplete_rules,
                "rules": [],
            }
        where = ["target_session=%s", "rule_id=ANY(%s::text[])"]
        params: list[Any] = [target_session, completed_rules]
        if entity_type == "SECTOR":
            where.append("entity_type IN ('INDUSTRY','CONCEPT')")
        elif entity_type is not None:
            where.append("entity_type=%s")
            params.append(entity_type)
        cursor.execute(
            f"""SELECT rule_id, entity_type, universe_status, state, count(*), sum(event_count)
                FROM stock.formal_cohort_evaluations
                WHERE {" AND ".join(where)}
                GROUP BY 1, 2, 3, 4
                ORDER BY 1, 2, 3, 4""",
            tuple(params),
        )
        rows = cursor.fetchall()
        by_rule: dict[tuple[str, str], dict[str, Any]] = {}
        for r_id, e_type, u_status, state, cnt, ev_sum in rows:
            entry = by_rule.setdefault(
                (r_id, e_type),
                {
                    "rule_id": r_id,
                    "entity_type": e_type,
                    "total": 0,
                    "match_count": 0,
                    "no_match_count": 0,
                    "unknown_count": 0,
                    "unmapped_unknown_count": 0,
                    "excluded_count": 0,
                    "event_count": 0,
                },
            )
            c_int = int(cnt)
            entry["total"] += c_int
            entry["event_count"] += int(ev_sum or 0)
            if state == "TRUE":
                entry["match_count"] += c_int
            elif state == "FALSE":
                entry["no_match_count"] += c_int
            else:
                entry["unknown_count"] += c_int
            if u_status == "UNMAPPED_UNKNOWN":
                entry["unmapped_unknown_count"] += c_int
            elif u_status == "EXCLUDED":
                entry["excluded_count"] += c_int
        return {
            "status": output_status,
            "reason_code": output_reason,
            "target_session": target_session.isoformat(),
            "total_rule_count": len(ALL_FORMAL_COHORT_RULES) if rule_id is None else 1,
            "completed_rules": completed_rules,
            "incomplete_rules": incomplete_rules,
            "rules": list(by_rule.values()),
        }


def read_formal_cohort_members(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rule_id: str,
    entity_type: str | None = None,
    state_filter: str | None = None,
    offset: int = 0,
    limit: int = 30,
) -> dict[str, Any]:
    """只读分页查询指定正式规则的成员评价及 D0 子行明细。"""
    if offset < 0 or not 1 <= limit <= 100:
        raise ValueError("正式Cohort分页参数无效")
    if rule_id not in ALL_FORMAL_COHORT_RULES:
        raise ValueError(f"正式Cohort规则枚举无效：{rule_id}")
    if entity_type is not None and entity_type not in {
        "STOCK",
        "INDUSTRY",
        "CONCEPT",
        "SECTOR",
    }:
        raise ValueError(f"正式Cohort实体类型枚举无效：{entity_type}")
    if state_filter is not None and state_filter not in {"TRUE", "FALSE", "UNKNOWN"}:
        raise ValueError(f"正式Cohort状态枚举无效：{state_filter}")
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        output_status, output_reason = _formal_cohort_output_status_in_cursor(
            cursor, target_session=target_session, rule_id=rule_id
        )
        if output_status == "NOT_COMPUTED" or rule_id not in ALL_FORMAL_COHORT_RULES:
            status = output_status if output_status != "AVAILABLE" else "NOT_COMPUTED"
            return {
                "status": status,
                "reason_code": output_reason or "FORMAL_COHORT_RULE_UNKNOWN",
                "target_session": target_session.isoformat(),
                "rule_id": rule_id,
                "total": 0,
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
            }
        where = ["target_session=%s", "rule_id=%s"]
        params: list[Any] = [target_session, rule_id]
        if entity_type == "SECTOR":
            where.append("entity_type IN ('INDUSTRY','CONCEPT')")
        elif entity_type is not None:
            where.append("entity_type=%s")
            params.append(entity_type)
        if state_filter is not None:
            where.append("state=%s")
            params.append(state_filter)
        where_sql = " AND ".join(where)
        cursor.execute(
            f"SELECT count(*) FROM stock.formal_cohort_evaluations WHERE {where_sql}",
            tuple(params),
        )
        total = int(cursor.fetchone()[0] or 0)
        cursor.execute(
            f"""SELECT id, entity_type, entity_id, source_symbol, board_kind, is_st,
                       universe_status, state, reasons, event_count
                FROM stock.formal_cohort_evaluations
                WHERE {where_sql}
                ORDER BY entity_type, entity_id
                LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        eval_rows = cursor.fetchall()
        eval_ids = [int(r[0]) for r in eval_rows]
        subrows_by_eval: dict[int, list[dict[str, Any]]] = {}
        if eval_ids:
            cursor.execute(
                """SELECT evaluation_id, sub_event_key, parent_episode_id, peak_event_id,
                          event_id, linked_anchor_id, sub_state, admission_status, reasons,
                          failure_level_numerator, failure_level_denominator, failure_coordinate
                   FROM stock.formal_cohort_event_subrows
                   WHERE evaluation_id=ANY(%s)
                   ORDER BY id""",
                (eval_ids,),
            )
            for s in cursor.fetchall():
                subrows_by_eval.setdefault(int(s[0]), []).append(
                    {
                        "sub_event_key": s[1],
                        "parent_episode_id": s[2],
                        "peak_event_id": s[3],
                        "event_id": s[4],
                        "linked_anchor_id": s[5],
                        "sub_state": s[6],
                        "admission_status": s[7],
                        "reasons": list(s[8] or ()),
                        "failure_level": (
                            {"numerator": str(s[9]), "denominator": str(s[10])}
                            if s[9] is not None and s[10] is not None
                            else None
                        ),
                        "failure_coordinate": s[11],
                    }
                )
        items = [
            {
                "evaluation_id": int(r[0]),
                "entity_type": r[1],
                "entity_id": r[2],
                "source_symbol": r[3],
                "board_kind": r[4],
                "is_st": r[5],
                "universe_status": r[6],
                "state": r[7],
                "reasons": list(r[8] or ()),
                "event_count": int(r[9]),
                "subrows": subrows_by_eval.get(int(r[0]), []),
            }
            for r in eval_rows
        ]
    return {
        "status": output_status,
        "reason_code": output_reason,
        "target_session": target_session.isoformat(),
        "rule_id": rule_id,
        "total": total,
        "items": items,
        "page": {
            "offset": offset,
            "limit": limit,
            "next_offset": offset + limit if offset + limit < total else None,
        },
    }


def read_formal_observations(
    config: Mapping[str, Any],
    *,
    t0_session: date | None = None,
    rule_id: str | None = None,
    time_lane: str | None = None,
    entity_type: str | None = None,
    entity_id: str | None = None,
    enrollment_kind: str | None = None,
    q: str | None = None,
    sort_by: str | None = None,
    episode_id: str | None = None,
    max_t0_session: date | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """只读查询冻结 T0 观察与登记明细（支持对象类型/规则/登记类型/关键字筛选、强度排序、分面计数与精确 episode_id 导航）。"""
    if offset < 0 or not 1 <= limit <= 100:
        raise ValueError("正式观察分页参数无效")
    if sort_by is not None and sort_by not in {"default", "strength"}:
        raise ValueError(f"正式观察排序方式枚举无效：{sort_by}")
    if time_lane is not None and time_lane not in {"H", "L", "LATE"}:
        raise ValueError("正式观察time_lane必须为H/L/LATE")
    if entity_type is not None and entity_type not in {
        "STOCK",
        "INDUSTRY",
        "CONCEPT",
        "SECTOR",
    }:
        raise ValueError(f"正式观察对象类型枚举无效：{entity_type}")
    allowed_enrollment_kinds = {
        "ENTRY",
        "REENTRY",
        "DAILY_LANDMARK",
        "EXIT_PROVED",
        "UNKNOWN_PAUSED",
        "FIRST_OBSERVED_LEFT_CENSORED",
    }
    enrollment_kinds: list[str] | None = None
    if enrollment_kind is not None:
        parsed_kinds = [
            k.strip().upper() for k in str(enrollment_kind).split(",") if k.strip()
        ]
        if not parsed_kinds or any(
            k not in allowed_enrollment_kinds for k in parsed_kinds
        ):
            raise ValueError(f"正式观察登记类型枚举无效：{enrollment_kind}")
        enrollment_kinds = parsed_kinds
    keyword = str(q).strip() if q is not None and str(q).strip() else None
    if t0_session is None and not episode_id:
        raise ValueError("正式观察查询须提供t0_session或episode_id")
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        completed_rules: list[str] | None = None
        incomplete_scopes: list[dict[str, Any]] = []
        if t0_session is not None:
            (
                output_status,
                output_reason,
                completed_rules,
                _incomplete_rules,
            ) = _formal_cohort_completed_rules_in_cursor(
                cursor,
                target_session=t0_session,
                rule_id=rule_id,
                time_lane=time_lane or "H",
            )
            if _incomplete_rules:
                incomplete_scopes = [
                    {
                        "t0_session": t0_session.isoformat(),
                        "rule_id": r_id,
                        "reason_code": r_reason,
                    }
                    for r_id, r_reason in sorted(_incomplete_rules.items())
                ]
            if output_status == "NOT_COMPUTED" or not completed_rules:
                return {
                    "status": output_status,
                    "reason_code": output_reason,
                    "t0_session": t0_session.isoformat(),
                    "episode_id": episode_id,
                    "incomplete_scopes": incomplete_scopes,
                    "total": 0,
                    "items": [],
                    "page": {"offset": offset, "limit": limit, "next_offset": None},
                }
            where = ["t0_session=%s", "rule_id=ANY(%s::text[])"]
            params: list[Any] = [t0_session, completed_rules]
        else:
            # 精确 episode_id 无 t0_session 分支：按该 episode 实际涉及的 (t0_session, rule_id, time_lane)
            # 复用现役完成判据，绝不绕过规则完成检查，也不为每条记录重复全日检查。
            scope_where = ["episode_id=%s"]
            scope_params: list[Any] = [episode_id]
            if max_t0_session is not None:
                scope_where.append("t0_session<=%s")
                scope_params.append(max_t0_session)
            if rule_id is not None:
                scope_where.append("rule_id=%s")
                scope_params.append(rule_id)
            if time_lane is not None:
                scope_where.append("time_lane=%s")
                scope_params.append(time_lane)
            if entity_id is not None:
                scope_where.append("entity_id=%s")
                scope_params.append(entity_id)
            cursor.execute(
                f"""SELECT DISTINCT t0_session, rule_id, time_lane
                    FROM stock.formal_research_observations
                    WHERE {" AND ".join(scope_where)}
                    ORDER BY t0_session DESC, rule_id, time_lane""",
                tuple(scope_params),
            )
            obs_scopes = [(r[0], str(r[1]), str(r[2])) for r in cursor.fetchall()]

            # 同步检查该 episode 在 formal_focus_episode_day_facts 中的实际出生/活动日（<= max_t0_session），
            # 防止规则未算导致观察表缺行时被误判为合法零。
            ep_check_sessions: set[date] = {row[0] for row in obs_scopes}
            if max_t0_session is not None:
                cursor.execute(
                    """SELECT DISTINCT target_session, birth_session
                       FROM stock.formal_focus_episode_day_facts
                       WHERE episode_id=%s AND target_session<=%s""",
                    (episode_id, max_t0_session),
                )
            else:
                cursor.execute(
                    """SELECT DISTINCT target_session, birth_session
                       FROM stock.formal_focus_episode_day_facts
                       WHERE episode_id=%s""",
                    (episode_id,),
                )
            for ep_target, ep_birth in cursor.fetchall():
                if isinstance(ep_target, date) and (
                    max_t0_session is None or ep_target <= max_t0_session
                ):
                    ep_check_sessions.add(ep_target)
                if isinstance(ep_birth, date) and (
                    max_t0_session is None or ep_birth <= max_t0_session
                ):
                    ep_check_sessions.add(ep_birth)

            if not obs_scopes:
                if not ep_check_sessions:
                    return {
                        "status": "AVAILABLE",
                        "reason_code": None,
                        "t0_session": None,
                        "episode_id": episode_id,
                        "incomplete_scopes": [],
                        "total": 0,
                        "items": [],
                        "page": {"offset": offset, "limit": limit, "next_offset": None},
                    }
                any_completed = False
                for chk_day in sorted(ep_check_sessions):
                    st, rsn, comp_r, inc_r = _formal_cohort_completed_rules_in_cursor(
                        cursor,
                        target_session=chk_day,
                        rule_id=rule_id,
                        time_lane=time_lane or "H",
                    )
                    if comp_r:
                        any_completed = True
                    for r_id, r_reason in sorted(inc_r.items()):
                        incomplete_scopes.append(
                            {
                                "t0_session": chk_day.isoformat(),
                                "rule_id": r_id,
                                "reason_code": r_reason,
                            }
                        )
                if incomplete_scopes:
                    zero_status = "INCOMPLETE" if any_completed else "NOT_COMPUTED"
                    return {
                        "status": zero_status,
                        "reason_code": incomplete_scopes[0]["reason_code"],
                        "t0_session": None,
                        "episode_id": episode_id,
                        "incomplete_scopes": incomplete_scopes,
                        "total": 0,
                        "items": [],
                        "page": {"offset": offset, "limit": limit, "next_offset": None},
                    }
                return {
                    "status": "AVAILABLE",
                    "reason_code": None,
                    "t0_session": None,
                    "episode_id": episode_id,
                    "incomplete_scopes": [],
                    "total": 0,
                    "items": [],
                    "page": {"offset": offset, "limit": limit, "next_offset": None},
                }

            # 按 (t0_session, time_lane) 去重批量核验，避免逐行重复检查。
            day_lane_keys = sorted(
                {(row[0], row[2]) for row in obs_scopes}
                | {(d, time_lane or "H") for d in ep_check_sessions}
            )
            completed_triples: list[tuple[date, str, str]] = []
            seen_incomplete: set[tuple[str, str]] = set()
            for chk_day, chk_lane in day_lane_keys:
                _st, _rsn, comp_rules, inc_rules = (
                    _formal_cohort_completed_rules_in_cursor(
                        cursor,
                        target_session=chk_day,
                        rule_id=rule_id,
                        time_lane=chk_lane,
                    )
                )
                for r_id in comp_rules:
                    completed_triples.append((chk_day, r_id, chk_lane))
                for r_id, r_reason in sorted(inc_rules.items()):
                    key_inc = (chk_day.isoformat(), r_id)
                    if key_inc not in seen_incomplete:
                        seen_incomplete.add(key_inc)
                        incomplete_scopes.append(
                            {
                                "t0_session": chk_day.isoformat(),
                                "rule_id": r_id,
                                "reason_code": r_reason,
                            }
                        )

            completed_set = set(completed_triples)
            readable_triples = sorted(
                {triple for triple in obs_scopes if triple in completed_set}
            )
            if not readable_triples:
                ep_status = "INCOMPLETE" if completed_triples else "NOT_COMPUTED"
                ep_reason = (
                    incomplete_scopes[0]["reason_code"]
                    if incomplete_scopes
                    else "FORMAL_COHORT_NOT_COMPUTED"
                )
                return {
                    "status": ep_status,
                    "reason_code": ep_reason,
                    "t0_session": None,
                    "episode_id": episode_id,
                    "incomplete_scopes": incomplete_scopes,
                    "total": 0,
                    "items": [],
                    "page": {"offset": offset, "limit": limit, "next_offset": None},
                }
            if incomplete_scopes:
                output_status = "INCOMPLETE"
                output_reason = incomplete_scopes[0]["reason_code"]
            else:
                output_status = "AVAILABLE"
                output_reason = None

            where = ["episode_id=%s"]
            params = [episode_id]
            if max_t0_session is not None:
                where.append("t0_session<=%s")
                params.append(max_t0_session)
            if rule_id is not None:
                where.append("rule_id=%s")
                params.append(rule_id)
            triple_placeholders = ",".join(
                "(%s::date,%s::text,%s::text)" for _ in readable_triples
            )
            where.append(f"(t0_session, rule_id, time_lane) IN ({triple_placeholders})")
            for t_day, t_rule, t_lane in readable_triples:
                params.extend([t_day, t_rule, t_lane])
        if t0_session is not None and episode_id is not None:
            where.append("episode_id=%s")
            params.append(episode_id)
        if time_lane is not None:
            where.append("time_lane=%s")
            params.append(time_lane)
        if entity_id is not None:
            where.append("entity_id=%s")
            params.append(entity_id)

        # 计算分面计数（仅在按 t0_session 查询时提供，帮助界面按对象类型与登记类型细分展示）
        facets: dict[str, Any] = {}
        if t0_session is not None:
            cursor.execute(
                """SELECT entity_type, count(*)
                   FROM stock.formal_research_observations
                   WHERE t0_session=%s AND rule_id=ANY(%s::text[])
                   GROUP BY entity_type""",
                (
                    t0_session,
                    (
                        completed_rules
                        if rule_id is None
                        else _formal_cohort_completed_rules_in_cursor(
                            cursor,
                            target_session=t0_session,
                            rule_id=None,
                            time_lane=time_lane or "H",
                        )[2]
                    ),
                ),
            )
            facets["by_entity_type"] = {str(r[0]): int(r[1]) for r in cursor.fetchall()}

            ek_where = list(where)
            ek_params = list(params)
            if entity_type == "SECTOR":
                ek_where.append("entity_type IN ('INDUSTRY','CONCEPT')")
            elif entity_type is not None:
                ek_where.append("entity_type=%s")
                ek_params.append(entity_type)
            cursor.execute(
                f"""SELECT enrollment_kind, count(*)
                    FROM stock.formal_research_observations
                    WHERE {" AND ".join(ek_where)}
                    GROUP BY enrollment_kind""",
                tuple(ek_params),
            )
            facets["by_enrollment_kind"] = {
                str(r[0]): int(r[1]) for r in cursor.fetchall()
            }

        if entity_type == "SECTOR":
            where.append("entity_type IN ('INDUSTRY','CONCEPT')")
        elif entity_type is not None:
            where.append("entity_type=%s")
            params.append(entity_type)
        if enrollment_kinds is not None:
            where.append("enrollment_kind=ANY(%s::text[])")
            params.append(enrollment_kinds)
        if keyword is not None:
            like_pat = f"%{keyword}%"
            where.append(
                """(
                    entity_id ILIKE %s
                    OR COALESCE(source_symbol, '') ILIKE %s
                    OR EXISTS (
                        SELECT 1 FROM stock.source_baostock_stock_basic sb
                        WHERE sb.source_symbol = formal_research_observations.source_symbol
                          AND sb.code_name ILIKE %s
                    )
                    OR EXISTS (
                        SELECT 1 FROM stock.tdx_sector_catalog sc
                        WHERE sc.board_kind = formal_research_observations.entity_type
                          AND sc.board_native_id = formal_research_observations.entity_id
                          AND sc.board_name ILIKE %s
                    )
                )"""
            )
            params.extend([like_pat, like_pat, like_pat, like_pat])

        where_sql = " AND ".join(where)
        cursor.execute(
            f"SELECT count(*) FROM stock.formal_research_observations WHERE {where_sql}",
            tuple(params),
        )
        total = int(cursor.fetchone()[0] or 0)
        obs_order = (
            "COALESCE(cs.rps20, sn.rs5_pct) DESC NULLS LAST, sn.rs20_pct DESC NULLS LAST, p.priority_rank ASC NULLS LAST, o.t0_session DESC, o.rule_id, o.entity_type, o.entity_id"
            if sort_by == "strength"
            else "o.t0_session DESC, o.rule_id, o.entity_type, o.entity_id, o.observation_sub_key"
        )
        aliased_where = (
            where_sql.replace("formal_research_observations.", "o.")
            .replace("t0_session", "o.t0_session")
            .replace("rule_id", "o.rule_id")
            .replace("time_lane", "o.time_lane")
            .replace("episode_id", "o.episode_id")
            .replace("entity_type", "o.entity_type")
            .replace("entity_id", "o.entity_id")
            .replace("enrollment_kind", "o.enrollment_kind")
            .replace("COALESCE(source_symbol,", "COALESCE(o.source_symbol,")
            .replace("o.o.", "o.")
        )
        cursor.execute(
            f"""SELECT o.id, o.t0_session, o.time_lane, o.rule_id, o.entity_type, o.entity_id, o.observation_sub_key,
                       o.source_symbol, o.enrollment_kind, o.parent_observation_id, o.episode_id,
                       o.event_id, o.linked_anchor_id, o.t0_p0_numerator, o.t0_p0_denominator,
                       o.t0_qfq_coordinate_id, o.t0_industry_id, o.t0_board_type, o.t0_is_st,
                       o.t0_safety_gate_passed, o.source_available_at, o.first_captured_at, o.reason_codes,
                       o.t0_p0_quality, o.t0_qfq_coordinate_quality, o.t0_rps20_quality,
                       o.t0_pos60_quality, o.t0_amt20_quality, o.t0_industry_quality,
                       o.t0_safety_gate_quality, o.t0_identity_quality, o.t0_board_quality,
                       o.t0_is_st_quality, o.t0_failure_level_numerator,
                       o.t0_failure_level_denominator, o.t0_failure_level_coordinate,
                       o.t0_failure_level_quality,
                       cs.rps20, cs.rps5, p.priority_rank, sn.rs5_pct, sn.rs20_pct
                FROM stock.formal_research_observations o
                LEFT JOIN stock.source_cross_section_day_facts cs
                  ON o.entity_type = 'STOCK'
                 AND cs.source_symbol = o.source_symbol
                 AND cs.target_session = o.t0_session
                LEFT JOIN stock.stock_priority_day_facts p
                  ON o.entity_type = 'STOCK'
                 AND p.source_symbol = o.source_symbol
                 AND p.target_session = o.t0_session
                LEFT JOIN stock.r03_sector_native_day_facts sn
                  ON o.entity_type IN ('INDUSTRY', 'CONCEPT')
                 AND sn.board_kind = o.entity_type
                 AND sn.board_id = o.entity_id
                 AND sn.trade_date = o.t0_session
                WHERE {aliased_where}
                ORDER BY {obs_order}
                LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        raw_rows = cursor.fetchall()
        stock_symbols = sorted(
            {str(r[7]) for r in raw_rows if r[4] == "STOCK" and r[7]}
        )
        stock_name_map: dict[str, str] = {}
        if stock_symbols:
            cursor.execute(
                """SELECT DISTINCT ON (source_symbol) source_symbol, code_name
                   FROM stock.source_baostock_stock_basic
                   WHERE source_symbol = ANY(%s::text[])
                   ORDER BY source_symbol, id DESC""",
                (stock_symbols,),
            )
            stock_name_map = {
                str(sym): str(name) for sym, name in cursor.fetchall() if sym and name
            }
        items = [
            {
                "observation_id": int(r[0]),
                "t0_session": r[1].isoformat() if isinstance(r[1], date) else str(r[1]),
                "time_lane": r[2],
                "rule_id": r[3],
                "entity_type": r[4],
                "entity_id": r[5],
                "observation_sub_key": r[6],
                "source_symbol": r[7],
                "stock_name": stock_name_map.get(str(r[7])) if r[7] else None,
                "enrollment_kind": r[8],
                "parent_observation_id": int(r[9]) if r[9] is not None else None,
                "episode_id": r[10],
                "event_id": r[11],
                "linked_anchor_id": r[12],
                "t0_p0": (
                    {"numerator": str(r[13]), "denominator": str(r[14])}
                    if r[13] is not None and r[14] is not None
                    else None
                ),
                "t0_qfq_coordinate_id": r[15],
                "t0_industry_id": r[16],
                "t0_board_type": r[17],
                "t0_is_st": r[18],
                "t0_safety_gate_passed": r[19],
                "source_available_at": r[20].isoformat() if r[20] else None,
                "first_captured_at": r[21].isoformat() if r[21] else None,
                "reason_codes": list(r[22] or ()),
                "quality": {
                    "p0": r[23],
                    "qfq_coordinate": r[24],
                    "rps20": r[25],
                    "pos60": r[26],
                    "amount20": r[27],
                    "industry": r[28],
                    "safety_gate": r[29],
                    "identity": r[30],
                    "board": r[31],
                    "is_st": r[32],
                    "failure_level": r[36],
                },
                "t0_failure_level": (
                    {
                        "numerator": str(r[33]),
                        "denominator": str(r[34]),
                        "coordinate": r[35],
                        "quality": r[36],
                    }
                    if r[33] is not None and r[34] is not None
                    else None
                ),
                "rps20": float(r[37]) if r[37] is not None else None,
                "rps5": float(r[38]) if r[38] is not None else None,
                "priority_rank": int(r[39]) if r[39] is not None else None,
                "rs5_pct": float(r[40]) if r[40] is not None else None,
                "rs20_pct": float(r[41]) if r[41] is not None else None,
            }
            for r in raw_rows
        ]
    return {
        "status": output_status,
        "reason_code": output_reason,
        "t0_session": t0_session.isoformat() if t0_session is not None else None,
        "episode_id": episode_id,
        "incomplete_scopes": incomplete_scopes,
        "total": total,
        "facets": facets,
        "items": items,
        "page": {
            "offset": offset,
            "limit": limit,
            "next_offset": offset + limit if offset + limit < total else None,
        },
    }
