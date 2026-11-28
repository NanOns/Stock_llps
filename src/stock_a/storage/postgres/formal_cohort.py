"""13 类正式 Cohort 评价、事件子行、T0 冻结观察登记的 PG 存储与读取（ALG-34 / §11.8）。"""

from __future__ import annotations

from datetime import date
from fractions import Fraction
from statistics import median
from typing import Any, Mapping, Sequence

from stock_a.storage.postgres.source_raw import _transaction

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


def _formal_cohort_output_status_in_cursor(
    cursor: Any, *, target_session: date, rule_id: str | None = None
) -> tuple[str, str | None]:
    """按规则切片进度及实际行数区分未计算、完整空与缺行。"""
    rules = (rule_id,) if rule_id is not None else ALL_FORMAL_COHORT_RULES
    if any(item not in ALL_FORMAL_COHORT_RULES for item in rules):
        return "NOT_COMPUTED", "FORMAL_COHORT_RULE_UNKNOWN"
    cursor.execute(
        """SELECT DISTINCT ON (p.stage_code,p.business_table)
                  p.stage_code,p.business_table,p.status,p.expected_rows,
                  p.verified_rows,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table=ANY(%s::text[])
             AND p.stage_code LIKE 'FORMAL_COHORT:%'
             AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                      AND p.expected_rows IS NULL)
           ORDER BY p.stage_code,p.business_table,
                    COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
        (target_session, list(_FORMAL_COHORT_PROGRESS_TABLES)),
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
        if not isinstance(stage_code, str) or not stage_code.startswith(
            "FORMAL_COHORT:"
        ):
            continue
        selected_rule = stage_code.removeprefix("FORMAL_COHORT:")
        if selected_rule in rules:
            progress_by_rule_table[(selected_rule, str(table))] = (
                status,
                expected,
                verified,
                completed_at,
            )
    if not progress_by_rule_table:
        return "NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED"
    expected_progress_keys = {
        (selected_rule, table)
        for selected_rule in rules
        for table in _FORMAL_COHORT_PROGRESS_TABLES
    }
    if set(progress_by_rule_table) != expected_progress_keys:
        return "INCOMPLETE", "FORMAL_COHORT_PROGRESS_MISSING"
    for selected_rule in rules:
        for table in _FORMAL_COHORT_PROGRESS_TABLES:
            status, expected, verified, completed_at = progress_by_rule_table[
                (selected_rule, table)
            ]
            if (
                status not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                or expected is None
                or verified is None
                or completed_at is None
                or int(expected) != int(verified)
            ):
                return "INCOMPLETE", "FORMAL_COHORT_PROGRESS_NOT_COMPLETE"
            if table == "stock.formal_cohort_evaluations":
                cursor.execute(
                    """SELECT count(*) FROM stock.formal_cohort_evaluations
                       WHERE target_session=%s AND rule_id=%s""",
                    (target_session, selected_rule),
                )
            elif table == "stock.formal_cohort_event_subrows":
                cursor.execute(
                    """SELECT count(*) FROM stock.formal_cohort_event_subrows
                       WHERE target_session=%s AND rule_id=%s""",
                    (target_session, selected_rule),
                )
            else:
                cursor.execute(
                    """SELECT count(*) FROM stock.formal_research_observations
                       WHERE t0_session=%s AND rule_id=%s""",
                    (target_session, selected_rule),
                )
            actual = int(cursor.fetchone()[0] or 0)
            if actual != int(expected):
                return "INCOMPLETE", "FORMAL_COHORT_FACT_COUNT_MISMATCH"
    return "AVAILABLE", None


def persist_formal_cohort_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    evaluations: Sequence[tuple[Any, ...]],
    subrows_by_eval_key: Mapping[tuple[str, str, str], Sequence[tuple[Any, ...]]],
    observations: Sequence[tuple[Any, ...]],
    time_lane: str = "H",
    selected_rules: Sequence[str] | None = None,
) -> dict[str, Any]:
    """按短业务键幂等替换指定规则，复用评价和T0观察的稳定ID。"""
    supplied_rules = (
        tuple(selected_rules)
        if selected_rules is not None
        else tuple(row[1] for row in evaluations)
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
    with _transaction(config, write=True, statement_timeout_ms=30000) as (
        _,
        cursor,
        _,
    ):
        changed_rules: set[str] = set()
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
        compare_eval_fields = (4, 5, 6, 7, 8, 9, 10, 12)
        for key in set(old_eval_by_key) | set(incoming_eval_by_key):
            old_row = old_eval_by_key.get(key)
            new_row = incoming_eval_by_key.get(key)
            if old_row is None or new_row is None:
                changed_rules.add(key[0])
                row = new_row if new_row is not None else old_row
                if row is not None and row[2] == "STOCK":
                    # D01分母由七条股票评价共同证明。缺/新增一条评价会改变
                    # 总体完整性，必须撤销旧共享篮子；普通状态或板块规则变化不触发。
                    basket_inputs_changed = True
                continue
            if any(old_row[index] != new_row[index] for index in compare_eval_fields):
                changed_rules.add(key[0])
                if old_row[2] == "STOCK" and any(
                    old_row[index] != new_row[index] for index in (4, 5, 7)
                ):
                    basket_inputs_changed = True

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
                basket_inputs_changed = True
        for key in set(old_obs_by_key) | set(incoming_obs_by_key):
            old_row = old_obs_by_key.get(key)
            new_row = incoming_obs_by_key.get(key)
            if old_row is None or new_row is None:
                obs_keys_that_changed.add(key)
                continue
            old_values = old_row[1:]
            if old_values != tuple(new_row):
                obs_keys_that_changed.add(key)
                changed_rules.add(key[0])

        changed_obs_ids = {
            int(old_obs_by_key[key][0])
            for key in obs_keys_that_changed
            if key in old_obs_by_key
        }
        descendant_ids: set[int] = set()
        affected_session_by_id: dict[int, date] = {}
        if changed_obs_ids:
            current_existing_ids = {
                int(old_obs_by_key[key][0])
                for key in incoming_obs_by_key
                if key in old_obs_by_key
            }
            cursor.execute(
                """WITH RECURSIVE affected(id,t0_session) AS (
                       SELECT o.id,o.t0_session
                       FROM stock.formal_research_observations o
                       WHERE o.id=ANY(%s::bigint[])
                       UNION
                       SELECT child.id,child.t0_session
                       FROM stock.formal_research_observations child
                       JOIN affected parent ON child.parent_observation_id=parent.id
                   )
                   SELECT id,t0_session FROM affected ORDER BY id""",
                (sorted(changed_obs_ids),),
            )
            affected_rows = cursor.fetchall()
            affected_session_by_id = {int(row[0]): row[1] for row in affected_rows}
            descendant_ids = (
                set(affected_session_by_id) - changed_obs_ids - current_existing_ids
            )
            if descendant_ids:
                cursor.execute(
                    "DELETE FROM stock.formal_research_observations WHERE id=ANY(%s::bigint[])",
                    (sorted(descendant_ids),),
                )
        eval_id_by_key: dict[tuple[str, str, str], int] = {}
        eval_placeholders = ", ".join(["%s"] * len(_EVAL_COLUMNS))
        eval_cols_sql = ", ".join(_EVAL_COLUMNS)
        eval_updates = ", ".join(
            f"{column}=EXCLUDED.{column}"
            for column in _EVAL_COLUMNS
            if column not in {"target_session", "rule_id", "entity_type", "entity_id"}
        )
        if evaluations:
            for row in evaluations:
                cursor.execute(
                    f"""INSERT INTO stock.formal_cohort_evaluations ({eval_cols_sql})
                        VALUES ({eval_placeholders})
                        ON CONFLICT (target_session,rule_id,entity_type,entity_id)
                        DO UPDATE SET {eval_updates},updated_at=clock_timestamp()
                        RETURNING id, rule_id, entity_type, entity_id""",
                    row,
                )
                eid, r_id, e_type, e_id = cursor.fetchone()
                eval_id_by_key[(r_id, e_type, e_id)] = int(eid)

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
                f"{column}=EXCLUDED.{column}"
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
            cursor.executemany(
                f"""INSERT INTO stock.formal_research_observations ({obs_cols_sql})
                    VALUES ({obs_placeholders})
                    ON CONFLICT (t0_session,time_lane,rule_id,entity_type,entity_id,observation_sub_key)
                    DO UPDATE SET {obs_updates},updated_at=clock_timestamp()""",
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

        # 仅撤销真实依赖当前T0修订的后继；重复同输入不会触碰已完成M5/结构结果。
        if basket_inputs_changed:
            cursor.execute(
                "DELETE FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
                (target_session,),
            )
            cursor.execute(
                "DELETE FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
                (target_session,),
            )

        if changed_rules:
            cursor.execute(
                """SELECT id FROM stock.formal_research_observations
                   WHERE t0_session=%s AND rule_id=ANY(%s::text[])""",
                (target_session, sorted(changed_rules)),
            )
            affected_m5_ids = {int(row[0]) for row in cursor.fetchall()}
            if affected_m5_ids:
                cursor.execute(
                    "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                    (sorted(affected_m5_ids),),
                )
                cursor.execute(
                    "DELETE FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
                    (sorted(affected_m5_ids),),
                )

        affected_ids = set(changed_obs_ids) | set(descendant_ids)
        if affected_ids:
            ids = sorted(affected_ids)
            cursor.execute(
                "DELETE FROM stock.formal_forward_benchmarks WHERE target_key=ANY(%s::text[])",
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
                "DELETE FROM stock.formal_m5_matched_controls WHERE observation_id=ANY(%s::bigint[])",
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

    return {
        "target_session": target_session.isoformat(),
        "time_lane": time_lane,
        "deleted_evaluations": deleted_evals,
        "inserted_evaluations": len(eval_id_by_key),
        "inserted_subrows": subrow_count,
        "inserted_observations": obs_count,
        "status": "PERSISTED",
    }


def read_formal_cohort_summary(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rule_id: str | None = None,
    entity_type: str | None = None,
) -> dict[str, Any]:
    """只读查询 13 类正式 Cohort 评价汇总（区分 MATCH/NO_MATCH/UNKNOWN 及隔离未映射分母）。"""
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        output_status, output_reason = _formal_cohort_output_status_in_cursor(
            cursor, target_session=target_session, rule_id=rule_id
        )
        if output_status == "NOT_COMPUTED":
            return {
                "status": output_status,
                "reason_code": output_reason,
                "target_session": target_session.isoformat(),
                "rules": [],
            }
        where = ["target_session=%s"]
        params: list[Any] = [target_session]
        if rule_id is not None:
            where.append("rule_id=%s")
            params.append(rule_id)
        if entity_type is not None:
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
            "target_session": target_session.isoformat(),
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
        if entity_type is not None:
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
    t0_session: date,
    rule_id: str | None = None,
    time_lane: str | None = None,
    entity_id: str | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """只读查询冻结 T0 观察与登记明细（含父子重入、左截断、暂停、退出与冻结特征）。"""
    if offset < 0 or not 1 <= limit <= 100:
        raise ValueError("正式观察分页参数无效")
    if time_lane is not None and time_lane not in {"H", "L", "LATE"}:
        raise ValueError("正式观察time_lane必须为H/L/LATE")
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        output_status, output_reason = _formal_cohort_output_status_in_cursor(
            cursor, target_session=t0_session, rule_id=rule_id
        )
        if output_status == "NOT_COMPUTED":
            return {
                "status": output_status,
                "reason_code": output_reason,
                "t0_session": t0_session.isoformat(),
                "total": 0,
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
            }
        where = ["t0_session=%s"]
        params: list[Any] = [t0_session]
        if rule_id is not None:
            where.append("rule_id=%s")
            params.append(rule_id)
        if time_lane is not None:
            where.append("time_lane=%s")
            params.append(time_lane)
        if entity_id is not None:
            where.append("entity_id=%s")
            params.append(entity_id)
        where_sql = " AND ".join(where)
        cursor.execute(
            f"SELECT count(*) FROM stock.formal_research_observations WHERE {where_sql}",
            tuple(params),
        )
        total = int(cursor.fetchone()[0] or 0)
        cursor.execute(
            f"""SELECT id, time_lane, rule_id, entity_type, entity_id, observation_sub_key,
                       source_symbol, enrollment_kind, parent_observation_id, episode_id,
                       event_id, linked_anchor_id, t0_p0_numerator, t0_p0_denominator,
                       t0_qfq_coordinate_id, t0_industry_id, t0_board_type, t0_is_st,
                       t0_safety_gate_passed, source_available_at, first_captured_at, reason_codes,
                       t0_p0_quality,t0_qfq_coordinate_quality,t0_rps20_quality,
                       t0_pos60_quality,t0_amt20_quality,t0_industry_quality,
                       t0_safety_gate_quality,t0_identity_quality,t0_board_quality,
                       t0_is_st_quality,t0_failure_level_numerator,
                       t0_failure_level_denominator,t0_failure_level_coordinate,
                       t0_failure_level_quality
                FROM stock.formal_research_observations
                WHERE {where_sql}
                ORDER BY rule_id, entity_type, entity_id, observation_sub_key
                LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        items = [
            {
                "observation_id": int(r[0]),
                "t0_session": t0_session.isoformat(),
                "time_lane": r[1],
                "rule_id": r[2],
                "entity_type": r[3],
                "entity_id": r[4],
                "observation_sub_key": r[5],
                "source_symbol": r[6],
                "enrollment_kind": r[7],
                "parent_observation_id": int(r[8]) if r[8] is not None else None,
                "episode_id": r[9],
                "event_id": r[10],
                "linked_anchor_id": r[11],
                "t0_p0": (
                    {"numerator": str(r[12]), "denominator": str(r[13])}
                    if r[12] is not None and r[13] is not None
                    else None
                ),
                "t0_qfq_coordinate_id": r[14],
                "t0_industry_id": r[15],
                "t0_board_type": r[16],
                "t0_is_st": r[17],
                "t0_safety_gate_passed": r[18],
                "source_available_at": r[19].isoformat() if r[19] else None,
                "first_captured_at": r[20].isoformat() if r[20] else None,
                "reason_codes": list(r[21] or ()),
                "quality": {
                    "p0": r[22],
                    "qfq_coordinate": r[23],
                    "rps20": r[24],
                    "pos60": r[25],
                    "amount20": r[26],
                    "industry": r[27],
                    "safety_gate": r[28],
                    "identity": r[29],
                    "board": r[30],
                    "is_st": r[31],
                    "failure_level": r[35],
                },
                "t0_failure_level": (
                    {
                        "numerator": str(r[32]),
                        "denominator": str(r[33]),
                        "coordinate": r[34],
                        "quality": r[35],
                    }
                    if r[32] is not None and r[33] is not None
                    else None
                ),
            }
            for r in cursor.fetchall()
        ]
    return {
        "status": output_status,
        "reason_code": output_reason,
        "t0_session": t0_session.isoformat(),
        "total": total,
        "items": items,
        "page": {
            "offset": offset,
            "limit": limit,
            "next_offset": offset + limit if offset + limit < total else None,
        },
    }
