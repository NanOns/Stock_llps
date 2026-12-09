"""正式研究观察的结构首事件事实 PG 读取与单键写入。"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Sequence

from stock_a.storage.postgres.source_raw import _transaction


_OBSERVATION_KINDS = (
    "ENTRY",
    "DAILY_LANDMARK",
    "REENTRY",
    "FIRST_OBSERVED_LEFT_CENSORED",
)


def _mapping_rows(cursor: Any) -> list[dict[str, Any]]:
    columns = [str(item[0]) for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def read_formal_structure_inputs(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    observation_sessions: Sequence[date],
    calendar_id: str,
    rule_identity: str,
) -> dict[str, Any]:
    """一次一致只读快照读取指定 T0 观察及其精确 episode/anchor/Radar 证据。"""
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT id, t0_session, time_lane, rule_id, entity_type, entity_id,
                      observation_sub_key, source_symbol, enrollment_kind,
                      episode_id, event_id, linked_anchor_id,
                      t0_p0_numerator, t0_p0_denominator, t0_qfq_coordinate_id,
                      t0_p0_quality, t0_failure_level_numerator,
                      t0_failure_level_denominator, t0_failure_level_coordinate,
                      t0_failure_level_quality
               FROM stock.formal_research_observations
               WHERE t0_session=%s AND enrollment_kind=ANY(%s::text[])
               ORDER BY id""",
            (t0_session, list(_OBSERVATION_KINDS)),
        )
        observations = _mapping_rows(cursor)
        if not observations:
            return {
                "observations": [],
                "episodes": [],
                "d2_states": [],
                "anchors": [],
                "anchor_states": [],
                "radar_events": [],
                "d2_day_completion": {},
            }

        d2_day_completion: dict[date, dict[str, Any]] = {}
        if any(
            row["entity_type"] == "STOCK"
            and (
                row["episode_id"] is not None
                or row["event_id"] is not None
                or row["linked_anchor_id"] is not None
            )
            for row in observations
        ):
            from stock_a.storage.postgres.data_jobs import (
                check_d2_lifecycle_day_completion_in_cursor,
            )

            for session in observation_sessions:
                d2_day_completion[session] = (
                    check_d2_lifecycle_day_completion_in_cursor(
                        cursor,
                        target_session=session,
                        calendar_id=calendar_id,
                        rule_identity=rule_identity,
                    )
                )

        episode_ids = sorted(
            {str(row["episode_id"]) for row in observations if row["episode_id"]}
        )
        event_ids = sorted(
            {str(row["event_id"]) for row in observations if row["event_id"]}
        )
        entity_values = sorted(
            {
                str(value)
                for row in observations
                for value in (row["entity_id"], row["source_symbol"])
                if value
            }
        )
        anchor_ids = sorted(
            {
                str(row["linked_anchor_id"])
                for row in observations
                if row["linked_anchor_id"]
            }
        )
        source_symbols = sorted(
            {str(row["source_symbol"]) for row in observations if row["source_symbol"]}
        )

        episodes: list[dict[str, Any]] = []
        candidate_episode_ids: list[str] = []
        d2_states: list[dict[str, Any]] = []
        if episode_ids or event_ids:
            cursor.execute(
                """SELECT episode_id, entity_type, entity_id, calendar_id,
                          rule_identity, scenario, kind, birth_session, event_id,
                          failure_level_numerator, failure_level_denominator,
                          failure_coordinate, effective_from_session, linked_anchor_id
                   FROM stock.d2_episodes
                   WHERE episode_id=ANY(%s::text[])
                      OR (event_id=ANY(%s::text[]) AND entity_id=ANY(%s::text[]))
                   ORDER BY episode_id""",
                (episode_ids, event_ids, entity_values),
            )
            episodes = _mapping_rows(cursor)
            candidate_episode_ids = sorted(
                {str(row["episode_id"]) for row in episodes if row["episode_id"]}
            )
            if candidate_episode_ids and observation_sessions:
                cursor.execute(
                    """SELECT s.session_date, s.entity_type, s.entity_id,
                              s.calendar_id, s.rule_identity, s.episode_id,
                              s.event_id, s.scenario, s.kind, s.coordinate_id,
                              s.display_maturity, s.effective_eligibility_value,
                              s.effective_eligibility_quality, s.validity_value,
                              s.validity_quality, s.health_value, s.health_quality,
                              s.tracking, s.exit_ordinal, s.exit_reason, s.transitions
                       FROM stock.d2_episode_day_states s
                       WHERE s.session_date=ANY(%s::date[])
                         AND s.episode_id=ANY(%s::text[])
                       ORDER BY s.session_date, s.episode_id""",
                    (list(observation_sessions), candidate_episode_ids),
                )
                d2_states = _mapping_rows(cursor)

        anchors: list[dict[str, Any]] = []
        anchor_states: list[dict[str, Any]] = []
        if anchor_ids:
            cursor.execute(
                """SELECT anchor_uid, source_symbol, structure_type, relation,
                          created_session, available_from_session, test_from_session,
                          coordinate_id, lower_numerator, lower_denominator,
                          upper_numerator, upper_denominator, source_event_id, source_ref
                   FROM stock.source_d1_anchors
                   WHERE anchor_uid=ANY(%s::text[])
                   ORDER BY anchor_uid""",
                (anchor_ids,),
            )
            anchors = _mapping_rows(cursor)
            if observation_sessions:
                cursor.execute(
                    """SELECT anchor_uid, target_session, source_symbol,
                              structure_type, observation_status, state, quality,
                              acceptance, freshness, is_active, comparability_status,
                              reason
                       FROM stock.source_d1_anchor_day_observations
                       WHERE anchor_uid=ANY(%s::text[])
                         AND target_session=ANY(%s::date[])
                       ORDER BY anchor_uid, target_session""",
                    (anchor_ids, list(observation_sessions)),
                )
                anchor_states = _mapping_rows(cursor)

        radar_events: list[dict[str, Any]] = []
        if source_symbols and observation_sessions and candidate_episode_ids:
            cursor.execute(
                """SELECT target_session, source_symbol, episode_id, event_type
                   FROM stock.stock_radar_day_events
                   WHERE target_session=ANY(%s::date[])
                     AND source_symbol=ANY(%s::text[])
                     AND episode_id=ANY(%s::text[])
                   ORDER BY target_session, source_symbol, episode_id, event_type""",
                (list(observation_sessions), source_symbols, candidate_episode_ids),
            )
            radar_events = _mapping_rows(cursor)

    return {
        "observations": observations,
        "episodes": episodes,
        "d2_states": d2_states,
        "anchors": anchors,
        "anchor_states": anchor_states,
        "radar_events": radar_events,
        "d2_day_completion": d2_day_completion,
    }


def read_formal_rotation_inputs(
    config: Mapping[str, Any],
    *,
    rotation_episode_ids: Sequence[int],
    observation_sessions: Sequence[date],
) -> dict[str, list[dict[str, Any]]]:
    """只读读取正式Rotation原数字身份及其T0/后继逐日状态。"""
    if not rotation_episode_ids:
        return {"episodes": [], "states": []}
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT id, episode_key, board_kind, board_id, t0_session,
                      parent_episode_id, frozen_member_count, s0_count, u0_count,
                      h0_count, s0_known, u0_known, h0_known, left_censored, recorded_at
               FROM stock.r03_sector_rotation_episodes
               WHERE id=ANY(%s::bigint[])
               ORDER BY id""",
            (list(rotation_episode_ids),),
        )
        episodes = _mapping_rows(cursor)
        if not episodes or not observation_sessions:
            return {"episodes": episodes, "states": []}
        cursor.execute(
            """SELECT episode_id, trade_date, rotation_state, last_known_state,
                      stale, market_age, eval_age, accepted_once, reason_code
               FROM stock.r03_sector_rotation_day_states
               WHERE episode_id=ANY(%s::bigint[])
                 AND trade_date=ANY(%s::date[])
               ORDER BY episode_id, trade_date""",
            (list(rotation_episode_ids), list(observation_sessions)),
        )
        states = _mapping_rows(cursor)
    return {"episodes": episodes, "states": states}


def persist_formal_structure_first_events(
    config: Mapping[str, Any],
    *,
    rows: Sequence[tuple[Any, ...]],
    t0_session: date,
    research_cutoff: date,
    official_sessions: Sequence[date],
    calendar_revision: str,
    horizons: Sequence[int],
    expected_observation_ids: set[int],
    delete_keys: Sequence[tuple[int, int]] = (),
) -> dict[str, int]:
    """按原观察与期限唯一键原子替换派生结果，保留既有稳定行身份。"""
    with _transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        deleted = 0
        if delete_keys:
            cursor.executemany(
                """DELETE FROM stock.formal_structure_first_events
                   WHERE observation_id=%s AND horizon=%s""",
                delete_keys,
            )
            deleted = cursor.rowcount
        if rows:
            cursor.executemany(
                """INSERT INTO stock.formal_structure_first_events (
                   observation_id, t0_session, entity_id, episode_id, horizon,
                   first_exit_type, first_exit_session, first_exit_quality,
                   known_upper_bound_session, known_upper_bound_type,
                   first_structure_event_type, first_structure_event_session,
                   any_events, reason_codes
               ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (observation_id, horizon) DO UPDATE SET
                   t0_session=EXCLUDED.t0_session,
                   entity_id=EXCLUDED.entity_id,
                   episode_id=EXCLUDED.episode_id,
                   first_exit_type=EXCLUDED.first_exit_type,
                   first_exit_session=EXCLUDED.first_exit_session,
                   first_exit_quality=EXCLUDED.first_exit_quality,
                   known_upper_bound_session=EXCLUDED.known_upper_bound_session,
                   known_upper_bound_type=EXCLUDED.known_upper_bound_type,
                   first_structure_event_type=EXCLUDED.first_structure_event_type,
                   first_structure_event_session=EXCLUDED.first_structure_event_session,
                   any_events=EXCLUDED.any_events,
                   reason_codes=EXCLUDED.reason_codes,
                   updated_at=clock_timestamp()""",
                rows,
            )
        from stock_a.storage.postgres import completeness_ledger

        from stock_a.storage.postgres.formal_cohort import (
            _formal_cohort_output_status_in_cursor,
        )

        cohort_status, _ = _formal_cohort_output_status_in_cursor(
            cursor, target_session=t0_session
        )
        cursor.execute(
            """SELECT id FROM stock.formal_research_observations
               WHERE t0_session=%s AND enrollment_kind=ANY(%s::text[])""",
            (t0_session, list(_OBSERVATION_KINDS)),
        )
        actual_ids = {row[0] for row in cursor.fetchall()}
        calendar = tuple(official_sessions)
        t0_index = calendar.index(t0_session)
        endpoints = {
            h: calendar[t0_index + h]
            for h in horizons
            if t0_index + h < len(calendar)
            and calendar[t0_index + h] <= research_cutoff
        }
        cursor.execute(
            """SELECT observation_id,horizon,first_exit_quality,first_exit_session,
                      known_upper_bound_session,first_structure_event_session
               FROM stock.formal_structure_first_events WHERE t0_session=%s AND horizon=ANY(%s::smallint[])""",
            (t0_session, list(endpoints)),
        )
        by_horizon = {}
        for oid, h, quality, *event_days in cursor.fetchall():
            if quality != "NOT_DUE" and all(
                day is None or t0_session < day <= endpoints[h] for day in event_days
            ):
                by_horizon.setdefault(h, set()).add(oid)
        completed = [
            h
            for h in endpoints
            if cohort_status == "AVAILABLE"
            and actual_ids == expected_observation_ids
            and by_horizon.get(h, set()) == expected_observation_ids
        ]
        due, holes, _ = completeness_ledger.compute_verified_due_cutoff_for_horizons(
            t0_session=t0_session,
            research_cutoff=research_cutoff,
            official_sessions=calendar,
            applicable_horizons=horizons,
            completed_horizons=completed,
        )
        completeness_ledger.upsert_module_session_completeness_in_cursor(
            cursor,
            module_code="FORMAL_STRUCTURE_EVENTS",
            target_session=t0_session,
            completeness_status="INCOMPLETE"
            if holes
            else "NOT_DUE"
            if due is None
            else "COMPLETE",
            row_count=sum(len(keys) for keys in by_horizon.values()),
            expected_row_count=len(expected_observation_ids) * len(endpoints),
            due_cutoff_session=due,
            calendar_revision=calendar_revision,
            verified_research_cutoff=research_cutoff,
            invalidated_reason="STRUCTURE_DUE_KEYS_UNVERIFIED" if holes else None,
        )
    return {"upserted_rows": len(rows), "deleted_rows": deleted}


def read_formal_structure_complete_rows(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    due_horizons: Sequence[int],
    research_cutoff: date,
    required_due_endpoint: date,
    calendar_revision: str,
    observation_id: int | None = None,
) -> dict[str, Any]:
    """在单个只读快照内按T0观察×已到期期限键核对完成状态和结果。"""
    from stock_a.storage.postgres.formal_cohort import (
        _formal_cohort_output_status_in_cursor,
    )

    observation_kinds = (
        "ENTRY",
        "DAILY_LANDMARK",
        "REENTRY",
        "FIRST_OBSERVED_LEFT_CENSORED",
    )
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        ledger = get_module_session_read_state_in_cursor(
            cursor,
            module_code="FORMAL_STRUCTURE_EVENTS",
            target_session=t0_session,
            legacy_readback=True,
        )
        record = ledger["record"]
        if (
            ledger["blocked"]
            or record is not None
            and (
                record["calendar_revision"] != calendar_revision
                or not (
                    type(record["due_cutoff_session"]) is date
                    and type(record["verified_research_cutoff"]) is date
                    and required_due_endpoint
                    <= record["due_cutoff_session"]
                    <= record["verified_research_cutoff"]
                    <= research_cutoff
                )
            )
        ):
            return {
                "status": ledger["status"] if ledger["blocked"] else "INCOMPLETE",
                "reason_code": "FORMAL_STRUCTURE_LEDGER_SCOPE_UNAVAILABLE",
                "expected_rows": None,
                "items": [],
            }
        cohort_status, cohort_reason = _formal_cohort_output_status_in_cursor(
            cursor,
            target_session=t0_session,
        )
        if cohort_status != "AVAILABLE":
            return {
                "status": cohort_status,
                "reason_code": cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE",
                "expected_rows": 0,
                "items": [],
            }

        cursor.execute(
            """SELECT id FROM stock.formal_research_observations
               WHERE t0_session=%s AND enrollment_kind=ANY(%s::text[])
               ORDER BY id""",
            (t0_session, list(observation_kinds)),
        )
        observation_ids = {int(row[0]) for row in cursor.fetchall()}
        expected_keys = {
            (obs_id, int(horizon))
            for obs_id in observation_ids
            for horizon in due_horizons
        }

        cursor.execute(
            """SELECT observation_id, entity_id, episode_id, horizon,
                      first_exit_type, first_exit_session, first_exit_quality,
                      known_upper_bound_session, known_upper_bound_type,
                      first_structure_event_type, first_structure_event_session,
                      any_events, reason_codes
               FROM stock.formal_structure_first_events
               WHERE t0_session=%s AND horizon=ANY(%s::smallint[])
               ORDER BY observation_id,horizon""",
            (t0_session, list(due_horizons)),
        )
        all_rows = _mapping_rows(cursor)
        actual_keys = {
            (int(row["observation_id"]), int(row["horizon"])) for row in all_rows
        }
        due_key_marked_not_due = any(
            int(row["horizon"]) in due_horizons
            and row["first_exit_quality"] == "NOT_DUE"
            for row in all_rows
        )

        cursor.execute(
            """SELECT count(*)::bigint
               FROM stock.formal_structure_first_events
               WHERE t0_session=%s""",
            (t0_session,),
        )
        total_stored_count = int(cursor.fetchone()[0] or 0)

        cursor.execute(
            """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at,
                      p.calendar_revision
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s
                 AND p.business_table='stock.formal_structure_first_events'
                 AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                          AND p.expected_rows IS NULL)
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (t0_session,),
        )
        progress = cursor.fetchone()
        expected_count = len(expected_keys)
        if progress is None and record is None:
            return {
                "status": "NOT_COMPUTED",
                "reason_code": "FORMAL_STRUCTURE_EVENTS_PROGRESS_NOT_COMPUTED",
                "expected_rows": expected_count,
                "items": [],
            }
        if (
            actual_keys != expected_keys
            or due_key_marked_not_due
            or (
                record is None
                and (
                    progress[0] not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                    or None in progress[1:4]
                    or int(progress[1]) != int(progress[2])
                    or int(progress[1]) != total_stored_count
                    or int(progress[1]) < expected_count
                    or progress[4] != calendar_revision
                )
            )
        ):
            return {
                "status": "INCOMPLETE",
                "reason_code": "FORMAL_STRUCTURE_EVENTS_KEYSET_OR_PROGRESS_INCOMPLETE",
                "expected_rows": expected_count,
                "items": [],
            }

        selected_rows = [
            row
            for row in all_rows
            if observation_id is None or int(row["observation_id"]) == observation_id
        ]
    return {
        "status": "AVAILABLE",
        "reason_code": None,
        "expected_rows": expected_count,
        "items": selected_rows,
    }


def read_formal_structure_first_event_rows(
    config: Mapping[str, Any], *, t0_session: date, observation_id: int | None
) -> list[dict[str, Any]]:
    """只读读取指定 T0 的结构首事件结果。"""
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT observation_id, entity_id, episode_id, horizon,
                      first_exit_type, first_exit_session, first_exit_quality,
                      known_upper_bound_session, known_upper_bound_type,
                      first_structure_event_type, first_structure_event_session,
                      any_events, reason_codes
               FROM stock.formal_structure_first_events
               WHERE t0_session=%s
                 AND (%s::bigint IS NULL OR observation_id=%s)
               ORDER BY observation_id, horizon""",
            (t0_session, observation_id, observation_id),
        )
        return _mapping_rows(cursor)
