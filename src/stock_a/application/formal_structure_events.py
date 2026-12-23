"""原 T0 结构首事件生产、PG 持久化与截止内只读查询（E01 / §11.9）。"""

from __future__ import annotations

from datetime import date
from fractions import Fraction
from typing import Any, Mapping, Sequence

from stock_a.domain.formal_structure_events import evaluate_structure_first_events
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.state import CONTRACT as D2_CONTRACT
from stock_a.research.state import Rules as D2Rules
from stock_a.storage.postgres.formal_structure_events import (
    persist_formal_structure_first_events,
    read_formal_structure_complete_rows,
    read_formal_structure_inputs,
    read_formal_rotation_inputs,
)

_HORIZONS = (1, 3, 5, 10, 20)
_EXIT_PRIORITY = ("INVALIDATED", "EXPIRED", "EXITED")
_EVENT_ORDER = (
    *_EXIT_PRIORITY,
    "UPGRADED",
    "WEAKENED",
    "REENTERED",
    "FIRST_ENROLLED",
    "RISK_WORSENED",
    "RISK_IMPROVED",
    "PULSE",
    "IN",
    "ACCEPTED",
    "EXPANDING",
    "REACCELERATING",
    "FAILED",
    "OUT",
)
_STRUCTURE_EVENTS = frozenset(_EVENT_ORDER)
_ELIGIBILITY_TRANSITIONS = frozenset(
    {"UPGRADED", "WEAKENED", "REENTERED", "FIRST_ENROLLED"}
)
_IGNORED_TRANSITIONS = frozenset(
    {
        "EVENT_APPLICATION_BLOCKED_EXIT_SESSION",
        "EXPIRY_PAUSED_UNKNOWN",
        "FIRST_OBSERVED",
        "FORMAL_EVENT_FORKED",
        "HYSTERESIS_HOLD",
        "IMPROVEMENT_RESET",
        "RULE_CHANGED",
        "STALE",
        "TERMINAL_PRESERVED",
        "UNCHANGED",
    }
)
_KNOWN_QUALITIES = frozenset({"OBSERVED", "NON_PIT"})
_STATE_QUALITIES = frozenset({"OBSERVED", "NOT_APPLICABLE"})
_STRUCTURE_RULES_REQUIRING_EPISODE = frozenset(
    {
        "STOCK_WARM",
        "STOCK_CONFIRMED",
        "STOCK_D0_LAUNCH_CONFIRM",
        "STOCK_D0_RECOVERY_TURN",
        "STOCK_D0_STRONG_PULLBACK",
        "STOCK_D0_TREND_CONTINUE",
        "ROTATION_ACCEPTED",
        "ROTATION_EXPANDING",
        "ROTATION_REACCELERATING",
    }
)
_ROTATION_RULES = frozenset(
    {"ROTATION_ACCEPTED", "ROTATION_EXPANDING", "ROTATION_REACCELERATING"}
)
_ROTATION_STATES = frozenset(
    {"PULSE", "IN", "ACCEPTED", "EXPANDING", "REACCELERATING", "FAILED", "OUT"}
)


def _value_fraction(value: Any) -> Fraction | None:
    if value is None:
        return None
    try:
        return Fraction(str(value))
    except (ValueError, ZeroDivisionError):
        return None


def _frozen_failure_line_status(
    observation: Mapping[str, Any], episode: Mapping[str, Any]
) -> str:
    quality = observation.get("t0_failure_level_quality")
    obs_num = observation.get("t0_failure_level_numerator")
    obs_den = observation.get("t0_failure_level_denominator")
    obs_coord = observation.get("t0_failure_level_coordinate")
    ep_num = episode.get("failure_level_numerator")
    ep_den = episode.get("failure_level_denominator")
    ep_coord = episode.get("failure_coordinate")
    if (
        episode.get("kind") == "CORE"
        and episode.get("event_id") is None
        and all(value is None for value in (ep_num, ep_den, ep_coord))
        and all(value is None for value in (obs_num, obs_den, obs_coord))
    ):
        return "MATCH"
    if quality == "UNKNOWN":
        return "UNKNOWN"
    if quality in _KNOWN_QUALITIES:
        if obs_num is None or obs_den is None or obs_coord is None:
            return "MISMATCH"
        if ep_num is None or ep_den is None or ep_coord is None:
            return "MISMATCH"
        obs_n = _value_fraction(obs_num)
        obs_d = _value_fraction(obs_den)
        ep_n = _value_fraction(ep_num)
        ep_d = _value_fraction(ep_den)
        if obs_n is None or obs_d is None or ep_n is None or ep_d is None:
            return "MISMATCH"
        if obs_d <= 0 or ep_d <= 0:
            return "MISMATCH"
        if obs_n / obs_d == ep_n / ep_d and str(obs_coord) == str(ep_coord):
            return "MATCH"
        return "MISMATCH"
    if quality == "NOT_APPLICABLE":
        if all(value is None for value in (obs_num, obs_den, obs_coord)) and all(
            value is None for value in (ep_num, ep_den, ep_coord)
        ):
            return "MATCH"
        return "MISMATCH"
    return "UNKNOWN"


def _entity_aliases(observation: Mapping[str, Any]) -> set[str]:
    aliases = {
        str(value)
        for value in (observation.get("entity_id"), observation.get("source_symbol"))
        if value
    }
    entity_id = observation.get("entity_id")
    if isinstance(entity_id, str) and ":" in entity_id:
        aliases.add(entity_id.split(":", 1)[1])
    return aliases


def _episode_matches_observation(
    observation: Mapping[str, Any], episode: Mapping[str, Any]
) -> bool:
    entity_type = observation.get("entity_type")
    expected_type = "STOCK" if entity_type == "STOCK" else "SECTOR"
    if episode.get("entity_type") != expected_type:
        return False
    if str(episode.get("entity_id")) not in _entity_aliases(observation):
        return False
    if episode.get("event_id") != observation.get("event_id"):
        return False
    if episode.get("linked_anchor_id") != observation.get("linked_anchor_id"):
        return False
    rule_id = observation.get("rule_id")
    if (
        rule_id in _STRUCTURE_RULES_REQUIRING_EPISODE - {"STOCK_WARM"}
        and episode.get("kind") != "FORMAL"
    ):
        return False
    if episode.get("kind") not in {"CORE", "FORMAL"}:
        return False
    return True


def _verified_episode_events(state: Mapping[str, Any]) -> list[str]:
    events: set[str] = set()
    if state.get("validity_quality") == "OBSERVED":
        if state.get("validity_value") == "INVALIDATED":
            events.add("INVALIDATED")
        if (
            state.get("display_maturity") == "EXPIRED"
            or state.get("exit_reason") == "EXPIRED"
        ):
            events.add("EXPIRED")
        if state.get("exit_reason") == "EXITED":
            events.add("EXITED")
    transitions = tuple(state.get("transitions") or ())
    if state.get("validity_quality") == "OBSERVED":
        events.update(str(value) for value in transitions if value in _EXIT_PRIORITY)
    if state.get("effective_eligibility_quality") in _STATE_QUALITIES:
        events.update(
            str(value) for value in transitions if value in _ELIGIBILITY_TRANSITIONS
        )
    return [event for event in _EVENT_ORDER if event in events]


def _verified_exit_events(state: Mapping[str, Any]) -> list[str]:
    if state.get("validity_quality") != "OBSERVED":
        return []
    events: set[str] = set()
    if state.get("validity_value") == "INVALIDATED":
        events.add("INVALIDATED")
    if (
        state.get("display_maturity") == "EXPIRED"
        or state.get("exit_reason") == "EXPIRED"
    ):
        events.add("EXPIRED")
    if state.get("exit_reason") == "EXITED":
        events.add("EXITED")
    events.update(
        str(value)
        for value in (state.get("transitions") or ())
        if value in _EXIT_PRIORITY
    )
    return [event for event in _EXIT_PRIORITY if event in events]


def _quality_reasons(
    observation: Mapping[str, Any],
    episode: Mapping[str, Any] | None,
    anchor: Mapping[str, Any] | None,
    *,
    calendar_id: str,
) -> list[str]:
    reasons: list[str] = []
    if episode is None:
        if (
            observation.get("episode_id") is not None
            or observation.get("event_id") is not None
            or str(observation.get("rule_id") or "")
            in _STRUCTURE_RULES_REQUIRING_EPISODE
        ):
            reasons.append("ORIGINAL_EPISODE_NOT_PROVEN")
    elif not _episode_matches_observation(observation, episode):
        reasons.append("ORIGINAL_EPISODE_EVENT_OR_ANCHOR_MISMATCH")
    elif episode.get("birth_session") > observation.get("t0_session"):
        reasons.append("ORIGINAL_EPISODE_NOT_BORN_BY_T0")
    if episode is not None and episode.get("calendar_id") != calendar_id:
        reasons.append("ORIGINAL_EPISODE_CALENDAR_MISMATCH")
    line_status = (
        _frozen_failure_line_status(observation, episode)
        if episode is not None
        else "UNKNOWN"
    )
    if line_status == "MISMATCH":
        reasons.append("ORIGINAL_EPISODE_FROZEN_LINE_MISMATCH")
    elif line_status == "UNKNOWN":
        reasons.append("T0_FAILURE_LINE_QUALITY_UNKNOWN")
    if observation.get("linked_anchor_id"):
        if anchor is None:
            reasons.append("LINKED_D1_ANCHOR_NOT_PROVEN")
        elif str(anchor.get("source_symbol")) != str(observation.get("source_symbol")):
            reasons.append("LINKED_D1_ANCHOR_ENTITY_MISMATCH")
        elif anchor.get("created_session") > observation.get(
            "t0_session"
        ) or anchor.get("available_from_session") > observation.get("t0_session"):
            reasons.append("LINKED_D1_ANCHOR_NOT_AVAILABLE_AT_T0")
        elif (
            anchor.get("source_event_id") is not None
            and anchor.get("source_event_id") != observation.get("event_id")
            and not (
                "'TREND_CONTINUE'" in str(observation.get("event_id") or "")
                and (
                    episode is None
                    or episode.get("linked_anchor_id")
                    == observation.get("linked_anchor_id")
                )
            )
        ):
            reasons.append("LINKED_D1_ANCHOR_SOURCE_EVENT_MISMATCH")
    return list(dict.fromkeys(reasons))


def _input_quality_ok(state: Mapping[str, Any]) -> bool:
    if state.get("validity_quality") != "OBSERVED":
        return False
    if state.get("effective_eligibility_quality") not in _STATE_QUALITIES:
        return False
    if state.get("validity_value") not in ("VALID", "INVALIDATED"):
        return False
    exit_reason = state.get("exit_reason")
    exit_ordinal = state.get("exit_ordinal")
    if exit_ordinal is not None and exit_reason not in _EXIT_PRIORITY:
        return False
    if exit_ordinal is None and exit_reason in _EXIT_PRIORITY:
        return False
    if state.get("validity_value") == "INVALIDATED" and (
        exit_ordinal is None or exit_reason != "INVALIDATED"
    ):
        return False
    if state.get("tracking") not in {"ACTIVE", "PAUSED", "FOLLOWUP", "CLOSED"}:
        return False
    if exit_ordinal is not None and state.get("tracking") not in {"FOLLOWUP", "CLOSED"}:
        return False
    transitions = tuple(state.get("transitions") or ())
    unknown_transitions = {
        str(value)
        for value in transitions
        if value not in _STRUCTURE_EVENTS and value not in _IGNORED_TRANSITIONS
    }
    return not unknown_transitions


def _anchor_state_events(state: Mapping[str, Any]) -> tuple[bool, list[str]]:
    if (
        state.get("quality") != "OBSERVED"
        or state.get("comparability_status") != "COMPARABLE"
        or state.get("observation_status") not in ("BIRTH_IDLE", "OBSERVED")
        or state.get("state") in (None, "UNKNOWN")
    ):
        return False, []
    events: list[str] = []
    if state.get("state") == "BROKEN":
        if state.get("is_active") is not False:
            return False, []
        events.append("INVALIDATED")
    elif state.get("state") == "EXPIRED":
        if state.get("is_active") is not False:
            return False, []
        events.append("EXPIRED")
    elif state.get("is_active") is False:
        return False, []
    return True, events


def _not_applicable_result() -> dict[str, Any]:
    return {
        "first_exit_type": None,
        "first_exit_session": None,
        "first_exit_quality": "NOT_APPLICABLE",
        "known_upper_bound_session": None,
        "known_upper_bound_type": None,
        "first_structure_event_type": None,
        "first_structure_event_session": None,
        "any_events": [],
        "reason_codes": ["RULE_HAS_NO_ORIGINAL_STRUCTURE_EPISODE"],
    }


def _rotation_episode_id(value: Any) -> int | None:
    text = str(value) if value is not None else ""
    if not text or not text.isascii() or not text.isdecimal():
        return None
    parsed = int(text)
    return parsed if parsed > 0 else None


def _rotation_observation_result(
    *,
    observation: Mapping[str, Any],
    t0_session: date,
    horizon_sessions: Sequence[date],
    episode: Mapping[str, Any] | None,
    state_rows: Mapping[tuple[int, date], Mapping[str, Any]],
) -> dict[str, Any]:
    """以实际R03 Rotation episode和逐日状态评估板块结构变化。"""
    reasons: list[str] = []
    raw_id = _rotation_episode_id(observation.get("episode_id"))
    if raw_id is None:
        reasons.append("R03_ROTATION_ORIGINAL_NUMERIC_EPISODE_ID_MISSING")
    if episode is None:
        reasons.append("R03_ROTATION_ORIGINAL_EPISODE_NOT_FOUND")
    elif (
        episode.get("board_kind") != observation.get("entity_type")
        or str(episode.get("board_id")) not in _entity_aliases(observation)
        or episode.get("t0_session") > t0_session
        or int(episode.get("id")) != raw_id
        or episode.get("episode_key") != observation.get("event_id")
    ):
        reasons.append("R03_ROTATION_ORIGINAL_EPISODE_IDENTITY_MISMATCH")
    if observation.get("linked_anchor_id") is not None:
        reasons.append("R03_ROTATION_UNEXPECTED_D1_ANCHOR")

    t0_state = state_rows.get((raw_id, t0_session)) if raw_id is not None else None
    previous_state: str | None = None
    if not reasons:
        if t0_state is None:
            reasons.append("R03_ROTATION_T0_STATE_NOT_COMPUTED")
        elif t0_state.get("rotation_state") not in _ROTATION_STATES or bool(
            t0_state.get("stale")
        ):
            reasons.append(
                str(t0_state.get("reason_code") or "R03_ROTATION_T0_STATE_UNKNOWN")
            )
        else:
            previous_state = str(t0_state["rotation_state"])
            expected_state = str(observation.get("rule_id", "")).removeprefix(
                "ROTATION_"
            )
            if previous_state != expected_state:
                reasons.append("R03_ROTATION_T0_RULE_STATE_MISMATCH")

    day_map: dict[date, dict[str, Any]] = {}
    for session in horizon_sessions:
        state = state_rows.get((raw_id, session)) if raw_id is not None else None
        if reasons:
            day_map[session] = {
                "status": "UNKNOWN",
                "reason": ";".join(reasons),
                "events": [],
            }
            continue
        if state is None:
            day_map[session] = {
                "status": "UNKNOWN",
                "reason": "R03_ROTATION_DAY_STATE_NOT_COMPUTED",
                "events": [],
            }
            previous_state = None
            continue
        current_state = state.get("rotation_state")
        if current_state not in _ROTATION_STATES or bool(state.get("stale")):
            day_map[session] = {
                "status": "UNKNOWN",
                "reason": str(
                    state.get("reason_code") or "R03_ROTATION_DAY_STATE_UNKNOWN"
                ),
                "events": [],
            }
            previous_state = None
            continue
        if previous_state is None:
            day_map[session] = {
                "status": "UNKNOWN",
                "reason": "R03_ROTATION_PRIOR_STATE_UNKNOWN",
                "events": [],
            }
            previous_state = str(current_state)
            continue
        events = [str(current_state)] if str(current_state) != previous_state else []
        day_map[session] = {"status": "OBSERVED", "events": events}
        previous_state = str(current_state)

    result = evaluate_structure_first_events(
        sessions=horizon_sessions,
        day_events_by_session=day_map,
        horizon_complete=True,
    )
    result["first_exit_type"] = None
    result["first_exit_session"] = None
    result["first_exit_quality"] = "NOT_APPLICABLE"
    result["known_upper_bound_session"] = None
    result["known_upper_bound_type"] = None
    result["reason_codes"] = list(
        dict.fromkeys(
            [
                *result.get("reason_codes", ()),
                "R03_ROTATION_HAS_NO_FWD_STOCK_EXIT_MAPPING",
            ]
        )
    )
    return result


def _merge_verified_unknown_day_events(
    result: dict[str, Any],
    *,
    event_sessions: Mapping[date, Sequence[str]],
) -> dict[str, Any]:
    any_events = set(result.get("any_events") or ())
    for values in event_sessions.values():
        any_events.update(values)
    result["any_events"] = [event for event in _EVENT_ORDER if event in any_events]
    if result.get("first_exit_quality") == "UNKNOWN":
        known_exits: list[tuple[date, str]] = []
        for session, values in event_sessions.items():
            for event in _EXIT_PRIORITY:
                if event in values:
                    known_exits.append((session, event))
        if known_exits:
            upper_session, upper_type = min(
                known_exits,
                key=lambda item: (
                    item[0],
                    _EXIT_PRIORITY.index(item[1]),
                ),
            )
            current_session = result.get("known_upper_bound_session")
            if current_session is None or upper_session < current_session:
                result["known_upper_bound_session"] = upper_session
                result["known_upper_bound_type"] = upper_type
    return result


def produce_formal_structure_first_events_for_t0(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    research_cutoff: date,
) -> dict[str, Any]:
    """按原 T0 观察的真实 Episode、事件、锚和冻结线生产结构首事件。"""
    if t0_session > research_cutoff:
        raise ValueError("T0不得晚于研究截止日")
    calendar_data, _, revision, sessions = _load_calendar(research_cutoff)
    calendar_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
    d2_rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity
    if t0_session not in sessions:
        raise ValueError("T0不在官方交易日历中")
    t0_idx = sessions.index(t0_session)
    due_horizons = [
        (h, sessions[t0_idx + 1 : t0_idx + h + 1])
        for h in _HORIZONS
        if t0_idx + h < len(sessions) and sessions[t0_idx + h] <= research_cutoff
    ]
    if not due_horizons:
        return {
            "status": "NOT_DUE",
            "t0_session": t0_session.isoformat(),
            "inserted_rows": 0,
            "due_horizons": [],
        }

    observation_sessions = due_horizons[-1][1]
    facts = read_formal_structure_inputs(
        config,
        t0_session=t0_session,
        observation_sessions=observation_sessions,
        calendar_id=calendar_id,
        rule_identity=d2_rule_identity,
    )
    observations = facts["observations"]
    if not observations:
        return {
            "status": "NO_OBSERVATIONS",
            "t0_session": t0_session.isoformat(),
            "inserted_rows": 0,
            "due_horizons": [h for h, _ in due_horizons],
        }

    rotation_ids = sorted(
        {
            episode_id
            for row in observations
            if row.get("entity_type") in {"INDUSTRY", "CONCEPT"}
            and row.get("rule_id") in _ROTATION_RULES
            if (episode_id := _rotation_episode_id(row.get("episode_id"))) is not None
        }
    )
    rotation_facts = read_formal_rotation_inputs(
        config,
        rotation_episode_ids=rotation_ids,
        observation_sessions=tuple(dict.fromkeys((t0_session, *observation_sessions))),
    )
    rotation_episodes_by_id = {
        int(row["id"]): row for row in rotation_facts["episodes"]
    }
    rotation_states_by_key = {
        (int(row["episode_id"]), row["trade_date"]): row
        for row in rotation_facts["states"]
    }

    episodes_by_id = {
        str(row["episode_id"]): row for row in facts["episodes"] if row["episode_id"]
    }
    d2_by_key = {
        (
            row["session_date"],
            str(row["episode_id"]),
            str(row["calendar_id"]),
            str(row["rule_identity"]),
        ): row
        for row in facts["d2_states"]
    }
    anchors_by_uid = {
        str(row["anchor_uid"]): row for row in facts["anchors"] if row["anchor_uid"]
    }
    anchor_states_by_key = {
        (str(row["anchor_uid"]), row["target_session"]): row
        for row in facts["anchor_states"]
    }
    radar_by_key: dict[tuple[date, str, str], set[str]] = {}
    for row in facts["radar_events"]:
        radar_by_key.setdefault(
            (
                row["target_session"],
                str(row["source_symbol"]),
                str(row["episode_id"]),
            ),
            set(),
        ).add(str(row["event_type"]))

    rows_to_write: list[tuple[Any, ...]] = []
    delete_keys: set[tuple[int, int]] = set()
    incomplete_keys: set[tuple[int, int]] = set()
    for observation in observations:
        observation_id = int(observation["id"])
        observation_episode_id = observation.get("episode_id")
        observation_event_id = observation.get("event_id")
        observation_anchor_id = observation.get("linked_anchor_id")
        rule_id = str(observation.get("rule_id") or "")
        if (
            observation.get("entity_type") in {"INDUSTRY", "CONCEPT"}
            and rule_id in _ROTATION_RULES
        ):
            rotation_id = _rotation_episode_id(observation_episode_id)
            rotation_episode = (
                rotation_episodes_by_id.get(rotation_id)
                if rotation_id is not None
                else None
            )
            for horizon, horizon_sessions in due_horizons:
                result = _rotation_observation_result(
                    observation=observation,
                    t0_session=t0_session,
                    horizon_sessions=horizon_sessions,
                    episode=rotation_episode,
                    state_rows=rotation_states_by_key,
                )
                if any(
                    reason
                    in {
                        "R03_ROTATION_ORIGINAL_NUMERIC_EPISODE_ID_MISSING",
                        "R03_ROTATION_ORIGINAL_EPISODE_NOT_FOUND",
                        "R03_ROTATION_ORIGINAL_EPISODE_IDENTITY_MISMATCH",
                        "R03_ROTATION_UNEXPECTED_D1_ANCHOR",
                        "R03_ROTATION_T0_STATE_NOT_COMPUTED",
                        "R03_ROTATION_T0_RULE_STATE_MISMATCH",
                        "R03_ROTATION_DAY_STATE_NOT_COMPUTED",
                    }
                    for reason in result["reason_codes"]
                ):
                    key = (observation_id, horizon)
                    delete_keys.add(key)
                    incomplete_keys.add(key)
                    continue
                rows_to_write.append(
                    (
                        observation_id,
                        t0_session,
                        observation["entity_id"],
                        observation_episode_id,
                        horizon,
                        result["first_exit_type"],
                        result["first_exit_session"],
                        result["first_exit_quality"],
                        result["known_upper_bound_session"],
                        result["known_upper_bound_type"],
                        result["first_structure_event_type"],
                        result["first_structure_event_session"],
                        result["any_events"],
                        result["reason_codes"],
                    )
                )
            continue
        anchor = (
            anchors_by_uid.get(str(observation_anchor_id))
            if observation_anchor_id is not None
            else None
        )
        episode: Mapping[str, Any] | None = None
        if observation_episode_id is not None:
            episode = episodes_by_id.get(str(observation_episode_id))
        elif observation_event_id is not None:
            matches = [
                candidate
                for candidate in facts["episodes"]
                if candidate.get("event_id") == observation_event_id
                and str(candidate.get("entity_id")) in _entity_aliases(observation)
                and candidate.get("linked_anchor_id") == observation_anchor_id
            ]
            if len(matches) == 1:
                episode = matches[0]

        base_reasons = _quality_reasons(
            observation,
            episode,
            anchor,
            calendar_id=calendar_id,
        )
        no_episode_identity = (
            observation_episode_id is None
            and observation_event_id is None
            and observation_anchor_id is None
        )
        if no_episode_identity and rule_id not in _STRUCTURE_RULES_REQUIRING_EPISODE:
            evaluation = _not_applicable_result()
            for horizon, _ in due_horizons:
                rows_to_write.append(
                    (
                        observation_id,
                        t0_session,
                        observation["entity_id"],
                        None,
                        horizon,
                        evaluation["first_exit_type"],
                        evaluation["first_exit_session"],
                        evaluation["first_exit_quality"],
                        evaluation["known_upper_bound_session"],
                        evaluation["known_upper_bound_type"],
                        evaluation["first_structure_event_type"],
                        evaluation["first_structure_event_session"],
                        evaluation["any_events"],
                        evaluation["reason_codes"],
                    )
                )
            continue

        fatal_base_reasons = [
            reason
            for reason in base_reasons
            if reason != "T0_FAILURE_LINE_QUALITY_UNKNOWN"
        ]
        all_d2_days_complete = all(
            bool((facts["d2_day_completion"].get(day) or {}).get("is_complete"))
            for day in observation_sessions
        )
        if (
            observation_episode_id is None
            and episode is None
            and all_d2_days_complete
            and set(fatal_base_reasons) == {"ORIGINAL_EPISODE_NOT_PROVEN"}
        ):
            honest_reasons = list(dict.fromkeys(base_reasons))
            for horizon, _ in due_horizons:
                rows_to_write.append(
                    (
                        observation_id,
                        t0_session,
                        observation["entity_id"],
                        None,
                        horizon,
                        "UNKNOWN",
                        None,
                        "UNKNOWN",
                        None,
                        None,
                        None,
                        None,
                        [],
                        honest_reasons,
                    )
                )
            continue
        if fatal_base_reasons:
            for horizon, _ in due_horizons:
                key = (observation_id, horizon)
                delete_keys.add(key)
                incomplete_keys.add(key)
            continue

        if observation_episode_id is None and episode is None:
            base_reasons.append("ORIGINAL_STRUCTURE_EVENT_EPISODE_NOT_UNIQUE")
            for horizon, _ in due_horizons:
                key = (observation_id, horizon)
                delete_keys.add(key)
                incomplete_keys.add(key)
            continue

        day_map: dict[date, dict[str, Any]] = {}
        verified_events_by_session: dict[date, list[str]] = {}
        missing_fact_sessions: set[date] = set()
        prior_terminal_exit_observed = False
        for day in observation_sessions:
            state = (
                d2_by_key.get(
                    (
                        day,
                        str(episode["episode_id"]),
                        str(episode["calendar_id"]),
                        str(episode["rule_identity"]),
                    )
                )
                if episode is not None
                else None
            )
            day_reasons: list[str] = list(base_reasons)
            state_events: list[str] = []
            radar_events: list[str] = []
            d2_completion = facts["d2_day_completion"].get(day)
            if d2_completion is None or not d2_completion.get("is_complete"):
                day_reasons.append("D2_LIFECYCLE_DAY_NOT_COMPUTED")
                missing_fact_sessions.add(day)
            state_identity_ok = (
                episode is not None
                and state is not None
                and not (
                    state.get("entity_type") != episode.get("entity_type")
                    or state.get("entity_id") != episode.get("entity_id")
                    or state.get("calendar_id") != calendar_id
                    or state.get("rule_identity") != episode.get("rule_identity")
                    or state.get("event_id") != observation_event_id
                    or state.get("scenario") != episode.get("scenario")
                    or state.get("kind") != episode.get("kind")
                )
            )
            if episode is not None and state is not None:
                if not state_identity_ok:
                    day_reasons.append("D2_STATE_IDENTITY_MISMATCH")
                    missing_fact_sessions.add(day)
                elif (
                    not fatal_base_reasons
                    and state.get("validity_quality") == "OBSERVED"
                ):
                    exit_events = _verified_exit_events(state)
                    if exit_events:
                        prior_terminal_exit_observed = True
                        verified_events_by_session[day] = exit_events
                if (
                    state_identity_ok
                    and _input_quality_ok(state)
                    and not fatal_base_reasons
                ):
                    state_events = _verified_episode_events(state)
                    verified_events_by_session[day] = list(
                        dict.fromkeys(
                            (*verified_events_by_session.get(day, ()), *state_events)
                        )
                    )
                else:
                    day_reasons.append("D2_STATE_QUALITY_OR_STATUS_UNKNOWN")
            elif (
                episode is not None
                and prior_terminal_exit_observed
                and d2_completion is not None
                and d2_completion.get("is_complete")
            ):
                # 该 episode 已在观测窗前序会话正式终态退出，D2 当日已完成且自然不再产生日状态行。
                pass
            else:
                day_reasons.append("D2_ORIGINAL_EPISODE_DAY_NOT_COMPUTED")
                missing_fact_sessions.add(day)

            evidence_episode_id = (
                episode.get("episode_id") if episode is not None else None
            )
            if evidence_episode_id is not None and observation.get("source_symbol"):
                radar_events = [
                    event
                    for event in _EVENT_ORDER
                    if event
                    in radar_by_key.get(
                        (
                            day,
                            str(observation["source_symbol"]),
                            str(evidence_episode_id),
                        ),
                        set(),
                    )
                ]
                if radar_events and not fatal_base_reasons:
                    verified_events_by_session[day] = list(
                        dict.fromkeys(
                            (*verified_events_by_session.get(day, ()), *radar_events)
                        )
                    )

            if observation_anchor_id is not None:
                anchor_state = anchor_states_by_key.get(
                    (str(observation_anchor_id), day)
                )
                if anchor_state is None:
                    day_reasons.append("LINKED_D1_ANCHOR_DAY_NOT_COMPUTED")
                    if d2_completion is None or not d2_completion.get("is_complete"):
                        missing_fact_sessions.add(day)
                else:
                    anchor_ok, anchor_events = _anchor_state_events(anchor_state)
                    if not anchor_ok:
                        day_reasons.append("LINKED_D1_ANCHOR_QUALITY_OR_STATE_UNKNOWN")
                    else:
                        if (
                            anchor_state.get("source_symbol")
                            != observation.get("source_symbol")
                            or anchor_state.get("anchor_uid") != observation_anchor_id
                            or anchor_state.get("structure_type")
                            != anchor.get("structure_type")
                        ):
                            day_reasons.append("LINKED_D1_ANCHOR_IDENTITY_MISMATCH")
                            missing_fact_sessions.add(day)
                        elif anchor_events:
                            state_events = list(
                                dict.fromkeys((*state_events, *anchor_events))
                            )
                            verified_events_by_session[day] = list(
                                dict.fromkeys(
                                    (
                                        *verified_events_by_session.get(day, ()),
                                        *anchor_events,
                                    )
                                )
                            )

            if day_reasons:
                day_map[day] = {
                    "status": "UNKNOWN",
                    "reason": ";".join(dict.fromkeys(day_reasons)),
                    "events": [],
                }
            else:
                day_map[day] = {"status": "OBSERVED", "events": state_events}

        for horizon, horizon_sessions in due_horizons:
            result = evaluate_structure_first_events(
                sessions=horizon_sessions,
                day_events_by_session=day_map,
                horizon_complete=True,
            )
            horizon_event_sessions = {
                day: verified_events_by_session[day]
                for day in horizon_sessions
                if day in verified_events_by_session
            }
            result = _merge_verified_unknown_day_events(
                result,
                event_sessions=horizon_event_sessions,
            )
            if (
                any(day in missing_fact_sessions for day in horizon_sessions)
                and result["first_exit_quality"] != "OBSERVED"
            ):
                key = (observation_id, horizon)
                delete_keys.add(key)
                incomplete_keys.add(key)
                continue
            rows_to_write.append(
                (
                    observation_id,
                    t0_session,
                    observation["entity_id"],
                    str(episode["episode_id"]),
                    horizon,
                    result["first_exit_type"],
                    result["first_exit_session"],
                    result["first_exit_quality"],
                    result["known_upper_bound_session"],
                    result["known_upper_bound_type"],
                    result["first_structure_event_type"],
                    result["first_structure_event_session"],
                    result["any_events"],
                    result["reason_codes"],
                )
            )

    persisted = persist_formal_structure_first_events(
        config,
        rows=rows_to_write,
        delete_keys=sorted(delete_keys),
        t0_session=t0_session,
        research_cutoff=research_cutoff,
        official_sessions=sessions,
        calendar_revision=revision,
        horizons=_HORIZONS,
        expected_observation_ids={int(row["id"]) for row in observations},
    )
    return {
        "status": "INCOMPLETE" if incomplete_keys else "PERSISTED",
        "t0_session": t0_session.isoformat(),
        "inserted_rows": persisted["upserted_rows"],
        "upserted_rows": persisted["upserted_rows"],
        "deleted_rows": persisted["deleted_rows"],
        "incomplete_keys": sorted(incomplete_keys),
        "due_horizons": [h for h, _ in due_horizons],
    }


def read_formal_structure_first_events(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    research_cutoff: date,
    observation_id: int | None = None,
) -> dict[str, Any]:
    """只读查询T0结构结果，并按正式日历屏蔽截止日之后的后继期限。"""
    if t0_session > research_cutoff:
        raise ValueError("T0不得晚于研究截止日")
    _, _, calendar_revision, sessions = _load_calendar(research_cutoff)
    if t0_session not in sessions:
        raise ValueError("T0不在官方交易日历中")
    t0_idx = sessions.index(t0_session)
    endpoints = {
        horizon: sessions[t0_idx + horizon]
        for horizon in _HORIZONS
        if t0_idx + horizon < len(sessions)
        and sessions[t0_idx + horizon] <= research_cutoff
    }
    if not endpoints:
        return {
            "status": "NOT_DUE",
            "t0_session": t0_session.isoformat(),
            "research_cutoff": research_cutoff.isoformat(),
            "due_horizons": [],
            "items": [],
        }
    completion = read_formal_structure_complete_rows(
        config,
        t0_session=t0_session,
        due_horizons=tuple(sorted(endpoints)),
        research_cutoff=research_cutoff,
        required_due_endpoint=max(endpoints.values()),
        calendar_revision=calendar_revision,
        observation_id=observation_id,
    )
    if completion["status"] != "AVAILABLE":
        return {
            "status": completion["status"],
            "reason_code": completion.get("reason_code"),
            "t0_session": t0_session.isoformat(),
            "research_cutoff": research_cutoff.isoformat(),
            "due_horizons": sorted(endpoints),
            "items": [],
        }
    items = [
        {
            "observation_id": int(row["observation_id"]),
            "entity_id": row["entity_id"],
            "episode_id": row["episode_id"],
            "horizon": int(row["horizon"]),
            "endpoint_session": endpoints[int(row["horizon"])].isoformat(),
            "first_exit_type": row["first_exit_type"],
            "first_exit_session": (
                row["first_exit_session"].isoformat()
                if row["first_exit_session"]
                else None
            ),
            "first_exit_quality": row["first_exit_quality"],
            "known_upper_bound_session": (
                row["known_upper_bound_session"].isoformat()
                if row["known_upper_bound_session"]
                else None
            ),
            "known_upper_bound_type": row["known_upper_bound_type"],
            "first_structure_event_type": row["first_structure_event_type"],
            "first_structure_event_session": (
                row["first_structure_event_session"].isoformat()
                if row["first_structure_event_session"]
                else None
            ),
            "any_events": list(row["any_events"] or ()),
            "reason_codes": list(row["reason_codes"] or ()),
        }
        for row in completion["items"]
        if int(row["horizon"]) in endpoints
    ]
    return {
        "status": "AVAILABLE",
        "t0_session": t0_session.isoformat(),
        "research_cutoff": research_cutoff.isoformat(),
        "due_horizons": sorted(endpoints),
        "items": items,
    }
