"""正式 Focus 自动跟踪生产器（消费 R04 有效状态与真实 Episode）。"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.state import CONTRACT as D2_CONTRACT
from stock_a.research.state import Rules as D2Rules
from stock_a.storage.postgres.data_jobs import (
    check_d2_lifecycle_day_completion_in_cursor,
)
from stock_a.storage.postgres.formal_focus import persist_formal_focus_day_facts
from stock_a.storage.postgres.source_raw import _transaction

_VERIFIED_EVENTS = frozenset(
    {
        "INVALIDATED",
        "EXPIRED",
        "EXITED",
        "WEAKENED",
        "UPGRADED",
        "REENTERED",
        "FIRST_ENROLLED",
        "RISK_WORSENED",
        "RISK_IMPROVED",
    }
)
_MATURITIES = frozenset({"SEED", "PREWATCH", "WARM", "CONFIRMED", "NONE"})
_LIVE_ENROLLMENTS = frozenset({"ACTIVE", "PAUSED_UNKNOWN", "PAUSED_NOT_QUALIFIED"})


def _source_symbol(entity_id: str) -> str:
    return entity_id.removeprefix("STOCK:")


def _verified_event(rows: list[tuple[Any, ...]]) -> str | None:
    """同一日有多个真实事件时按稳定展示序取首项，不依赖SQL返回顺序。"""
    candidates = [
        (int(order), str(event_type))
        for event_type, order in rows
        if event_type in _VERIFIED_EVENTS
    ]
    return min(candidates)[1] if candidates else None


def _terminal_state(row: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """只把D2已证终态映射为Focus退出。"""
    exit_ordinal = row.get("exit_ordinal")
    exit_reason = row.get("exit_reason")
    if exit_ordinal is None or not isinstance(exit_reason, str):
        return None, None
    reason = exit_reason.upper()
    if reason == "INVALIDATED":
        if (
            row.get("validity_quality") == "OBSERVED"
            and row.get("validity_value") == "INVALIDATED"
        ):
            return "INVALIDATED", "INVALIDATED"
        return None, None
    if reason == "EXPIRED":
        return "EXPIRED", "EXPIRED"
    if reason == "EXITED":
        return "EXITED", "EXITED"
    return None, None


def produce_formal_focus_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
) -> dict[str, Any]:
    """从已完成的 R04 D2 生命周期生成指定日 Focus，并保留UNKNOWN与真实终态。"""
    calendar_data, _, _, _ = _load_calendar(target_session)
    calendar_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
    rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity

    with _transaction(config, write=False, statement_timeout_ms=20000) as (
        _,
        cursor,
        _,
    ):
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
                "target_session": target_session.isoformat(),
                "count": 0,
            }

        cursor.execute(
            """SELECT s.entity_id, s.episode_id, s.parent_episode_id, s.scenario,
                      s.display_maturity, s.effective_eligibility_value,
                      s.effective_eligibility_quality, s.validity_value,
                      s.validity_quality, s.tracking, s.exit_ordinal, s.exit_reason,
                      s.transitions, e.birth_session, e.event_id,
                      e.linked_anchor_id, e.failure_level_numerator,
                      e.failure_level_denominator
               FROM stock.d2_episode_day_states s
               JOIN stock.d2_episodes e USING (episode_id)
               WHERE s.session_date=%s AND s.entity_type='STOCK'
                 AND e.entity_type='STOCK' AND s.calendar_id=%s
                 AND s.rule_identity=%s
               ORDER BY s.entity_id, s.episode_id""",
            (target_session, calendar_id, rule_identity),
        )
        current_rows = cursor.fetchall()
        episodes = [str(row[1]) for row in current_rows]

        radar_by_episode: dict[str, list[tuple[Any, ...]]] = {}
        if episodes:
            cursor.execute(
                """SELECT episode_id, event_type, display_order
                   FROM stock.stock_radar_day_events
                   WHERE target_session=%s AND episode_id=ANY(%s)
                   ORDER BY episode_id, display_order, event_type""",
                (target_session, episodes),
            )
            for episode_id, event_type, display_order in cursor.fetchall():
                radar_by_episode.setdefault(str(episode_id), []).append(
                    (event_type, display_order)
                )

        cursor.execute(
            """SELECT DISTINCT ON (episode_id)
                      episode_id, entity_id, source_symbol, parent_episode_id,
                      scenario, birth_session, last_verified_event_date,
                      last_verified_event_type, tracking_status, is_archived,
                      is_pinned, display_maturity, linked_anchor_id,
                      failure_level_numerator, failure_level_denominator, risk_tier
               FROM stock.formal_focus_episode_day_facts
               WHERE target_session<%s
               ORDER BY episode_id, target_session DESC""",
            (target_session,),
        )
        previous_by_episode = {str(row[0]): row for row in cursor.fetchall()}

        symbols = {_source_symbol(str(row[0])) for row in current_rows} | {
            str(row[2]) for row in previous_by_episode.values()
        }
        # R05当前合法持久化来源只提供source_symbol，没有现役稳定security_id映射事实。
        # 不把D2的来源代码冒充稳定实体；Focus仍按真实episode跟踪并显式标记身份未知。
        identity_by_symbol = {
            source_symbol: (f"UNMAPPED:{source_symbol}", "UNKNOWN")
            for source_symbol in symbols
        }

        if episodes:
            cursor.execute(
                """SELECT DISTINCT ON (episode_id)
                          episode_id, target_session, event_type, display_order
                   FROM stock.stock_radar_day_events
                   WHERE episode_id=ANY(%s) AND target_session<=%s
                     AND event_type=ANY(%s::text[])
                   ORDER BY episode_id, target_session DESC, display_order ASC,
                            event_type ASC""",
                (episodes, target_session, sorted(_VERIFIED_EVENTS)),
            )
            last_events = {
                str(episode_id): (event_day, str(event_type))
                for episode_id, event_day, event_type, _order in cursor.fetchall()
            }
        else:
            last_events = {}

        cursor.execute(
            """SELECT source_symbol, risk_level
               FROM stock.stock_risk_day_facts
               WHERE target_session=%s""",
            (target_session,),
        )
        risk_by_symbol = {str(row[0]): row[1] for row in cursor.fetchall()}

    rows_to_write: list[tuple[Any, ...]] = []
    seen_episodes: set[str] = set()
    for row in current_rows:
        (
            entity_id,
            episode_id,
            parent_episode_id,
            scenario,
            maturity,
            eligible,
            eligible_quality,
            validity,
            validity_quality,
            tracking,
            exit_ordinal,
            exit_reason,
            _transitions,
            birth_session,
            event_id,
            linked_anchor_id,
            failure_num,
            failure_den,
        ) = row
        episode_id = str(episode_id)
        previous = previous_by_episode.get(episode_id)
        symbol = _source_symbol(str(entity_id))
        focus_entity_id, identity_quality = identity_by_symbol.get(
            symbol, (f"UNMAPPED:{symbol}", "UNKNOWN")
        )
        terminal, terminal_reason = _terminal_state(
            {
                "exit_ordinal": exit_ordinal,
                "exit_reason": exit_reason,
                "validity_value": validity,
                "validity_quality": validity_quality,
            }
        )
        quality_known = (
            eligible_quality == "OBSERVED" and validity_quality == "OBSERVED"
        )
        if terminal is not None:
            status = terminal
            display = terminal
            event = _verified_event(radar_by_episode.get(episode_id, []))
            prior_event = last_events.get(episode_id)
            if event:
                last_day, last_event = target_session, event
            elif prior_event and (previous is None or prior_event[0] > previous[6]):
                last_day, last_event = prior_event
            elif previous is not None:
                last_day, last_event = previous[6], previous[7]
            else:
                last_day, last_event = target_session, terminal
            exit_session = target_session
            stored_exit_reason = terminal_reason
            seen_episodes.add(episode_id)
        else:
            is_mature = (
                quality_known
                and eligible is True
                and maturity in {"WARM", "CONFIRMED"}
                and tracking == "ACTIVE"
            )
            if is_mature:
                status = "ACTIVE"
            elif not quality_known:
                status = "PAUSED_UNKNOWN"
            elif eligible is False or maturity not in {"WARM", "CONFIRMED"}:
                status = "PAUSED_NOT_QUALIFIED"
            else:
                status = "PAUSED_UNKNOWN"
            should_store = status == "ACTIVE" or (
                previous is not None and previous[8] in _LIVE_ENROLLMENTS
            )
            if not should_store:
                continue
            seen_episodes.add(episode_id)
            event = _verified_event(radar_by_episode.get(episode_id, []))
            if event:
                last_day, last_event = target_session, event
            elif episode_id in last_events and (
                previous is None or last_events[episode_id][0] > previous[6]
            ):
                last_day, last_event = last_events[episode_id]
            elif previous is not None:
                last_day, last_event = previous[6], previous[7]
            else:
                # 真实Episode主档中的birth_session是已证出生时间；模块首次运行日不冒充出生。
                last_day, last_event = birth_session, "FIRST_ENROLLED"
            display = maturity if maturity in _MATURITIES else "UNKNOWN"
            exit_session = None
            stored_exit_reason = None

        birth = previous[5] if previous is not None else birth_session
        archived = bool(previous[9]) if previous is not None else False
        pinned = bool(previous[10]) if previous is not None else False
        rows_to_write.append(
            (
                target_session,
                focus_entity_id,
                symbol,
                identity_quality,
                episode_id,
                parent_episode_id,
                scenario,
                display,
                status,
                birth,
                last_day,
                last_event,
                exit_session,
                stored_exit_reason,
                linked_anchor_id,
                failure_num,
                failure_den,
                risk_by_symbol.get(symbol),
                archived,
                pinned,
                "NON_PIT_RETROSPECTIVE",
            )
        )

    # 已跟踪Episode当天若缺少精确D2行，保留为暂停未知，不推断退出或删除历史。
    for episode_id, previous in previous_by_episode.items():
        if episode_id in seen_episodes or previous[8] not in _LIVE_ENROLLMENTS:
            continue
        rows_to_write.append(
            (
                target_session,
                identity_by_symbol.get(
                    str(previous[2]),
                    (f"UNMAPPED:{previous[2]}", "UNKNOWN"),
                )[0],
                previous[2],
                identity_by_symbol.get(
                    str(previous[2]),
                    (f"UNMAPPED:{previous[2]}", "UNKNOWN"),
                )[1],
                episode_id,
                previous[3],
                previous[4],
                "UNKNOWN",
                "PAUSED_UNKNOWN",
                previous[5],
                previous[6],
                previous[7],
                None,
                None,
                previous[12],
                previous[13],
                previous[14],
                risk_by_symbol.get(str(previous[2])),
                bool(previous[9]),
                bool(previous[10]),
                "NON_PIT_RETROSPECTIVE",
            )
        )

    persist_res = persist_formal_focus_day_facts(
        config, target_session=target_session, rows=rows_to_write
    )
    return {
        "status": "PERSISTED",
        "target_session": target_session.isoformat(),
        "count": len(rows_to_write),
        **persist_res,
    }
