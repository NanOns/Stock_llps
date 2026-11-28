"""正式 Focus 每日跟踪队列的 PG 持久化与只读查询（ALG-33 / §11.8）。"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Sequence

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.state import CONTRACT as D2_CONTRACT
from stock_a.research.state import Rules as D2Rules
from stock_a.storage.postgres.data_jobs import (
    check_d2_lifecycle_day_completion_in_cursor,
)
from stock_a.storage.postgres.source_raw import _transaction

_FOCUS_COLUMNS = (
    "target_session",
    "entity_id",
    "source_symbol",
    "identity_quality",
    "episode_id",
    "parent_episode_id",
    "scenario",
    "display_maturity",
    "tracking_status",
    "birth_session",
    "last_verified_event_date",
    "last_verified_event_type",
    "exit_session",
    "exit_reason",
    "linked_anchor_id",
    "failure_level_numerator",
    "failure_level_denominator",
    "risk_tier",
    "is_archived",
    "is_pinned",
    "research_mode",
)


def persist_formal_focus_day_facts(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rows: Sequence[tuple[Any, ...]],
) -> dict[str, Any]:
    """在单事务内按target_session/episode稳定键幂等写入Focus队列。"""
    with _transaction(config, write=True, statement_timeout_ms=30000) as (
        _,
        cursor,
        _,
    ):
        inserted = 0
        seen: set[str] = set()
        if rows:
            placeholders = ", ".join(["%s"] * len(_FOCUS_COLUMNS))
            cols_sql = ", ".join(_FOCUS_COLUMNS)
            updates = ", ".join(
                f"{column}=EXCLUDED.{column}"
                for column in _FOCUS_COLUMNS
                if column
                not in {"target_session", "episode_id", "is_archived", "is_pinned"}
            )
            for row in rows:
                if len(row) != len(_FOCUS_COLUMNS):
                    raise ValueError("正式Focus写入列数不匹配")
                seen.add(str(row[4]))
                cursor.execute(
                    f"""INSERT INTO stock.formal_focus_episode_day_facts ({cols_sql})
                        VALUES ({placeholders})
                        ON CONFLICT (target_session, episode_id) DO UPDATE SET
                        {updates}, updated_at=clock_timestamp()
                        RETURNING id""",
                    row,
                )
            inserted = len(rows)
        if seen:
            cursor.execute(
                """DELETE FROM stock.formal_focus_episode_day_facts
                   WHERE target_session=%s AND NOT (episode_id=ANY(%s))""",
                (target_session, sorted(seen)),
            )
        else:
            cursor.execute(
                "DELETE FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
                (target_session,),
            )
        deleted = cursor.rowcount
    return {
        "target_session": target_session.isoformat(),
        "inserted_rows": inserted,
        "deleted_rows": deleted,
        "status": "PERSISTED",
    }


def read_formal_focus_page(
    config: Mapping[str, Any],
    *,
    target_session: date,
    include_exited: bool = False,
    include_archived: bool = False,
    symbol: str | None = None,
    offset: int = 0,
    limit: int = 30,
) -> dict[str, Any]:
    """按 FOCUS_RECENCY_ORDER_R1 只读查询指定历史或当前交易日的正式 Focus 队列。"""
    if offset < 0 or not 1 <= limit <= 100:
        raise ValueError("正式Focus分页参数无效")
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        calendar_data, _, _, _ = _load_calendar(target_session)
        calendar_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
        rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity
        d2_completion = check_d2_lifecycle_day_completion_in_cursor(
            cursor,
            target_session=target_session,
            calendar_id=calendar_id,
            rule_identity=rule_identity,
        )
        if not d2_completion.get("is_complete"):
            return {
                "status": "NOT_COMPUTED",
                "reason_code": d2_completion.get("reason")
                or "D2_LIFECYCLE_NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "order": "FOCUS_RECENCY_ORDER_R1",
                "total": 0,
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
                "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
            }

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
        progress = cursor.fetchone()
        cursor.execute(
            "SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
            (target_session,),
        )
        stored_count = int(cursor.fetchone()[0] or 0)
        if (
            progress is None
            or progress[0] not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
            or progress[1] is None
            or progress[2] is None
            or progress[3] is None
            or int(progress[1]) != int(progress[2])
            or stored_count != int(progress[1])
        ):
            return {
                "status": "NOT_COMPUTED",
                "reason_code": "FORMAL_FOCUS_OUTPUT_NOT_COMPLETE",
                "target_session": target_session.isoformat(),
                "order": "FOCUS_RECENCY_ORDER_R1",
                "total": 0,
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
                "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
            }

        where_parts = ["target_session=%s"]
        params: list[Any] = [target_session]
        if not include_exited:
            where_parts.append("tracking_status=ANY(%s::text[])")
            params.append(["ACTIVE", "PAUSED_UNKNOWN", "PAUSED_NOT_QUALIFIED"])
        if not include_archived:
            where_parts.append("is_archived IS FALSE")
        if symbol is not None:
            where_parts.append("source_symbol=%s")
            params.append(symbol)
        where_sql = " AND ".join(where_parts)

        cursor.execute(
            f"SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE {where_sql}",
            tuple(params),
        )
        total = int(cursor.fetchone()[0] or 0)
        cursor.execute(
            f"""SELECT entity_id, source_symbol, identity_quality, episode_id, parent_episode_id,
                       scenario, display_maturity, tracking_status,
                       birth_session, last_verified_event_date, last_verified_event_type,
                       exit_session, exit_reason, linked_anchor_id,
                       failure_level_numerator, failure_level_denominator,
                       risk_tier, is_archived, is_pinned, research_mode
                FROM stock.formal_focus_episode_day_facts
                WHERE {where_sql}
                ORDER BY last_verified_event_date DESC, entity_id ASC, episode_id ASC
                LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        items = [
            {
                "entity_id": row[0],
                "source_symbol": row[1],
                "identity_quality": row[2],
                "episode_id": row[3],
                "parent_episode_id": row[4],
                "scenario": row[5],
                "display_maturity": row[6],
                "tracking_status": row[7],
                "birth_session": row[8].isoformat(),
                "last_verified_event_date": row[9].isoformat(),
                "last_verified_event_type": row[10],
                "exit_session": row[11].isoformat() if row[11] else None,
                "exit_reason": row[12],
                "linked_anchor_id": row[13],
                "failure_level": (
                    {"numerator": str(row[14]), "denominator": str(row[15])}
                    if row[14] is not None and row[15] is not None
                    else None
                ),
                "risk_tier": row[16],
                "is_archived": bool(row[17]),
                "is_pinned": bool(row[18]),
                "research_mode": row[19],
            }
            for row in cursor.fetchall()
        ]
    return {
        "status": "AVAILABLE",
        "target_session": target_session.isoformat(),
        "order": "FOCUS_RECENCY_ORDER_R1",
        "total": total,
        "items": items,
        "page": {
            "offset": offset,
            "limit": limit,
            "next_offset": offset + limit if offset + limit < total else None,
        },
        "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
    }
