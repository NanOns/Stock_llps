"""涨停专题只读列表查询子模块（从 limit_research.py 迁出以控制单文件体积）。"""

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

from stock_a.research.limit_research import ACTIVE_SESSION_COUNT

from .source_raw import _transaction


def read_limit_birth_day(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    board: str | None,
    offset: int,
    limit: int,
    symbol: str | None = None,
    research_date: date | None = None,
    streak: str | None = None,
    one_word: str | None = None,
    review_status: str | None = None,
) -> dict[str, Any]:
    """读取已物化日覆盖和同一个事务快照中的独立样本，支持板别/代码/梯队/一字/催化处置筛选。"""
    from .catalysts import _T0_REVIEW_PENDING, _day_bounds
    from .limit_research import (
        _BIRTH_ACTIVITY,
        _BIRTH_ACTIVITY_JOIN,
        _BIRTH_COVERAGE_KEYS_COMPLETE,
    )

    research_date = research_date or datetime.now(timezone(timedelta(hours=8))).date()
    _, review_deadline = _day_bounds(research_date)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT d.* FROM stock.limit_research_coverage_day d
            WHERE d.trade_date = %s AND NOT d.needs_refresh
              AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            """,
            (session, cutoff),
        )
        row = cursor.fetchone()
        if row is None:
            return {
                "target_session": session,
                "status": "NOT_COMPUTED",
                "coverage": None,
                "boards": [],
                "total": None,
                "items": [],
            }
        coverage = dict(zip((col.name for col in cursor.description), row, strict=True))

        cursor.execute(
            """
            SELECT * FROM stock.limit_research_coverage_board_day
            WHERE trade_date = %s ORDER BY board
            """,
            (session,),
        )
        columns = [col.name for col in cursor.description]
        boards = [dict(zip(columns, item, strict=True)) for item in cursor.fetchall()]

        from .auto_research_admission import admission_tables_ready

        has_admission = admission_tables_ready(cursor)
        admitted_join = (
            """
            LEFT JOIN stock.auto_research_admission_stock adm
              ON adm.research_date = %s
             AND adm.source_symbol = e.source_symbol
             AND adm.listing_start_key = COALESCE(e.listing_start::text, '')
            """
            if has_admission
            else ""
        )
        unreviewed_status = (
            "CASE WHEN adm.source_symbol IS NOT NULL THEN 'PENDING' ELSE 'NOT_SELECTED' END"
            if has_admission
            else "'NOT_SELECTED'"
        )
        review_expr = f"""
            CASE WHEN a.review_status IS NULL THEN {unreviewed_status}
                 WHEN a.review_status IN ('REVIEWED', 'SHARED_REVIEW', 'NO_FINDING')
                    AND ({_T0_REVIEW_PENDING}) THEN {unreviewed_status}
                 ELSE a.review_status END
        """
        from_and_where = f"""
            FROM stock.limit_research_event e {_BIRTH_ACTIVITY_JOIN}
            JOIN stock.limit_research_coverage_day coverage ON coverage.trade_date = e.t0_session
            LEFT JOIN stock.source_baostock_session_directory d
              ON d.session_date = e.t0_session AND d.source_symbol = e.source_symbol
             AND d.source_capture_id = coverage.directory_capture_id
            {admitted_join}
            LEFT JOIN LATERAL (
                SELECT a.review_status, a.summary, a.research_date
                FROM stock.limit_catalyst_assessment a
                WHERE a.limit_event_id = e.limit_event_id AND a.accepted_at < %s
                  AND a.analysis_cutoff >= e.evidence_changed_at
                ORDER BY a.research_date DESC LIMIT 1
            ) a ON TRUE
            WHERE e.t0_session = %s AND e.currently_confirmed
              AND (%s::text IS NULL OR e.board_at_t0 = %s)
              AND (%s::text IS NULL OR e.source_symbol = %s)
              AND (%s::text IS NULL OR e.t0_one_word = %s)
              AND (%s::text IS NULL
                   OR (%s = 'FIRST' AND e.t0_streak_exact = 1)
                   OR (%s = 'MULTI' AND (e.t0_streak_exact >= 2
                                         OR (e.t0_streak_exact IS NULL AND e.t0_streak_lower_bound >= 2)))
                   OR (%s = 'UNKNOWN' AND e.t0_streak_exact IS NULL
                                      AND (e.t0_streak_lower_bound IS NULL OR e.t0_streak_lower_bound = 1)))
              AND (%s::text IS NULL OR ({review_expr}) = %s)
        """
        where_params = ((research_date,) if has_admission else ()) + (
            review_deadline,
            session,
            board,
            board,
            symbol,
            symbol,
            one_word,
            one_word,
            streak,
            streak,
            streak,
            streak,
            review_status,
            review_deadline,
            review_status,
        )
        cursor.execute(f"SELECT COUNT(*) {from_and_where}", where_params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT e.*, {_BIRTH_ACTIVITY}, d.session_code_name AS display_name,
                   ({review_expr}) AS review_status,
                   CASE WHEN a.review_status IS NULL THEN NULL ELSE a.summary END AS review_summary,
                   a.research_date AS review_date
            {from_and_where}
            ORDER BY e.source_symbol, e.limit_event_id
            OFFSET %s LIMIT %s
            """,
            (review_deadline, *where_params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, item, strict=True)) for item in cursor.fetchall()]
    return {
        "target_session": session,
        "research_date": research_date,
        "status": coverage["assessment_status"],
        "coverage": coverage,
        "boards": boards,
        "total": total,
        "items": items,
    }


def read_limit_tracking(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    offset: int,
    limit: int,
    changes_only: bool = False,
    change_kind: str | None = None,
    symbol: str | None = None,
    unresolved_only: bool = False,
    sort: str = "LATEST",
    age_min: int | None = None,
    age_max: int | None = None,
    theme_id: int | None = None,
) -> dict[str, Any]:
    """在同一只读事务内读取追踪总数、页和每只股票的独立样本，支持日龄区间与主题筛选。"""
    from .limit_research import (
        LIMIT_TRACKING_SORTS,
        _TRACKING_BIRTHS_CURRENT,
        _TRACKING_KEYS_COMPLETE,
        _observed_return,
        _read_observation_prices,
        read_limit_board_context,
        read_limit_daily_context,
    )

    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT observed_sessions, active_stock_count, unresolved_event_count, window_start
            FROM stock.limit_tracking_day t WHERE t.trade_date = %s
              AND ({_TRACKING_KEYS_COMPLETE}) AND ({_TRACKING_BIRTHS_CURRENT})
            """,
            (session,),
        )
        summary = cursor.fetchone()
        if summary is None:
            return {
                "target_session": session,
                "status": "NOT_COMPUTED",
                "total": None,
                "items": [],
            }
        observed, count, unresolved, window_start = summary
        if unresolved_only:
            predicate = """
                FROM stock.limit_event_observation m
                JOIN stock.limit_research_event e USING (limit_event_id)
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                WHERE m.trade_date = %s AND m.identity_state IN ('DISCONTINUOUS', 'UNKNOWN')
                  AND (%s::text IS NULL OR e.source_symbol = %s)
                  AND (%s::integer IS NULL OR m.age >= %s)
                  AND (%s::integer IS NULL OR m.age <= %s)
            """
            params = (session, symbol, symbol, age_min, age_min, age_max, age_max)
            cursor.execute(f"SELECT COUNT(*) {predicate}", params)
            (count,) = cursor.fetchone()
            cursor.execute(
                f"""
                SELECT m.limit_event_id, e.source_symbol, e.t0_session, m.age, m.identity_state
                {predicate} ORDER BY e.t0_session DESC, m.limit_event_id
                OFFSET %s LIMIT %s
                """,
                (*params, offset, limit),
            )
            columns = [col.name for col in cursor.description]
            return {
                "target_session": session,
                "status": "PARTIAL"
                if unresolved or observed < ACTIVE_SESSION_COUNT + 1
                else "COMPLETE",
                "observed_sessions": observed,
                "unresolved_event_count": unresolved,
                "total": count,
                "items": [
                    dict(zip(columns, row, strict=True)) for row in cursor.fetchall()
                ],
            }
        predicate = """
            FROM stock.limit_stock_day s WHERE s.trade_date = %s
              AND (NOT %s OR cardinality(s.change_kinds) > 0)
              AND (%s::text IS NULL OR %s = ANY(s.change_kinds))
              AND (%s::text IS NULL OR s.source_symbol = %s)
              AND (%s::integer IS NULL OR s.age_latest >= %s)
              AND (%s::integer IS NULL OR s.age_latest <= %s)
              AND (%s::bigint IS NULL OR EXISTS (
                  SELECT 1 FROM stock.limit_event_observation obs
                  JOIN stock.limit_catalyst_link lnk ON lnk.limit_event_id = obs.limit_event_id
                  JOIN stock.catalyst_theme_event te ON te.catalyst_event_id = lnk.catalyst_event_id
                  WHERE obs.trade_date = s.trade_date
                    AND obs.current_symbol = s.source_symbol
                    AND te.theme_id = %s
              ))
        """
        params = (
            session,
            changes_only,
            change_kind,
            change_kind,
            symbol,
            symbol,
            age_min,
            age_min,
            age_max,
            age_max,
            theme_id,
            theme_id,
        )
        if (
            any(
                v is not None for v in (change_kind, symbol, age_min, age_max, theme_id)
            )
            or changes_only
        ):
            cursor.execute(f"SELECT COUNT(*) {predicate}", params)
            (count,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT s.* {predicate}
            ORDER BY {LIMIT_TRACKING_SORTS[sort]}, s.source_symbol OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT m.current_symbol, m.limit_event_id, e.source_symbol AS birth_symbol,
                   e.t0_session, m.age, m.identity_state, e.raw_limit_price,
                   m.restart_anchor_id, m.restart_pullback_session
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE m.trade_date = %s AND m.current_symbol = ANY(%s::text[])
            ORDER BY m.current_symbol, e.t0_session DESC, m.limit_event_id DESC
            """,
            (session, [item["source_symbol"] for item in items]),
        )
        columns = [col.name for col in cursor.description]
        member_rows = cursor.fetchall()
        window = tuple(day for day in sessions if window_start <= day <= session)
        prices = _read_observation_prices(
            cursor,
            symbols=[item["source_symbol"] for item in items],
            sessions=window,
            cutoff=cutoff,
        )
        members: dict[str, list[dict[str, Any]]] = {}
        for row in member_rows:
            member = dict(zip(columns, row, strict=True))
            member_symbol = member["current_symbol"]
            member["return_since_t0"], member["return_since_t0_quality"] = (
                _observed_return(
                    prices.get(member_symbol, {}),
                    member_symbol,
                    member["t0_session"],
                    session,
                    sessions=window,
                )
            )
            members.setdefault(member_symbol, []).append(member)
        daily_context = read_limit_daily_context(
            cursor,
            keys=[(session, item["source_symbol"]) for item in items],
            cutoff=cutoff,
        )
        board_context = read_limit_board_context(
            cursor,
            symbols=[item["source_symbol"] for item in items],
            sessions=[session],
        )
        for item in items:
            item["events"] = members.get(item["source_symbol"], [])
            item["board_context"] = board_context.get((session, item["source_symbol"]))
            item["daily_context"] = daily_context.get((session, item["source_symbol"]))
    return {
        "target_session": session,
        "status": "COMPLETE"
        if observed == ACTIVE_SESSION_COUNT + 1 and not unresolved
        else "PARTIAL",
        "observed_sessions": observed,
        "unresolved_event_count": unresolved,
        "total": count,
        "items": items,
    }
