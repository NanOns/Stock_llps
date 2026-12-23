"""涨停专题只读列表查询子模块（从 limit_research.py 迁出以控制单文件体积）。"""

from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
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
    theme_scope: str = "VERIFIED_INDUSTRY",
    board_kind: str | None = None,
    board_native_id: str | None = None,
    research_date: date | None = None,
) -> dict[str, Any]:
    """在同一只读事务内读取追踪总数、页和每只股票的独立样本，支持日龄区间、板块与主题筛选。"""
    from .catalysts import _T0_DISPOSITION_VALID
    from .limit_commonality import resolve_r03_board_snapshots_batch_in_cursor
    from .limit_commonality_theme import VERIFIED_RELATION_STRICT_COND
    from .limit_research import (
        LIMIT_TRACKING_SORTS,
        _TRACKING_BIRTHS_CURRENT,
        _TRACKING_KEYS_COMPLETE,
        _observed_return,
        _read_observation_prices,
        read_limit_board_context,
        read_limit_daily_context,
    )

    if theme_scope not in {"VERIFIED_INDUSTRY", "ATTRIBUTED_EVENT"}:
        raise ValueError("主题筛选口径仅支持 VERIFIED_INDUSTRY / ATTRIBUTED_EVENT。")
    if (board_kind is None) != (board_native_id is None):
        raise ValueError("按板块筛选追踪池时须同时指定 board_kind 与 board_native_id。")
    if board_kind is not None and board_kind not in {"INDUSTRY", "CONCEPT"}:
        raise ValueError("板块筛选类型仅支持 INDUSTRY / CONCEPT。")
    board_filter_active = bool(board_kind and board_native_id)
    theme_filter_active = theme_id is not None
    group_filter_active = board_filter_active or theme_filter_active
    if unresolved_only and group_filter_active:
        raise ValueError("未解析身份样本暂不支持板块或主题筛选。")

    china_tz = timezone(timedelta(hours=8))
    effective_research_date = (
        research_date
        if research_date is not None and research_date > session
        else session
    )
    evidence_clock_mode = (
        "RETROSPECTIVE_RESEARCH_DATE"
        if effective_research_date > session
        else "AS_OF_SESSION"
    )
    evidence_clock_end = datetime.combine(
        effective_research_date, time(23, 59, 59, 999999), tzinfo=china_tz
    )
    review_deadline = datetime.combine(
        effective_research_date + timedelta(days=1), time.min, tzinfo=china_tz
    )
    verified_rel_sql = VERIFIED_RELATION_STRICT_COND.replace(
        "%(clock)s", "clock_ctx.evidence_clock"
    )

    board_obs_exists_sql = """
        EXISTS (
            SELECT 1
            FROM unnest(%s::date[], %s::bigint[]) AS bb(trade_date, snapshot_id)
            JOIN stock.tdx_sector_catalog b_tc
              ON b_tc.snapshot_id = bb.snapshot_id
             AND b_tc.board_kind = %s
             AND b_tc.board_native_id = %s
            JOIN stock.tdx_sector_members b_tm
              ON b_tm.catalog_id = b_tc.id
             AND b_tm.source_symbol = e.source_symbol
            WHERE bb.trade_date = e.t0_session
        )
    """
    verified_theme_obs_exists_sql = f"""
        EXISTS (
            SELECT 1
            FROM (SELECT %s::timestamptz AS evidence_clock) clock_ctx
            JOIN stock.catalyst_theme_event te
              ON te.theme_id = %s
             AND te.role <> 'COUNTER'
             AND te.linked_at <= clock_ctx.evidence_clock
            JOIN stock.catalyst_event ev
              ON ev.catalyst_event_id = te.catalyst_event_id
            JOIN stock.catalyst_stock_relation sr
              ON sr.catalyst_event_id = te.catalyst_event_id
             AND sr.source_symbol = e.source_symbol
             AND e.listing_start IS NOT NULL
             AND sr.listing_start = e.listing_start
             AND sr.direction = 'POSITIVE'
            JOIN stock.catalyst_evidence ce
              ON ce.catalyst_event_id = sr.catalyst_event_id
             AND ce.evidence_id = sr.evidence_id
            WHERE {verified_rel_sql}
        )
    """
    attributed_theme_obs_exists_sql = f"""
        EXISTS (
            SELECT 1
            FROM (SELECT %s::timestamptz AS review_before) review_clock
            JOIN stock.limit_catalyst_assessment a
              ON a.limit_event_id = e.limit_event_id
             AND a.research_date <= %s
             AND a.accepted_at < review_clock.review_before
             AND a.review_status IN ('REVIEWED', 'SHARED_REVIEW')
             AND a.analysis_cutoff >= e.evidence_changed_at
            JOIN stock.limit_catalyst_link lnk
              ON lnk.limit_event_id = a.limit_event_id
             AND lnk.research_date = a.research_date
             AND lnk.role IN ('SUPPORT', 'CONTEXT')
            JOIN stock.catalyst_theme_event te
              ON te.catalyst_event_id = lnk.catalyst_event_id
             AND te.theme_id = %s
             AND te.role <> 'COUNTER'
             AND te.linked_at < review_clock.review_before
            JOIN stock.catalyst_event ev
              ON ev.catalyst_event_id = lnk.catalyst_event_id
             AND ev.accepted_at < review_clock.review_before
            JOIN stock.catalyst_evidence ce
              ON ce.catalyst_event_id = lnk.catalyst_event_id
             AND ce.evidence_id = lnk.evidence_id
             AND ce.accepted_at < review_clock.review_before
             AND ce.stance <> 'COUNTER'
            WHERE ({_T0_DISPOSITION_VALID})
        )
    """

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
        window = tuple(day for day in sessions if window_start <= day <= session)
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

        filter_coverage: dict[str, Any] = {
            "group_filter_active": group_filter_active,
            "evidence_clock_mode": evidence_clock_mode,
            "effective_research_date": effective_research_date,
            "board_filter": None,
            "theme_filter": None,
        }
        board_binding_unknown = False
        board_binding_partial = False
        bound_snaps: dict[date, int] = {}
        if board_filter_active:
            snaps_map = resolve_r03_board_snapshots_batch_in_cursor(
                cursor, sessions=window
            )
            bound_snaps = {
                day: snaps_map[day][str(board_kind)]
                for day in window
                if snaps_map.get(day, {}).get(str(board_kind)) is not None
            }
            unique_sids = sorted(set(bound_snaps.values()))
            catalog_sids: set[int] = set()
            board_name: str | None = None
            if unique_sids:
                cursor.execute(
                    """
                    SELECT snapshot_id, board_name
                    FROM stock.tdx_sector_catalog
                    WHERE snapshot_id = ANY(%s::bigint[])
                      AND board_kind = %s
                      AND board_native_id = %s
                    ORDER BY snapshot_id DESC
                    """,
                    (unique_sids, board_kind, board_native_id),
                )
                for sid, bname in cursor.fetchall():
                    catalog_sids.add(int(sid))
                    if board_name is None and bname:
                        board_name = str(bname)
            catalog_sessions = sum(
                1 for sid in bound_snaps.values() if sid in catalog_sids
            )
            if not bound_snaps:
                binding_status = "UNKNOWN_BINDING_MISSING"
                board_binding_unknown = True
            elif catalog_sessions == 0:
                binding_status = "UNKNOWN_CATALOG_MISSING"
                board_binding_unknown = True
            elif len(bound_snaps) < len(window) or catalog_sessions < len(window):
                binding_status = "PARTIAL_BINDING"
                board_binding_partial = True
            else:
                binding_status = "COMPLETE_BINDING"
            filter_coverage["board_filter"] = {
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "window_sessions": len(window),
                "bound_sessions": len(bound_snaps),
                "catalog_found_sessions": catalog_sessions,
                "binding_status": binding_status,
                "pit_note": "按各活动 T0 出生当日合法 R03 目标日历史成员快照筛选（NON_PIT），不以当前观察日成员覆盖历史。",
            }
            if board_binding_unknown:
                return {
                    "target_session": session,
                    "status": "UNKNOWN",
                    "observed_sessions": observed,
                    "unresolved_event_count": unresolved,
                    "filter_coverage": filter_coverage,
                    "total": None,
                    "items": [],
                }

        if theme_filter_active:
            cursor.execute(
                "SELECT theme_id, name FROM stock.catalyst_theme WHERE theme_id = %s",
                (theme_id,),
            )
            trow = cursor.fetchone()
            theme_name = str(trow[1]) if trow and trow[1] else None
            # 统计当前活跃池中该主题的正向/负向/反证争议/待核关系事件数，严格分列不混用
            cursor.execute(
                f"""
                WITH clock_ctx AS (SELECT %s::timestamptz AS evidence_clock),
                active_events AS (
                    SELECT DISTINCT obs.limit_event_id, e.source_symbol, e.listing_start
                    FROM stock.limit_event_observation obs
                    JOIN stock.limit_research_event e USING (limit_event_id)
                    WHERE obs.trade_date = %s AND obs.current_symbol IS NOT NULL
                )
                SELECT
                    COUNT(DISTINCT ae.limit_event_id) FILTER (
                        WHERE te.role <> 'COUNTER'
                          AND te.linked_at <= clock_ctx.evidence_clock
                          AND sr.direction = 'POSITIVE'
                          AND ({verified_rel_sql})
                    ) AS verified_positive_events,
                    COUNT(DISTINCT ae.limit_event_id) FILTER (
                        WHERE te.role <> 'COUNTER'
                          AND te.linked_at <= clock_ctx.evidence_clock
                          AND sr.direction = 'NEGATIVE'
                          AND ({verified_rel_sql})
                    ) AS verified_negative_events,
                    COUNT(DISTINCT ae.limit_event_id) FILTER (
                        WHERE te.linked_at <= clock_ctx.evidence_clock
                          AND (
                              te.role = 'COUNTER'
                              OR ce.stance = 'COUNTER'
                              OR sr.confidence = 'DISPUTED'
                              OR EXISTS (
                                  SELECT 1
                                  FROM stock.catalyst_event counter_ev
                                  JOIN stock.catalyst_evidence counter_ce
                                    ON counter_ce.catalyst_event_id = counter_ev.catalyst_event_id
                                  WHERE counter_ev.related_event_id = ev.catalyst_event_id
                                    AND counter_ev.relation_type = 'COUNTER'
                                    AND counter_ev.verification_status = 'VERIFIED'
                                    AND counter_ev.verification_at IS NOT NULL
                                    AND counter_ev.verification_at <= clock_ctx.evidence_clock
                                    AND counter_ev.accepted_at <= clock_ctx.evidence_clock
                                    AND counter_ce.access_status = 'ACCESSED'
                                    AND counter_ce.stance = 'SUPPORT'
                                    AND counter_ce.retrieved_at IS NOT NULL
                                    AND counter_ce.retrieved_at <= clock_ctx.evidence_clock
                                    AND counter_ce.access_attested_at IS NOT NULL
                                    AND counter_ce.access_attested_at <= clock_ctx.evidence_clock
                              )
                          )
                    ) AS disputed_or_counter_events,
                    COUNT(DISTINCT ae.limit_event_id) FILTER (
                        WHERE te.role <> 'COUNTER'
                          AND te.linked_at <= clock_ctx.evidence_clock
                          AND sr.confidence <> 'DISPUTED'
                          AND ce.stance <> 'COUNTER'
                          AND NOT ({verified_rel_sql})
                    ) AS candidate_unverified_events
                FROM active_events ae
                CROSS JOIN clock_ctx
                JOIN stock.catalyst_theme_event te ON te.theme_id = %s
                JOIN stock.catalyst_event ev ON ev.catalyst_event_id = te.catalyst_event_id
                JOIN stock.catalyst_stock_relation sr
                  ON sr.catalyst_event_id = te.catalyst_event_id
                 AND sr.source_symbol = ae.source_symbol
                 AND ae.listing_start IS NOT NULL
                 AND sr.listing_start = ae.listing_start
                JOIN stock.catalyst_evidence ce
                  ON ce.catalyst_event_id = sr.catalyst_event_id
                 AND ce.evidence_id = sr.evidence_id
                """,
                (evidence_clock_end, session, theme_id),
            )
            tcounts = cursor.fetchone() or (0, 0, 0, 0)
            filter_coverage["theme_filter"] = {
                "theme_id": theme_id,
                "theme_name": theme_name,
                "theme_scope": theme_scope,
                "evidence_clock_mode": evidence_clock_mode,
                "effective_research_date": effective_research_date,
                "verified_positive_events": int(tcounts[0] or 0),
                "verified_negative_events": int(tcounts[1] or 0),
                "disputed_or_counter_events": int(tcounts[2] or 0),
                "candidate_unverified_events": int(tcounts[3] or 0),
                "pit_note": (
                    "仅匹配已核证正向产业关系且原文/核证时钟不晚于所选截止；负向、反证与待核单列不混入。"
                    if theme_scope == "VERIFIED_INDUSTRY"
                    else "仅匹配有效已归因事件聚类（排除 COUNTER 与失效归因），研究时钟不晚于所选截止。"
                ),
            }

        obs_filter_clauses: list[str] = []
        obs_filter_params: list[Any] = []
        if board_filter_active:
            bound_pairs = sorted(bound_snaps.items())
            obs_filter_clauses.append(board_obs_exists_sql)
            obs_filter_params.extend(
                [
                    [d for d, _ in bound_pairs],
                    [int(sid) for _, sid in bound_pairs],
                    board_kind,
                    board_native_id,
                ]
            )
        if theme_filter_active:
            if theme_scope == "VERIFIED_INDUSTRY":
                obs_filter_clauses.append(verified_theme_obs_exists_sql)
                obs_filter_params.extend([evidence_clock_end, theme_id])
            else:
                obs_filter_clauses.append(attributed_theme_obs_exists_sql)
                obs_filter_params.extend(
                    [review_deadline, effective_research_date, theme_id]
                )

        group_exists_sql = ""
        if obs_filter_clauses:
            joined_obs_cond = " AND ".join(obs_filter_clauses)
            group_exists_sql = f"""
              AND EXISTS (
                  SELECT 1
                  FROM stock.limit_event_observation obs
                  JOIN stock.limit_research_event e
                    ON e.limit_event_id = obs.limit_event_id
                  WHERE obs.trade_date = s.trade_date
                    AND obs.current_symbol = s.source_symbol
                    AND {joined_obs_cond}
              )
            """

        predicate = f"""
            FROM stock.limit_stock_day s WHERE s.trade_date = %s
              AND (NOT %s OR cardinality(s.change_kinds) > 0)
              AND (%s::text IS NULL OR %s = ANY(s.change_kinds))
              AND (%s::text IS NULL OR s.source_symbol = %s)
              AND (%s::integer IS NULL OR s.age_latest >= %s)
              AND (%s::integer IS NULL OR s.age_latest <= %s)
              {group_exists_sql}
        """
        params: tuple[Any, ...] = (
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
            *obs_filter_params,
        )
        if (
            any(v is not None for v in (change_kind, symbol, age_min, age_max))
            or changes_only
            or group_filter_active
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

        match_expr = " AND ".join(obs_filter_clauses) if obs_filter_clauses else "TRUE"
        cursor.execute(
            f"""
            SELECT m.current_symbol, m.limit_event_id, e.source_symbol AS birth_symbol,
                   e.t0_session, m.age, m.identity_state, e.raw_limit_price,
                   m.restart_anchor_id, m.restart_pullback_session,
                   ({match_expr}) AS matches_group_filter
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE m.trade_date = %s AND m.current_symbol = ANY(%s::text[])
            ORDER BY m.current_symbol, e.t0_session DESC, m.limit_event_id DESC
            """,
            (*obs_filter_params, session, [item["source_symbol"] for item in items]),
        )
        columns = [col.name for col in cursor.description]
        member_rows = cursor.fetchall()
        prices = _read_observation_prices(
            cursor,
            symbols=[item["source_symbol"] for item in items],
            sessions=window,
            cutoff=cutoff,
        )
        members: dict[str, list[dict[str, Any]]] = {}
        for row in member_rows:
            member = dict(zip(columns, row, strict=True))
            member["matches_group_filter"] = bool(member.get("matches_group_filter"))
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
            ev_list = members.get(item["source_symbol"], [])
            matched_events = [ev for ev in ev_list if ev["matches_group_filter"]]
            latest_matched = matched_events[0] if matched_events else None
            item["events"] = ev_list
            item["group_filter_active"] = group_filter_active
            item["matched_event_count"] = len(matched_events)
            item["latest_matched_t0_event_id"] = (
                latest_matched["limit_event_id"] if latest_matched else None
            )
            item["latest_matched_t0_session"] = (
                latest_matched["t0_session"] if latest_matched else None
            )
            item["latest_matched_age"] = (
                latest_matched["age"] if latest_matched else None
            )
            item["latest_t0_matches_filter"] = (
                bool(
                    latest_matched
                    and latest_matched["limit_event_id"]
                    == item.get("latest_t0_event_id")
                )
                if group_filter_active
                else True
            )
            item["board_context"] = board_context.get((session, item["source_symbol"]))
            item["daily_context"] = daily_context.get((session, item["source_symbol"]))
    return {
        "target_session": session,
        "status": "COMPLETE"
        if observed == ACTIVE_SESSION_COUNT + 1
        and not unresolved
        and not board_binding_partial
        else "PARTIAL",
        "observed_sessions": observed,
        "unresolved_event_count": unresolved,
        "filter_coverage": filter_coverage,
        "total": count,
        "items": items,
    }
