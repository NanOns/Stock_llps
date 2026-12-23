"""事件催化只读查询与验证节点解析子模块（从 catalysts.py 迁出以控制单文件体积）。"""

from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .fundamental import read_financial_listing_start
from .source_raw import _transaction


def parse_next_check_fields(
    item: Mapping[str, Any], *, label: str = "验证节点"
) -> tuple[datetime | None, date | None, str | None]:
    """解析并校验 next_check_at / next_check_session / next_check_condition。"""
    from .catalysts import _text

    check_at = None
    if item.get("next_check_at") is not None:
        check_at = datetime.fromisoformat(_text(item, "next_check_at", 40))
        if check_at.utcoffset() is None:
            raise ValueError(f"{label}时钟须带时区")
    check_session = (
        date.fromisoformat(_text(item, "next_check_session", 10))
        if item.get("next_check_session") is not None
        else None
    )
    if check_session is not None:
        from stock_a.research.entry import _load_calendar

        if check_session not in _load_calendar(check_session)[3]:
            raise ValueError(f"{label}会话须为官方会话")
    check_condition = (
        _text(item, "next_check_condition", 800)
        if item.get("next_check_condition") is not None
        else None
    )
    return check_at, check_session, check_condition


def read_catalyst_discoveries(
    config: Mapping[str, Any],
    *,
    research_date: date,
    event_type: str | None,
    verification: str | None,
    offset: int,
    limit: int,
    market_cutoff: date,
    view: str | None = None,
    direction: str | None = None,
    source_domain: str | None = None,
) -> dict[str, Any]:
    """读取当日发现或历史事件列表，支持事件类别、来源域、核证状态、传导方向与历史视角筛选。"""
    from .catalysts import (
        _T0_REVIEW_PENDING,
        _day_bounds,
        _market_anchor,
        _records,
        _source_gaps,
        visible_evidence_access,
    )

    start, end = _day_bounds(research_date)
    now = datetime.now(timezone.utc)
    end = min(end, now)
    evidence_cutoff = now if view == "RETROSPECTIVE" else end
    predicate = """
        FROM stock.catalyst_event e
        CROSS JOIN (SELECT %s::timestamptz AS day_start, %s::timestamptz AS day_end, %s::text AS view) bounds
        LEFT JOIN LATERAL (
            SELECT GREATEST(
                CASE WHEN e.accepted_at >= bounds.day_start THEN e.accepted_at END,
                CASE WHEN e.verification_at >= bounds.day_start AND e.verification_at < bounds.day_end
                     THEN e.verification_at END,
                (SELECT MAX(v.access_attested_at) FROM stock.catalyst_evidence v
                 WHERE v.catalyst_event_id = e.catalyst_event_id
                   AND v.access_attested_at >= bounds.day_start AND v.access_attested_at < bounds.day_end
                   AND v.stance IN ('SUPPORT', 'COUNTER')
                   AND NOT EXISTS (
                       SELECT 1 FROM stock.catalyst_evidence earlier
                       WHERE earlier.catalyst_event_id = v.catalyst_event_id
                         AND earlier.stance = v.stance AND earlier.supports_fact = v.supports_fact
                         AND earlier.access_attested_at < bounds.day_start
                   ))
            ) AS change_at
            WHERE bounds.view IS NULL
        ) activity ON TRUE
        WHERE (
            (bounds.view IS NULL AND e.accepted_at < bounds.day_end AND activity.change_at IS NOT NULL)
            OR (bounds.view = 'AS_KNOWN' AND e.accepted_at < bounds.day_end)
            OR (bounds.view = 'RETROSPECTIVE' AND COALESCE(e.occurred_date, e.published_date) <= %s)
        )
          AND (%s::text IS NULL OR e.event_type = %s)
          AND (%s::text IS NULL OR e.source_domain = %s)
          AND (%s::text IS NULL OR EXISTS (
              SELECT 1 FROM stock.catalyst_stock_relation r
              WHERE r.catalyst_event_id = e.catalyst_event_id
                AND r.direction = %s
                AND r.updated_at < %s
          ))
          AND (%s::text IS NULL OR CASE WHEN e.verification_at < %s THEN e.verification_status
                                        ELSE 'UNVERIFIED' END = %s)
    """
    params = (
        start,
        end,
        view,
        research_date,
        event_type,
        event_type,
        source_domain,
        source_domain,
        direction,
        direction,
        evidence_cutoff,
        verification,
        evidence_cutoff,
        verification,
    )
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(f"SELECT COUNT(*) {predicate}", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""SELECT e.*, activity.change_at {predicate}
                ORDER BY COALESCE(activity.change_at, e.accepted_at) DESC, e.catalyst_event_id DESC
                OFFSET %s LIMIT %s""",
            (*params, offset, limit),
        )
        items = _records(cursor)
        event_ids = [item["catalyst_event_id"] for item in items]
        for event in items:
            if (
                event["verification_at"] is None
                or event["verification_at"] >= evidence_cutoff
            ):
                event["verification_status"] = "UNVERIFIED"
                event["verification_at"] = None
        cursor.execute(
            """
            SELECT evidence_id, catalyst_event_id, url, source_name, title, published_at,
                   published_date, access_status, access_attested_at, retrieved_at,
                   supports_fact, stance, accepted_at, first_seen_at
            FROM stock.catalyst_evidence
            WHERE catalyst_event_id = ANY(%s::bigint[]) AND accepted_at < %s
            ORDER BY catalyst_event_id, accepted_at, evidence_id
            """,
            (event_ids, evidence_cutoff),
        )
        evidence_by_event: dict[int, list[dict[str, Any]]] = {}
        for evidence in _records(cursor):
            visible_evidence_access(evidence, before=evidence_cutoff)
            evidence_by_event.setdefault(evidence["catalyst_event_id"], []).append(
                evidence
            )
        for item in items:
            item["evidence"] = evidence_by_event.get(item["catalyst_event_id"], [])
        cursor.execute(
            """
            SELECT source_domain, scope_kind, scope_key, requested_from, requested_through,
                   completed_through, coverage_status, failure_reason, accepted_at,
                   completed_at, query_scope, query_count, result_count
            FROM stock.catalyst_source_coverage
            WHERE accepted_at >= %s AND accepted_at < %s
            ORDER BY source_domain, scope_kind, scope_key, requested_from
            """,
            (start, end),
        )
        coverage = _records(cursor)
        market_coverage = _source_gaps(cursor, day=research_date, before=end)
        market_session = _market_anchor(
            cursor, cutoff=min(research_date, market_cutoff), clock=end
        )
        pending_t0_count = None
        unverified_t0_count = None
        if market_session is not None:
            from .auto_research_admission import admission_tables_ready

            has_admission = admission_tables_ready(cursor)
            pending_sql = (
                f"""
                COUNT(*) FILTER (
                    WHERE ({_T0_REVIEW_PENDING})
                      AND EXISTS (
                          SELECT 1 FROM stock.auto_research_admission_stock adm
                          WHERE adm.research_date = %s
                            AND adm.source_symbol = e.source_symbol
                            AND adm.listing_start_key = COALESCE(e.listing_start::text, '')
                            AND (e.t0_session = %s OR adm.primary_limit_event_id = e.limit_event_id)
                      )
                )
                """
                if has_admission
                else "0::bigint"
            )
            params = (
                (
                    end,
                    end,
                    research_date,
                    market_session,
                    end,
                    min(research_date, market_cutoff),
                    end,
                )
                if has_admission
                else (end, end, min(research_date, market_cutoff), end)
            )
            cursor.execute(
                f"""
                SELECT COUNT(*) FILTER (WHERE {_T0_REVIEW_PENDING}),
                       {pending_sql}
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session
                WHERE e.currently_confirmed AND NOT c.needs_refresh AND c.computed_at < %s
                  AND e.t0_session <= %s AND e.first_recorded_at < %s
                """,
                params,
            )
            unverified_t0_count, pending_t0_count = cursor.fetchone()
    return {
        "research_date": research_date,
        "view": view,
        "cutoff": end,
        "total": total,
        "items": items,
        "coverage": coverage,
        "market_coverage": market_coverage,
        "window_start": start,
        "historical_coverage_recoverable": False,
        "market_session": market_session,
        "unverified_t0_count": unverified_t0_count,
        "pending_t0_count": pending_t0_count,
        "status": "COMPLETE"
        if all(row["coverage_status"] == "COMPLETE" for row in market_coverage)
        else "PARTIAL"
        if total
        or coverage
        or any(row["coverage_status"] != "NOT_COMPUTED" for row in market_coverage)
        else "NOT_COMPUTED",
    }


def read_catalyst_themes(
    config: Mapping[str, Any],
    *,
    research_date: date,
    state: str | None,
    query: str | None,
    offset: int,
    limit: int,
    material_only: bool = False,
    view: str = "AS_KNOWN",
) -> dict[str, Any]:
    """读取主线主题列表，支持状态、关键词、实质变化与历史视角筛选。"""
    from .catalysts import _day_bounds, _records

    _, end = _day_bounds(research_date)
    now = datetime.now(timezone.utc)
    cutoff_clock = now if view == "RETROSPECTIVE" else min(end, now)
    predicate = """
        FROM stock.catalyst_theme t
        JOIN LATERAL (
            SELECT day.* FROM stock.catalyst_theme_day day
            WHERE day.theme_id = t.theme_id AND day.research_date <= %s
              AND day.accepted_at < %s
            ORDER BY day.research_date DESC LIMIT 1
        ) d ON TRUE
        WHERE (%s::text IS NULL OR d.state = %s)
          AND (%s::text IS NULL OR strpos(lower(t.name), lower(%s)) > 0)
          AND (NOT %s OR (d.research_date = %s AND d.change_kind NOT IN ('NO_MATERIAL_CHANGE', 'UNKNOWN')))
    """
    params = (
        research_date,
        cutoff_clock,
        state,
        state,
        query,
        query,
        material_only,
        research_date,
    )
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(f"SELECT COUNT(*) {predicate}", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT d.*, t.name, t.scope_description,
                   d.research_date = %s AS researched_on_date,
                   (SELECT MAX(prior.research_date) FROM stock.catalyst_theme_day prior
                    WHERE prior.theme_id = d.theme_id AND prior.research_date <= d.research_date
                      AND prior.accepted_at < %s
                      AND prior.change_kind NOT IN ('NO_MATERIAL_CHANGE', 'UNKNOWN')) AS latest_change_date
            {predicate}
            ORDER BY d.research_date DESC, d.accepted_at DESC, d.theme_id DESC
            OFFSET %s LIMIT %s
            """,
            (research_date, cutoff_clock, *params, offset, limit),
        )
        items = _records(cursor)
    return {
        "research_date": research_date,
        "view": view,
        "pit_status": "NON_PIT" if view == "RETROSPECTIVE" else "AS_KNOWN",
        "total": total,
        "items": items,
        "status": "PARTIAL" if total else "NOT_COMPUTED",
    }


def read_catalyst_theme(
    config: Mapping[str, Any],
    *,
    research_date: date,
    theme_id: int,
    market_cutoff: date,
    market_session: date | None,
    timeline_offset: int = 0,
    research_offset: int = 0,
    stock_offset: int = 0,
    board_offset: int = 0,
    limit: int = 24,
    view: str = "AS_KNOWN",
) -> dict[str, Any]:
    """读取主题详情、时间线、公司/板块关联与预期差，区分当时已知与当前复盘视角。"""
    from .catalysts import (
        _attach_theme_board_market,
        _attach_theme_stock_market,
        _day_bounds,
        _hypothesis_sources,
        _read_quantitative_expectation,
        _read_theme_market,
        _records,
        _source_gaps,
        visible_evidence_access,
    )

    _, end = _day_bounds(research_date)
    now = datetime.now(timezone.utc)
    end = now if view == "RETROSPECTIVE" else min(end, now)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT d.*, t.theme_id, t.name, t.first_seen_at
            FROM stock.catalyst_theme t
            LEFT JOIN LATERAL (
                SELECT day.* FROM stock.catalyst_theme_day day
                WHERE day.theme_id = t.theme_id AND day.research_date <= %s
                  AND day.accepted_at < %s
                ORDER BY day.research_date DESC LIMIT 1
            ) d ON TRUE
            WHERE t.theme_id = %s AND t.first_seen_at < %s
            """,
            (research_date, end, theme_id, end),
        )
        themes = _records(cursor)
        theme = themes[0] if themes else None
        source_gaps = (
            _source_gaps(
                cursor,
                day=research_date,
                before=end,
                scope_kind="THEME",
                scope_key=str(theme_id),
                initial_from=(theme["research_date"] or research_date)
                if theme
                else research_date,
            )
            if theme
            else []
        )

        hypothesis_sources = _hypothesis_sources(
            cursor, theme.get("hypotheses") if theme else None, before=end
        )
        quantitative = (
            _read_quantitative_expectation(
                cursor,
                themes[0]["quantitative_expectation_id"],
                before=end,
                market_cutoff=min(research_date, market_cutoff),
            )
            if themes and themes[0]["quantitative_expectation_id"] is not None
            else None
        )
        expectation_evidence = None
        if themes and themes[0]["expectation_evidence_id"] is not None:
            cursor.execute(
                """
                SELECT url, title, source_name, published_at, published_date,
                       access_status, access_attested_at, retrieved_at
                FROM stock.catalyst_evidence
                WHERE catalyst_event_id = %s AND evidence_id = %s AND accepted_at < %s
                """,
                (
                    themes[0]["expectation_event_id"],
                    themes[0]["expectation_evidence_id"],
                    end,
                ),
            )
            sources = _records(cursor)
            expectation_evidence = (
                visible_evidence_access(sources[0], before=end) if sources else None
            )

        def page(
            select: str, scope: str, sort: str, args: tuple[Any, ...], offset: int
        ) -> tuple[list[dict[str, Any]], int]:
            cursor.execute(f"SELECT COUNT(*) {scope}", args)
            (total,) = cursor.fetchone()
            cursor.execute(
                f"SELECT {select} {scope} ORDER BY {sort} OFFSET %s LIMIT %s",
                (*args, offset, limit),
            )
            return _records(cursor), total

        timeline, timeline_total = page(
            "e.*, rel.role, rel.linked_at",
            """
            FROM stock.catalyst_theme_event rel JOIN stock.catalyst_event e USING (catalyst_event_id)
            WHERE rel.theme_id = %s AND rel.linked_at < %s AND e.accepted_at < %s
            """,
            "e.accepted_at DESC, e.catalyst_event_id DESC",
            (theme_id, end, end),
            timeline_offset,
        )
        research_history, research_total = page(
            "research_date, accepted_at, market_session, state, change_kind, coverage_status, next_check_status",
            """
            FROM stock.catalyst_theme_day
            WHERE theme_id = %s AND research_date <= %s AND accepted_at < %s
            """,
            "research_date DESC",
            (theme_id, research_date, end),
            research_offset,
        )
        cursor.execute(
            """
            SELECT catalyst_event_id, evidence_id, url, title, source_name, stance,
                   supports_fact, access_status, access_attested_at, retrieved_at,
                   published_at, published_date, accepted_at, first_seen_at
            FROM stock.catalyst_evidence
            WHERE catalyst_event_id = ANY(%s::bigint[]) AND accepted_at < %s
            ORDER BY catalyst_event_id, accepted_at, evidence_id
            """,
            ([event["catalyst_event_id"] for event in timeline], end),
        )
        evidence_by_event: dict[int, list[dict[str, Any]]] = {}
        for source in _records(cursor):
            visible_evidence_access(source, before=end)
            evidence_by_event.setdefault(source["catalyst_event_id"], []).append(source)
        for event in timeline:
            event["evidence"] = evidence_by_event.get(event["catalyst_event_id"], [])
            if event["verification_at"] is None or event["verification_at"] >= end:
                event["verification_status"] = "UNVERIFIED"
                event["verification_at"] = None
        stock_relations, stock_total = page(
            """
                   s.source_symbol, s.listing_start, s.relation_kind, s.direction, s.mechanism,
                   s.confidence, s.updated_at, e.title AS event_title,
                   v.title, v.url, v.access_status, v.access_attested_at, v.retrieved_at,
                   v.published_at, v.published_date, v.first_seen_at, s.catalyst_event_id
            """,
            """
            FROM stock.catalyst_theme_event t
            JOIN stock.catalyst_stock_relation s USING (catalyst_event_id)
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE t.theme_id = %s AND t.linked_at < %s AND s.updated_at < %s
              AND e.accepted_at < %s AND v.accepted_at < %s
            """,
            "s.updated_at DESC, s.source_symbol, s.catalyst_event_id",
            (theme_id, end, end, end, end),
            stock_offset,
        )
        for relation_row in stock_relations:
            visible_evidence_access(relation_row, before=end)
        boards, board_total = page(
            """
            b.board_kind, b.board_native_id, b.board_name, b.mechanism,
            b.linked_at, evidence.url, evidence.title
            """,
            """
            FROM stock.catalyst_board_relation b
            JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
            WHERE b.theme_id = %s AND b.linked_at < %s AND evidence.accepted_at < %s
            """,
            "b.board_kind, b.board_native_id",
            (theme_id, end, end),
            board_offset,
        )
        cursor.execute(
            """
            SELECT MAX(research_date) FROM stock.catalyst_theme_day
            WHERE theme_id = %s AND research_date <= %s AND accepted_at < %s
              AND change_kind NOT IN ('NO_MATERIAL_CHANGE', 'UNKNOWN')
            """,
            (theme_id, research_date, end),
        )
        (latest_change_date,) = cursor.fetchone()
        node_event = None
        if theme and theme["next_check_event_id"] is not None:
            cursor.execute(
                """
                SELECT f.catalyst_event_id, f.title AS event_title, v.title, v.url, v.stance, rel.role,
                       v.published_at, v.published_date, v.first_seen_at, v.access_attested_at
                FROM stock.catalyst_theme_event rel
                JOIN stock.catalyst_event f USING (catalyst_event_id)
                JOIN stock.catalyst_evidence v USING (catalyst_event_id)
                WHERE rel.theme_id = %s AND f.catalyst_event_id = %s
                  AND GREATEST(rel.linked_at, f.accepted_at, v.accepted_at) < %s
                  AND v.access_status = 'ACCESSED' AND v.access_attested_at < %s
                  AND v.stance IN ('SUPPORT', 'COUNTER')
                ORDER BY v.evidence_id
                """,
                (theme_id, theme["next_check_event_id"], end, end),
            )
            node_event = _records(cursor)
        market = _read_theme_market(
            cursor,
            theme_id=theme_id,
            session=market_session,
            before=end,
            cutoff=market_cutoff,
        )
        if market_session is not None and stock_relations:
            _attach_theme_stock_market(
                cursor,
                stock_relations,
                session=market_session,
                before=end,
                cutoff=market_cutoff,
            )
        if market_session is not None and boards:
            _attach_theme_board_market(
                cursor, boards, session=market_session, before=end, cutoff=market_cutoff
            )
    if theme is not None:
        theme["theme_id"] = theme_id
        theme["researched_on_date"] = theme["research_date"] == research_date
        theme["next_check_due"] = bool(
            theme["next_check_status"] == "PENDING"
            and (
                theme["next_check_at"] is not None
                and theme["next_check_at"] < end
                or theme["next_check_session"] is not None
                and market_session is not None
                and theme["next_check_session"] <= market_session
            )
        )
    return {
        "research_date": research_date,
        "view": view,
        "pit_status": "NON_PIT" if view == "RETROSPECTIVE" else "AS_KNOWN",
        "theme": theme,
        "source_gaps": source_gaps,
        "market_session": market_session,
        "market": market,
        "latest_change_date": latest_change_date,
        "node_evidence": node_event,
        "hypothesis_sources": hypothesis_sources,
        "expectation_evidence": expectation_evidence,
        "quantitative_expectation": quantitative,
        "timeline": timeline,
        "research_history": research_history,
        "stock_relations": stock_relations,
        "boards": boards,
        "pagination": {
            "limit": limit,
            "timeline": {"offset": timeline_offset, "total": timeline_total},
            "research": {"offset": research_offset, "total": research_total},
            "stocks": {"offset": stock_offset, "total": stock_total},
            "boards": {"offset": board_offset, "total": board_total},
        },
        "status": "PARTIAL" if theme and theme["research_date"] else "NOT_COMPUTED",
    }


def read_catalyst_stock(
    config: Mapping[str, Any],
    *,
    research_date: date,
    symbol: str,
    offset: int = 0,
    limit: int = 24,
    through: datetime | None = None,
    market_cutoff: date | None = None,
    view: str = "AS_KNOWN",
    relation_kind: str | None = None,
    report_end: date | None = None,
) -> dict[str, Any]:
    """读取个股事件关系、公司研究与基本面变化，支持关系类别、报告期与历史视角筛选。"""
    from .catalysts import (
        _day_bounds,
        _market_anchor,
        _records,
        _source_gaps,
        read_stock_review,
        visible_evidence_access,
    )

    _, end = _day_bounds(research_date)
    now = datetime.now(timezone.utc)
    end = (through or now) if view == "RETROSPECTIVE" else min(end, through or now)
    with _transaction(config, write=False) as (_, cursor, _):
        market_session = (
            _market_anchor(
                cursor, cutoff=market_cutoff, clock=end, through=research_date
            )
            if market_cutoff is not None
            else None
        )
        listing_start = read_financial_listing_start(
            cursor, symbol=symbol, as_of=research_date, cutoff=end
        )
        cursor.execute(
            """
            SELECT (
                SELECT COUNT(*) FROM stock.catalyst_stock_relation r
                JOIN stock.catalyst_event e USING (catalyst_event_id)
                JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
                WHERE r.source_symbol = %s AND r.listing_start = %s AND r.updated_at < %s
                  AND e.accepted_at < %s AND v.accepted_at < %s
                  AND (%s::text IS NULL OR r.relation_kind = %s)
            ), (
                SELECT COUNT(*) FROM stock.fund_change_fact
                WHERE source_symbol = %s AND listing_start = %s
                  AND report_end <= %s AND available_at < %s
                  AND (%s::date IS NULL OR report_end = %s)
            )
            """,
            (
                symbol,
                listing_start,
                end,
                end,
                end,
                relation_kind,
                relation_kind,
                symbol,
                listing_start,
                research_date,
                end,
                report_end,
                report_end,
            ),
        )
        event_total, financial_total = cursor.fetchone()
        cursor.execute(
            """
            SELECT r.*, e.title, e.fact_summary, e.published_date, e.published_at, e.first_seen_at,
                   CASE WHEN e.verification_at < %s THEN e.verification_status ELSE 'UNVERIFIED' END AS verification_status,
                   evidence.url, evidence.stance, evidence.access_status,
                   evidence.access_attested_at, evidence.retrieved_at
            FROM stock.catalyst_stock_relation r
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
            WHERE r.source_symbol = %s AND r.listing_start = %s AND r.updated_at < %s
              AND e.accepted_at < %s AND evidence.accepted_at < %s
              AND (%s::text IS NULL OR r.relation_kind = %s)
            ORDER BY r.updated_at DESC, r.catalyst_event_id DESC OFFSET %s LIMIT %s
            """,
            (
                end,
                symbol,
                listing_start,
                end,
                end,
                end,
                relation_kind,
                relation_kind,
                offset,
                limit,
            ),
        )
        items = [visible_evidence_access(row, before=end) for row in _records(cursor)]
        cursor.execute(
            """
            SELECT family, report_end, available_at, metric_code, comparison_kind,
                   change_kind, prior_report_end, prior_value, current_value,
                   delta_value, native_relative_change, delta_unit, quality, reason
            FROM stock.fund_change_fact
            WHERE source_symbol = %s AND listing_start = %s
              AND report_end <= %s AND available_at < %s
              AND (%s::date IS NULL OR report_end = %s)
            ORDER BY available_at DESC, report_end DESC, family, metric_code, comparison_kind
            OFFSET %s LIMIT %s
            """,
            (
                symbol,
                listing_start,
                research_date,
                end,
                report_end,
                report_end,
                offset,
                limit,
            ),
        )
        financial_changes = _records(cursor)
        source_gaps = (
            _source_gaps(
                cursor,
                day=research_date,
                before=end,
                scope_kind="STOCK",
                scope_key=symbol,
                listing_start=listing_start,
                initial_from=max(listing_start, research_date - timedelta(days=29)),
            )
            if through is not None and listing_start is not None
            else []
        )
        review = read_stock_review(
            cursor,
            symbol=symbol,
            listing_start=listing_start,
            research_date=research_date,
            before=end,
        )
    return {
        "research_date": research_date,
        "view": view,
        "pit_status": "NON_PIT" if view == "RETROSPECTIVE" else "AS_KNOWN",
        "market_session": market_session,
        "source_symbol": symbol,
        "items": items,
        "financial_changes": financial_changes,
        **({"source_gaps": source_gaps} if through is not None else {}),
        "event_total": event_total,
        "financial_total": financial_total,
        "review": review,
        "status": "PARTIAL"
        if event_total or financial_total or review
        else "NOT_COMPUTED",
    }
