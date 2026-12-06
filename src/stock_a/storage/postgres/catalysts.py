"""事件催化的结构化提交与只读事实。"""

from collections.abc import Mapping
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from stock_a.sources.baostock.identity import normalize_baostock_symbol

from .fundamental import read_financial_listing_start
from .source_raw import _transaction


SOURCE_DOMAINS = {"POLICY", "INDUSTRY", "COMPANY_DISCLOSURE", "OVERSEAS"}
_CHINA_TIME = timezone(timedelta(hours=8))


def _records(cursor: Any) -> list[dict[str, Any]]:
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _day_bounds(research_date: date) -> tuple[datetime, datetime]:
    start = datetime.combine(research_date, time.min, tzinfo=_CHINA_TIME)
    return start, start + timedelta(days=1)


def read_catalyst_discoveries(
    config: Mapping[str, Any],
    *,
    research_date: date,
    event_type: str | None,
    verification: str | None,
    offset: int,
    limit: int,
    market_cutoff: date,
) -> dict[str, Any]:
    start, end = _day_bounds(research_date)
    predicate = """
        FROM stock.catalyst_event e
        WHERE e.accepted_at >= %s AND e.accepted_at < %s
          AND (%s::text IS NULL OR e.event_type = %s)
          AND (%s::text IS NULL OR e.verification_status = %s)
    """
    params = (start, end, event_type, event_type, verification, verification)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(f"SELECT COUNT(*) {predicate}", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"SELECT e.* {predicate} ORDER BY e.accepted_at DESC, e.catalyst_event_id DESC OFFSET %s LIMIT %s",
            (*params, offset, limit),
        )
        items = _records(cursor)
        event_ids = [item["catalyst_event_id"] for item in items]
        cursor.execute(
            """
            SELECT evidence_id, catalyst_event_id, url, source_name, title, published_at,
                   published_date, access_status, supports_fact, stance, accepted_at
            FROM stock.catalyst_evidence
            WHERE catalyst_event_id = ANY(%s::bigint[]) AND accepted_at < %s
            ORDER BY catalyst_event_id, accepted_at, evidence_id
            """,
            (event_ids, end),
        )
        evidence_by_event: dict[int, list[dict[str, Any]]] = {}
        for evidence in _records(cursor):
            evidence_by_event.setdefault(evidence["catalyst_event_id"], []).append(
                evidence
            )
        for item in items:
            item["evidence"] = evidence_by_event.get(item["catalyst_event_id"], [])
        cursor.execute(
            """
            SELECT source_domain, scope_kind, scope_key, requested_from, requested_through,
                   completed_through, coverage_status, failure_reason, accepted_at
            FROM stock.catalyst_source_coverage
            WHERE accepted_at >= %s AND accepted_at < %s
            ORDER BY source_domain, scope_kind, scope_key, requested_from
            """,
            (start, end),
        )
        coverage = _records(cursor)
        cursor.execute(
            """
            SELECT MAX(trade_date)
            FROM stock.limit_research_coverage_day
            WHERE trade_date <= %s AND assessment_status = 'COMPLETE'
              AND NOT needs_refresh AND computed_at < %s
            """,
            (min(research_date, market_cutoff), end),
        )
        (market_session,) = cursor.fetchone()
        cursor.execute(
            """
            SELECT COUNT(*) FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session
            WHERE e.currently_confirmed AND NOT c.needs_refresh AND c.computed_at < %s
              AND e.t0_session <= %s AND e.first_recorded_at < %s
              AND NOT EXISTS (
                  SELECT 1 FROM stock.limit_catalyst_assessment a
                  WHERE a.limit_event_id = e.limit_event_id AND a.review_status = 'REVIEWED'
                    AND a.accepted_at < %s AND a.analysis_cutoff >= e.first_recorded_at
              )
            """,
            (end, min(research_date, market_cutoff), end, end),
        )
        (pending_t0_count,) = cursor.fetchone()
    return {
        "research_date": research_date,
        "cutoff": end,
        "total": total,
        "items": items,
        "coverage": coverage,
        "market_session": market_session,
        "pending_t0_count": pending_t0_count if market_session is not None else None,
        "status": "PARTIAL" if total or coverage else "NOT_COMPUTED",
    }


def read_catalyst_themes(
    config: Mapping[str, Any],
    *,
    research_date: date,
    state: str | None,
    query: str | None,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    _, end = _day_bounds(research_date)
    predicate = """
        FROM stock.catalyst_theme_day d JOIN stock.catalyst_theme t USING (theme_id)
        WHERE d.research_date = %s AND d.accepted_at < %s
          AND (%s::text IS NULL OR d.state = %s)
          AND (%s::text IS NULL OR strpos(lower(t.name), lower(%s)) > 0)
    """
    params = (research_date, end, state, state, query, query)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(f"SELECT COUNT(*) {predicate}", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT d.*, t.name, t.scope_description {predicate}
            ORDER BY d.accepted_at DESC, d.theme_id DESC OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        items = _records(cursor)
    return {
        "research_date": research_date,
        "total": total,
        "items": items,
        "status": "PARTIAL" if total else "NOT_COMPUTED",
    }


def read_catalyst_theme(
    config: Mapping[str, Any], *, research_date: date, theme_id: int
) -> dict[str, Any]:
    _, end = _day_bounds(research_date)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT t.theme_id, t.name, t.first_seen_at, d.*
            FROM stock.catalyst_theme t LEFT JOIN stock.catalyst_theme_day d
              ON d.theme_id = t.theme_id AND d.research_date = %s AND d.accepted_at < %s
            WHERE t.theme_id = %s AND t.first_seen_at < %s
            """,
            (research_date, end, theme_id, end),
        )
        themes = _records(cursor)
        cursor.execute(
            """
            SELECT e.*, rel.role, rel.linked_at
            FROM stock.catalyst_theme_event rel JOIN stock.catalyst_event e USING (catalyst_event_id)
            WHERE rel.theme_id = %s AND rel.linked_at < %s AND e.accepted_at < %s
            ORDER BY e.accepted_at DESC, e.catalyst_event_id DESC LIMIT 100
            """,
            (theme_id, end, end),
        )
        timeline = _records(cursor)
        cursor.execute(
            """
            SELECT catalyst_event_id, evidence_id, url, title, source_name, stance,
                   supports_fact, access_status, published_at, published_date, accepted_at
            FROM stock.catalyst_evidence
            WHERE catalyst_event_id = ANY(%s::bigint[]) AND accepted_at < %s
            ORDER BY catalyst_event_id, accepted_at, evidence_id
            """,
            ([event["catalyst_event_id"] for event in timeline], end),
        )
        evidence_by_event: dict[int, list[dict[str, Any]]] = {}
        for source in _records(cursor):
            evidence_by_event.setdefault(source["catalyst_event_id"], []).append(source)
        for event in timeline:
            event["evidence"] = evidence_by_event.get(event["catalyst_event_id"], [])
        cursor.execute(
            """
            SELECT s.source_symbol, s.relation_kind, s.direction, s.mechanism,
                   s.confidence, s.updated_at, e.title AS event_title,
                   v.title, v.url, v.access_status
            FROM stock.catalyst_theme_event t
            JOIN stock.catalyst_stock_relation s USING (catalyst_event_id)
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE t.theme_id = %s AND t.linked_at < %s AND s.updated_at < %s
              AND e.accepted_at < %s AND v.accepted_at < %s
            ORDER BY s.updated_at DESC, s.source_symbol, s.catalyst_event_id
            LIMIT 101
            """,
            (theme_id, end, end, end, end),
        )
        stock_relations = _records(cursor)
        cursor.execute(
            """
            SELECT b.board_kind, b.board_native_id, b.board_name, b.mechanism,
                   b.linked_at, evidence.url, evidence.title
            FROM stock.catalyst_board_relation b
            JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
            WHERE b.theme_id = %s AND b.linked_at < %s AND evidence.accepted_at < %s
            ORDER BY b.board_kind, b.board_native_id
            """,
            (theme_id, end, end),
        )
        boards = _records(cursor)
    theme = themes[0] if themes else None
    if theme is not None:
        theme["theme_id"] = theme_id
    return {
        "research_date": research_date,
        "theme": theme,
        "timeline": timeline,
        "stock_relations": stock_relations[:100],
        "boards": boards,
        "stock_relations_truncated": len(stock_relations) > 100,
        "status": "PARTIAL" if theme and theme["research_date"] else "NOT_COMPUTED",
    }


def read_catalyst_board(
    config: Mapping[str, Any],
    *,
    research_date: date,
    board_kind: str,
    board_native_id: str,
) -> dict[str, Any]:
    """按现役板块原生键读取截点前实际登记的主题。"""
    _, end = _day_bounds(research_date)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT t.theme_id, t.name, b.mechanism, b.linked_at
            FROM stock.catalyst_board_relation b
            JOIN stock.catalyst_theme t USING (theme_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE b.board_kind = %s AND b.board_native_id = %s
              AND b.linked_at < %s AND v.accepted_at < %s
            ORDER BY b.linked_at DESC, t.theme_id LIMIT 100
            """,
            (board_kind, board_native_id, end, end),
        )
        items = _records(cursor)
    return {
        "research_date": research_date,
        "items": items,
        "status": "PARTIAL" if items else "NOT_COMPUTED",
    }


def read_catalyst_stock(
    config: Mapping[str, Any], *, research_date: date, symbol: str
) -> dict[str, Any]:
    _, end = _day_bounds(research_date)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT r.*, e.title, e.fact_summary, e.published_date, e.verification_status,
                   evidence.url, evidence.stance, evidence.access_status
            FROM stock.catalyst_stock_relation r
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
            WHERE r.source_symbol = %s AND r.updated_at < %s
              AND e.accepted_at < %s AND evidence.accepted_at < %s
            ORDER BY r.updated_at DESC, r.catalyst_event_id DESC LIMIT 100
            """,
            (symbol, end, end, end),
        )
        items = _records(cursor)
        listing_start = read_financial_listing_start(
            cursor, symbol=symbol, as_of=research_date, cutoff=end
        )
        cursor.execute(
            """
            SELECT family, report_end, available_at, metric_code, comparison_kind,
                   change_kind, prior_report_end, prior_value, current_value,
                   delta_value, native_relative_change, quality, reason
            FROM stock.fund_change_fact
            WHERE source_symbol = %s AND listing_start = %s AND available_at < %s
            ORDER BY available_at DESC, report_end DESC, family, metric_code, comparison_kind LIMIT 100
            """,
            (symbol, listing_start, end),
        )
        financial_changes = _records(cursor)
    return {
        "research_date": research_date,
        "source_symbol": symbol,
        "items": items,
        "financial_changes": financial_changes,
        "status": "PARTIAL" if items or financial_changes else "NOT_COMPUTED",
    }


def read_limit_clusters(
    config: Mapping[str, Any],
    *,
    session: date,
    research_date: date,
    theme_id: int | None,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    """基于已登记归因及证据键汇总同日涨停的共享事实。"""
    _, end = _day_bounds(research_date)
    base = """
        WITH latest AS (
            SELECT DISTINCT ON (a.limit_event_id) a.limit_event_id, a.research_date, a.review_status
            FROM stock.limit_catalyst_assessment a
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE e.t0_session = %s AND e.currently_confirmed
              AND a.research_date <= %s AND a.accepted_at < %s
            ORDER BY a.limit_event_id, a.research_date DESC
        ), clusters AS (
            SELECT e.catalyst_event_id, e.title, e.source_domain, e.verification_status,
                   COUNT(DISTINCT l.limit_event_id) AS samples,
                   COUNT(DISTINCT l.evidence_id) AS evidence_count
            FROM latest a JOIN stock.limit_catalyst_link l USING (limit_event_id, research_date)
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE e.accepted_at < %s AND v.accepted_at < %s
              AND (%s::bigint IS NULL OR EXISTS (
                  SELECT 1 FROM stock.catalyst_theme_event rel
                  WHERE rel.catalyst_event_id = e.catalyst_event_id AND rel.theme_id = %s
                    AND rel.linked_at < %s
              ))
            GROUP BY e.catalyst_event_id, e.title, e.source_domain, e.verification_status
        )
    """
    params = (session, research_date, end, end, end, theme_id, theme_id, end)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(f"{base} SELECT COUNT(*) FROM clusters", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""
            {base}
            SELECT * FROM clusters ORDER BY samples DESC, catalyst_event_id
            OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        items = _records(cursor)
        cursor.execute(
            """
            SELECT r.catalyst_event_id, t.theme_id, t.name
            FROM stock.catalyst_theme_event r JOIN stock.catalyst_theme t USING (theme_id)
            WHERE r.catalyst_event_id = ANY(%s::bigint[]) AND r.linked_at < %s
            ORDER BY r.catalyst_event_id, t.theme_id
            """,
            ([item["catalyst_event_id"] for item in items], end),
        )
        themes: dict[int, list[dict[str, Any]]] = {}
        for relation in _records(cursor):
            themes.setdefault(relation["catalyst_event_id"], []).append(relation)
        for item in items:
            item["themes"] = themes.get(item["catalyst_event_id"], [])
        cursor.execute(
            """
            SELECT c.confirmed_total, COUNT(e.limit_event_id) FILTER (
                WHERE NOT EXISTS (
                    SELECT 1 FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id
                      AND a.research_date <= %s AND a.accepted_at < %s
                      AND a.review_status = 'REVIEWED'
                )
            ) AS pending
            FROM stock.limit_research_coverage_day c
            LEFT JOIN stock.limit_research_event e ON e.t0_session = c.trade_date
                AND e.currently_confirmed
            WHERE c.trade_date = %s AND NOT c.needs_refresh GROUP BY c.confirmed_total
            """,
            (research_date, end, session),
        )
        coverage = cursor.fetchone()
    return {
        "target_session": session,
        "research_date": research_date,
        "status": "PARTIAL" if coverage is not None else "NOT_COMPUTED",
        "confirmed_t0_count": coverage[0] if coverage is not None else None,
        "pending_t0_count": coverage[1] if coverage is not None else None,
        "total": total,
        "items": items,
    }


def read_auto_status(config: Mapping[str, Any], *, cutoff: date) -> dict[str, Any]:
    """返回实际已接收时钟、分域覆盖与当前待核样本数量。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT category, accepted_at
            FROM (
                SELECT 'EVENT' AS category, MAX(accepted_at) AS accepted_at FROM stock.catalyst_event
                UNION ALL SELECT 'EVIDENCE', MAX(accepted_at) FROM stock.catalyst_evidence
                UNION ALL SELECT 'THEME', MAX(accepted_at) FROM stock.catalyst_theme_day
                UNION ALL SELECT 'COVERAGE', MAX(accepted_at) FROM stock.catalyst_source_coverage
                UNION ALL SELECT 'STOCK_RELATION', MAX(updated_at) FROM stock.catalyst_stock_relation
                UNION ALL SELECT 'LIMIT_ASSESSMENT', MAX(accepted_at) FROM stock.limit_catalyst_assessment
            ) accepted
            WHERE accepted_at IS NOT NULL
            ORDER BY accepted_at DESC, category
            """
        )
        last_by_category = dict(cursor.fetchall())
        last_submission_at = max(last_by_category.values(), default=None)
        cursor.execute(
            """
            SELECT source_domain, coverage_status, COUNT(*)
            FROM stock.catalyst_source_coverage
            GROUP BY source_domain, coverage_status ORDER BY source_domain, coverage_status
            """
        )
        coverage = [
            {"source_domain": domain, "status": status, "ranges": count}
            for domain, status, count in cursor.fetchall()
        ]
        cursor.execute(
            """
            SELECT (
                SELECT MAX(c.trade_date)
                FROM stock.limit_research_coverage_day c
                WHERE c.trade_date <= %s AND NOT c.needs_refresh
                  AND c.assessment_status = 'COMPLETE'
            ), (
                SELECT COUNT(*) FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                WHERE e.currently_confirmed AND e.t0_session <= %s
                  AND NOT EXISTS (
                    SELECT 1 FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id AND a.review_status = 'REVIEWED'
                      AND a.analysis_cutoff >= e.first_recorded_at
                  )
            )
            """,
            (cutoff, cutoff),
        )
        market_session, pending = cursor.fetchone()
    return {
        "stage_code": "CATALYST_RESEARCH",
        "status": "PARTIAL" if last_submission_at else "NOT_COMPUTED",
        "last_event_accepted_at": last_by_category.get("EVENT"),
        "last_submission_accepted_at": last_submission_at,
        "last_submission_research_date": last_submission_at.astimezone(
            _CHINA_TIME
        ).date()
        if last_submission_at is not None
        else None,
        "last_accepted_by_category": last_by_category,
        "market_session": market_session,
        "coverage": coverage,
        "pending_limit_events": pending
        if pending or market_session is not None
        else None,
    }


def read_financial_event_candidates(
    config: Mapping[str, Any],
    *,
    research_date: date,
    through: datetime,
    after: tuple[datetime, str, date, date, str, str, str] | None,
    limit: int,
) -> dict[str, Any]:
    """按财务事实可用时钟及短业务键分页，不从消费集合做OFFSET。"""
    start, end = _day_bounds(research_date)
    cursor_columns = (
        "available_at",
        "source_symbol",
        "listing_start",
        "report_end",
        "family",
        "metric_code",
        "comparison_kind",
    )
    with _transaction(config, write=False) as (_, cursor, _):
        params = (start, min(through, end))
        continuation = ""
        if after is not None:
            continuation = """
                AND (available_at, source_symbol, listing_start, report_end,
                     family, metric_code, comparison_kind) > (%s, %s, %s, %s, %s, %s, %s)
            """
            params = (*params, *after)
        cursor.execute(
            f"""
            SELECT * FROM stock.fund_change_fact
            WHERE available_at >= %s AND available_at < %s {continuation}
            ORDER BY {", ".join(cursor_columns)}
            LIMIT %s
            """,
            (*params, limit + 1),
        )
        rows = _records(cursor)
    return {
        "source": "FUND_CHANGE_FACT",
        "research_date": research_date,
        "through": through,
        "items": rows[:limit],
        "next_cursor": [rows[limit - 1][column] for column in cursor_columns]
        if len(rows) > limit
        else None,
    }


def read_auto_stock_context(
    config: Mapping[str, Any],
    *,
    symbol: str,
    market_session: date | None,
    research_date: date,
) -> dict[str, Any]:
    """提供单股原始收盘、实际T0观察、财务和公开事件上下文。"""
    from .fundamental import read_stock_fundamental

    catalysts = read_catalyst_stock(config, research_date=research_date, symbol=symbol)
    if market_session is None:
        return {
            "source_symbol": symbol,
            "market_session": None,
            "market_status": "NOT_COMPUTED",
            "research_date": research_date,
            "quote": None,
            "active_t0": [],
            "fundamental": None,
            "catalysts": catalysts,
        }

    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT session_date, raw_close, raw_close_quality, raw_tradestatus_value,
                   raw_is_st_value, raw_observed_completed_at, raw_source_capture_id
            FROM stock.source_raw_daily
            WHERE source_symbol = %s AND session_date = %s
              AND raw_source_capture_id IS NOT NULL
            """,
            (symbol, market_session),
        )
        quotes = _records(cursor)
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol AS t0_symbol, e.t0_session,
                   m.age, m.identity_state, e.raw_limit_price
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_tracking_day d USING (trade_date)
            WHERE m.current_symbol = %s AND m.trade_date = %s AND NOT d.needs_refresh
            ORDER BY e.t0_session, e.limit_event_id
            """,
            (symbol, market_session),
        )
        active = _records(cursor)
    return {
        "source_symbol": symbol,
        "market_session": market_session,
        "market_status": "AVAILABLE" if quotes else "NOT_COMPUTED",
        "research_date": research_date,
        "quote": quotes[0] if quotes else None,
        "active_t0": active,
        "fundamental": read_stock_fundamental(
            config,
            symbol=symbol,
            as_of=market_session,
            quarters=8,
            valuation_from=market_session - timedelta(days=365),
            view="RETROSPECTIVE",
        ),
        "catalysts": catalysts,
    }


def read_auto_context(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    upper_id: int | None,
    after_session: date | None,
    after_id: int | None,
    limit: int,
    upper_theme_id: int | None = None,
    after_theme_id: int | None = None,
    change_session: date | None = None,
    after_change_symbol: str | None = None,
) -> dict[str, Any]:
    """以固定上界与交易日、样本ID键游标读取真实待核样本。"""
    with _transaction(config, write=False) as (_, cursor, _):
        if upper_id is None:
            cursor.execute(
                "SELECT COALESCE(MAX(limit_event_id), 0) FROM stock.limit_research_event WHERE t0_session <= %s",
                (research_cutoff,),
            )
            (upper_id,) = cursor.fetchone()
        cursor.execute(
            """
            SELECT MAX(trade_date) FROM stock.limit_research_coverage_day
            WHERE trade_date <= %s AND assessment_status = 'COMPLETE' AND NOT needs_refresh
            """,
            (research_cutoff,),
        )
        (market_session,) = cursor.fetchone()
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol, e.t0_session, e.board_at_t0,
                   e.raw_limit_price, e.t0_evidence_quality
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE e.currently_confirmed AND e.limit_event_id <= %s
              AND e.t0_session <= %s
              AND (%s::date IS NULL OR (e.t0_session, e.limit_event_id) > (%s, %s))
              AND NOT EXISTS (
                  SELECT 1 FROM stock.limit_catalyst_assessment a
                  WHERE a.limit_event_id = e.limit_event_id AND a.review_status = 'REVIEWED'
                    AND a.analysis_cutoff >= e.first_recorded_at
              )
            ORDER BY e.t0_session, e.limit_event_id LIMIT %s
            """,
            (
                upper_id,
                research_cutoff,
                after_session,
                after_session,
                after_id,
                limit + 1,
            ),
        )
        columns = [column.name for column in cursor.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        change_session = change_session or market_session
        cursor.execute(
            """
            SELECT s.source_symbol, s.change_kinds, s.latest_t0_event_id
            FROM stock.limit_stock_day s JOIN stock.limit_tracking_day d USING (trade_date)
            WHERE s.trade_date = %s AND NOT d.needs_refresh
              AND (%s::text IS NULL OR s.source_symbol > %s)
              AND cardinality(s.change_kinds) > 0
            ORDER BY s.source_symbol
            LIMIT %s
            """,
            (change_session, after_change_symbol, after_change_symbol, limit + 1),
        )
        changes = _records(cursor)
        if upper_theme_id is None:
            cursor.execute(
                "SELECT COALESCE(MAX(theme_id), 0) FROM stock.catalyst_theme"
            )
            (upper_theme_id,) = cursor.fetchone()
        cursor.execute(
            """
            SELECT t.name, d.theme_id, d.research_date, d.next_check_at,
                   d.next_check_session, d.next_check_condition
            FROM stock.catalyst_theme t
            JOIN LATERAL (
                SELECT * FROM stock.catalyst_theme_day d
                WHERE d.theme_id = t.theme_id
                ORDER BY d.research_date DESC LIMIT 1
            ) d ON TRUE
            WHERE t.theme_id > %s AND t.theme_id <= %s
              AND (d.next_check_at <= CURRENT_TIMESTAMP OR d.next_check_session <= %s
                   OR d.next_check_condition IS NOT NULL)
            ORDER BY t.theme_id
            LIMIT %s
            """,
            (after_theme_id or 0, upper_theme_id, market_session, limit + 1),
        )
        check_nodes = _records(cursor)
    next_cursor = None
    if len(rows) > limit:
        last = rows[limit - 1]
        next_cursor = {
            "after_session": last["t0_session"],
            "after_id": last["limit_event_id"],
        }
    return {
        "research_cutoff": research_cutoff,
        "market_session": market_session,
        "change_session": change_session,
        "changes": changes[:limit],
        "next_change_cursor": {
            "change_session": change_session,
            "after_change_symbol": changes[limit - 1]["source_symbol"],
        }
        if len(changes) > limit
        else None,
        "theme_check_nodes": check_nodes[:limit],
        "upper_theme_id": upper_theme_id,
        "next_theme_cursor": {"after_theme_id": check_nodes[limit - 1]["theme_id"]}
        if len(check_nodes) > limit
        else None,
        "upper_limit_event_id": upper_id,
        "items": rows[:limit],
        "next_cursor": next_cursor,
    }


def _text(item: Mapping[str, Any], key: str, limit: int) -> str:
    value = item.get(key)
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > limit
        or "\x00" in value
    ):
        raise ValueError(f"研究提交字段 {key} 无效")
    return value.strip()


def _link(item: Mapping[str, Any]) -> tuple[str, str]:
    url = _text(item, "url", 2048)
    if any(ch.isspace() or ord(ch) < 32 for ch in url) or "\\" in url:
        raise ValueError("原文网址包含无效字符")
    parts = urlsplit(url)
    if (
        parts.scheme not in {"http", "https"}
        or not parts.hostname
        or not parts.hostname.isascii()
        or parts.username is not None
        or "." not in parts.hostname
        or parts.hostname.endswith((".local", ".localhost"))
        or parts.port not in {None, 80, 443}
    ):
        raise ValueError("原文须为有效公开网页链接")
    normalized = urlunsplit(
        (parts.scheme, parts.netloc.lower(), parts.path or "/", parts.query, "")
    )
    return url, normalized


def _items(payload: Mapping[str, Any], key: str, limit: int) -> list[Mapping[str, Any]]:
    values = payload.get(key, [])
    if (
        not isinstance(values, list)
        or len(values) > limit
        or any(not isinstance(item, Mapping) for item in values)
    ):
        raise ValueError(f"研究提交集合 {key} 无效")
    return values


def _public_date(item: Mapping[str, Any], received: datetime) -> date | None:
    text = item.get("published_date")
    if text is None:
        return None
    value = date.fromisoformat(_text(item, "published_date", 10))
    if value > received.astimezone(_CHINA_TIME).date():
        raise ValueError("公开日期超过实际接收日")
    return value


def _save_event(
    cursor: Any, item: Mapping[str, Any], received: datetime
) -> dict[str, Any]:
    domain = _text(item, "source_domain", 32)
    if domain not in SOURCE_DOMAINS:
        raise ValueError("事件来源域无效")
    evidence = _items(item, "evidence", 12)
    if not evidence:
        raise ValueError("事件须提交实际原文引用")
    related_id = item.get("related_event_id")
    relation_type = item.get("relation_type")
    if related_id is not None or relation_type is not None:
        if (
            type(related_id) is not int
            or not 0 < related_id < 2**63
            or relation_type not in ("REVISION", "PROGRESS", "COUNTER")
        ):
            raise ValueError("事件修订须绑定实际原事件与合法关联类别")
        cursor.execute(
            "SELECT 1 FROM stock.catalyst_event WHERE catalyst_event_id = %s",
            (related_id,),
        )
        if cursor.fetchone() is None:
            raise ValueError("被引用的原事件不存在")
    cursor.execute(
        """
        INSERT INTO stock.catalyst_event
            (title, subject, event_type, action, object_text, source_domain, source_native_key,
             published_date, first_seen_at, accepted_at, fact_summary, verification_status,
             related_event_id, relation_type)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, %s, 'UNVERIFIED', %s, %s)
        ON CONFLICT (source_domain, source_native_key) DO NOTHING
        RETURNING catalyst_event_id
        """,
        (
            _text(item, "title", 240),
            _text(item, "subject", 200),
            _text(item, "event_type", 64),
            _text(item, "action", 180),
            _text(item, "object_text", 240),
            domain,
            _text(item, "source_native_key", 240),
            _public_date(item, received),
            received,
            _text(item, "fact_summary", 3000),
            related_id,
            relation_type,
        ),
    )
    row = cursor.fetchone()
    if row is None:
        cursor.execute(
            """
            SELECT catalyst_event_id, related_event_id, relation_type FROM stock.catalyst_event
            WHERE source_domain = %s AND source_native_key = %s
            """,
            (domain, item["source_native_key"].strip()),
        )
        row = cursor.fetchone()
        if related_id is not None and row[1:] != (related_id, relation_type):
            raise ValueError("同一来源事件键已有不同关联，须提交独立修订事件")
    event_id = row[0]
    evidence_ids = []
    for source in evidence:
        url, normalized = _link(source)
        stance = _text(source, "stance", 12)
        if stance not in {"SUPPORT", "CONTEXT", "COUNTER"}:
            raise ValueError("事件证据立场无效")
        cursor.execute(
            """
            INSERT INTO stock.catalyst_evidence
                (catalyst_event_id, url, normalized_url, source_name, source_kind, title,
                 published_date, first_seen_at, accepted_at, access_status, supports_fact, stance)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, 'UNVERIFIED', %s, %s)
            ON CONFLICT (catalyst_event_id, normalized_url) DO NOTHING
            RETURNING evidence_id
            """,
            (
                event_id,
                url,
                normalized,
                _text(source, "source_name", 120),
                _text(source, "source_kind", 48),
                _text(source, "title", 240),
                _public_date(source, received),
                received,
                _text(source, "supports_fact", 1500),
                stance,
            ),
        )
        evidence_row = cursor.fetchone()
        if evidence_row is None:
            cursor.execute(
                "SELECT evidence_id FROM stock.catalyst_evidence WHERE catalyst_event_id = %s AND normalized_url = %s",
                (event_id, normalized),
            )
            evidence_row = cursor.fetchone()
        evidence_ids.append(evidence_row[0])
    return {
        "client_ref": item.get("client_ref"),
        "catalyst_event_id": event_id,
        "evidence_ids": sorted(set(evidence_ids)),
    }


def _save_theme(
    cursor: Any,
    item: Mapping[str, Any],
    received: datetime,
    event_by_ref: Mapping[str, int],
) -> tuple[int, set[tuple[int, int, str]], set[tuple[int, str, str, int, int]]]:
    name = _text(item, "name", 160)
    scope = _text(item, "scope_description", 1500)
    cursor.execute(
        """
        INSERT INTO stock.catalyst_theme (name, scope_description, first_seen_at)
        VALUES (%s, %s, %s)
        ON CONFLICT (name) DO UPDATE SET scope_description = EXCLUDED.scope_description
        RETURNING theme_id
        """,
        (name, scope, received),
    )
    (theme_id,) = cursor.fetchone()
    event_links = set()
    for relation in _items(item, "events", 24):
        ref = relation.get("event_ref")
        event_id = (
            event_by_ref.get(ref)
            if isinstance(ref, str)
            else relation.get("catalyst_event_id")
        )
        role = _text(relation, "role", 16)
        if type(event_id) is not int or not 0 < event_id < 2**63:
            raise ValueError("主题关联须指向已入库事件")
        if role not in {"ORIGIN", "PROGRESS", "COUNTER", "EVIDENCE"}:
            raise ValueError("主题事件角色无效")
        cursor.execute(
            """
            INSERT INTO stock.catalyst_theme_event (theme_id, catalyst_event_id, role, linked_at)
            SELECT %s, catalyst_event_id, %s, CURRENT_TIMESTAMP
            FROM stock.catalyst_event WHERE catalyst_event_id = %s
            ON CONFLICT (theme_id, catalyst_event_id) DO NOTHING
            """,
            (theme_id, role, event_id),
        )
        cursor.execute(
            "SELECT role FROM stock.catalyst_theme_event WHERE theme_id = %s AND catalyst_event_id = %s",
            (theme_id, event_id),
        )
        saved_role = cursor.fetchone()
        if saved_role is None:
            raise ValueError("主题引用的公开事件不存在")
        event_links.add((theme_id, event_id, saved_role[0]))
    board_links = set()
    board_keys = set()
    for board in _items(item, "boards", 24):
        event_id, evidence_id = _fact_ids(board, event_by_ref)
        kind = _text(board, "board_kind", 12)
        key = _text(board, "board_native_id", 64)
        if kind not in {"INDUSTRY", "CONCEPT"}:
            raise ValueError("研究板块类型无效")
        if (kind, key) in board_keys:
            raise ValueError("同一主题不得重复提交同一板块关系")
        board_keys.add((kind, key))
        cursor.execute(
            """
            INSERT INTO stock.catalyst_board_relation
                (theme_id, board_kind, board_native_id, board_name, catalyst_event_id,
                 evidence_id, mechanism, linked_at)
            SELECT %s, c.board_kind, c.board_native_id, c.board_name, %s, %s, %s, CURRENT_TIMESTAMP
            FROM stock.tdx_sector_catalog c
            JOIN stock.tdx_sector_source_snapshots s USING (snapshot_id)
            WHERE c.board_kind = %s AND c.board_native_id = %s AND s.observed_at <= %s
              AND EXISTS (SELECT 1 FROM stock.catalyst_evidence
                          WHERE catalyst_event_id = %s AND evidence_id = %s)
            ORDER BY s.observed_at DESC, c.snapshot_id DESC LIMIT 1
            ON CONFLICT (theme_id, board_kind, board_native_id) DO UPDATE
                SET board_name = EXCLUDED.board_name, catalyst_event_id = EXCLUDED.catalyst_event_id,
                    evidence_id = EXCLUDED.evidence_id, mechanism = EXCLUDED.mechanism,
                    linked_at = EXCLUDED.linked_at
            """,
            (
                theme_id,
                event_id,
                evidence_id,
                _text(board, "mechanism", 1800),
                kind,
                key,
                received,
                event_id,
                evidence_id,
            ),
        )
        if cursor.rowcount != 1:
            raise ValueError("主题板块关系需要真实目录键且证据须属于所给事件")
        board_links.add((theme_id, kind, key, event_id, evidence_id))
    check_at = None
    if "next_check_at" in item:
        check_at = datetime.fromisoformat(_text(item, "next_check_at", 40))
        if check_at.utcoffset() is None or check_at <= received:
            raise ValueError("主题验证时钟须为带时区的未来时间")
    check_session = (
        date.fromisoformat(_text(item, "next_check_session", 10))
        if "next_check_session" in item
        else None
    )
    if check_session is not None:
        from stock_a.research.entry import _load_calendar

        if (
            check_session < received.astimezone(_CHINA_TIME).date()
            or check_session not in _load_calendar(check_session)[3]
        ):
            raise ValueError("主题验证会话须为尚未过去的官方会话")
    check_condition = (
        _text(item, "next_check_condition", 800)
        if "next_check_condition" in item
        else None
    )
    cursor.execute(
        """
        INSERT INTO stock.catalyst_theme_day
            (theme_id, research_date, analysis_cutoff, accepted_at, state, change_kind,
             mechanism, assessment, counterpoints, next_check_at, next_check_session,
             next_check_condition, expectation_status, coverage_status)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP, %s, %s, %s, %s, %s, %s, %s, %s, 'UNKNOWN', 'PARTIAL')
        ON CONFLICT (theme_id, research_date) DO UPDATE SET
            analysis_cutoff = EXCLUDED.analysis_cutoff, accepted_at = EXCLUDED.accepted_at,
            state = EXCLUDED.state, change_kind = EXCLUDED.change_kind,
            mechanism = EXCLUDED.mechanism, assessment = EXCLUDED.assessment,
            counterpoints = EXCLUDED.counterpoints, next_check_at = EXCLUDED.next_check_at,
            next_check_session = EXCLUDED.next_check_session,
            next_check_condition = EXCLUDED.next_check_condition
        """,
        (
            theme_id,
            received.astimezone(_CHINA_TIME).date(),
            received,
            _text(item, "state", 32),
            _text(item, "change_kind", 32),
            _text(item, "mechanism", 2500),
            _text(item, "assessment", 2500),
            _text(item, "counterpoints", 2500) if "counterpoints" in item else None,
            check_at,
            check_session,
            check_condition,
        ),
    )
    return theme_id, event_links, board_links


def _save_coverage(cursor: Any, item: Mapping[str, Any], received: datetime) -> int:
    domain = _text(item, "source_domain", 32)
    kind = _text(item, "scope_kind", 12)
    key = _text(item, "scope_key", 64)
    start = date.fromisoformat(_text(item, "requested_from", 10))
    end = date.fromisoformat(_text(item, "requested_through", 10))
    if (
        domain not in SOURCE_DOMAINS
        or not start <= end <= received.astimezone(_CHINA_TIME).date()
    ):
        raise ValueError("覆盖来源域或请求日期区间无效")
    if kind == "THEME" and key.isascii() and key.isdecimal() and 0 < int(key) < 2**63:
        cursor.execute(
            "SELECT 1 FROM stock.catalyst_theme WHERE theme_id = %s", (int(key),)
        )
        exists = cursor.fetchone() is not None
    elif kind == "STOCK" and normalize_baostock_symbol(key) == key:
        cursor.execute(
            "SELECT 1 FROM stock.source_baostock_stock_basic WHERE source_symbol = %s LIMIT 1",
            (key,),
        )
        exists = cursor.fetchone() is not None
    else:
        exists = kind == "MARKET" and key == "MARKET"
    if not exists:
        raise ValueError("覆盖对象必须是实际市场、主题或证券键")
    status = item.get("status")
    if status not in ("PARTIAL", "FAILED"):
        raise ValueError("模型提交只接受部分覆盖或失败状态")
    cursor.execute(
        """
        INSERT INTO stock.catalyst_source_coverage AS previous
            (source_domain, scope_kind, scope_key, requested_from, requested_through,
             coverage_status, failure_reason, accepted_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (source_domain, scope_kind, scope_key, requested_from, requested_through)
        DO UPDATE SET coverage_status = CASE WHEN previous.coverage_status = 'COMPLETE'
                                            THEN previous.coverage_status ELSE EXCLUDED.coverage_status END,
                      failure_reason = CASE WHEN previous.coverage_status = 'COMPLETE'
                                            THEN previous.failure_reason ELSE EXCLUDED.failure_reason END,
                      accepted_at = CASE WHEN previous.coverage_status = 'COMPLETE'
                                         THEN previous.accepted_at ELSE EXCLUDED.accepted_at END
        RETURNING coverage_id
        """,
        (domain, kind, key, start, end, status, _text(item, "failure_reason", 500)),
    )
    return cursor.fetchone()[0]


def _fact_ids(
    item: Mapping[str, Any], event_by_ref: Mapping[str, int]
) -> tuple[int, int]:
    ref = item.get("event_ref")
    event_id = (
        event_by_ref.get(ref) if isinstance(ref, str) else item.get("catalyst_event_id")
    )
    evidence_id = item.get("evidence_id")
    if any(
        type(value) is not int or not 0 < value < 2**63
        for value in (event_id, evidence_id)
    ):
        raise ValueError("关系须引用实际事件与证据ID")
    return event_id, evidence_id


def _save_stock_relation(
    cursor: Any, item: Mapping[str, Any], event_by_ref: Mapping[str, int]
) -> tuple[int, str, int]:
    event_id, evidence_id = _fact_ids(item, event_by_ref)
    symbol = normalize_baostock_symbol(item.get("source_symbol"))
    kind = _text(item, "relation_kind", 12)
    if symbol is None or kind not in {"DIRECT", "INDIRECT", "CONCEPT", "UNKNOWN"}:
        raise ValueError("个股关系证券键或类型无效")
    cursor.execute(
        """
        INSERT INTO stock.catalyst_stock_relation
            (catalyst_event_id, source_symbol, relation_kind, direction,
             mechanism, evidence_id, confidence, linked_at, updated_at)
        SELECT %s, %s, %s, %s, %s, %s, 'UNVERIFIED', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
        WHERE EXISTS (
            SELECT 1 FROM stock.source_baostock_stock_basic WHERE source_symbol = %s
        ) AND EXISTS (
            SELECT 1 FROM stock.catalyst_evidence WHERE catalyst_event_id = %s AND evidence_id = %s
        )
        ON CONFLICT (catalyst_event_id, source_symbol) DO UPDATE SET
            relation_kind = EXCLUDED.relation_kind, direction = EXCLUDED.direction,
            mechanism = EXCLUDED.mechanism, evidence_id = EXCLUDED.evidence_id,
            confidence = EXCLUDED.confidence, updated_at = EXCLUDED.updated_at
        RETURNING catalyst_event_id, source_symbol, evidence_id
        """,
        (
            event_id,
            symbol,
            kind,
            _text(item, "direction", 24),
            _text(item, "mechanism", 2200),
            evidence_id,
            symbol,
            event_id,
            evidence_id,
        ),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError("个股关系引用了不存在的证券或事件证据")
    return row


def _save_limit_assessment(
    cursor: Any,
    item: Mapping[str, Any],
    received: datetime,
    event_by_ref: Mapping[str, int],
) -> tuple[int, set[tuple[int, date, int, int, str]]]:
    limit_id = item.get("limit_event_id")
    if type(limit_id) is not int or not 0 < limit_id < 2**63:
        raise ValueError("归因须提供真实涨停样本ID")
    cursor.execute(
        """
        SELECT e.t0_session FROM stock.limit_research_event e
        JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
        WHERE e.limit_event_id = %s AND e.currently_confirmed
        """,
        (limit_id,),
    )
    birth = cursor.fetchone()
    if birth is None:
        raise ValueError("归因样本不存在或已失效")
    (t0,) = birth
    research_date = received.astimezone(_CHINA_TIME).date()
    if t0 > research_date:
        raise ValueError("归因研究日不得早于T0")
    links = []
    temporal = set()
    discovery = set()
    for link in _items(item, "links", 32):
        event_id, evidence_id = _fact_ids(link, event_by_ref)
        role = _text(link, "role", 12)
        if role not in {"SUPPORT", "COUNTER", "CONTEXT"}:
            raise ValueError("归因证据角色无效")
        cursor.execute(
            """
            SELECT event.published_date, event.first_seen_at
            FROM stock.catalyst_event event JOIN stock.catalyst_evidence evidence
              USING (catalyst_event_id)
            WHERE event.catalyst_event_id = %s AND evidence.evidence_id = %s
            """,
            (event_id, evidence_id),
        )
        row = cursor.fetchone()
        if row is None:
            raise ValueError("归因引用的证据不属于所给事件")
        published, first_seen = row
        temporal.add(
            "BEFORE_T0"
            if published and published < t0
            else "AFTER_T0"
            if published and published > t0
            else "UNKNOWN"
        )
        discovered = first_seen.astimezone(_CHINA_TIME).date()
        discovery.add(
            "BEFORE_T0"
            if discovered < t0
            else "AFTER_T0"
            if discovered > t0
            else "T0_DAY"
        )
        links.append((limit_id, research_date, event_id, evidence_id, role))
    cursor.execute(
        """
        INSERT INTO stock.limit_catalyst_assessment
            (limit_event_id, research_date, analysis_cutoff, accepted_at, review_status,
             attribution_grade, temporal_relation, discovery_relation, summary, counterpoints)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP, 'PARTIAL', 'UNVERIFIED', %s, %s, %s, %s)
        ON CONFLICT (limit_event_id, research_date) DO UPDATE SET
            analysis_cutoff = EXCLUDED.analysis_cutoff, accepted_at = EXCLUDED.accepted_at,
            review_status = EXCLUDED.review_status, attribution_grade = EXCLUDED.attribution_grade,
            temporal_relation = EXCLUDED.temporal_relation, discovery_relation = EXCLUDED.discovery_relation,
            summary = EXCLUDED.summary, counterpoints = EXCLUDED.counterpoints
        """,
        (
            limit_id,
            research_date,
            received,
            next(iter(temporal)) if len(temporal) == 1 else "UNKNOWN",
            next(iter(discovery)) if len(discovery) == 1 else "UNKNOWN",
            _text(item, "summary", 2400),
            _text(item, "counterpoints", 2400) if "counterpoints" in item else None,
        ),
    )
    cursor.execute(
        "DELETE FROM stock.limit_catalyst_link WHERE limit_event_id = %s AND research_date = %s",
        (limit_id, research_date),
    )
    if links:
        cursor.executemany(
            """
            INSERT INTO stock.limit_catalyst_link
                (limit_event_id, research_date, catalyst_event_id, evidence_id, role)
            VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING
            """,
            links,
        )
    return limit_id, set(links)


def submit_research_facts(
    config: Mapping[str, Any], payload: Mapping[str, Any]
) -> dict[str, Any]:
    """只收实际研究数据，模型自报时钟与覆盖成功不能写入可信事实列。"""
    if set(payload) - {
        "events",
        "themes",
        "coverage",
        "stock_relations",
        "assessments",
    }:
        raise ValueError("研究提交仅接受已接入的结构化事实字段")
    events = _items(payload, "events", 24)
    themes = _items(payload, "themes", 16)
    coverage = _items(payload, "coverage", 24)
    relations = _items(payload, "stock_relations", 48)
    assessments = _items(payload, "assessments", 24)
    if not (events or themes or coverage or relations or assessments):
        raise ValueError("研究批次不能为空")
    refs = [_text(item, "client_ref", 64) for item in events]
    if len(refs) != len(set(refs)):
        raise ValueError("同批 client_ref 必须唯一")
    # INSERT 的数据库事务时钟必须晚于应用接收时钟。
    received = datetime.now(timezone.utc)
    with _transaction(config, write=True) as (_, cursor, _):
        accepted = [_save_event(cursor, event, received) for event in events]
        events_by_ref = {
            item["client_ref"].strip(): item["catalyst_event_id"] for item in accepted
        }
        theme_rows = [
            _save_theme(cursor, item, received, events_by_ref) for item in themes
        ]
        theme_ids = [theme_id for theme_id, _, _ in theme_rows]
        if len(set(theme_ids)) != len(theme_ids):
            raise ValueError("同批不得重复提交同一主题")
        coverage_ids = [_save_coverage(cursor, item, received) for item in coverage]
        relation_rows = [
            _save_stock_relation(cursor, item, events_by_ref) for item in relations
        ]
        relation_keys = [(event_id, symbol) for event_id, symbol, _ in relation_rows]
        if len(set(relation_keys)) != len(relation_keys):
            raise ValueError("同批不得重复提交同一事件与证券的关系")
        assessment_rows = [
            _save_limit_assessment(cursor, item, received, events_by_ref)
            for item in assessments
        ]
        assessment_ids = [limit_id for limit_id, _ in assessment_rows]
        if len(set(assessment_ids)) != len(assessment_ids):
            raise ValueError("同批不得重复提交同一涨停样本的归因")
    expected_assessment_links = set().union(*(links for _, links in assessment_rows))
    expected_theme_links = set().union(*(links for _, links, _ in theme_rows))
    expected_board_links = set().union(*(links for _, _, links in theme_rows))
    event_ids = sorted({item["catalyst_event_id"] for item in accepted})
    expected_evidence = {
        (item["catalyst_event_id"], evidence_id)
        for item in accepted
        for evidence_id in item["evidence_ids"]
    }
    research_date = received.astimezone(_CHINA_TIME).date()
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            "SELECT catalyst_event_id FROM stock.catalyst_event WHERE catalyst_event_id = ANY(%s::bigint[])",
            (event_ids,),
        )
        actual_events = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT e.catalyst_event_id, e.evidence_id
            FROM stock.catalyst_evidence e
            JOIN unnest(%s::bigint[], %s::bigint[]) AS k(event_id, evidence_id)
              ON e.catalyst_event_id = k.event_id AND e.evidence_id = k.evidence_id
            """,
            (
                [key[0] for key in expected_evidence],
                [key[1] for key in expected_evidence],
            ),
        )
        actual_evidence = set(cursor.fetchall())
        cursor.execute(
            """
            SELECT theme_id FROM stock.catalyst_theme_day
            WHERE theme_id = ANY(%s::bigint[]) AND research_date = %s
            """,
            (theme_ids, research_date),
        )
        actual_themes = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT r.theme_id, r.catalyst_event_id, r.role
            FROM stock.catalyst_theme_event r
            JOIN unnest(%s::bigint[], %s::bigint[]) AS k(theme_id, event_id)
              ON r.theme_id = k.theme_id AND r.catalyst_event_id = k.event_id
            """,
            (
                [key[0] for key in expected_theme_links],
                [key[1] for key in expected_theme_links],
            ),
        )
        actual_theme_links = set(cursor.fetchall())
        cursor.execute(
            """
            SELECT r.theme_id, r.board_kind, r.board_native_id, r.catalyst_event_id, r.evidence_id
            FROM stock.catalyst_board_relation r
            JOIN unnest(%s::bigint[], %s::text[], %s::text[]) AS k(theme_id, kind, native_id)
              ON r.theme_id = k.theme_id AND r.board_kind = k.kind AND r.board_native_id = k.native_id
            """,
            (
                [key[0] for key in expected_board_links],
                [key[1] for key in expected_board_links],
                [key[2] for key in expected_board_links],
            ),
        )
        actual_board_links = set(cursor.fetchall())
        cursor.execute(
            "SELECT coverage_id FROM stock.catalyst_source_coverage WHERE coverage_id = ANY(%s::bigint[])",
            (coverage_ids,),
        )
        actual_coverage = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT limit_event_id FROM stock.limit_catalyst_assessment
            WHERE limit_event_id = ANY(%s::bigint[]) AND research_date = %s
            """,
            (assessment_ids, research_date),
        )
        actual_assessments = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT limit_event_id, research_date, catalyst_event_id, evidence_id, role
            FROM stock.limit_catalyst_link
            WHERE limit_event_id = ANY(%s::bigint[]) AND research_date = %s
            """,
            (assessment_ids, research_date),
        )
        actual_assessment_links = set(cursor.fetchall())
        cursor.execute(
            """
            SELECT r.catalyst_event_id, r.source_symbol, r.evidence_id
            FROM stock.catalyst_stock_relation r
            JOIN unnest(%s::bigint[], %s::text[]) AS k(event_id, source_symbol)
              ON r.catalyst_event_id = k.event_id AND r.source_symbol = k.source_symbol
            """,
            ([key[0] for key in relation_keys], [key[1] for key in relation_keys]),
        )
        actual_relations = set(cursor.fetchall())
    if actual_events != set(event_ids) or actual_evidence != expected_evidence:
        raise RuntimeError("事件或证据独立读回与本次实际提交键不一致")
    if actual_themes != set(theme_ids) or actual_coverage != set(coverage_ids):
        raise RuntimeError("主题日报或分域覆盖独立读回缺少本次实际提交键")
    if (
        actual_theme_links != expected_theme_links
        or actual_board_links != expected_board_links
    ):
        raise RuntimeError("主题事件关系或板块证据独立读回与本次提交键不一致")
    if (
        actual_assessments != set(assessment_ids)
        or actual_assessment_links != expected_assessment_links
    ):
        raise RuntimeError("涨停归因或其证据链接独立读回与本次提交键不一致")
    if actual_relations != set(relation_rows):
        raise RuntimeError("个股关系及其证据独立读回与本次提交键不一致")
    return {
        "stage_code": "CATALYST_RESEARCH",
        "status": "PARTIAL",
        "research_date": research_date,
        "received_at": received,
        "events": accepted,
        "theme_ids": theme_ids,
        "coverage_ids": coverage_ids,
        "relation_keys": relation_keys,
        "assessment_ids": assessment_ids,
        "reason": "TRUSTED_TOOL_EVIDENCE_UNAVAILABLE",
    }
