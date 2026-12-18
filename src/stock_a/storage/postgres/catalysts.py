"""事件催化的结构化提交与只读事实。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from json import dumps
from typing import Any
from urllib.parse import unquote_plus, urlsplit, urlunsplit

from stock_a.research.cross_section import CROSS_SECTION_CONTRACT_VERSION
from stock_a.sources.baostock.identity import normalize_baostock_symbol

from .fundamental import read_financial_listing_start
from .source_raw import _transaction


SOURCE_DOMAINS = {"POLICY", "INDUSTRY", "COMPANY_DISCLOSURE", "OVERSEAS"}
_CHINA_TIME = timezone(timedelta(hours=8))
_T0_NEW_DISPUTE = """
    EXISTS (
        SELECT 1 FROM stock.limit_catalyst_link l
        JOIN stock.catalyst_event fact USING (catalyst_event_id)
        WHERE l.limit_event_id = a.limit_event_id AND l.research_date = a.research_date
          AND l.role = 'SUPPORT'
          AND (
              (fact.verification_status = 'DISPUTED'
               AND fact.verification_at > a.analysis_cutoff
               AND fact.verification_at < review_clock.review_before)
              OR EXISTS (
                  SELECT 1 FROM stock.catalyst_event counter
                  JOIN stock.catalyst_evidence v ON v.catalyst_event_id = counter.catalyst_event_id
                  WHERE counter.related_event_id = fact.catalyst_event_id AND counter.relation_type = 'COUNTER'
                    AND counter.verification_status = 'VERIFIED'
                    AND v.access_status = 'ACCESSED' AND v.stance = 'SUPPORT'
                    AND GREATEST(counter.verification_at, counter.accepted_at, v.access_attested_at) > a.analysis_cutoff
                    AND GREATEST(counter.verification_at, counter.accepted_at, v.access_attested_at) < review_clock.review_before
                    AND NOT EXISTS (
                        SELECT 1 FROM stock.limit_catalyst_link considered
                        WHERE considered.limit_event_id = l.limit_event_id AND considered.research_date = l.research_date
                          AND considered.catalyst_event_id = counter.catalyst_event_id AND considered.evidence_id = v.evidence_id
                          AND considered.role = 'COUNTER'
                    )
              )
          )
    )
"""
_T0_RELATION_VISIBLE = """
    r.confidence = 'VERIFIED' AND r.relation_kind IN ('DIRECT', 'INDIRECT')
    AND v.access_status = 'ACCESSED'
    AND v.retrieved_at <= a.analysis_cutoff AND v.access_attested_at <= a.analysis_cutoff
    AND fact.verification_at <= a.analysis_cutoff
    AND r.updated_at <= a.analysis_cutoff
    AND GREATEST(v.accepted_at, fact.accepted_at) <= a.accepted_at
    AND (l.role = 'CONTEXT' OR l.role = v.stance
         OR (l.role = 'COUNTER' AND v.stance = 'SUPPORT' AND fact.relation_type = 'COUNTER'))
"""
_T0_DISPOSITION_VALID = f"""
    a.review_status IN ('REVIEWED', 'SHARED_REVIEW', 'NO_FINDING')
    AND a.analysis_cutoff >= e.evidence_changed_at
    AND NOT ({_T0_NEW_DISPUTE})
    AND EXISTS (
        SELECT 1 FROM stock.catalyst_source_coverage cov
        WHERE cov.coverage_id = a.company_coverage_id AND cov.coverage_status = 'COMPLETE'
          AND cov.scope_kind = 'STOCK' AND cov.scope_key = e.source_symbol
          AND cov.source_domain = 'COMPANY_DISCLOSURE'
          AND cov.listing_start = e.listing_start
          AND cov.requested_from <= e.t0_session
          AND cov.completed_through >= a.research_date
          AND cov.result_count IS NOT NULL
          AND (a.review_status <> 'NO_FINDING' OR cov.result_count = 0)
          AND cov.accepted_at <= a.accepted_at
          AND cov.completed_at BETWEEN e.evidence_changed_at AND a.analysis_cutoff
    )
    AND (a.review_status = 'NO_FINDING' OR NOT EXISTS (
        SELECT 1 FROM stock.limit_catalyst_link l
        JOIN stock.catalyst_stock_relation r USING (catalyst_event_id)
        WHERE l.limit_event_id = a.limit_event_id AND l.research_date = a.research_date
          AND r.source_symbol = e.source_symbol AND r.listing_start = e.listing_start
          AND r.updated_at > a.analysis_cutoff
    ))
    AND (a.review_status = 'NO_FINDING' OR EXISTS (
        SELECT 1 FROM stock.limit_catalyst_link l
        JOIN stock.catalyst_stock_relation r USING (catalyst_event_id, evidence_id)
        JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
        JOIN stock.catalyst_event fact USING (catalyst_event_id)
        WHERE l.limit_event_id = a.limit_event_id AND l.research_date = a.research_date
          AND r.source_symbol = e.source_symbol AND r.listing_start = e.listing_start
          AND ({_T0_RELATION_VISIBLE})
          AND (fact.verification_status = 'VERIFIED'
               OR (fact.verification_status = 'DISPUTED' AND l.role = 'COUNTER'))
    ))
"""
_T0_EFFECTIVE_GRADE = f"""
    CASE WHEN a.attribution_grade IN ('A', 'B') AND NOT EXISTS (
        SELECT 1 FROM stock.limit_catalyst_link l
        JOIN stock.catalyst_stock_relation r USING (catalyst_event_id, evidence_id)
        JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
        JOIN stock.catalyst_event fact USING (catalyst_event_id)
        WHERE l.limit_event_id = a.limit_event_id AND l.research_date = a.research_date
          AND l.role = 'SUPPORT' AND r.source_symbol = e.source_symbol
          AND r.listing_start = e.listing_start AND ({_T0_RELATION_VISIBLE})
          AND COALESCE(v.published_at, (v.published_date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
              <= (e.t0_session + time '15:00') AT TIME ZONE 'Asia/Shanghai'
          AND COALESCE(fact.published_at, (fact.published_date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
              <= (e.t0_session + time '15:00') AT TIME ZONE 'Asia/Shanghai'
          AND fact.verification_status = 'VERIFIED'
          AND (a.attribution_grade = 'A' AND r.relation_kind = 'DIRECT' AND fact.source_domain IN ('COMPANY_DISCLOSURE', 'POLICY')
               OR a.attribution_grade = 'B' AND r.relation_kind IN ('DIRECT', 'INDIRECT') AND fact.source_domain = 'INDUSTRY')
    ) THEN 'UNKNOWN' ELSE a.attribution_grade END
"""
_T0_REVIEW_PENDING = f"""
    NOT COALESCE((
        SELECT ({_T0_DISPOSITION_VALID})
        FROM stock.limit_catalyst_assessment a
        CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
        WHERE a.limit_event_id = e.limit_event_id AND a.accepted_at < review_clock.review_before
        ORDER BY a.research_date DESC LIMIT 1
    ), FALSE)
"""


_COMPANY_COVERAGE_VALID = """
    cov.coverage_id = r.company_coverage_id
    AND cov.scope_kind = 'STOCK' AND cov.source_domain = 'COMPANY_DISCLOSURE'
    AND cov.scope_key = r.source_symbol AND cov.listing_start = r.listing_start
    AND cov.coverage_status = 'COMPLETE' AND cov.completed_through = r.research_date
    AND cov.accepted_at <= r.accepted_at AND cov.completed_at <= r.analysis_cutoff
    AND (
        (r.review_status = 'NO_FINDING' AND cov.result_count = 0)
        OR (r.review_status = 'REVIEWED' AND cov.result_count > 0 AND EXISTS (
            SELECT 1 FROM stock.catalyst_stock_relation rel
            JOIN stock.catalyst_evidence ev USING (catalyst_event_id, evidence_id)
            JOIN stock.catalyst_event fact USING (catalyst_event_id)
            WHERE rel.source_symbol = r.source_symbol AND rel.listing_start = r.listing_start
              AND rel.updated_at <= r.accepted_at
              AND ev.access_status = 'ACCESSED' AND ev.access_attested_at <= r.analysis_cutoff
              AND ev.stance = 'SUPPORT' AND fact.verification_status = 'VERIFIED'
              AND fact.verification_at <= r.analysis_cutoff
              AND ev.published_date BETWEEN cov.requested_from AND cov.completed_through
        ))
    )
"""


def _records(cursor: Any) -> list[dict[str, Any]]:
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def visible_evidence_access(row: dict[str, Any], *, before: datetime) -> dict[str, Any]:
    """仅投影所选截止已核证的访问状态，不透出后来取得的时钟。"""
    attested = row.get("access_attested_at")
    if attested is None or attested >= before:
        if attested is not None and row.get("published_at") is not None:
            row["published_at"] = None
        row["access_status"] = "UNVERIFIED"
        row["access_attested_at"] = None
        row["retrieved_at"] = None
    return row


def _hypothesis_sources(
    cursor: Any, hypotheses: list[dict[str, Any]] | None, *, before: datetime
) -> list[dict[str, Any]]:
    ids = sorted(
        {
            evidence_id
            for hypothesis in hypotheses or []
            for key in ("supporting_evidence_ids", "counter_evidence_ids")
            for evidence_id in hypothesis[key]
        }
    )
    if not ids:
        return []
    cursor.execute(
        """
        SELECT evidence_id, catalyst_event_id, url, title, source_name, stance,
               supports_fact, access_status, access_attested_at, retrieved_at,
               published_at, published_date, first_seen_at
        FROM stock.catalyst_evidence WHERE evidence_id = ANY(%s::bigint[]) AND accepted_at < %s
        ORDER BY evidence_id
        """,
        (ids, before),
    )
    return [visible_evidence_access(row, before=before) for row in _records(cursor)]


def _day_bounds(research_date: date) -> tuple[datetime, datetime]:
    start = datetime.combine(research_date, time.min, tzinfo=_CHINA_TIME)
    return start, start + timedelta(days=1)


def _market_anchor(
    cursor: Any,
    *,
    cutoff: date,
    clock: datetime,
    through: date | None = None,
) -> date | None:
    """以实际已存合法行情为锚，涨停覆盖质量由专题独立报告。"""
    local = clock.astimezone(_CHINA_TIME)
    closed_through = local.date() - timedelta(days=local.time() < time(15))
    through = min(cutoff, closed_through, through or cutoff)
    cursor.execute(
        """
        SELECT GREATEST(
            (SELECT MAX(trade_date) FROM stock.limit_research_coverage_day
             WHERE trade_date <= %s AND NOT needs_refresh AND computed_at <= %s
               AND (assessment_status = 'COMPLETE' OR confirmed_total > 0)),
            (SELECT raw.session_date FROM stock.source_raw_daily raw
             JOIN stock.source_captures c ON c.capture_id = raw.raw_source_capture_id
             WHERE raw.session_date <= %s AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
               AND raw.raw_observed_completed_at <= %s
               AND raw.bar_status = 'TARGET_PRESENT' AND raw.raw_close_quality = 'OBSERVED'
               AND raw.raw_close > 0 AND raw.raw_tradestatus_quality = 'OBSERVED'
               AND raw.raw_tradestatus_value = '1'
             ORDER BY raw.session_date DESC LIMIT 1)
        )
        """,
        (through, clock, through, cutoff, clock),
    )
    return cursor.fetchone()[0]


def _source_gaps(
    cursor: Any,
    *,
    day: date,
    before: datetime,
    scope_kind: str = "MARKET",
    scope_key: str = "MARKET",
    listing_start: date | None = None,
    initial_from: date | None = None,
) -> list[dict[str, Any]]:
    cursor.execute(
        """
        SELECT source_domain, requested_from, requested_through, completed_through, completed_at,
               coverage_status
        FROM stock.catalyst_source_coverage
        WHERE scope_kind = %s AND scope_key = %s AND listing_start IS NOT DISTINCT FROM %s
          AND requested_from <= %s AND accepted_at < %s
          AND (completed_at IS NULL OR completed_at < %s)
        ORDER BY source_domain, requested_from, requested_through
        """,
        (scope_kind, scope_key, listing_start, day, before, before),
    )
    by_domain = {domain: [] for domain in sorted(SOURCE_DOMAINS)}
    for (
        domain,
        start,
        requested_end,
        completed,
        completed_at,
        status,
    ) in cursor.fetchall():
        by_domain[domain].append(
            (start, requested_end, completed, completed_at, status)
        )
    result = []
    for domain, windows in by_domain.items():
        first_requested = min((window[0] for window in windows), default=day)
        start = initial_from if initial_from is not None else first_requested
        window_basis = (
            "EXPLICIT"
            if initial_from is not None
            else "STORED_REQUEST"
            if windows
            else "NO_REQUEST"
        )
        if scope_kind == "MARKET":
            # 请求业务日属于覆盖短键，回执原位修订只影响接收时钟。
            # 完整的首次请求或29日可信已查前缀可直接接续；短请求只提供回补锚。
            first_target = min((window[1] for window in windows), default=day)
            has_initial_request = any(
                (requested_end - first).days >= 29
                for first, requested_end, _, _, _ in windows
            )
            first_window = min(first_requested, first_target - timedelta(days=29))
            has_initial_prefix = any(
                first == first_requested
                and last is not None
                and (last - first + timedelta(days=1)) >= timedelta(days=29)
                for first, _, last, _, _ in windows
            )
            if (
                initial_from is None
                and not has_initial_request
                and not has_initial_prefix
                and (not windows or first_window < first_requested)
            ):
                start = first_window
                window_basis = (
                    "INITIAL_BACKFILL_UNCONFIRMED" if windows else "INITIAL_30_DAYS"
                )
        next_day = start
        completed_through = completing_clock = None
        for first, _, last, completed_at, _ in windows:
            if first > next_day:
                break
            if last is None or last < next_day:
                continue
            if completed_through == last and completed_at <= completing_clock:
                continue
            completed_through, completing_clock = last, completed_at
            # 日期级检索需要重叠末日，除非该日结束后已有实际完成回执。
            next_day = (
                last + timedelta(days=1)
                if (completed_at.astimezone(_CHINA_TIME).date() > last)
                else last
            )
        result.append(
            {
                "source_domain": domain,
                "scope_kind": scope_kind,
                "scope_key": scope_key,
                "window_start": start,
                "window_basis": window_basis,
                "requested_from": min(next_day, day),
                "requested_through": day,
                "completed_through": completed_through,
                "completed_at": completing_clock,
                "natural_day_complete": next_day > day,
                "last_search_completed_at": max(
                    (window[3] for window in windows if window[3]), default=None
                ),
                "coverage_status": "COMPLETE"
                if completed_through == day
                else "PARTIAL"
                if completed_through is not None
                or any(
                    window[4] != "FAILED" or window[2] is not None for window in windows
                )
                else "FAILED"
                if windows
                else "NOT_COMPUTED",
            }
        )
    return result


from .catalysts_views import (
    parse_next_check_fields,
    read_catalyst_discoveries,
    read_catalyst_stock,
    read_catalyst_theme,
    read_catalyst_themes,
)


_COMPANY_CANDIDATE_LISTING = """
    SELECT MIN(b.ipo_date) AS listing_start
    FROM stock.source_baostock_stock_basic b
    WHERE b.source_symbol = {alias}.source_symbol AND b.security_type = 'STOCK'
      AND b.field_quality = 'OBSERVED' AND b.captured_at < %s
      AND b.ipo_date <= %s AND (b.out_date IS NULL OR b.out_date > %s)
    HAVING COUNT(DISTINCT b.ipo_date) = 1
"""
_FINANCIAL_CANDIDATE_FACT = """
    (f.comparison_kind = 'REPORT' AND f.quality = 'NON_PIT'
     AND f.change_kind IN ('DISCLOSED', 'REVISED'))
    OR (f.comparison_kind IN ('YOY', 'PRIOR_COMPARABLE') AND f.quality = 'OBSERVED'
        AND f.delta_unit IS NOT NULL AND f.prior_value IS NOT NULL AND f.current_value IS NOT NULL
        AND f.delta_value IS NOT NULL AND f.delta_value <> 0)
"""
_FINANCIAL_CANDIDATE_REVIEWED = f"""
    COALESCE((
        SELECT r.analysis_cutoff >= f.available_at AND EXISTS (
            SELECT 1 FROM stock.catalyst_source_coverage cov
            WHERE {_COMPANY_COVERAGE_VALID}
              AND cov.completed_at BETWEEN f.available_at AND r.analysis_cutoff
              AND (f.available_at AT TIME ZONE 'Asia/Shanghai')::date
                  BETWEEN cov.requested_from AND cov.completed_through
        )
        FROM stock.catalyst_stock_day r
        WHERE r.source_symbol = f.source_symbol AND r.listing_start = f.listing_start
          AND r.accepted_at < %s
        ORDER BY r.research_date DESC LIMIT 1
    ), FALSE)
"""


def read_catalyst_company_candidates(
    config: Mapping[str, Any],
    *,
    research_date: date,
    offset: int,
    limit: int,
    query: str | None = None,
) -> dict[str, Any]:
    """按实际公司关系和财务披露汇聚供发现页消费的当前上市段。"""
    _, end = _day_bounds(research_date)
    end = min(end, datetime.now(timezone.utc))
    scope = f"""
        WITH candidates AS (
            SELECT r.source_symbol, r.listing_start,
                   GREATEST(r.updated_at, e.accepted_at, v.accepted_at) AS available_at, 'EVENT' AS kind,
                   NULL::date AS report_end, NULL::text AS family, NULL::text AS change_kind,
                   FALSE AS reviewed
            FROM stock.catalyst_stock_relation r
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE GREATEST(r.updated_at, e.accepted_at, v.accepted_at) < %s
            UNION ALL
            SELECT f.source_symbol, f.listing_start, f.available_at,
                   CASE WHEN f.comparison_kind = 'REPORT' THEN 'REPORT' ELSE 'CHANGE' END,
                   f.report_end, f.family, f.change_kind, ({_FINANCIAL_CANDIDATE_REVIEWED})
            FROM stock.fund_change_fact f
            WHERE f.report_end <= %s AND f.available_at < %s AND ({_FINANCIAL_CANDIDATE_FACT})
        ), companies AS (
            SELECT candidate.source_symbol, candidate.listing_start, MAX(candidate.available_at) AS available_at,
                   COUNT(*) FILTER (WHERE candidate.kind = 'EVENT') AS event_count,
                   COUNT(DISTINCT candidate.report_end) FILTER (WHERE candidate.kind = 'REPORT') AS report_count,
                   COUNT(DISTINCT (candidate.report_end, candidate.family)) FILTER (WHERE candidate.kind = 'REPORT') AS report_family_count,
                   COUNT(*) FILTER (WHERE candidate.kind = 'CHANGE') AS change_count,
                   MAX(candidate.available_at) FILTER (WHERE candidate.kind = 'CHANGE') AS latest_change_at,
                   COUNT(*) FILTER (WHERE candidate.kind <> 'EVENT' AND NOT candidate.reviewed) AS pending_financial_count,
                   COUNT(*) FILTER (WHERE candidate.kind <> 'EVENT' AND candidate.reviewed) AS reviewed_financial_count,
                   (ARRAY_AGG(candidate.change_kind ORDER BY candidate.available_at DESC, candidate.change_kind)
                       FILTER (WHERE candidate.kind = 'CHANGE'))[1] AS latest_change_kind
            FROM candidates candidate
            JOIN LATERAL ({_COMPANY_CANDIDATE_LISTING.format(alias="candidate")})
              AS identity ON identity.listing_start = candidate.listing_start
            WHERE (%s::text IS NULL OR strpos(candidate.source_symbol, upper(%s)) > 0)
            GROUP BY candidate.source_symbol, candidate.listing_start
        )
    """
    params = (
        end,
        end,
        research_date,
        end,
        end,
        research_date,
        research_date,
        query,
        query,
    )
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(scope + " SELECT COUNT(*) FROM companies", params)
        (total,) = cursor.fetchone()
        cursor.execute(
            scope
            + """
                SELECT * FROM companies ORDER BY available_at DESC, source_symbol
                OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        items = _records(cursor)
    return {"research_date": research_date, "total": total, "items": items}


def _read_quantitative_expectation(
    cursor: Any, expectation_id: int, *, before: datetime, market_cutoff: date
) -> dict[str, Any] | None:
    cursor.execute(
        """
        SELECT b.*, e.url, e.title,
               CASE WHEN b.metric_code = 'RAW_CLOSE'
                      AND b.accounting_basis = 'RAW_UNADJUSTED'
                      AND b.consolidation_scope = 'SINGLE_SECURITY'
                      AND b.unit = 'CNY_PER_SHARE' AND b.period_start = b.period_end
                    THEN raw.raw_close END AS actual_value
        FROM stock.catalyst_expectation_baseline b
        JOIN stock.catalyst_evidence e USING (catalyst_event_id, evidence_id)
        LEFT JOIN stock.source_raw_daily raw
          ON raw.source_symbol = b.source_symbol AND raw.session_date = b.period_end
         AND raw.session_date <= %s
         AND raw.raw_close_quality = 'OBSERVED' AND raw.raw_close > 0
         AND raw.bar_status = 'TARGET_PRESENT' AND raw.raw_tradestatus_quality = 'OBSERVED'
         AND raw.raw_tradestatus_value = '1' AND raw.raw_observed_completed_at < %s
         AND b.published_at < (raw.session_date + time '15:00') AT TIME ZONE 'Asia/Shanghai'
         AND EXISTS (
             SELECT 1 FROM stock.source_captures c WHERE c.capture_id = raw.raw_source_capture_id
               AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
         )
        WHERE b.expectation_id = %s AND b.available_at < %s
          AND e.access_status = 'ACCESSED' AND e.access_attested_at <= b.available_at
          AND e.published_at = b.published_at AND e.retrieved_at >= e.published_at
        """,
        (market_cutoff, before, market_cutoff, expectation_id, before),
    )
    rows = _records(cursor)
    if not rows:
        return None
    (item,) = rows
    if item["actual_value"] is not None and item[
        "listing_start"
    ] != read_financial_listing_start(
        cursor, symbol=item["source_symbol"], as_of=item["period_end"], cutoff=before
    ):
        item["actual_value"] = None
    raw_comparable = (
        item["metric_code"] == "RAW_CLOSE"
        and item["accounting_basis"] == "RAW_UNADJUSTED"
        and item["consolidation_scope"] == "SINGLE_SECURITY"
        and item["unit"] == "CNY_PER_SHARE"
        and item["period_start"] == item["period_end"]
    )
    report_fields = {"net_profit": "netProfit", "main_revenue": "MBRevenue"}
    report_field = report_fields.get(item["metric_code"])
    report_comparable = (
        report_field is not None
        and item["accounting_basis"] == "BAOSTOCK_REPORT"
        and item["consolidation_scope"] == "BAOSTOCK_REPORTED"
        and item["unit"] == "CNY"
        # 报告期键是报告截止日，来源未证实期间起点或单季拆分。
        and item["period_start"] == item["period_end"]
    )
    if (
        report_comparable
        and item["period_end"] <= market_cutoff
        and item["listing_start"]
        == read_financial_listing_start(
            cursor,
            symbol=item["source_symbol"],
            as_of=item["period_end"],
            cutoff=before,
        )
    ):
        cursor.execute(
            """
            SELECT CASE %s WHEN 'netProfit' THEN net_profit WHEN 'MBRevenue' THEN main_revenue END,
                   COALESCE((field_clocks ->> %s)::timestamptz, value_available_at) AS actual_available_at
            FROM stock.fund_profit_quarter report
            WHERE source_symbol = %s AND listing_start = %s AND report_end = %s
              AND COALESCE((field_clocks ->> %s)::timestamptz, value_available_at) < %s
              AND COALESCE((field_clocks ->> 'pubDate')::timestamptz, value_available_at) < %s
              AND COALESCE(field_issues ->> %s, '') <> 'PRIOR_RESPONSE_CONFLICT'
              AND COALESCE(field_issues ->> 'pubDate', '') <> 'PRIOR_RESPONSE_CONFLICT'
              AND published_date > (%s AT TIME ZONE 'Asia/Shanghai')::date
              AND published_date <= (%s AT TIME ZONE 'Asia/Shanghai')::date
              AND EXISTS (
                  SELECT 1 FROM stock.catalyst_stock_relation rel
                  JOIN stock.catalyst_evidence ev USING (catalyst_event_id, evidence_id)
                  WHERE rel.catalyst_event_id = %s AND rel.source_symbol = report.source_symbol
                    AND rel.listing_start = report.listing_start AND rel.relation_kind = 'DIRECT'
                    AND rel.updated_at < %s AND ev.access_status = 'ACCESSED' AND ev.access_attested_at < %s
              )
            """,
            (
                report_field,
                report_field,
                item["source_symbol"],
                item["listing_start"],
                item["period_end"],
                report_field,
                before,
                before,
                report_field,
                item["published_at"],
                before,
                item["catalyst_event_id"],
                before,
                before,
            ),
        )
        report = cursor.fetchone()
        if report is not None:
            item["actual_value"], item["actual_available_at"] = report
    actual = item["actual_value"]
    comparable = raw_comparable or report_comparable
    item["comparison"] = (
        "NOT_COMPARABLE"
        if not comparable
        else "NOT_DUE"
        if item["period_end"] > market_cutoff
        else "UNKNOWN"
        if actual is None
        else "BELOW"
        if actual < item["low_value"]
        else "ABOVE"
        if actual > item["high_value"]
        else "IN_RANGE"
    )
    return item


_MARKET_STAGE_COMPLETE = """
    EXISTS (
        SELECT 1
        FROM (SELECT %s::text AS bt) _bt
        CROSS JOIN LATERAL (
            SELECT CASE _bt.bt
                WHEN 'stock.source_cross_section_day_facts' THEN 'CROSS_SECTION'
                WHEN 'stock.r03_sector_loo_support_facts' THEN 'R03_SECTOR_LOO'
                ELSE ''
            END AS mod_code
        ) _m
        WHERE NOT EXISTS (
            SELECT 1 FROM stock.module_session_completeness mc
            WHERE mc.module_code = _m.mod_code
              AND mc.scope_key = 'DEFAULT'
              AND mc.target_session = p.session_date
              AND mc.completeness_status <> 'COMPLETE'
        )
          AND (
              EXISTS (
                  SELECT 1 FROM stock.module_session_completeness mc
                  WHERE mc.module_code = _m.mod_code
                    AND mc.scope_key = 'DEFAULT'
                    AND mc.target_session = p.session_date
                    AND mc.completeness_status = 'COMPLETE'
                    AND mc.updated_at < bounds.at
              )
              OR COALESCE((
                  SELECT stage.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                         AND stage.expected_rows = stage.verified_rows AND stage.updated_at < bounds.at
                  FROM stock.data_job_progress stage
                  WHERE stage.target_session = p.session_date AND stage.business_table = _bt.bt
                  ORDER BY stage.updated_at DESC, stage.job_id DESC LIMIT 1
              ), FALSE)
          )
    )
"""


def _legal_listing_sql(*, symbol: str, session: str, before: str, cutoff: str) -> str:
    """按时点归并同一上市段的实际名录证据，冲突时保留身份缺口。"""
    return f"""
        SELECT CASE WHEN COUNT(*) FILTER (WHERE possibly_active) = 1
                       AND BOOL_AND(continuously_active) FILTER (WHERE possibly_active)
                    THEN MIN(ipo_date) FILTER (WHERE possibly_active) END AS listing_start
        FROM (
            SELECT b.ipo_date, BOOL_OR(b.out_date IS NULL OR b.out_date > {session}) AS possibly_active,
                   BOOL_AND(b.out_date IS NULL OR b.out_date > {session}) AS continuously_active
            FROM stock.source_baostock_stock_basic b
            JOIN stock.source_captures capture ON capture.capture_id = b.source_capture_id
            WHERE b.source_symbol = {symbol} AND b.security_type = 'STOCK'
              AND b.field_quality = 'OBSERVED' AND b.captured_at < {before}
              AND b.ipo_date <= {session} AND capture.provider = 'BAOSTOCK'
              AND capture.range_end_session <= {cutoff}
            GROUP BY b.ipo_date
        ) segments
    """


def _read_theme_market(
    cursor: Any, *, theme_id: int, session: date | None, before: datetime, cutoff: date
) -> dict[str, Any]:
    from .limit_research import (
        _BIRTH_COVERAGE_KEYS_COMPLETE,
        _TRACKING_BIRTHS_CURRENT,
        _TRACKING_KEYS_COMPLETE,
    )

    listing = _legal_listing_sql(
        symbol="c.source_symbol",
        session="anchor.day",
        before="anchor.at",
        cutoff="anchor.cutoff",
    )
    cursor.execute(
        f"""
        WITH anchor AS (SELECT %s::date AS day, %s::timestamptz AS at, %s::date AS cutoff),
        relations AS MATERIALIZED (
            SELECT DISTINCT s.source_symbol, s.listing_start, s.catalyst_event_id,
                   s.relation_kind, s.direction
            FROM stock.catalyst_theme_event rel
            JOIN stock.catalyst_stock_relation s USING (catalyst_event_id)
            JOIN stock.catalyst_evidence ev USING (catalyst_event_id, evidence_id)
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            CROSS JOIN anchor
            WHERE rel.theme_id = %s AND GREATEST(rel.linked_at, s.updated_at, ev.accepted_at, e.accepted_at) < anchor.at
        ), companies AS (
            SELECT DISTINCT source_symbol, listing_start FROM relations
        ), day_prices AS (
            SELECT c.*, CASE WHEN raw.raw_close > 0 AND raw.raw_preclose > 0
                                 AND raw.raw_close_quality = 'OBSERVED' AND raw.raw_preclose_quality = 'OBSERVED'
                                 AND raw.raw_tradestatus_value = '1'
                             THEN raw.raw_close / raw.raw_preclose - 1 END AS daily_return,
                        raw.raw_tradestatus_value = '0' AS suspended
            FROM companies c CROSS JOIN anchor
            LEFT JOIN stock.source_raw_daily raw ON raw.source_symbol = c.source_symbol
              AND raw.session_date = anchor.day AND raw.bar_status = 'TARGET_PRESENT'
              AND raw.raw_observed_completed_at < anchor.at AND raw.raw_tradestatus_quality = 'OBSERVED'
              AND ({listing}) = c.listing_start
              AND EXISTS (SELECT 1 FROM stock.source_captures p WHERE p.capture_id = raw.raw_source_capture_id
                          AND p.provider = 'BAOSTOCK' AND p.range_end_session <= anchor.cutoff)
        ), birth_coverage AS (
            SELECT d.assessment_status FROM stock.limit_research_coverage_day d CROSS JOIN anchor
            WHERE d.trade_date = anchor.day AND NOT d.needs_refresh AND d.computed_at < anchor.at
              AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
        ), tracking AS (
            SELECT t.observed_sessions, t.window_start
            FROM stock.limit_tracking_day t CROSS JOIN anchor
            WHERE t.trade_date = anchor.day AND t.computed_at < anchor.at
              AND ({_TRACKING_KEYS_COMPLETE}) AND ({_TRACKING_BIRTHS_CURRENT})
        )
        SELECT COUNT(*) AS company_count, COUNT(daily_return) AS evaluable_count,
               COUNT(*) FILTER (WHERE suspended) AS suspended_count,
               COUNT(*) FILTER (WHERE daily_return IS NULL AND suspended IS NOT TRUE) AS unknown_count,
               COUNT(*) FILTER (WHERE daily_return > 0) AS gainers,
               COUNT(*) FILTER (WHERE daily_return < 0) AS decliners,
               COUNT(*) FILTER (WHERE daily_return = 0) AS unchanged,
               (SELECT COUNT(DISTINCT catalyst_event_id) FROM relations) AS related_event_count,
               (SELECT jsonb_agg(to_jsonb(categories) ORDER BY relation_kind, direction)
                FROM (SELECT relation_kind, direction, COUNT(DISTINCT (source_symbol, listing_start)) AS company_count
                      FROM relations GROUP BY relation_kind, direction) categories) AS relation_counts,
               (SELECT assessment_status FROM birth_coverage) AS birth_coverage,
               (SELECT observed_sessions FROM tracking) AS tracking_observed_sessions,
               (SELECT window_start FROM tracking) AS tracking_window_start,
               CASE WHEN EXISTS (SELECT 1 FROM birth_coverage) THEN (
                   SELECT COUNT(DISTINCT e.limit_event_id)
                   FROM stock.limit_research_event e JOIN companies c USING (source_symbol, listing_start)
                   CROSS JOIN anchor WHERE e.t0_session = anchor.day AND e.currently_confirmed
                     AND e.evidence_changed_at < anchor.at
               ) END AS new_t0_count,
               CASE WHEN EXISTS (SELECT 1 FROM tracking) THEN (
                   SELECT COUNT(DISTINCT e.limit_event_id)
                   FROM stock.limit_event_observation obs JOIN stock.limit_research_event e USING (limit_event_id)
                   JOIN companies c ON c.source_symbol = obs.current_symbol AND c.listing_start = e.listing_start
                   CROSS JOIN anchor WHERE obs.trade_date = anchor.day AND e.currently_confirmed
                     AND e.evidence_changed_at < anchor.at
               ) END AS active_t0_count
        FROM day_prices
        """,
        (session, before, cutoff, theme_id, cutoff),
    )
    (summary,) = _records(cursor)
    return summary


def _attach_theme_stock_market(
    cursor: Any,
    rows: list[dict[str, Any]],
    *,
    session: date,
    before: datetime,
    cutoff: date,
) -> None:
    listing = _legal_listing_sql(
        symbol="p.source_symbol",
        session="p.session_date",
        before="bounds.at",
        cutoff="bounds.cutoff",
    )
    cursor.execute(
        f"""
        WITH bounds AS (SELECT %s::timestamptz AS at, %s::date AS cutoff),
        wanted AS (
            SELECT DISTINCT %s::date AS session_date, source_symbol, listing_start
            FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
        )
        SELECT p.source_symbol, p.listing_start,
               raw.stock_return,
               (SELECT CASE WHEN COUNT(*) = 1 THEN MIN(x.rps20) END
                FROM stock.source_cross_section_day_facts x
                WHERE x.source_symbol = p.source_symbol AND x.target_session = p.session_date
                  AND x.price_capture_id = qfq.capture_id AND x.price_coordinate = 'FORWARD_ADJUSTED'
                  AND x.rps20_quality = 'OBSERVED' AND x.contract_version = %s
                  AND x.created_at < bounds.at AND ({_MARKET_STAGE_COMPLETE})) AS rps20,
               (SELECT jsonb_object_agg(board_kind, support)
                FROM (
                    SELECT l.board_kind, MIN(l.support_status) AS support
                    FROM stock.r03_sector_loo_support_facts l
                    WHERE l.trade_date = p.session_date AND l.target_entity_id = p.source_symbol
                      AND l.recorded_at < bounds.at AND ({_MARKET_STAGE_COMPLETE})
                    GROUP BY l.board_kind HAVING COUNT(*) = 1
                ) independent) AS independent_support
        FROM wanted p CROSS JOIN bounds
        LEFT JOIN stock.source_raw_daily r ON r.source_symbol = p.source_symbol AND r.session_date = p.session_date
          AND r.qfq_observed_completed_at < bounds.at
        LEFT JOIN stock.source_captures qfq ON qfq.capture_id = r.qfq_source_capture_id
          AND qfq.provider = 'BAOSTOCK' AND qfq.range_end_session <= bounds.cutoff
        LEFT JOIN LATERAL (
            SELECT daily.raw_close / daily.raw_preclose - 1 AS stock_return
            FROM stock.source_raw_daily daily JOIN stock.source_captures capture
              ON capture.capture_id = daily.raw_source_capture_id
            WHERE daily.source_symbol = p.source_symbol AND daily.session_date = p.session_date
              AND daily.raw_observed_completed_at < bounds.at AND daily.bar_status = 'TARGET_PRESENT'
              AND daily.raw_tradestatus_quality = 'OBSERVED' AND daily.raw_tradestatus_value = '1'
              AND daily.raw_close_quality = 'OBSERVED' AND daily.raw_preclose_quality = 'OBSERVED'
              AND daily.raw_close > 0 AND daily.raw_preclose > 0
              AND capture.provider = 'BAOSTOCK' AND capture.range_end_session <= bounds.cutoff
        ) raw ON TRUE
        WHERE ({listing}) = p.listing_start
        """,
        (
            before,
            cutoff,
            session,
            [row["source_symbol"] for row in rows],
            [row["listing_start"] for row in rows],
            CROSS_SECTION_CONTRACT_VERSION,
            "stock.source_cross_section_day_facts",
            "stock.r03_sector_loo_support_facts",
        ),
    )
    market = {
        (row["source_symbol"], row["listing_start"]): row for row in _records(cursor)
    }
    for row in rows:
        row["market"] = market.get((row["source_symbol"], row["listing_start"]))


def _attach_theme_board_market(
    cursor: Any,
    boards: list[dict[str, Any]],
    *,
    session: date,
    before: datetime,
    cutoff: date,
) -> None:
    from .limit_research import read_board_limit_feedbacks_in_cursor

    cursor.execute(
        """
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::text[]) AS k(kind, id)
        ), targets(business_table, module_code) AS (
            VALUES
                ('stock.r03_sector_native_day_facts', 'R03_SECTOR_NATIVE'),
                ('stock.r03_sector_rotation_board_day_facts', 'R03_SECTOR_ROTATION')
        ), stages AS (
            SELECT DISTINCT ON (business_table) business_table, status, expected_rows, verified_rows, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.data_job_progress
            WHERE target_session = %s AND business_table IN ('stock.r03_sector_native_day_facts',
                'stock.r03_sector_rotation_board_day_facts')
            ORDER BY business_table, updated_at DESC, job_id DESC
        ), completed AS (
            SELECT t.business_table,
                   COALESCE(mc.industry_snapshot_id, s.industry_snapshot_id) AS industry_snapshot_id,
                   COALESCE(mc.concept_snapshot_id, s.concept_snapshot_id) AS concept_snapshot_id
            FROM targets t
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = t.module_code
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = %s
            LEFT JOIN stages s ON s.business_table = t.business_table
            WHERE (mc.completeness_status = 'COMPLETE' AND mc.updated_at < %s)
               OR (mc.target_session IS NULL
                   AND s.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                   AND s.expected_rows = s.verified_rows AND s.updated_at < %s)
        )
        SELECT k.kind, k.id, n.rs5, n.rs20, n.display_maturity, n.display_quality, rot.rotation_state,
               catalog.snapshot_id, snapshot.observed_at
        FROM wanted k
        LEFT JOIN stock.r03_sector_native_day_facts n ON n.board_kind = k.kind AND n.board_id = k.id
          AND n.trade_date = %s AND n.recorded_at < %s
          AND EXISTS (SELECT 1 FROM completed WHERE business_table = 'stock.r03_sector_native_day_facts')
        LEFT JOIN stock.r03_sector_rotation_board_day_facts rot ON rot.board_kind = k.kind AND rot.board_id = k.id
          AND rot.trade_date = %s AND rot.recorded_at < %s
          AND ROW(rot.scope_key, rot.member_version, rot.contract_version) = ROW(n.scope_key, n.member_version, n.contract_version)
          AND EXISTS (SELECT 1 FROM completed WHERE business_table = 'stock.r03_sector_rotation_board_day_facts')
        LEFT JOIN completed native ON native.business_table = 'stock.r03_sector_native_day_facts'
        LEFT JOIN stock.tdx_sector_source_snapshots snapshot ON snapshot.snapshot_id =
             CASE WHEN k.kind = 'INDUSTRY' THEN native.industry_snapshot_id ELSE native.concept_snapshot_id END
          AND snapshot.observed_at < %s
        LEFT JOIN stock.tdx_sector_catalog catalog ON catalog.snapshot_id = snapshot.snapshot_id
          AND catalog.board_kind = k.kind AND catalog.board_native_id = k.id
        """,
        (
            [row["board_kind"] for row in boards],
            [row["board_native_id"] for row in boards],
            session,
            session,
            before,
            before,
            session,
            before,
            session,
            before,
            before,
        ),
    )
    by_board = {}
    for row in _records(cursor):
        key = (row.pop("kind"), row.pop("id"))
        by_board[key] = row if key not in by_board else None
    coverage_by_board = read_board_limit_feedbacks_in_cursor(
        cursor,
        session=session,
        cutoff=cutoff,
        before=before,
        boards=[
            (row["snapshot_id"], kind, key)
            for (kind, key), row in by_board.items()
            if row and row["snapshot_id"] is not None
        ],
    )
    for board in boards:
        key = (board["board_kind"], board["board_native_id"])
        board["market"] = market = by_board.get(key)
        coverage = (
            coverage_by_board.get((market["snapshot_id"], *key)) if market else None
        )
        if coverage is not None:
            board["limit_market"] = {
                "coverage": coverage[0],
                "confirmed_count": coverage[1],
                "membership_observed_at": market["observed_at"],
                "pit_status": "NON_PIT",
            }


_EVENT_RESPONSE_SQL = f"""
    WITH days AS (
        SELECT d.session AS session_date, r.qfq_source_capture_id,
               identity.listing_start IS DISTINCT FROM link.listing_start AS identity_unknown,
               CASE WHEN r.raw_tradestatus_value = '1' AND r.raw_close_quality = 'OBSERVED'
                          AND r.raw_preclose_quality = 'OBSERVED' AND r.raw_close > 0 AND r.raw_preclose > 0
                    THEN r.raw_close / r.raw_preclose - 1 END AS stock_return,
               COALESCE(r.raw_tradestatus_value = '0', FALSE) AS suspended
        FROM unnest(bounds.sessions) AS d(session)
        CROSS JOIN LATERAL ({
    _legal_listing_sql(
        symbol="link.source_symbol",
        session="d.session",
        before="bounds.at",
        cutoff="bounds.cutoff",
    )
}) identity
        LEFT JOIN stock.source_raw_daily r
          ON r.source_symbol = link.source_symbol AND r.session_date = d.session
         AND r.raw_observed_completed_at < bounds.at AND r.bar_status = 'TARGET_PRESENT'
         AND r.raw_tradestatus_quality = 'OBSERVED'
         AND EXISTS (
             SELECT 1 FROM stock.source_captures c WHERE c.capture_id = r.raw_source_capture_id
               AND c.provider = 'BAOSTOCK' AND c.range_end_session <= bounds.cutoff
         )
         AND identity.listing_start = link.listing_start
    ), first_observation AS (
        SELECT * FROM days WHERE stock_return IS NOT NULL ORDER BY session_date LIMIT 1
    )
    SELECT f.session_date, f.stock_return, f.qfq_source_capture_id,
           (SELECT COUNT(*) FROM days d WHERE NOT d.suspended AND d.stock_return IS NULL
             AND (f.session_date IS NULL OR d.session_date < f.session_date)) AS missing_prior,
           (SELECT COUNT(*) FROM days d WHERE d.identity_unknown
             AND (f.session_date IS NULL OR d.session_date < f.session_date)) AS identity_unknown,
           (SELECT COUNT(*) FROM days d WHERE NOT d.identity_unknown AND NOT d.suspended AND d.stock_return IS NULL
             AND (f.session_date IS NULL OR d.session_date < f.session_date)) AS source_unknown,
           (SELECT COUNT(*) FROM days d WHERE d.suspended
             AND (f.session_date IS NULL OR d.session_date < f.session_date)) AS suspended
    FROM (SELECT 1) anchor LEFT JOIN first_observation f ON TRUE
"""


def read_catalyst_market_feedback(
    config: Mapping[str, Any],
    *,
    event_id: int,
    research_date: date,
    market_cutoff: date,
    sessions: Sequence[date],
    view: str,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    """读取事件实际关联证券公开后首个可评估的官方会话。"""
    _, historical_end = _day_bounds(research_date)
    now = datetime.now(timezone.utc)
    before = min(now, historical_end) if view == "AS_KNOWN" else now
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT CASE WHEN (public_clock.proven_at AT TIME ZONE 'Asia/Shanghai')::date =
                              COALESCE(fact.published_date, public_clock.proven_day)
                        THEN public_clock.proven_at END,
                   COALESCE(fact.published_date, public_clock.proven_day)
            FROM stock.catalyst_event fact
            LEFT JOIN LATERAL (
                SELECT MIN(ev.published_at) AS proven_at, MIN(ev.published_date) AS proven_day
                FROM stock.catalyst_evidence ev
                WHERE ev.catalyst_event_id = fact.catalyst_event_id AND ev.stance = 'SUPPORT'
                  AND ev.access_status = 'ACCESSED' AND ev.access_attested_at < %s
                  AND ev.accepted_at < %s AND (ev.published_at IS NULL OR ev.published_at <= ev.retrieved_at)
                  AND (fact.published_date IS NULL OR ev.published_date = fact.published_date)
            ) public_clock ON TRUE
            WHERE fact.catalyst_event_id = %s AND fact.accepted_at < %s
            """,
            (before, before, event_id, before),
        )
        event = cursor.fetchone()
        if event is None:
            return {"status": "NOT_COMPUTED", "items": [], "total": None}
        published_at, published_date = event
        if published_at is not None:
            local = published_at.astimezone(_CHINA_TIME)
            published_date = local.date()
            include_same = local.time() < time(15)
        else:
            include_same = False
        if published_date is None:
            return {"status": "UNKNOWN", "items": [], "total": None}
        local_cutoff = before.astimezone(_CHINA_TIME)
        window = sorted(
            day
            for day in sessions
            if day <= min(market_cutoff, research_date, local_cutoff.date())
            and (day < local_cutoff.date() or local_cutoff.time() >= time(15))
            and (day > published_date or (include_same and day == published_date))
        )
        relation_from = """
            FROM stock.catalyst_stock_relation link
            JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
        """
        relation_where = """
            WHERE link.catalyst_event_id = %s AND link.updated_at < %s AND evidence.accepted_at < %s
        """
        relation_params = (event_id, before, before)
        prior_listing = _legal_listing_sql(
            symbol="p.source_symbol",
            session="ep.return_start_date",
            before="bounds.at",
            cutoff="bounds.cutoff",
        )
        cursor.execute(
            f"""
            WITH bounds AS (
                SELECT %s::timestamptz AS at, %s::date AS cutoff,
                       %s::date[] AS sessions, %s::date[] AS calendar
            ), response AS MATERIALIZED (
                SELECT link.source_symbol, link.listing_start, link.relation_kind,
                       obs.session_date, obs.stock_return, obs.missing_prior,
                       obs.suspended, obs.qfq_source_capture_id,
                   obs.identity_unknown, obs.source_unknown
                {relation_from}
                CROSS JOIN bounds LEFT JOIN LATERAL ({_EVENT_RESPONSE_SQL}) obs ON TRUE
                {relation_where}
            ), page AS (
                SELECT * FROM response ORDER BY source_symbol OFFSET %s LIMIT %s
            )
            SELECT summary.total, summary.evaluable, summary.first_proven, p.*, m.market_excess,
                   birth.limit_event_id
            FROM (SELECT COUNT(*) AS total, COUNT(session_date) AS evaluable,
                         COUNT(*) FILTER (WHERE session_date IS NOT NULL AND missing_prior = 0) AS first_proven
                  FROM response) summary
            LEFT JOIN page p ON TRUE
            CROSS JOIN bounds
            LEFT JOIN LATERAL (
                SELECT CASE WHEN COUNT(*) = 1 THEN MIN(x.rel_market_1) END AS market_excess
                FROM stock.source_cross_section_day_facts x
                JOIN stock.source_cross_section_endpoints ep
                  USING (target_session, price_capture_id, universe_version, calendar_revision, contract_version)
                JOIN stock.source_captures price ON price.capture_id = x.price_capture_id
                JOIN stock.source_raw_daily prior ON prior.source_symbol = p.source_symbol
                  AND prior.session_date = ep.return_start_date
                  AND prior.qfq_source_capture_id = x.price_capture_id
                WHERE %s = 'RETROSPECTIVE' AND x.source_symbol = p.source_symbol
                  AND ({_MARKET_STAGE_COMPLETE})
                  AND x.target_session = p.session_date AND x.price_capture_id = p.qfq_source_capture_id
                  AND x.price_coordinate = 'FORWARD_ADJUSTED' AND x.contract_version = %s
                  AND x.created_at < bounds.at AND ep.computed_at < bounds.at
                  AND price.provider = 'BAOSTOCK' AND price.range_end_session <= bounds.cutoff
                  AND ep.endpoint_key = 'rel_market_1' AND ep.endpoint_status = 'AVAILABLE'
                  AND ep.endpoint_date = p.session_date AND x.rel_market_1_quality = 'OBSERVED'
                  AND ep.return_start_date = x.rel_market_1_start_session
                  AND ({prior_listing}) = p.listing_start
                  AND ep.return_start_date = (SELECT MAX(d) FROM unnest(bounds.calendar) d WHERE d < p.session_date)
            ) m ON TRUE
            LEFT JOIN stock.limit_research_event birth
              ON birth.source_symbol = p.source_symbol AND birth.listing_start = p.listing_start
             AND birth.t0_session = p.session_date AND birth.currently_confirmed
             AND birth.evidence_changed_at < bounds.at AND EXISTS (
                 SELECT 1 FROM stock.limit_research_coverage_day c
                 WHERE c.trade_date = birth.t0_session AND NOT c.needs_refresh AND c.computed_at < bounds.at
             )
            ORDER BY p.source_symbol
            """,
            (
                before,
                market_cutoff,
                window,
                list(sessions),
                *relation_params,
                offset,
                limit,
                view,
                "stock.source_cross_section_day_facts",
                CROSS_SECTION_CONTRACT_VERSION,
            ),
        )
        rows = _records(cursor)
        total, evaluable, first_proven = (
            rows[0][key] for key in ("total", "evaluable", "first_proven")
        )
        items = [row for row in rows if row["source_symbol"] is not None]
        structure = {}
        if view == "RETROSPECTIVE":
            from .limit_research import read_limit_daily_context

            structure = read_limit_daily_context(
                cursor,
                keys=[
                    (row["session_date"], row["source_symbol"])
                    for row in items
                    if row["session_date"]
                ],
                cutoff=market_cutoff,
            )
        for row in items:
            context = structure.get((row["session_date"], row["source_symbol"]), {})
            row.update(
                {
                    key: context.get(key)
                    for key in (
                        "trend",
                        "trend_quality",
                        "extension",
                        "extension_quality",
                        "anchor_states",
                        "anchor_quality",
                    )
                }
            )
            row.pop("total")
            row.pop("evaluable")
            row.pop("first_proven")
            row.pop("qfq_source_capture_id")
            row["market_excess_quality"] = (
                "OBSERVED" if row["market_excess"] is not None else "UNKNOWN"
            )
            row["response_quality"] = (
                "NOT_DUE"
                if not window
                else "EARLIER_SESSION_UNKNOWN"
                if row["missing_prior"]
                else "OBSERVED"
                if row["session_date"]
                else "SUSPENDED"
            )
    return {
        "status": "AVAILABLE"
        if total and first_proven == total
        else "PARTIAL"
        if evaluable
        else "NOT_DUE"
        if not window
        else "UNKNOWN",
        "pit_status": "NON_PIT" if view == "RETROSPECTIVE" else "AS_KNOWN",
        "first_eligible_session": window[0] if window else None,
        "evaluable": evaluable,
        "first_proven": first_proven,
        "timing": "EXACT_PUBLIC_TIME" if published_at is not None else "DATE_ONLY",
        "published_date": published_date,
        "items": items,
        "total": total,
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


def read_stock_review(
    cursor: Any,
    *,
    symbol: str,
    listing_start: date | None,
    research_date: date,
    before: datetime,
) -> dict[str, Any] | None:
    cursor.execute(
        f"""
        SELECT r.*, EXISTS (
            SELECT 1 FROM stock.catalyst_source_coverage cov
            WHERE {_COMPANY_COVERAGE_VALID}
        ) AS disposition_valid
        FROM stock.catalyst_stock_day r
        WHERE r.source_symbol = %s AND r.listing_start = %s
          AND r.research_date <= %s AND r.accepted_at < %s
        ORDER BY r.research_date DESC LIMIT 1
        """,
        (symbol, listing_start, research_date, before),
    )
    items = _records(cursor)
    if not items:
        return None
    (review,) = items
    if not review["disposition_valid"]:
        review["review_status"] = "PARTIAL"
    review["hypothesis_sources"] = _hypothesis_sources(
        cursor, review["hypotheses"], before=before
    )
    return review


def read_limit_clusters(
    config: Mapping[str, Any],
    *,
    session: date,
    research_date: date,
    theme_id: int | None,
    offset: int,
    limit: int,
    event_id: int | None = None,
    role: str | None = None,
) -> dict[str, Any]:
    """基于已登记归因及证据键汇总同日涨停的共享事实。"""
    _, end = _day_bounds(research_date)
    base = f"""
        WITH latest AS (
            SELECT DISTINCT ON (a.limit_event_id) a.limit_event_id, a.research_date, ({_T0_DISPOSITION_VALID}) AS disposition_valid
            FROM stock.limit_catalyst_assessment a
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
            WHERE e.t0_session = %s AND e.currently_confirmed
              AND a.research_date <= %s AND a.accepted_at < %s
            ORDER BY a.limit_event_id, a.research_date DESC
        ), links AS (
            SELECT e.catalyst_event_id, e.title, e.source_domain, l.role,
                   CASE WHEN e.verification_at < %s THEN e.verification_status ELSE 'UNVERIFIED' END AS verification_status,
                   l.limit_event_id, a.disposition_valid, birth.source_symbol, birth.listing_start, birth.t0_session,
                   v.evidence_id, v.url, v.title AS evidence_title, v.stance
            FROM latest a JOIN stock.limit_catalyst_link l USING (limit_event_id, research_date)
            JOIN stock.limit_research_event birth USING (limit_event_id)
            JOIN stock.catalyst_event e USING (catalyst_event_id)
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            WHERE e.accepted_at < %s AND v.accepted_at < %s
              AND (%s::bigint IS NULL OR EXISTS (
                  SELECT 1 FROM stock.catalyst_theme_event rel
                  WHERE rel.catalyst_event_id = e.catalyst_event_id AND rel.theme_id = %s
                    AND rel.linked_at < %s
              ))
        ), clusters AS (
            SELECT catalyst_event_id, title, source_domain, verification_status, role,
                   COUNT(DISTINCT limit_event_id) AS samples,
                   COUNT(DISTINCT limit_event_id) FILTER (WHERE disposition_valid) AS reviewed_samples,
                   COUNT(DISTINCT (source_symbol, listing_start)) AS stocks,
                   COUNT(DISTINCT evidence_id) AS evidence_count
            FROM links GROUP BY catalyst_event_id, title, source_domain, verification_status, role
        )
    """
    params = (end, session, research_date, end, end, end, end, theme_id, theme_id, end)
    with _transaction(config, write=False) as (_, cursor, _):
        if event_id is not None:
            detail_params = (*params, event_id, role)
            cursor.execute(
                f"""
                {base}, selected AS (
                    SELECT limit_event_id, source_symbol, t0_session, disposition_valid, evidence_id, url, evidence_title, stance
                    FROM links WHERE catalyst_event_id = %s AND role = %s
                ), samples AS (
                    SELECT DISTINCT limit_event_id, source_symbol, t0_session, disposition_valid FROM selected
                ), page AS (
                    SELECT * FROM samples
                    ORDER BY t0_session DESC, source_symbol, limit_event_id
                    OFFSET %s LIMIT %s
                ), evidence AS (
                    SELECT s.limit_event_id,
                           jsonb_agg(jsonb_build_object('evidence_id', s.evidence_id, 'url', s.url,
                               'title', s.evidence_title, 'stance', s.stance)
                               ORDER BY s.evidence_id) AS items
                    FROM selected s JOIN page p USING (limit_event_id)
                    GROUP BY s.limit_event_id
                ), total AS (
                    SELECT COUNT(*) AS total FROM samples
                )
                SELECT total.total, p.limit_event_id, p.source_symbol, p.t0_session, p.disposition_valid, evidence.items AS evidence
                FROM total LEFT JOIN page p ON TRUE
                LEFT JOIN evidence ON evidence.limit_event_id = p.limit_event_id
                ORDER BY p.t0_session DESC, p.source_symbol, p.limit_event_id
                """,
                (*detail_params, offset, limit),
            )
            records = _records(cursor)
            sample_total = records[0]["total"]
            items = [
                record for record in records if record["limit_event_id"] is not None
            ]
            for item in items:
                item.pop("total")
            return {
                "target_session": session,
                "research_date": research_date,
                "total": sample_total,
                "items": items,
            }
        cursor.execute(
            f"""
            {base}, page AS (
                SELECT * FROM clusters ORDER BY samples DESC, catalyst_event_id, role
                OFFSET %s LIMIT %s
            ), total AS (
                SELECT COUNT(*) AS total FROM clusters
            )
            SELECT total.total, page.*
            FROM total LEFT JOIN page ON TRUE
            ORDER BY page.samples DESC, page.catalyst_event_id, page.role
            """,
            (*params, offset, limit),
        )
        records = _records(cursor)
        total = records[0]["total"]
        items = [
            record for record in records if record["catalyst_event_id"] is not None
        ]
        for item in items:
            item.pop("total")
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
        from .auto_research_admission import admission_tables_ready

        has_admission = admission_tables_ready(cursor)
        pending_filter = (
            f"""
            COUNT(e.limit_event_id) FILTER (
                WHERE ({_T0_REVIEW_PENDING})
                  AND EXISTS (
                      SELECT 1 FROM stock.auto_research_admission_stock adm
                      WHERE adm.research_date = %s
                        AND adm.source_symbol = e.source_symbol
                        AND adm.listing_start_key = COALESCE(e.listing_start::text, '')
                  )
            )
            """
            if has_admission
            else "0::bigint"
        )
        cluster_params = (
            (end, end, research_date, session) if has_admission else (end, session)
        )
        cursor.execute(
            f"""
            SELECT c.confirmed_total,
                   COUNT(e.limit_event_id) FILTER (
                       WHERE {_T0_REVIEW_PENDING}
                   ) AS unverified,
                   {pending_filter} AS pending
            FROM stock.limit_research_coverage_day c
            LEFT JOIN stock.limit_research_event e ON e.t0_session = c.trade_date
                AND e.currently_confirmed
            WHERE c.trade_date = %s AND NOT c.needs_refresh GROUP BY c.confirmed_total
            """,
            cluster_params,
        )
        coverage = cursor.fetchone()
    return {
        "target_session": session,
        "research_date": research_date,
        "status": "PARTIAL" if coverage is not None else "NOT_COMPUTED",
        "confirmed_t0_count": coverage[0] if coverage is not None else None,
        "unverified_t0_count": coverage[1] if coverage is not None else None,
        "pending_t0_count": coverage[2] if coverage is not None else None,
        "total": total,
        "items": items,
    }


def _auto_t0_counts(
    cursor: Any,
    *,
    day: date,
    cutoff: date,
    clock: datetime,
    upper_id: int | None = None,
) -> dict[str, Any]:
    cursor.execute(
        f"""
        SELECT COUNT(*) FILTER (WHERE pending AND t0_session = %s),
               COUNT(*) FILTER (WHERE pending AND t0_session < %s),
               COUNT(*) FILTER (WHERE NOT pending AND t0_session = %s),
               COUNT(*) FILTER (WHERE NOT pending AND t0_session < %s),
               MIN(t0_session) FILTER (WHERE pending)
        FROM (
            SELECT e.t0_session, ({_T0_REVIEW_PENDING}) AS pending
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day c
              ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE e.currently_confirmed AND e.t0_session <= %s
              AND (%s::bigint IS NULL OR e.limit_event_id <= %s)
              AND c.computed_at <= %s AND e.evidence_changed_at <= %s
        ) samples
        """,
        (
            day,
            day,
            day,
            day,
            clock,
            min(day, cutoff),
            upper_id,
            upper_id,
            clock,
            clock,
        ),
    )
    new, backlog, reviewed_new, reviewed_backlog, earliest = cursor.fetchone()
    from .limit_research import _BIRTH_COVERAGE_KEYS_COMPLETE

    cursor.execute(
        f"""
        SELECT CASE WHEN ({_BIRTH_COVERAGE_KEYS_COMPLETE}) THEN d.assessment_status
                    WHEN d.confirmed_total > 0 THEN 'PARTIAL' ELSE 'NOT_COMPUTED' END
        FROM stock.limit_research_coverage_day d
        WHERE trade_date = %s AND trade_date <= %s AND NOT needs_refresh AND computed_at <= %s
        """,
        (cutoff, day, cutoff, clock),
    )
    birth = cursor.fetchone()
    return {
        "new_t0_pending": new,
        "backlog_t0_pending": backlog,
        "new_t0_reviewed": reviewed_new,
        "backlog_t0_reviewed": reviewed_backlog,
        "pending_limit_events": new + backlog,
        "earliest_pending_t0_session": earliest,
        "new_t0_birth_coverage": birth[0] if birth else "NOT_COMPUTED",
        "new_t0_session": day if birth and birth[0] != "NOT_COMPUTED" else None,
    }


def read_auto_status(config: Mapping[str, Any], *, cutoff: date) -> dict[str, Any]:
    """返回实际已接收时钟、分域覆盖、当日唯一准入预算与真实 AI 待查数量。"""
    from stock_a.research.auto_research_budget import load_auto_research_budget

    from .auto_research_admission import (
        build_admission_status_summary,
        read_daily_admission_state,
    )

    clock = datetime.now(timezone.utc)
    day = clock.astimezone(_CHINA_TIME).date()
    start, _ = _day_bounds(day)
    daily_budget_cfg = load_auto_research_budget(config)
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
                UNION ALL SELECT 'STOCK_REVIEW', MAX(accepted_at) FROM stock.catalyst_stock_day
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
            SELECT source_domain, scope_kind, coverage_status, COUNT(*)
            FROM stock.catalyst_source_coverage
            WHERE accepted_at >= %s AND accepted_at <= %s
            GROUP BY source_domain, scope_kind, coverage_status ORDER BY source_domain, scope_kind, coverage_status
            """,
            (start, clock),
        )
        coverage = [
            {
                "source_domain": domain,
                "scope_kind": scope,
                "status": status,
                "ranges": count,
            }
            for domain, scope, status, count in cursor.fetchall()
        ]
        market_session = _market_anchor(cursor, cutoff=cutoff, clock=clock)
        market_gaps = _source_gaps(cursor, day=day, before=clock)
        t0 = _auto_t0_counts(cursor, day=day, cutoff=cutoff, clock=clock)
        themes = _auto_theme_candidates(
            cursor,
            clock=clock,
            market_session=market_session,
            upper_theme_id=None,
            after_theme_id=None,
            limit=1,
            pending_only=True,
        )
        finance = _auto_financial_candidates(
            cursor,
            research_date=day,
            through=clock,
            after=None,
            limit=1,
        )
        changes = _auto_market_changes(
            cursor,
            change_session=min(day, cutoff),
            clock=clock,
            now=clock,
            after_change_session=None,
            after_change_symbol=None,
            limit=1,
        )
        admission_state = read_daily_admission_state(cursor, research_date=day)
        budget_summary = build_admission_status_summary(
            cursor,
            research_date=day,
            market_session=market_session,
            cutoff=cutoff,
            clock=clock,
            budget=daily_budget_cfg,
            admission_state=admission_state,
        )
        confirmed_t0_total = int(budget_summary["confirmed_total_count"])
        not_selected_t0_count = int(budget_summary["not_selected_count"])
        ai_pending_total = int(budget_summary["ai_pending_event_count"])
        ai_pending_stock_count = int(budget_summary["ai_pending_stock_count"])
        historical_pending = int(budget_summary["historical_pending_stock_count"])
        t0_effective = {
            **t0,
            "unverified_new_t0": t0["new_t0_pending"],
            "unverified_backlog_t0": t0["backlog_t0_pending"],
            "unverified_t0_total": int(budget_summary["unverified_event_count"]),
            "new_t0_pending": ai_pending_total,
            "backlog_t0_pending": historical_pending,
            "pending_limit_events": ai_pending_total,
        }
    return {
        "stage_code": "CATALYST_RESEARCH",
        "status": "PARTIAL"
        if last_submission_at
        or admission_state["admitted"]
        or ai_pending_total
        or themes
        or any(row["coverage_status"] != "NOT_COMPUTED" for row in market_gaps)
        or finance
        or changes
        else "NOT_COMPUTED",
        "analysis_cutoff": clock,
        "last_event_accepted_at": last_by_category.get("EVENT"),
        "last_submission_accepted_at": last_submission_at,
        "last_submission_research_date": last_submission_at.astimezone(
            _CHINA_TIME
        ).date()
        if last_submission_at is not None
        else None,
        "last_accepted_by_category": last_by_category,
        "trusted_tool_capability": "UNCONFIRMED",
        "submission_mode": "CANDIDATE_FACTS",
        "market_coverage_status": "COMPLETE"
        if all(row["coverage_status"] == "COMPLETE" for row in market_gaps)
        else "FAILED"
        if all(row["coverage_status"] == "FAILED" for row in market_gaps)
        else "PARTIAL"
        if any(row["coverage_status"] != "NOT_COMPUTED" for row in market_gaps)
        else "NOT_COMPUTED",
        "last_market_search_completed_at": max(
            (
                row["last_search_completed_at"]
                for row in market_gaps
                if row["last_search_completed_at"]
            ),
            default=None,
        ),
        "market_session": market_session,
        "market_status": "AVAILABLE" if market_session is not None else "NOT_COMPUTED",
        "research_date": day,
        "admission_status": budget_summary["admission_status"],
        "market_overview_status": budget_summary["market_overview_status"],
        "market_overview_summary": budget_summary["market_overview_summary"],
        "coverage": coverage,
        "market_source_gaps": market_gaps,
        "has_theme_research_candidates": bool(themes),
        "has_financial_review_candidates": bool(finance),
        "has_market_change_candidates": bool(changes),
        "daily_research_budget": budget_summary,
        "confirmed_t0_total": confirmed_t0_total,
        "confirmed_t0_stock_count": budget_summary["confirmed_distinct_stock_count"],
        "ai_pending_total": ai_pending_total,
        "ai_pending_stock_count": ai_pending_stock_count,
        "not_selected_t0_count": not_selected_t0_count,
        **t0_effective,
    }


_FINANCIAL_CANDIDATE_KEY = (
    "available_at",
    "source_symbol",
    "listing_start",
    "report_end",
    "family",
    "metric_code",
    "comparison_kind",
)


def _auto_financial_candidates(
    cursor: Any,
    *,
    research_date: date,
    through: datetime,
    after: tuple[datetime, str, date, date, str, str, str] | None,
    limit: int,
) -> list[dict[str, Any]]:
    _, end = _day_bounds(research_date)
    clock = min(through, end)
    params = (clock, research_date, research_date, research_date, clock, clock)
    continuation = ""
    if after is not None:
        continuation = """
            AND (f.available_at, f.source_symbol, f.listing_start, f.report_end,
                 f.family, f.metric_code, f.comparison_kind) > (%s, %s, %s, %s, %s, %s, %s)
        """
        params = (*params, *after)
    cursor.execute(
        f"""
        SELECT f.* FROM stock.fund_change_fact f
        JOIN LATERAL ({_COMPANY_CANDIDATE_LISTING.format(alias="f")})
          AS identity ON identity.listing_start = f.listing_start
        WHERE f.report_end <= %s AND f.available_at < %s
          AND ({_FINANCIAL_CANDIDATE_FACT})
          AND NOT ({_FINANCIAL_CANDIDATE_REVIEWED})
          {continuation}
        ORDER BY {", ".join("f." + key for key in _FINANCIAL_CANDIDATE_KEY)}
        LIMIT %s
        """,
        (*params, limit),
    )
    return _records(cursor)


def read_financial_event_candidates(
    config: Mapping[str, Any],
    *,
    research_date: date,
    through: datetime,
    after: tuple[datetime, str, date, date, str, str, str] | None,
    limit: int,
) -> dict[str, Any]:
    """按财务事实可用时钟及短业务键分页，不从消费集合做OFFSET。"""
    with _transaction(config, write=False) as (_, cursor, _):
        rows = _auto_financial_candidates(
            cursor,
            research_date=research_date,
            through=through,
            after=after,
            limit=limit + 1,
        )
    return {
        "source": "FUND_CHANGE_FACT",
        "research_date": research_date,
        "through": through,
        "items": rows[:limit],
        "next_cursor": [rows[limit - 1][column] for column in _FINANCIAL_CANDIDATE_KEY]
        if len(rows) > limit
        else None,
    }


def read_auto_stock_context(
    config: Mapping[str, Any],
    *,
    symbol: str,
    market_session: date | None,
    research_date: date,
    cutoff: date,
    sessions: Sequence[date],
    limit_event_id: int | None = None,
    view: str = "RETROSPECTIVE",
) -> dict[str, Any]:
    """提供单股原始收盘、实际T0观察、财务和公开事件上下文。"""
    from .fundamental import read_stock_fundamental
    from .limit_research import read_limit_event, read_limit_stock_inputs

    _, end = _day_bounds(research_date)
    clock = min(end, datetime.now(timezone.utc))
    explicit_session = market_session
    birth_day = birth_listing = None
    historical_t0 = limit_event_id is not None and view == "AS_KNOWN"
    with _transaction(config, write=False) as (_, cursor, _):
        if limit_event_id is not None:
            cursor.execute(
                """
                SELECT t0_session, listing_start FROM stock.limit_research_event
                WHERE limit_event_id = %s AND source_symbol = %s AND t0_session <= %s
                """,
                (
                    limit_event_id,
                    symbol,
                    min(research_date, cutoff, explicit_session or cutoff),
                ),
            )
            birth = cursor.fetchone()
            if birth is None or birth[0] not in sessions:
                raise ValueError("指定T0不存在或不属于该来源证券及合法会话")
            birth_day, birth_listing = birth
        report_day = birth_day if historical_t0 else research_date
        if historical_t0:
            clock = min(
                clock, datetime.combine(report_day, time(15), tzinfo=_CHINA_TIME)
            )
        anchor = (
            birth_day
            if historical_t0
            else _market_anchor(
                cursor,
                cutoff=cutoff,
                clock=clock,
                through=explicit_session or report_day,
            )
        )
        if explicit_session is not None and (
            explicit_session not in sessions
            or explicit_session > research_date
            or (not historical_t0 and anchor != explicit_session)
        ):
            raise ValueError("指定行情会话没有已就绪的合法行情")
        market_session = anchor
        if market_session is not None and market_session not in sessions:
            raise ValueError("实际行情锚缺少官方会话证据")
        report_listing = read_financial_listing_start(
            cursor, symbol=symbol, as_of=report_day, cutoff=clock
        )
        same_company = limit_event_id is None or (
            birth_listing is not None and birth_listing == report_listing
        )
        cursor.execute(
            """
            SELECT r.session_date, r.raw_close, r.raw_close_quality, r.raw_tradestatus_value,
                   r.raw_is_st_value, r.raw_observed_completed_at, r.raw_source_capture_id
            FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
            WHERE r.source_symbol = %s AND r.session_date = %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
              AND r.bar_status = 'TARGET_PRESENT'
              AND r.raw_close_quality = 'OBSERVED' AND r.raw_close > 0
              AND r.raw_tradestatus_quality = 'OBSERVED' AND r.raw_tradestatus_value = '1'
              AND (NOT %s OR r.raw_observed_completed_at < %s)
            """,
            (
                symbol,
                market_session,
                report_day if historical_t0 else cutoff,
                view == "AS_KNOWN",
                clock,
            ),
        )
        quotes = _records(cursor)
        stock_inputs = (
            read_limit_stock_inputs(
                cursor, symbol=symbol, session=market_session, cutoff=cutoff
            )
            if view == "RETROSPECTIVE" and market_session is not None
            else None
        )
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol AS t0_symbol, e.t0_session,
                   m.age, m.identity_state, e.raw_limit_price
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_tracking_day d USING (trade_date)
            WHERE m.current_symbol = %s AND m.trade_date = %s AND NOT d.needs_refresh
              AND (%s::bigint IS NULL OR e.limit_event_id = %s)
              AND (NOT %s OR GREATEST(d.computed_at, e.evidence_changed_at) < %s)
            ORDER BY e.t0_session, e.limit_event_id
            """,
            (
                symbol,
                market_session,
                limit_event_id if historical_t0 else None,
                limit_event_id,
                view == "AS_KNOWN",
                clock,
            ),
        )
        active = _records(cursor)
    selected_t0 = (
        read_limit_event(
            config,
            event_id=limit_event_id,
            as_of=market_session or birth_day,
            research_date=report_day,
            cutoff=cutoff,
            sessions=sessions,
            view="AS_SAVED" if historical_t0 else "RETROSPECTIVE",
            saved_cutoff=clock if historical_t0 else None,
        )
        if limit_event_id is not None
        else None
    )
    valuation_session = market_session if same_company else None
    return {
        "source_symbol": symbol,
        "market_session": market_session,
        "market_status": "AVAILABLE" if quotes and same_company else "NOT_COMPUTED",
        "research_date": research_date,
        "financial_research_date": report_day,
        "financial_cutoff": clock,
        "valuation_session": valuation_session,
        "quote": quotes[0] if quotes and same_company else None,
        "stock_inputs": stock_inputs if same_company else None,
        "active_t0": active if same_company else [],
        "current_symbol_context": {
            "market_session": market_session,
            "market_status": "AVAILABLE" if quotes else "NOT_COMPUTED",
            "quote": quotes[0] if quotes else None,
            "stock_inputs": stock_inputs,
            "active_t0": active,
            "quality": "NON_PIT",
        }
        if not same_company and not historical_t0
        else None,
        "selected_t0": selected_t0,
        "view": view,
        "context_quality": "NON_PIT" if view == "RETROSPECTIVE" else "AS_KNOWN",
        "t0_listing_start": birth_listing,
        "company_listing_start": report_listing,
        "t0_company_identity": (
            None
            if limit_event_id is None
            else "CONTINUOUS"
            if same_company
            else "UNKNOWN"
        ),
        "fundamental": read_stock_fundamental(
            config,
            symbol=symbol,
            as_of=valuation_session or report_day,
            quarters=8,
            valuation_from=valuation_session - timedelta(days=365)
            if valuation_session
            else None,
            view=view,
            research_date=report_day,
            research_clock=clock,
        )
        if same_company
        else None,
        "catalysts": read_catalyst_stock(
            config,
            research_date=report_day,
            symbol=symbol,
            through=clock,
            market_cutoff=cutoff,
        )
        if same_company
        else None,
    }


def _auto_market_changes(
    cursor: Any,
    *,
    change_session: date,
    clock: datetime,
    now: datetime,
    after_change_session: date | None,
    after_change_symbol: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    cursor.execute(
        f"""
        SELECT s.trade_date, s.source_symbol, e.listing_start, s.change_kinds, s.latest_t0_event_id
        FROM stock.limit_stock_day s JOIN stock.limit_tracking_day d USING (trade_date)
        JOIN stock.limit_research_event e ON e.limit_event_id = s.latest_t0_event_id
        WHERE s.trade_date <= %s AND NOT d.needs_refresh
          AND s.computed_at <= %s AND d.computed_at <= %s
          AND (%s::date IS NULL OR (s.trade_date, s.source_symbol) > (%s, %s))
          AND cardinality(s.change_kinds) > 0
          AND NOT COALESCE((
              SELECT r.analysis_cutoff >= s.computed_at
                     AND EXISTS (
                         SELECT 1 FROM stock.catalyst_source_coverage cov
                         WHERE {_COMPANY_COVERAGE_VALID}
  AND cov.completed_at BETWEEN s.computed_at AND r.analysis_cutoff
                           AND s.trade_date BETWEEN cov.requested_from AND cov.completed_through
                     )
              FROM stock.catalyst_stock_day r
              WHERE r.source_symbol = s.source_symbol AND r.listing_start = e.listing_start
                AND r.accepted_at < %s
              ORDER BY r.research_date DESC LIMIT 1
          ), FALSE)
        ORDER BY s.trade_date, s.source_symbol
        LIMIT %s
        """,
        (
            change_session,
            clock,
            clock,
            after_change_session,
            after_change_session,
            after_change_symbol,
            now,
            limit,
        ),
    )
    return _records(cursor)


def _auto_theme_candidates(
    cursor: Any,
    *,
    clock: datetime,
    market_session: date | None,
    upper_theme_id: int | None,
    after_theme_id: int | None,
    limit: int,
    pending_only: bool = False,
    prioritize_triggers: bool = False,
    theme_ids: Sequence[int] | None = None,
) -> list[dict[str, Any]]:
    filter_ids = (
        sorted({int(tid) for tid in theme_ids if tid is not None})
        if theme_ids is not None
        else None
    )
    order_clause = (
        """
        ORDER BY (CASE WHEN triggers.new_counter THEN 0 ELSE 1 END),
                 (CASE WHEN triggers.time_due
                            OR COALESCE(d.next_check_status = 'OCCURRED_PENDING_REVIEW', FALSE)
                       THEN 0 ELSE 1 END),
                 (CASE WHEN triggers.new_fact THEN 0 ELSE 1 END),
                 (CASE WHEN pending.review_pending THEN 0 ELSE 1 END),
                 d.research_date DESC,
                 t.theme_id DESC
        """
        if prioritize_triggers
        else "ORDER BY t.theme_id"
    )
    cursor.execute(
        f"""
        WITH research_window AS (SELECT %s::timestamptz AS through, %s::date AS market_session)
        SELECT t.name, t.scope_description, d.theme_id, d.research_date, d.next_check_at,
               d.next_check_session, d.next_check_condition, d.next_check_status, d.next_check_event_id,
               d.state, d.change_kind, d.market_session, d.accepted_at,
               triggers.time_due, triggers.condition_pending, triggers.new_fact,
               triggers.new_counter, triggers.coverage_gap_domains,
               (d.state NOT IN ('INACTIVE', 'REFUTED')
                AND cardinality(triggers.coverage_gap_domains) > 0) AS has_coverage_gap,
               pending.review_pending
        FROM stock.catalyst_theme t
        CROSS JOIN research_window w
        JOIN LATERAL (
            SELECT * FROM stock.catalyst_theme_day d
            WHERE d.theme_id = t.theme_id AND d.accepted_at <= w.through
            ORDER BY d.research_date DESC LIMIT 1
        ) d ON TRUE
        CROSS JOIN LATERAL (
            SELECT
              (d.next_check_status = 'PENDING' AND
                (COALESCE(d.next_check_at <= w.through, FALSE)
                   OR COALESCE(d.next_check_session <= w.market_session, FALSE))) AS time_due,
              (d.next_check_status = 'PENDING' AND NULLIF(d.next_check_condition, '') IS NOT NULL) AS condition_pending,
              COALESCE(bool_or(changes.changed), FALSE) AS new_fact,
              COALESCE(bool_or(changes.counter), FALSE) AS new_counter,
              ARRAY(
                SELECT domain FROM unnest(%s::text[]) AS domains(domain)
                WHERE NOT EXISTS (
                    SELECT 1 FROM stock.catalyst_source_coverage cov
                    WHERE cov.scope_kind = 'THEME' AND cov.scope_key = t.theme_id::text
                      AND cov.source_domain = domain AND cov.coverage_status = 'COMPLETE'
                      AND cov.requested_from <= d.research_date
                      AND cov.completed_through >= (w.through AT TIME ZONE 'Asia/Shanghai')::date
                      AND cov.accepted_at <= w.through AND cov.completed_at <= w.through
                )
              ) AS coverage_gap_domains
            FROM (
                SELECT GREATEST(rel.linked_at, e.verification_at, v.access_attested_at) > d.accepted_at AS changed,
                       (rel.role = 'COUNTER' OR v.stance = 'COUNTER' OR e.verification_status = 'DISPUTED')
                       AND GREATEST(rel.linked_at, e.verification_at, v.access_attested_at) > d.accepted_at AS counter
                FROM stock.catalyst_theme_event rel
                JOIN stock.catalyst_event e USING (catalyst_event_id)
                LEFT JOIN stock.catalyst_evidence v ON v.catalyst_event_id = e.catalyst_event_id
                  AND v.accepted_at <= w.through AND v.access_attested_at <= w.through
                WHERE rel.theme_id = t.theme_id AND rel.linked_at <= w.through
                  AND e.accepted_at <= w.through
                  AND (e.verification_at IS NULL OR e.verification_at <= w.through)
            ) changes
        ) triggers
        CROSS JOIN LATERAL (
            -- 严格区分「实质待复核触发（到期/已发生/新事实/新反证）」与「条件仍待核/常规覆盖缺口」
            SELECT triggers.time_due OR triggers.new_fact OR triggers.new_counter
                OR COALESCE(d.next_check_status = 'OCCURRED_PENDING_REVIEW', FALSE) AS review_pending
        ) pending
        WHERE (NOT %s OR pending.review_pending)
          AND (%s::bigint[] IS NULL OR t.theme_id = ANY(%s::bigint[]))
          AND t.theme_id > %s AND (%s::bigint IS NULL OR t.theme_id <= %s)
          AND (d.state NOT IN ('INACTIVE', 'REFUTED') OR pending.review_pending)
        {order_clause} LIMIT %s
        """,
        (
            clock,
            market_session,
            sorted(SOURCE_DOMAINS),
            pending_only,
            filter_ids,
            filter_ids,
            after_theme_id or 0,
            upper_theme_id,
            upper_theme_id,
            limit,
        ),
    )
    return _records(cursor)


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
    after_change_session: date | None = None,
    after_change_symbol: str | None = None,
    through: datetime | None = None,
    t0_scope: str = "ALL",
) -> dict[str, Any]:
    """严格只读地按服务端北京时间当日唯一准入集合返回待深研上下文与分页切片。"""
    from stock_a.research.auto_research_budget import (
        load_auto_research_budget,
        stock_dedup_key,
    )

    from .auto_research_admission import (
        build_admission_status_summary,
        read_daily_admission_state,
    )

    now = datetime.now(timezone.utc)
    clock = through or now
    # 预算时钟永远锚定服务端北京时间当日，绝不因传入旧 through 重开旧日额度
    server_today = now.astimezone(_CHINA_TIME).date()
    daily_budget_cfg = load_auto_research_budget(config)
    with _transaction(config, write=False) as (_, cursor, _):
        if upper_id is None:
            cursor.execute(
                """
                SELECT COALESCE(MAX(limit_event_id), 0) FROM stock.limit_research_event
                WHERE t0_session <= %s AND first_recorded_at <= %s
                """,
                (research_cutoff, clock),
            )
            (upper_id,) = cursor.fetchone()
        latest_market_session = _market_anchor(
            cursor, cutoff=research_cutoff, clock=clock
        )
        admission_state = read_daily_admission_state(cursor, research_date=server_today)
        # 若当日已准入且已持久化有效行情锚，优先与当日准入锚保持一致（不借新锚冒充旧准入候选）；
        # 若尚未准入或旧锚为空，则使用最新合法行情锚。
        market_session = (
            admission_state["market_session"]
            if admission_state.get("admitted")
            and admission_state.get("market_session") is not None
            else latest_market_session
        )
        budget_summary = build_admission_status_summary(
            cursor,
            research_date=server_today,
            market_session=market_session,
            cutoff=research_cutoff,
            clock=clock,
            budget=daily_budget_cfg,
            admission_state=admission_state,
        )
        t0 = _auto_t0_counts(
            cursor,
            day=server_today,
            cutoff=research_cutoff,
            clock=clock,
            upper_id=upper_id,
        )
        source_gaps = _source_gaps(cursor, day=server_today, before=clock)
        from stock_a.research.entry_context.sessions import (
            ResearchEntryError,
            _load_calendar,
        )

        from .auto_research_admission import _collect_full_limit_up_samples
        from .limit_commonality import read_commonality_summary_for_auto

        official_sessions: Sequence[date] | None = None
        if market_session is not None:
            try:
                _, _, _, official_sessions = _load_calendar(market_session)
            except ResearchEntryError:
                official_sessions = None

        full_t0_samples = _collect_full_limit_up_samples(
            cursor,
            market_session=market_session,
            cutoff=research_cutoff,
            clock=clock,
        )
        commonality_ctx = read_commonality_summary_for_auto(
            cursor,
            market_session=market_session,
            clock=clock,
            samples_by_symbol={str(s["source_symbol"]): s for s in full_t0_samples},
            sessions=official_sessions,
        )
        # 在已准入上下文中基于「完整程序锚组样本」调用唯一非传递性去冗余纯核重建附属高重叠板块映射
        # （严禁使用最多3只 representative_stocks 代替完整锚组算 Jaccard，折叠组绝不自动标为已完成研究）
        affiliated_by_theme: dict[str, list[dict[str, Any]]] = {}
        unreconstructable_anchor_themes: list[str] = []
        if admission_state["admitted"] and commonality_ctx.get("status") == "AVAILABLE":
            from stock_a.research.auto_research_budget import (
                DEFAULT_OVERLAP_JACCARD_THRESHOLD,
            )
            from stock_a.research.limit_commonality import (
                deduplicate_theme_candidates_by_overlap,
            )

            groups_all_list = list(commonality_ctx.get("groups_all") or ())
            group_by_board = {
                (str(g.get("board_kind") or ""), str(g.get("board_native_id") or "")): g
                for g in groups_all_list
                if g.get("board_kind") and g.get("board_native_id")
            }
            group_by_key = {
                str(g.get("theme_key") or ""): g
                for g in groups_all_list
                if g.get("theme_key")
            }
            # 若已准入对象包含已登记 EXISTING_THEME，批量读取其绑定板块以还原完整锚组样本
            admitted_existing_tids = sorted(
                {
                    int(t["theme_id"])
                    for t in (budget_summary.get("selected_themes") or ())
                    if t.get("theme_id") is not None
                }
            )
            theme_boards_map: dict[int, list[tuple[str, str]]] = {}
            if admitted_existing_tids:
                cursor.execute(
                    """
                    SELECT theme_id, board_kind, board_native_id
                    FROM stock.catalyst_board_relation
                    WHERE theme_id = ANY(%s::bigint[]) AND linked_at <= %s
                    """,
                    (admitted_existing_tids, clock),
                )
                for tid_r, bk_r, bid_r in cursor.fetchall():
                    theme_boards_map.setdefault(int(tid_r), []).append(
                        (str(bk_r), str(bid_r))
                    )

            admitted_theme_keys = {
                str(t.get("theme_key") or "")
                for t in (budget_summary.get("selected_themes") or ())
                if t.get("theme_key")
            }
            anchor_candidates_for_dedup: list[dict[str, Any]] = []
            for t in budget_summary.get("selected_themes") or ():
                tkey = str(t.get("theme_key") or "")
                if not tkey:
                    continue
                full_stocks: list[dict[str, Any]] = []
                bkind_t = t.get("board_kind")
                bid_t = t.get("board_native_id")
                if bkind_t and bid_t and (str(bkind_t), str(bid_t)) in group_by_board:
                    full_stocks = list(
                        group_by_board[(str(bkind_t), str(bid_t))].get("stocks") or ()
                    )
                elif tkey in group_by_key:
                    full_stocks = list(group_by_key[tkey].get("stocks") or ())
                elif t.get("theme_id") is not None:
                    seen_s: set[str] = set()
                    for bpair in theme_boards_map.get(int(t["theme_id"]), ()):
                        bg = group_by_board.get(bpair)
                        if bg:
                            for st in bg.get("stocks") or ():
                                sym_s = str(st.get("source_symbol") or "")
                                if sym_s and sym_s not in seen_s:
                                    seen_s.add(sym_s)
                                    full_stocks.append(st)
                if not full_stocks:
                    unreconstructable_anchor_themes.append(tkey)
                    continue
                anchor_candidates_for_dedup.append(
                    {
                        "theme_key": tkey,
                        "theme_id": t.get("theme_id"),
                        "name": t.get("name") or tkey,
                        "board_kind": bkind_t,
                        "board_native_id": bid_t,
                        "stocks": full_stocks,
                        "_already_admitted": True,
                    }
                )
            non_admitted_groups = [
                dict(g, _already_admitted=False)
                for g in groups_all_list
                if str(g.get("theme_key") or "") not in admitted_theme_keys
            ]
            if anchor_candidates_for_dedup and non_admitted_groups:
                kept_after_dedup, _folded_now = deduplicate_theme_candidates_by_overlap(
                    anchor_candidates_for_dedup + non_admitted_groups,
                    jaccard_threshold=DEFAULT_OVERLAP_JACCARD_THRESHOLD,
                )
                for kept_item in kept_after_dedup:
                    tkey = str(kept_item.get("theme_key") or "")
                    if tkey in admitted_theme_keys and kept_item.get(
                        "affiliated_groups"
                    ):
                        affiliated_by_theme[tkey] = list(kept_item["affiliated_groups"])
        commonality_payload = {
            k: v for k, v in commonality_ctx.items() if k != "groups_all"
        }
        if affiliated_by_theme:
            commonality_payload["affiliated_groups_by_theme"] = affiliated_by_theme
            commonality_payload["affiliated_groups_note"] = (
                "基于当日完整程序锚组样本实时非传递性重建（Jaccard>=0.8），"
                "折叠附属组仅作关联线索参考，不自动标记为已完成深研。"
            )
        if unreconstructable_anchor_themes:
            commonality_payload["unreconstructable_anchor_themes"] = (
                unreconstructable_anchor_themes
            )
        if (
            latest_market_session is not None
            and market_session is not None
            and latest_market_session > market_session
        ):
            commonality_payload["newer_market_session_available"] = (
                latest_market_session.isoformat()
            )

        rows: list[dict[str, Any]] = []
        admitted_stock_set = set(admission_state["stock_key_set"])
        pending_stocks = [
            item
            for item in budget_summary["selected_stocks"]
            if item.get("research_state") != "REVIEWED_OR_REUSED"
            or item.get("limit_attribution_completed") is False
        ]
        selected_stock_by_key = {
            stock_dedup_key(item.get("source_symbol"), item.get("listing_start")): item
            for item in budget_summary["selected_stocks"]
        }
        if admission_state["admitted"] and pending_stocks:
            pending_sorted = sorted(
                pending_stocks,
                key=lambda x: stock_dedup_key(
                    x.get("source_symbol"), x.get("listing_start")
                ),
            )
            admitted_syms = [
                stock_dedup_key(x.get("source_symbol"), x.get("listing_start"))[0]
                for x in pending_sorted
            ]
            admitted_ls = [
                stock_dedup_key(x.get("source_symbol"), x.get("listing_start"))[1]
                for x in pending_sorted
            ]
            admitted_primary_ev = [
                int(x["primary_limit_event_id"])
                if x.get("primary_limit_event_id") is not None
                else None
                for x in pending_sorted
            ]
            admitted_is_hist = [
                bool(x.get("is_historical_review")) for x in pending_sorted
            ]
            anchor_session = market_session or server_today
            cursor.execute(
                f"""
                WITH admitted_keys AS (
                    SELECT * FROM unnest(
                        %s::text[], %s::text[], %s::bigint[], %s::boolean[]
                    ) AS k(source_symbol, listing_start_key, primary_limit_event_id, is_historical_review)
                )
                SELECT e.limit_event_id, e.source_symbol, e.listing_start, e.t0_session,
                       e.board_at_t0, e.raw_limit_price, e.t0_evidence_quality
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                JOIN admitted_keys ak
                  ON ak.source_symbol = e.source_symbol
                 AND ak.listing_start_key = COALESCE(e.listing_start::text, '')
                WHERE e.currently_confirmed AND e.limit_event_id <= %s
                  AND e.t0_session <= %s
                  AND c.computed_at <= %s AND e.evidence_changed_at <= %s
                  AND CASE %s
                        WHEN 'NEW' THEN e.t0_session = %s
                        WHEN 'BACKLOG' THEN ak.is_historical_review
                                        AND e.t0_session < %s
                                        AND e.limit_event_id = ak.primary_limit_event_id
                        ELSE (
                            e.t0_session = %s
                            OR (
                                e.t0_session < %s
                                AND e.limit_event_id = ak.primary_limit_event_id
                            )
                        )
                      END
                  AND (%s::date IS NULL OR (e.t0_session, e.limit_event_id) > (%s, %s))
                  AND ({_T0_REVIEW_PENDING})
                ORDER BY e.t0_session, e.limit_event_id LIMIT %s
                """,
                (
                    admitted_syms,
                    admitted_ls,
                    admitted_primary_ev,
                    admitted_is_hist,
                    upper_id,
                    research_cutoff,
                    clock,
                    clock,
                    t0_scope,
                    anchor_session,
                    anchor_session,
                    anchor_session,
                    anchor_session,
                    after_session,
                    after_session,
                    after_id,
                    now,
                    limit + 1,
                ),
            )
            columns = [column.name for column in cursor.description]
            for raw in cursor.fetchall():
                item = dict(zip(columns, raw, strict=True))
                sk = stock_dedup_key(
                    item.get("source_symbol"), item.get("listing_start")
                )
                stock_meta = admission_state["stocks_by_key"].get(sk, {})
                selected_meta = selected_stock_by_key.get(sk, {})
                item["admission_role"] = stock_meta.get("admission_role")
                item["linked_theme_keys"] = admission_state["stock_linked_themes"].get(
                    sk, []
                )
                item["company_research_completed"] = bool(
                    selected_meta.get("company_research_completed")
                )
                item["company_research_date"] = selected_meta.get(
                    "company_research_date"
                )
                item["reuse_company_research"] = bool(
                    selected_meta.get("company_research_completed")
                )
                rows.append(item)

        change_session = change_session or min(research_cutoff, server_today)
        changes = _auto_market_changes(
            cursor,
            change_session=change_session,
            clock=clock,
            now=now,
            after_change_session=after_change_session,
            after_change_symbol=after_change_symbol,
            limit=limit + 1,
        )
        for ch in changes:
            sym_u = str(ch.get("source_symbol") or "").upper()
            ch["admitted_for_deep_research"] = any(
                sk[0] == sym_u for sk in admitted_stock_set
            )

        if upper_theme_id is None:
            cursor.execute(
                "SELECT COALESCE(MAX(theme_id), 0) FROM stock.catalyst_theme WHERE first_seen_at <= %s",
                (clock,),
            )
            (upper_theme_id,) = cursor.fetchone()

        check_nodes: list[dict[str, Any]] = []
        admitted_theme_ids = set(admission_state["theme_ids"])
        if admission_state["admitted"] and admitted_theme_ids:
            # 直接按已准入小集合 theme_ids 精确读取，防止高 ID 已选主题被全表低 ID 分页漏掉
            raw_check_nodes = _auto_theme_candidates(
                cursor,
                clock=clock,
                market_session=market_session,
                upper_theme_id=upper_theme_id,
                after_theme_id=after_theme_id,
                limit=limit + 1,
                theme_ids=sorted(admitted_theme_ids),
            )
            for node in raw_check_nodes:
                tid = int(node["theme_id"])
                tkey = admission_state["theme_key_by_id"].get(tid)
                node["theme_key"] = tkey
                node["representative_stocks"] = [
                    {"source_symbol": sk[0], "listing_start": sk[1] or None}
                    for sk in admission_state["theme_stock_members"].get(tkey or "", [])
                ]
                check_nodes.append(node)
                if len(check_nodes) > limit:
                    break
            if check_nodes:
                cursor.execute(
                    """
                    SELECT wanted.theme_id, related.catalyst_event_id, related.role, related.title,
                           related.evidence_ids
                    FROM unnest(%s::bigint[]) AS wanted(theme_id)
                    CROSS JOIN LATERAL (
                        SELECT e.catalyst_event_id, rel.role, e.title,
                               ARRAY(
                                   SELECT v.evidence_id FROM stock.catalyst_evidence v
                                   WHERE v.catalyst_event_id = e.catalyst_event_id AND v.accepted_at < %s
                                   ORDER BY v.evidence_id LIMIT 4
                               ) AS evidence_ids
                        FROM stock.catalyst_theme_event rel
                        JOIN stock.catalyst_event e USING (catalyst_event_id)
                        WHERE rel.theme_id = wanted.theme_id AND rel.linked_at < %s AND e.accepted_at < %s
                        ORDER BY rel.linked_at DESC, e.catalyst_event_id DESC LIMIT 3
                    ) related
                    """,
                    (
                        [node["theme_id"] for node in check_nodes[:limit]],
                        clock,
                        clock,
                        clock,
                    ),
                )
                recent_links: dict[int, list[dict[str, Any]]] = {}
                for item in _records(cursor):
                    recent_links.setdefault(item.pop("theme_id"), []).append(item)
                for node in check_nodes[:limit]:
                    node["recent_event_refs"] = recent_links.get(node["theme_id"], [])

    next_cursor = None
    if len(rows) > limit:
        last = rows[limit - 1]
        next_cursor = {
            "through": clock,
            "after_session": last["t0_session"],
            "after_id": last["limit_event_id"],
            "t0_scope": t0_scope,
            "upper_limit_event_id": upper_id,
        }
    t0_effective = {
        **t0,
        "unverified_t0_total": int(budget_summary["unverified_event_count"]),
        "new_t0_pending": int(budget_summary["ai_pending_event_count"]),
        "backlog_t0_pending": int(budget_summary["historical_pending_stock_count"]),
        "pending_limit_events": int(budget_summary["ai_pending_event_count"]),
    }
    return {
        "research_cutoff": research_cutoff,
        "market_session": market_session,
        "research_date": server_today,
        "analysis_cutoff": clock,
        "admission_status": budget_summary["admission_status"],
        "market_overview_status": budget_summary["market_overview_status"],
        "lightweight_summary_only": not admission_state["admitted"],
        "market_source_gaps": source_gaps,
        "commonality": commonality_payload,
        "change_session": change_session,
        "changes": changes[:limit],
        "next_change_cursor": {
            "through": clock,
            "change_session": change_session,
            "after_change_session": changes[limit - 1]["trade_date"],
            "after_change_symbol": changes[limit - 1]["source_symbol"],
        }
        if len(changes) > limit
        else None,
        "theme_check_nodes": check_nodes[:limit],
        "selected_themes": budget_summary["selected_themes"],
        "selected_stocks": budget_summary["selected_stocks"],
        "upper_theme_id": upper_theme_id,
        "next_theme_cursor": {
            "through": clock,
            "after_theme_id": check_nodes[limit - 1]["theme_id"],
            "upper_theme_id": upper_theme_id,
        }
        if len(check_nodes) > limit
        else None,
        "upper_limit_event_id": upper_id,
        "t0_scope": t0_scope,
        "daily_research_budget": budget_summary,
        "selected_limit_event_ids": [int(r["limit_event_id"]) for r in rows[:limit]],
        **t0_effective,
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
    tracking_keys = {
        "utm_source",
        "utm_medium",
        "utm_campaign",
        "utm_term",
        "utm_content",
    }
    query = "&".join(
        parameter
        for parameter in parts.query.split("&")
        if unquote_plus(parameter.partition("=")[0]).lower() not in tracking_keys
    )
    normalized = urlunsplit(
        (parts.scheme, parts.netloc.lower(), parts.path or "/", query, "")
    )
    return url, normalized


def read_public_event_candidates(
    config: Mapping[str, Any],
    *,
    search: Mapping[str, str],
    through: datetime,
    limit: int,
) -> dict[str, Any]:
    """查找可核的正式事件候选，依据原生键、原文或同事实字段定位。"""
    fields = {
        name: _text(search, name, length)
        for name, length in (
            ("source_domain", 32),
            ("source_native_key", 240),
            ("subject", 200),
            ("action", 180),
            ("object_text", 240),
            ("url", 2048),
        )
        if name in search
    }
    domain = fields.get("source_domain")
    if domain is not None and domain not in SOURCE_DOMAINS:
        raise ValueError("事件来源域无效")
    native_key = fields.get("source_native_key")
    normalized = _link(fields)[1] if "url" in fields else None
    fact_day = _public_date(search, through, "occurred_date")
    if not (
        native_key
        or normalized
        or (
            fact_day
            and all(name in fields for name in ("subject", "action", "object_text"))
        )
    ):
        raise ValueError("须提供公告键、原文地址或完整的主体、动作、对象与事实日期")
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT e.*
            FROM stock.catalyst_event e
            WHERE e.accepted_at <= %s
              AND (%s::text IS NULL OR e.source_domain = %s)
              AND (%s::text IS NULL OR e.source_native_key = %s)
              AND (%s::text IS NULL OR e.subject = %s)
              AND (%s::text IS NULL OR e.action = %s)
              AND (%s::text IS NULL OR e.object_text = %s)
              AND (%s::date IS NULL OR COALESCE(e.occurred_date, e.published_date) = %s)
              AND (%s::text IS NULL OR EXISTS (
                  SELECT 1 FROM stock.catalyst_evidence v
                  WHERE v.catalyst_event_id = e.catalyst_event_id
                    AND v.normalized_url = %s AND v.accepted_at <= %s
              ))
            ORDER BY e.accepted_at DESC, e.catalyst_event_id DESC LIMIT %s
            """,
            (
                through,
                domain,
                domain,
                native_key,
                native_key,
                *(
                    fields.get(name)
                    for name in (
                        "subject",
                        "subject",
                        "action",
                        "action",
                        "object_text",
                        "object_text",
                    )
                ),
                fact_day,
                fact_day,
                normalized,
                normalized,
                through,
                limit + 1,
            ),
        )
        candidates = _records(cursor)
    return {
        "source": "PUBLIC_EVENT",
        "items": candidates[:limit],
        "has_more": len(candidates) > limit,
    }


def _items(payload: Mapping[str, Any], key: str, limit: int) -> list[Mapping[str, Any]]:
    values = payload.get(key, [])
    if (
        not isinstance(values, list)
        or len(values) > limit
        or any(not isinstance(item, Mapping) for item in values)
    ):
        raise ValueError(f"研究提交集合 {key} 无效")
    return values


def _public_date(
    item: Mapping[str, Any], received: datetime, key: str = "published_date"
) -> date | None:
    text = item.get(key)
    if text is None:
        return None
    value = date.fromisoformat(_text(item, key, 10))
    if value > received.astimezone(_CHINA_TIME).date():
        raise ValueError(f"事实日期字段 {key} 超过实际接收日")
    return value


def _reported_clock(
    item: Mapping[str, Any], received: datetime, key: str, day: date | None
) -> tuple[datetime | None, date | None]:
    if item.get(key) is None:
        return None, day
    at = datetime.fromisoformat(_text(item, key, 40))
    if at.utcoffset() is None or at > received:
        raise ValueError(f"来源时钟字段 {key} 缺少时区或超过应用接收时间")
    local_day = at.astimezone(_CHINA_TIME).date()
    if day is not None and day != local_day:
        raise ValueError(f"来源时钟字段 {key} 与对应日期不一致")
    return at, day or local_day


def _hypotheses(
    cursor: Any,
    item: Mapping[str, Any],
    *,
    event_ids: set[int],
    allowed_evidence: set[int] | None = None,
) -> str | None:
    hypotheses = _items(item, "hypotheses", 8)
    if not hypotheses:
        return None
    cursor.execute(
        """
        SELECT evidence_id, stance FROM stock.catalyst_evidence
        WHERE catalyst_event_id = ANY(%s::bigint[])
        """,
        (sorted(event_ids),),
    )
    evidence = dict(cursor.fetchall())
    if allowed_evidence is not None:
        evidence = {
            key: value for key, value in evidence.items() if key in allowed_evidence
        }
    output = []
    for candidate in hypotheses:
        direction = _text(candidate, "direction", 12)
        if direction not in {"POSITIVE", "NEGATIVE", "MIXED", "UNKNOWN"}:
            raise ValueError("竞争解释方向无效")
        saved = {
            "claim": _text(candidate, "claim", 800),
            "mechanism": _text(candidate, "mechanism", 1200),
            "direction": direction,
            "status": "UNVERIFIED",
        }
        for field, role in (
            ("supporting_evidence_ids", "SUPPORT"),
            ("counter_evidence_ids", "COUNTER"),
        ):
            ids = candidate.get(field, [])
            if (
                not isinstance(ids, list)
                or len(ids) > 12
                or any(
                    type(value) is not int or evidence.get(value) != role
                    for value in ids
                )
            ):
                raise ValueError("竞争解释证据须归属于真实关联事件并匹配证据角色")
            saved[field] = sorted(set(ids))
        output.append(saved)
    return dumps(output)


class _EvidenceConflict(ValueError):
    """同一引用的事实存在歧义，可单独核对后重试。"""

    def __init__(
        self,
        message: str,
        *,
        event_ids: tuple[int, ...] = (),
        evidence_id: int | None = None,
    ):
        super().__init__(message)
        self.event_ids = event_ids
        self.evidence_id = evidence_id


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
    subject = _text(item, "subject", 200)
    event_type = _text(item, "event_type", 64)
    action = _text(item, "action", 180)
    object_text = _text(item, "object_text", 240)
    published_at, published_date = _reported_clock(
        item, received, "published_at", _public_date(item, received)
    )
    occurred_at, occurred_date = _reported_clock(
        item, received, "occurred_at", _public_date(item, received, "occurred_date")
    )
    native_key = (
        _text(item, "source_native_key", 240)
        if item.get("source_native_key") is not None
        else None
    )
    evidence_links = [(source, *_link(source)) for source in evidence]
    if related_id is not None:
        cursor.execute(
            """
            SELECT normalized_url, published_at, published_date
            FROM stock.catalyst_evidence
            WHERE catalyst_event_id = %s AND normalized_url = ANY(%s::text[])
            """,
            (related_id, [normalized for _, _, normalized in evidence_links]),
        )
        original_sources = {url: (at, day) for url, at, day in cursor.fetchall()}
        for source, _, normalized in evidence_links:
            if normalized not in original_sources:
                continue
            old_at, old_day = original_sources[normalized]
            source_at, source_day = _reported_clock(
                source, received, "published_at", _public_date(source, received)
            )
            if (
                old_at is not None
                and any(
                    at is not None and at <= old_at for at in (source_at, published_at)
                )
                or old_day is not None
                and any(
                    day is not None and day < old_day
                    for day in (source_day, published_date)
                )
            ):
                raise _EvidenceConflict(
                    f"原事件 {related_id} 的同一原文 {normalized} 缺少后续事实的独立公开时钟"
                )
    cursor.execute(
        """
        SELECT e.catalyst_event_id, e.related_event_id, e.relation_type
        FROM stock.catalyst_event e
        WHERE e.subject = %s AND e.event_type = %s AND e.action = %s AND e.object_text = %s
          AND (COALESCE(e.occurred_date, e.published_date) IS NOT DISTINCT FROM %s
               OR COALESCE(e.occurred_date, e.published_date) IS NULL OR %s::date IS NULL)
          AND e.related_event_id IS NOT DISTINCT FROM %s AND e.relation_type IS NOT DISTINCT FROM %s
          AND ((e.source_domain = %s AND e.source_native_key = %s)
              OR (%s::date IS NOT NULL AND e.occurred_date = %s)
              OR EXISTS (
              SELECT 1 FROM stock.catalyst_evidence ev
              WHERE ev.catalyst_event_id = e.catalyst_event_id
                AND ev.normalized_url = ANY(%s::text[])
          ))
        LIMIT 2
        """,
        (
            subject,
            event_type,
            action,
            object_text,
            occurred_date or published_date,
            occurred_date or published_date,
            related_id,
            relation_type,
            domain,
            native_key,
            occurred_date,
            occurred_date,
            [normalized for _, _, normalized in evidence_links],
        ),
    )
    matches = cursor.fetchall()
    if len(matches) > 1:
        raise _EvidenceConflict(
            "事件身份对应多条已有事实，须核对实际主体、动作、对象和原文",
            event_ids=tuple(row[0] for row in matches),
        )
    if matches:
        event_id, original_id, original_relation = matches[0]
        if related_id is not None and (original_id, original_relation) != (
            related_id,
            relation_type,
        ):
            raise ValueError("同一事实已有不同关联，须核对原文与原事件")
    else:
        cursor.execute(
            """
        INSERT INTO stock.catalyst_event
            (title, subject, event_type, action, object_text, source_domain, source_native_key,
             occurred_date, occurred_at, published_date, published_at, first_seen_at, accepted_at, fact_summary, verification_status,
             related_event_id, relation_type)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, %s, 'UNVERIFIED', %s, %s)
        RETURNING catalyst_event_id
        """,
            (
                _text(item, "title", 240),
                subject,
                event_type,
                action,
                object_text,
                domain,
                native_key,
                occurred_date,
                occurred_at,
                published_date,
                published_at,
                received,
                _text(item, "fact_summary", 3000),
                related_id,
                relation_type,
            ),
        )
        (event_id,) = cursor.fetchone()
    evidence_ids = []
    added_evidence = False
    for source, url, normalized in evidence_links:
        stance = _text(source, "stance", 12)
        if stance not in {"SUPPORT", "CONTEXT", "COUNTER"}:
            raise ValueError("事件证据立场无效")
        source_published_at, source_published_date = _reported_clock(
            source, received, "published_at", _public_date(source, received)
        )
        claim = _text(source, "supports_fact", 1500)
        cursor.execute(
            """
            INSERT INTO stock.catalyst_evidence
                (catalyst_event_id, url, normalized_url, source_name, source_kind, title,
                 published_date, published_at, first_seen_at, accepted_at, access_status, supports_fact, stance)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, 'UNVERIFIED', %s, %s)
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
                source_published_date,
                source_published_at,
                received,
                claim,
                stance,
            ),
        )
        evidence_row = cursor.fetchone()
        if evidence_row is None:
            cursor.execute(
                """
                SELECT evidence_id, supports_fact, stance, published_at, published_date
                FROM stock.catalyst_evidence WHERE catalyst_event_id = %s AND normalized_url = %s
                """,
                (event_id, normalized),
            )
            evidence_row = cursor.fetchone()
            if evidence_row is None:
                raise RuntimeError("事件证据写入后缺少实际引用")
            _, old_claim, old_stance, old_at, old_day = evidence_row
            if (
                (old_claim, old_stance) != (claim, stance)
                or old_at is not None
                and source_published_at is not None
                and old_at != source_published_at
                or old_day is not None
                and source_published_date is not None
                and old_day != source_published_date
            ):
                raise _EvidenceConflict(
                    f"事件 {event_id} 的证据 {evidence_row[0]}（{normalized}）存在事实、立场或公开时间冲突",
                    evidence_id=evidence_row[0],
                )
        else:
            added_evidence = True
        evidence_ids.append(evidence_row[0])
    return {
        "client_ref": item.get("client_ref"),
        "catalyst_event_id": event_id,
        "evidence_ids": sorted(set(evidence_ids)),
        "write_status": "SAVED" if not matches or added_evidence else "ALREADY_EXISTS",
    }


def _resolve_theme(cursor: Any, item: Mapping[str, Any], received: datetime) -> int:
    requested_id = item.get("theme_id")
    if requested_id is not None:
        if type(requested_id) is not int or not 0 < requested_id < 2**63:
            raise ValueError("须提供实际主题数字键")
        cursor.execute(
            "SELECT theme_id, name, scope_description FROM stock.catalyst_theme WHERE theme_id = %s",
            (requested_id,),
        )
        saved = cursor.fetchone()
        if saved is None:
            raise ValueError("主题ID未登记")
        theme_id, name, scope = saved
        if ("name" in item and _text(item, "name", 160) != name) or (
            "scope_description" in item
            and _text(item, "scope_description", 1500) != scope
        ):
            raise ValueError("主题续接须保留已登记的名称和范围")
    else:
        name = _text(item, "name", 160)
        scope = _text(item, "scope_description", 1500)
        cursor.execute(
            """
            INSERT INTO stock.catalyst_theme (name, scope_description, first_seen_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (name) DO NOTHING
            RETURNING theme_id
            """,
            (name, scope, received),
        )
        saved = cursor.fetchone()
        if saved is None:
            cursor.execute(
                "SELECT theme_id FROM stock.catalyst_theme WHERE name = %s AND scope_description = %s",
                (name, scope),
            )
            saved = cursor.fetchone()
            if saved is None:
                raise ValueError("同名主题已有不同范围，须核对实际主题")
        (theme_id,) = saved
    return theme_id


def _save_theme(
    cursor: Any,
    item: Mapping[str, Any],
    theme_id: int,
    received: datetime,
    event_by_ref: Mapping[str, int],
    market_session: date | None,
) -> tuple[int, set[tuple[int, int, str]], set[tuple[int, str, str, int, int]]]:
    research_day = received.astimezone(_CHINA_TIME).date()
    cursor.execute(
        """
        SELECT * FROM stock.catalyst_theme_day
        WHERE theme_id = %s AND research_date <= %s
        ORDER BY research_date DESC LIMIT 1
        """,
        (theme_id, research_day),
    )
    previous = next(iter(_records(cursor)), {})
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
                    linked_at = CASE WHEN ROW(catalyst_board_relation.board_name, catalyst_board_relation.catalyst_event_id,
                                               catalyst_board_relation.evidence_id, catalyst_board_relation.mechanism)
                                           IS DISTINCT FROM ROW(EXCLUDED.board_name, EXCLUDED.catalyst_event_id,
                                                                EXCLUDED.evidence_id, EXCLUDED.mechanism)
                                     THEN EXCLUDED.linked_at ELSE catalyst_board_relation.linked_at END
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
        if check_at.utcoffset() is None:
            raise ValueError("主题验证时钟须带时区")
    check_session = (
        date.fromisoformat(_text(item, "next_check_session", 10))
        if "next_check_session" in item
        else None
    )
    if check_session is not None:
        from stock_a.research.entry import _load_calendar

        if check_session not in _load_calendar(check_session)[3]:
            raise ValueError("主题验证会话须为官方会话")
    check_condition = (
        _text(item, "next_check_condition", 800)
        if "next_check_condition" in item
        else None
    )
    node_fields = (
        "next_check_at",
        "next_check_session",
        "next_check_condition",
        "next_check_status",
        "next_check_event_id",
    )
    check_status = item.get("next_check_status")
    check_event_id = item.get("next_check_event_id")
    if not any(field in item for field in node_fields):
        check_at, check_session, check_condition, check_status, check_event_id = (
            previous.get(field) for field in node_fields
        )
        check_status = check_status or "NONE"
    else:
        if check_status not in (None, "NONE"):
            if "next_check_at" not in item:
                check_at = previous.get("next_check_at")
            if "next_check_session" not in item:
                check_session = previous.get("next_check_session")
            if "next_check_condition" not in item:
                check_condition = previous.get("next_check_condition")
        if check_status is None:
            check_status = "PENDING"
        if check_status not in (
            "NONE",
            "PENDING",
            "OCCURRED_PENDING_REVIEW",
            "CONFIRMED",
            "REFUTED",
            "EXPIRED",
        ):
            raise ValueError("主题验证节点状态无效")
        if check_status == "PENDING" and not any(
            (check_at, check_session, check_condition)
        ):
            raise ValueError("待验证节点须给出时间、官方会话或条件")
        needs_fact = check_status in ("OCCURRED_PENDING_REVIEW", "CONFIRMED", "REFUTED")
        if needs_fact or check_event_id is not None:
            if type(check_event_id) is not int or not 0 < check_event_id < 2**63:
                raise ValueError("验证节点处置须关联真实主题事件")
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM stock.catalyst_evidence ev
                    JOIN stock.catalyst_event fact USING (catalyst_event_id)
                    WHERE ev.catalyst_event_id = rel.catalyst_event_id
                      AND ev.access_status = 'ACCESSED' AND ev.access_attested_at <= %s
                      AND CASE WHEN %s = 'REFUTED'
                               THEN ev.stance = 'COUNTER' OR (rel.role = 'COUNTER' AND ev.stance = 'SUPPORT')
                               ELSE rel.role <> 'COUNTER' AND ev.stance = 'SUPPORT' END
                      AND (%s::timestamptz IS NULL OR fact.occurred_at >= %s
                        OR (fact.occurred_at IS NULL AND fact.occurred_date >
                            (%s AT TIME ZONE 'Asia/Shanghai')::date))
                      AND (%s::date IS NULL OR COALESCE(fact.occurred_date, fact.published_date) >= %s)
                )
                FROM stock.catalyst_theme_event rel
                WHERE rel.theme_id = %s AND rel.catalyst_event_id = %s
                """,
                (
                    received,
                    check_status,
                    check_at,
                    check_at,
                    check_at,
                    check_session,
                    check_session,
                    theme_id,
                    check_event_id,
                ),
            )
            proof = cursor.fetchone()
            if proof is None:
                raise ValueError("验证节点事件未关联此主题")
            if check_status in ("CONFIRMED", "REFUTED") and not proof[0]:
                check_status = "PENDING"
                check_event_id = None
        if check_status != "NONE" and (
            check_at is not None
            and check_at > received
            or check_session is not None
            and (market_session is None or check_session > market_session)
        ):
            check_status = "PENDING"
            check_event_id = None
    state = _text(item, "state", 32)
    if state not in {
        "EARLY",
        "DEVELOPING",
        "UPGRADING",
        "REALIZING",
        "MIXED",
        "WEAKENING",
        "INACTIVE",
        "REFUTED",
    }:
        raise ValueError("主题研究状态无效")
    cursor.execute(
        "SELECT catalyst_event_id FROM stock.catalyst_theme_event WHERE theme_id = %s",
        (theme_id,),
    )
    associated = {row[0] for row in cursor.fetchall()}
    hypotheses = (
        _hypotheses(cursor, item, event_ids=associated)
        if "hypotheses" in item
        else dumps(previous["hypotheses"])
        if previous.get("hypotheses")
        else None
    )
    cursor.execute(
        """
        SELECT COUNT(DISTINCT source_domain)
        FROM stock.catalyst_source_coverage
        WHERE scope_kind = 'THEME' AND scope_key = %s
          AND requested_from <= %s AND completed_through >= %s AND completed_at <= %s
          AND query_count > 0 AND query_scope IS NOT NULL AND result_count IS NOT NULL
        """,
        (str(theme_id), research_day, research_day, received),
    )
    complete = cursor.fetchone()[0] == len(SOURCE_DOMAINS)
    coverage_status = "COMPLETE" if complete else "PARTIAL"
    change_kind = _text(item, "change_kind", 32)
    prior_state = previous.get("state")
    cursor.execute(
        """
        WITH bounds AS (SELECT %s::timestamptz AS since, %s::timestamptz AS until)
        SELECT COALESCE(BOOL_OR(recent.changed AND ev.stance = 'SUPPORT' AND rel.role <> 'COUNTER'), FALSE),
               COALESCE(BOOL_OR(recent.changed AND
                        (ev.stance = 'COUNTER' OR rel.role = 'COUNTER' AND ev.stance = 'SUPPORT')), FALSE),
               COALESCE(BOOL_OR(fact.first_seen_at >= bounds.since), FALSE)
        FROM stock.catalyst_theme_event rel
        JOIN stock.catalyst_event fact USING (catalyst_event_id)
        JOIN stock.catalyst_evidence ev USING (catalyst_event_id)
        CROSS JOIN bounds
        CROSS JOIN LATERAL (
            SELECT ev.access_status = 'ACCESSED' AND ev.access_attested_at <= bounds.until
               AND (ev.access_attested_at >= bounds.since OR
                    (fact.verification_at BETWEEN bounds.since AND bounds.until AND
                     (ev.stance = 'COUNTER' AND fact.verification_status = 'DISPUTED' OR
                      ev.stance = 'SUPPORT' AND fact.verification_status = 'VERIFIED'))) AS changed
        ) recent
        WHERE rel.theme_id = %s
        """,
        (_day_bounds(research_day)[0], received, theme_id),
    )
    new_support, new_counter, new_event = cursor.fetchone()
    new_proof = new_support or new_counter
    state_proof = new_counter if state in {"REFUTED", "WEAKENING"} else new_support
    if (
        state in {"UPGRADING", "REALIZING", "WEAKENING", "REFUTED"}
        and state != prior_state
        and not state_proof
    ):
        state = prior_state or "EARLY"
        change_kind = "UNKNOWN"
    same_day = previous.get("research_date") == research_day
    if prior_state is not None and change_kind == "NO_MATERIAL_CHANGE":
        state = prior_state
    if (
        same_day
        and previous["change_kind"] not in {"NO_MATERIAL_CHANGE", "UNKNOWN"}
        and change_kind in {"NO_MATERIAL_CHANGE", "UNKNOWN"}
    ):
        change_kind = previous["change_kind"]
    elif change_kind == "NO_MATERIAL_CHANGE" and (
        not complete or new_proof or new_event
    ):
        change_kind = "UNKNOWN"
    elif (
        not new_proof
        and not (not previous and new_event)
        and change_kind not in {"NO_MATERIAL_CHANGE", "UNKNOWN"}
    ):
        change_kind = "UNKNOWN"
    expectation_summary = expectation_event_id = expectation_evidence_id = None
    expectation_status = "UNKNOWN"
    if "expectation" not in item:
        expectation_summary = previous.get("expectation_summary")
        expectation_event_id = previous.get("expectation_event_id")
        expectation_evidence_id = previous.get("expectation_evidence_id")
        expectation_status = previous.get("expectation_status", "UNKNOWN")
    quantitative_id = item.get(
        "quantitative_expectation_id", previous.get("quantitative_expectation_id")
    )
    if quantitative_id is not None:
        if type(quantitative_id) is not int or not 0 < quantitative_id < 2**63:
            raise ValueError("量化预期基准须引用实际数字键")
        cursor.execute(
            """
            SELECT 1 FROM stock.catalyst_expectation_baseline b
            JOIN stock.catalyst_theme_event rel USING (catalyst_event_id)
            WHERE b.expectation_id = %s AND rel.theme_id = %s AND b.available_at <= %s
            """,
            (quantitative_id, theme_id, received),
        )
        if cursor.fetchone() is None:
            raise ValueError("量化预期基准须归属于本主题实际关联事件")
    expectation = item.get("expectation")
    if expectation is not None:
        if not isinstance(expectation, Mapping):
            raise ValueError("主题预期须提供定性说明及实际原文引用")
        expectation_summary = _text(expectation, "summary", 1500)
        expectation_event_id, expectation_evidence_id = _fact_ids(
            expectation, event_by_ref
        )
        cursor.execute(
            """
            SELECT ev.published_date, ev.published_at, fact.occurred_date, fact.occurred_at,
                   fact.published_date, fact.published_at
            FROM stock.catalyst_theme_event rel
            JOIN stock.catalyst_event fact USING (catalyst_event_id)
            JOIN stock.catalyst_evidence ev USING (catalyst_event_id)
            WHERE rel.theme_id = %s AND fact.catalyst_event_id = %s AND ev.evidence_id = %s
              AND ev.accepted_at <= CURRENT_TIMESTAMP
            """,
            (theme_id, expectation_event_id, expectation_evidence_id),
        )
        baseline = cursor.fetchone()
        if baseline is None:
            raise ValueError("预期基准引用须归属于主题实际关联事件")
        baseline_day, baseline_at, fact_day, fact_at, public_day, public_at = baseline
        comparison_day = fact_day or public_day
        comparison_at = fact_at if fact_day is not None else public_at
        earlier = (
            baseline_at < comparison_at
            if baseline_at is not None and comparison_at is not None
            else baseline_day is not None
            and comparison_day is not None
            and baseline_day < comparison_day
        )
        expectation_status = "QUALITATIVE_BASELINE" if earlier else "NOT_COMPARABLE"
    cursor.execute(
        """
        INSERT INTO stock.catalyst_theme_day
            (theme_id, research_date, analysis_cutoff, accepted_at, market_session, state, change_kind,
             mechanism, assessment, counterpoints, next_check_at, next_check_session,
             next_check_condition, hypotheses, expectation_status, expectation_summary,
             expectation_event_id, expectation_evidence_id, quantitative_expectation_id,
             next_check_status, next_check_event_id, coverage_status)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb,
                %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (theme_id, research_date) DO UPDATE SET
            analysis_cutoff = EXCLUDED.analysis_cutoff, accepted_at = EXCLUDED.accepted_at,
            market_session = EXCLUDED.market_session, state = EXCLUDED.state, change_kind = EXCLUDED.change_kind,
            mechanism = EXCLUDED.mechanism, assessment = EXCLUDED.assessment,
            counterpoints = EXCLUDED.counterpoints, next_check_at = EXCLUDED.next_check_at,
            next_check_session = EXCLUDED.next_check_session,
            next_check_condition = EXCLUDED.next_check_condition, hypotheses = EXCLUDED.hypotheses,
            expectation_status = EXCLUDED.expectation_status, expectation_summary = EXCLUDED.expectation_summary,
            expectation_event_id = EXCLUDED.expectation_event_id,
            expectation_evidence_id = EXCLUDED.expectation_evidence_id,
            quantitative_expectation_id = EXCLUDED.quantitative_expectation_id,
            next_check_status = EXCLUDED.next_check_status, next_check_event_id = EXCLUDED.next_check_event_id,
            coverage_status = EXCLUDED.coverage_status
        WHERE ROW(catalyst_theme_day.market_session, catalyst_theme_day.state, catalyst_theme_day.change_kind,
                  catalyst_theme_day.mechanism, catalyst_theme_day.assessment, catalyst_theme_day.counterpoints,
                  catalyst_theme_day.next_check_at, catalyst_theme_day.next_check_session,
                  catalyst_theme_day.next_check_condition, catalyst_theme_day.hypotheses,
                  catalyst_theme_day.expectation_status, catalyst_theme_day.expectation_summary,
                  catalyst_theme_day.expectation_event_id, catalyst_theme_day.expectation_evidence_id,
                  catalyst_theme_day.quantitative_expectation_id, catalyst_theme_day.next_check_status,
                  catalyst_theme_day.next_check_event_id, catalyst_theme_day.coverage_status)
              IS DISTINCT FROM
              ROW(EXCLUDED.market_session, EXCLUDED.state, EXCLUDED.change_kind,
                  EXCLUDED.mechanism, EXCLUDED.assessment, EXCLUDED.counterpoints,
                  EXCLUDED.next_check_at, EXCLUDED.next_check_session, EXCLUDED.next_check_condition,
                  EXCLUDED.hypotheses, EXCLUDED.expectation_status, EXCLUDED.expectation_summary,
                  EXCLUDED.expectation_event_id, EXCLUDED.expectation_evidence_id,
                  EXCLUDED.quantitative_expectation_id, EXCLUDED.next_check_status,
                  EXCLUDED.next_check_event_id, EXCLUDED.coverage_status)
        """,
        (
            theme_id,
            received.astimezone(_CHINA_TIME).date(),
            received,
            market_session,
            state,
            change_kind,
            _text(item, "mechanism", 2500),
            _text(item, "assessment", 2500),
            _text(item, "counterpoints", 2500)
            if item.get("counterpoints") is not None
            else None
            if "counterpoints" in item
            else previous.get("counterpoints"),
            check_at,
            check_session,
            check_condition,
            hypotheses,
            expectation_status,
            expectation_summary,
            expectation_event_id,
            expectation_evidence_id,
            quantitative_id,
            check_status,
            check_event_id,
            coverage_status,
        ),
    )
    return theme_id, event_links, board_links


@dataclass(frozen=True)
class SourceSearchReceipt:
    """由应用内检索适配器返回的实际请求回执，不从研究提交 JSON 反序列化。"""

    source_domain: str
    scope_kind: str
    scope_key: str
    requested_from: date
    requested_through: date
    completed_at: datetime
    completed_through: date
    query_scope: str
    query_count: int
    result_keys: tuple[str, ...]


@dataclass(frozen=True)
class VerifiedPublicEvidence:
    """应用适配器实际读取并核对的原文引用。"""

    event_id: int
    evidence_id: int
    url: str
    supports_fact: str
    retrieved_at: datetime
    fact_verdict: str | None = None
    published_at: datetime | None = None


def _verify_public_evidence(
    cursor: Any, receipt: VerifiedPublicEvidence, received: datetime
) -> None:
    _, normalized = _link({"url": receipt.url})
    if receipt.retrieved_at.utcoffset() is None or receipt.retrieved_at > received:
        raise ValueError("原文实际访问时钟无效")
    if receipt.fact_verdict not in (None, "VERIFIED", "DISPUTED"):
        raise ValueError("事实核证结论无效")
    published_at = receipt.published_at
    if published_at is not None and (
        published_at.utcoffset() is None or published_at > receipt.retrieved_at
    ):
        raise ValueError("原文补证的公开时钟无效")
    published_day = (
        published_at.astimezone(_CHINA_TIME).date() if published_at else None
    )
    cursor.execute(
        """
        UPDATE stock.catalyst_evidence
        SET access_status = 'ACCESSED', retrieved_at = COALESCE(retrieved_at, %s),
            access_attested_at = CASE WHEN published_at IS NULL AND %s::timestamptz IS NOT NULL
                                      THEN %s ELSE COALESCE(access_attested_at, %s) END,
            published_at = COALESCE(published_at, %s),
            published_date = COALESCE(published_date, %s)
        WHERE catalyst_event_id = %s AND evidence_id = %s AND normalized_url = %s
          AND supports_fact = %s
          AND (%s::timestamptz IS NULL OR published_at IS NULL OR published_at = %s)
          AND (%s::date IS NULL OR published_date IS NULL OR published_date = %s)
        RETURNING stance
        """,
        (
            receipt.retrieved_at,
            published_at,
            received,
            received,
            published_at,
            published_day,
            receipt.event_id,
            receipt.evidence_id,
            normalized,
            receipt.supports_fact,
            published_at,
            published_at,
            published_day,
            published_day,
        ),
    )
    evidence = cursor.fetchone()
    if evidence is None:
        raise _EvidenceConflict(
            f"事件 {receipt.event_id} 的证据 {receipt.evidence_id} 与实际原文回执不一致"
        )
    if receipt.fact_verdict is not None:
        required_stance = "SUPPORT" if receipt.fact_verdict == "VERIFIED" else "COUNTER"
        if evidence[0] != required_stance:
            raise _EvidenceConflict(
                f"事件 {receipt.event_id} 的证据 {receipt.evidence_id} 与核证结论立场不一致"
            )
        cursor.execute(
            """
            UPDATE stock.catalyst_event
            SET verification_status = CASE WHEN verification_status = 'DISPUTED'
                                           THEN 'DISPUTED' ELSE %s END,
                verification_at = %s
            WHERE catalyst_event_id = %s AND verification_status <> 'DISPUTED'
              AND verification_status <> %s
            """,
            (receipt.fact_verdict, received, receipt.event_id, receipt.fact_verdict),
        )


@dataclass(frozen=True)
class VerifiedExpectation:
    """应用可信适配器从真实原文核得的预期范围。"""

    event_id: int
    evidence_id: int
    source_symbol: str
    metric_code: str
    period_start: date
    period_end: date
    unit: str
    accounting_basis: str
    consolidation_scope: str
    baseline_kind: str
    low: Decimal
    high: Decimal
    published_at: datetime


def _save_verified_expectation(
    cursor: Any, item: VerifiedExpectation, received: datetime
) -> int:
    if (
        item.published_at.utcoffset() is None
        or item.published_at > received
        or item.period_start > item.period_end
        or not item.low.is_finite()
        or not item.high.is_finite()
        or item.low > item.high
        or normalize_baostock_symbol(item.source_symbol) != item.source_symbol
        or item.baseline_kind
        not in {"KNOWN_CONSENSUS", "PUBLIC_GUIDANCE", "FORMAL_TARGET"}
        or any(
            not word.strip() or len(word) > 64
            for word in (
                item.metric_code,
                item.unit,
                item.accounting_basis,
                item.consolidation_scope,
            )
        )
    ):
        raise ValueError("量化预期的时钟、证券、期间、口径或范围无效")
    listing_start = read_financial_listing_start(
        cursor, symbol=item.source_symbol, as_of=item.period_end, cutoff=received
    )
    cursor.execute(
        """
        INSERT INTO stock.catalyst_expectation_baseline AS previous
            (catalyst_event_id, evidence_id, source_symbol, listing_start, metric_code,
             period_start, period_end, unit, accounting_basis, consolidation_scope, baseline_kind,
             low_value, high_value, published_at, available_at)
        SELECT %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        FROM stock.catalyst_evidence ev JOIN stock.catalyst_event fact USING (catalyst_event_id)
        WHERE ev.catalyst_event_id = %s AND ev.evidence_id = %s AND ev.published_at = %s
          AND %s::date IS NOT NULL
          AND ev.access_status = 'ACCESSED' AND ev.access_attested_at <= %s
          AND ev.retrieved_at >= ev.published_at
          AND ev.published_at < COALESCE(fact.occurred_at, fact.occurred_date::timestamp AT TIME ZONE 'Asia/Shanghai',
                                        fact.published_at, fact.published_date::timestamp AT TIME ZONE 'Asia/Shanghai')
        ON CONFLICT (catalyst_event_id, source_symbol, listing_start, metric_code,
                     period_start, period_end, baseline_kind, evidence_id) DO UPDATE
        SET low_value = EXCLUDED.low_value, high_value = EXCLUDED.high_value,
            unit = EXCLUDED.unit, accounting_basis = EXCLUDED.accounting_basis,
            consolidation_scope = EXCLUDED.consolidation_scope,
            available_at = CASE WHEN ROW(previous.low_value, previous.high_value, previous.unit,
                                         previous.accounting_basis, previous.consolidation_scope)
                                    IS DISTINCT FROM ROW(EXCLUDED.low_value, EXCLUDED.high_value, EXCLUDED.unit,
                                                         EXCLUDED.accounting_basis, EXCLUDED.consolidation_scope)
                                THEN EXCLUDED.available_at ELSE previous.available_at END
        RETURNING expectation_id
        """,
        (
            item.event_id,
            item.evidence_id,
            item.source_symbol,
            listing_start,
            item.metric_code,
            item.period_start,
            item.period_end,
            item.unit,
            item.accounting_basis,
            item.consolidation_scope,
            item.baseline_kind,
            item.low,
            item.high,
            item.published_at,
            received,
            item.event_id,
            item.evidence_id,
            item.published_at,
            listing_start,
            received,
        ),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError("量化预期缺少归属、上市段或早于事实的公开证据")
    return row[0]


def _save_coverage(
    cursor: Any,
    item: Mapping[str, Any],
    received: datetime,
    receipt: SourceSearchReceipt | None = None,
) -> int:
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
    listing_start = None
    if kind == "THEME" and key.isascii() and key.isdecimal() and 0 < int(key) < 2**63:
        cursor.execute(
            "SELECT 1 FROM stock.catalyst_theme WHERE theme_id = %s", (int(key),)
        )
        exists = cursor.fetchone() is not None
    elif kind == "STOCK" and normalize_baostock_symbol(key) == key:
        listing_start = read_financial_listing_start(
            cursor, symbol=key, as_of=start, cutoff=received
        )
        ending_listing = read_financial_listing_start(
            cursor, symbol=key, as_of=end, cutoff=received
        )
        exists = listing_start is not None and listing_start == ending_listing
    else:
        exists = kind == "MARKET" and key == "MARKET"
    if not exists:
        raise ValueError("覆盖对象必须是实际市场、主题或证券键")
    status = item.get("status")
    if status not in ("PARTIAL", "FAILED"):
        raise ValueError("模型提交只接受部分覆盖或失败状态")
    completed_through = completed_at = query_scope = query_count = result_count = None
    reason = _text(item, "failure_reason", 500)
    if receipt is not None:
        if (
            (domain, kind, key, start, end)
            != (
                receipt.source_domain,
                receipt.scope_kind,
                receipt.scope_key,
                receipt.requested_from,
                receipt.requested_through,
            )
            or receipt.completed_at.utcoffset() is None
            or receipt.completed_at > received
            or not start
            <= receipt.completed_through
            <= min(end, receipt.completed_at.astimezone(_CHINA_TIME).date())
            or type(receipt.query_count) is not int
            or receipt.query_count < 1
            or not receipt.query_scope.strip()
            or len(receipt.query_scope) > 500
            or len(set(receipt.result_keys)) != len(receipt.result_keys)
            or any(
                not isinstance(value, str) or not value.strip()
                for value in receipt.result_keys
            )
        ):
            raise ValueError("应用检索回执的对象、时钟、请求范围或实际结果键无效")
        completed_through, completed_at = (
            receipt.completed_through,
            receipt.completed_at,
        )
        query_scope, query_count = receipt.query_scope, receipt.query_count
        result_count = len(receipt.result_keys)
        if completed_through == end:
            status, reason = "COMPLETE", None
    cursor.execute(
        """
        INSERT INTO stock.catalyst_source_coverage AS previous
            (source_domain, scope_kind, scope_key, listing_start, requested_from, requested_through,
             coverage_status, failure_reason, completed_through, completed_at,
             query_scope, query_count, result_count, accepted_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (source_domain, scope_kind, scope_key, requested_from, requested_through)
        DO UPDATE SET coverage_status = EXCLUDED.coverage_status,
                      failure_reason = EXCLUDED.failure_reason,
                      accepted_at = EXCLUDED.accepted_at,
                      completed_through = EXCLUDED.completed_through,
                      completed_at = EXCLUDED.completed_at,
                      query_scope = EXCLUDED.query_scope,
                      query_count = EXCLUDED.query_count,
                      result_count = EXCLUDED.result_count
        WHERE previous.listing_start IS NOT DISTINCT FROM EXCLUDED.listing_start AND ((
            previous.completed_at IS NULL AND EXCLUDED.completed_at IS NULL
              AND ROW(previous.coverage_status, previous.failure_reason)
                  IS DISTINCT FROM ROW(EXCLUDED.coverage_status, EXCLUDED.failure_reason)
        ) OR (
            EXCLUDED.completed_at IS NOT NULL
              AND (previous.completed_through IS NULL OR
                   (EXCLUDED.completed_through, EXCLUDED.completed_at)
                   > (previous.completed_through, previous.completed_at))
        ))
        RETURNING coverage_id
        """,
        (
            domain,
            kind,
            key,
            listing_start,
            start,
            end,
            status,
            reason,
            completed_through,
            completed_at,
            query_scope,
            query_count,
            result_count,
        ),
    )
    saved = cursor.fetchone()
    if saved is None:
        cursor.execute(
            """
            SELECT coverage_id FROM stock.catalyst_source_coverage
            WHERE source_domain = %s AND scope_kind = %s AND scope_key = %s
              AND requested_from = %s AND requested_through = %s
              AND listing_start IS NOT DISTINCT FROM %s
            """,
            (domain, kind, key, start, end, listing_start),
        )
        saved = cursor.fetchone()
    if saved is None:
        raise ValueError("相同检索窗口已有不同上市段的记录")
    return saved[0]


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
    direction = _text(item, "direction", 24)
    if symbol is None or kind not in {"DIRECT", "INDIRECT", "CONCEPT", "UNKNOWN"}:
        raise ValueError("个股关系证券键或类型无效")
    if direction not in {"POSITIVE", "NEGATIVE", "MIXED", "UNKNOWN"}:
        raise ValueError("个股传导方向无效")
    cursor.execute(
        """
        SELECT COALESCE(occurred_date, published_date), CURRENT_TIMESTAMP
        FROM stock.catalyst_event WHERE catalyst_event_id = %s
        """,
        (event_id,),
    )
    event = cursor.fetchone()
    if event is None or event[0] is None:
        raise ValueError("个股关系须有可用于识别实际上市段的事实日期")
    event_date, cutoff = event
    listing_start = read_financial_listing_start(
        cursor, symbol=symbol, as_of=event_date, cutoff=cutoff
    )
    if listing_start is None:
        raise ValueError("事实日期的证券上市段缺证或存在冲突")
    cursor.execute(
        """
        INSERT INTO stock.catalyst_stock_relation AS previous
            (catalyst_event_id, source_symbol, listing_start, relation_kind, direction,
             mechanism, evidence_id, confidence, linked_at, updated_at)
        SELECT %s, %s, %s, %s, %s, %s, %s, 'UNVERIFIED', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
        WHERE EXISTS (
            SELECT 1 FROM stock.catalyst_evidence WHERE catalyst_event_id = %s AND evidence_id = %s
        )
        ON CONFLICT (catalyst_event_id, source_symbol) DO UPDATE SET
            relation_kind = EXCLUDED.relation_kind, direction = EXCLUDED.direction,
            mechanism = EXCLUDED.mechanism, evidence_id = EXCLUDED.evidence_id,
            confidence = CASE WHEN ROW(previous.relation_kind, previous.direction, previous.mechanism, previous.evidence_id)
                                   IS DISTINCT FROM ROW(EXCLUDED.relation_kind, EXCLUDED.direction, EXCLUDED.mechanism, EXCLUDED.evidence_id)
                              THEN EXCLUDED.confidence ELSE previous.confidence END,
            updated_at = CASE WHEN ROW(previous.relation_kind, previous.direction, previous.mechanism, previous.evidence_id)
                                   IS DISTINCT FROM ROW(EXCLUDED.relation_kind, EXCLUDED.direction, EXCLUDED.mechanism, EXCLUDED.evidence_id)
                              THEN EXCLUDED.updated_at ELSE previous.updated_at END
        WHERE previous.listing_start = EXCLUDED.listing_start
        RETURNING catalyst_event_id, source_symbol, evidence_id
        """,
        (
            event_id,
            symbol,
            listing_start,
            kind,
            direction,
            _text(item, "mechanism", 2200),
            evidence_id,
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
    market_session: date | None,
    rejected_relations: set[tuple[int, str]],
) -> tuple[int, set[tuple[int, date, int, int, str]], dict[str, Any]]:
    limit_id = item.get("limit_event_id")
    if type(limit_id) is not int or not 0 < limit_id < 2**63:
        raise ValueError("归因须提供真实涨停样本ID")
    cursor.execute(
        """
        SELECT e.t0_session, e.source_symbol, e.evidence_changed_at, e.listing_start
        FROM stock.limit_research_event e
        JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
        WHERE e.limit_event_id = %s AND e.currently_confirmed
        """,
        (limit_id,),
    )
    birth = cursor.fetchone()
    if birth is None:
        raise ValueError("归因样本不存在或已失效")
    t0, symbol, evidence_changed_at, listing_start = birth
    research_date = received.astimezone(_CHINA_TIME).date()
    if t0 > research_date:
        raise ValueError("归因研究日不得早于T0")
    close_clock = datetime.combine(t0, time(15), tzinfo=_CHINA_TIME)
    links = []
    temporal = set()
    discovery = set()
    for link in _items(item, "links", 32):
        event_id, evidence_id = _fact_ids(link, event_by_ref)
        if (event_id, symbol) in rejected_relations:
            raise ValueError("归因引用的本批公司关系未获接受")
        role = _text(link, "role", 12)
        if role not in {"SUPPORT", "COUNTER", "CONTEXT"}:
            raise ValueError("归因证据角色无效")
        cursor.execute(
            """
            SELECT event.published_date, event.published_at, evidence.published_date, evidence.published_at,
                   GREATEST(event.first_seen_at, evidence.first_seen_at), evidence.stance, event.relation_type
            FROM stock.catalyst_event event JOIN stock.catalyst_evidence evidence
              USING (catalyst_event_id)
            WHERE event.catalyst_event_id = %s AND evidence.evidence_id = %s
            """,
            (event_id, evidence_id),
        )
        row = cursor.fetchone()
        if row is None:
            raise ValueError("归因引用的证据不属于所给事件")
        (
            event_day,
            event_clock,
            evidence_day,
            evidence_clock,
            first_seen,
            stance,
            relation_type,
        ) = row
        if role not in ("CONTEXT", stance) and not (
            role == "COUNTER" and stance == "SUPPORT" and relation_type == "COUNTER"
        ):
            raise ValueError("归因证据的使用方向与原文立场不一致")
        dates = (event_day, evidence_day)
        clocks = (event_clock, evidence_clock)
        temporal.add(
            "AFTER_T0"
            if any(day and day > t0 for day in dates)
            or any(value and value > close_clock for value in clocks)
            else "BEFORE_T0"
            if all(day and day < t0 for day in dates)
            else "T0_DAY"
            if all(
                (day and day < t0) or (value and value <= close_clock)
                for day, value in zip(dates, clocks, strict=True)
            )
            else "UNKNOWN"
        )
        discovery.add(
            "BEFORE_T0"
            if first_seen < datetime.combine(t0, time.min, tzinfo=_CHINA_TIME)
            else "AFTER_T0"
            if first_seen > close_clock
            else "T0_DAY"
        )
        links.append((limit_id, research_date, event_id, evidence_id, role))
    hypotheses = _hypotheses(
        cursor,
        item,
        event_ids={link[2] for link in links},
        allowed_evidence={link[3] for link in links},
    )
    review_status = "PARTIAL"
    attribution_grade = "UNKNOWN"
    proof_clock = evidence_changed_at
    coverage_id = item.get("company_coverage_id")
    requested_status = item.get("review_status")
    coverage_verified = False
    if (
        requested_status in ("NO_FINDING", "REVIEWED", "SHARED_REVIEW")
        and type(coverage_id) is int
        and 0 < coverage_id < 2**63
    ):
        cursor.execute(
            """
            SELECT result_count, completed_at FROM stock.catalyst_source_coverage
            WHERE coverage_id = %s AND scope_kind = 'STOCK' AND scope_key = %s
              AND listing_start = %s
              AND source_domain = 'COMPANY_DISCLOSURE' AND coverage_status = 'COMPLETE'
              AND requested_from <= %s AND completed_through >= %s
              AND completed_at BETWEEN %s AND %s AND result_count IS NOT NULL
            """,
            (
                coverage_id,
                symbol,
                listing_start,
                t0,
                research_date,
                evidence_changed_at,
                received,
            ),
        )
        verified_coverage = cursor.fetchone()
        coverage_verified = verified_coverage is not None
        if verified_coverage is not None:
            proof_clock = max(proof_clock, verified_coverage[1])
            if (
                requested_status == "NO_FINDING"
                and verified_coverage[0] == 0
                and not links
            ):
                review_status = "NO_FINDING"
    if coverage_verified and requested_status in ("REVIEWED", "SHARED_REVIEW"):
        support_ids = [
            evidence_id for _, _, _, evidence_id, role in links if role == "SUPPORT"
        ]
        linked_ids = [evidence_id for _, _, _, evidence_id, _ in links]
        counter_ids = {
            evidence_id for _, _, _, evidence_id, role in links if role == "COUNTER"
        }
        cursor.execute(
            """
            SELECT v.evidence_id, rel.relation_kind, rel.confidence, fact.source_domain,
                   fact.verification_status, GREATEST(rel.updated_at, v.retrieved_at, v.access_attested_at, fact.verification_at),
                   COALESCE(v.published_at, (v.published_date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'),
                   COALESCE(fact.published_at, (fact.published_date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
            FROM stock.catalyst_stock_relation rel
            JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
            JOIN stock.catalyst_event fact USING (catalyst_event_id)
            WHERE rel.source_symbol = %s AND rel.listing_start = %s
              AND v.evidence_id = ANY(%s::bigint[]) AND v.access_status = 'ACCESSED'
              AND v.retrieved_at <= %s AND v.access_attested_at <= %s
              AND fact.verification_at <= %s
              AND rel.updated_at <= %s
            """,
            (symbol, listing_start, linked_ids, received, received, received, received),
        )
        grades = []
        reviewed = False
        for (
            evidence_id,
            kind,
            confidence,
            domain,
            verdict,
            checked,
            published,
            fact_published,
        ) in cursor.fetchall():
            verified_relation = confidence == "VERIFIED" and kind in (
                "DIRECT",
                "INDIRECT",
            )
            if verdict == "VERIFIED" or (
                verdict == "DISPUTED" and evidence_id in counter_ids
            ):
                if verified_relation:
                    reviewed = True
                    proof_clock = max(proof_clock, checked)
            if (
                evidence_id not in support_ids
                or verdict == "DISPUTED"
                or not (
                    published
                    and fact_published
                    and max(published, fact_published) <= close_clock
                )
            ):
                continue
            if (
                verified_relation
                and verdict == "VERIFIED"
                and kind == "DIRECT"
                and domain in ("COMPANY_DISCLOSURE", "POLICY")
            ):
                grades.append("A")
            elif verified_relation and verdict == "VERIFIED" and domain == "INDUSTRY":
                grades.append("B")
            elif kind in ("INDIRECT", "CONCEPT"):
                grades.append("C")
        attribution_grade = min(grades, default="UNKNOWN")
        if reviewed:
            review_status = requested_status
    cursor.execute(
        """
        SELECT limit_event_id, research_date, catalyst_event_id, evidence_id, role
        FROM stock.limit_catalyst_link WHERE limit_event_id = %s AND research_date = %s
        """,
        (limit_id, research_date),
    )
    links_changed = set(cursor.fetchall()) != set(links)
    check_at, check_session, check_condition = parse_next_check_fields(
        item, label="归因验证节点"
    )
    cursor.execute(
        """
        INSERT INTO stock.limit_catalyst_assessment AS previous
            (limit_event_id, research_date, analysis_cutoff, accepted_at, market_session, review_status,
             attribution_grade, temporal_relation, discovery_relation, summary, counterpoints, hypotheses,
             next_check_at, next_check_session, next_check_condition, company_coverage_id)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)
        ON CONFLICT (limit_event_id, research_date) DO UPDATE SET
            analysis_cutoff = EXCLUDED.analysis_cutoff, accepted_at = EXCLUDED.accepted_at,
            market_session = EXCLUDED.market_session, review_status = EXCLUDED.review_status,
            attribution_grade = EXCLUDED.attribution_grade,
            temporal_relation = EXCLUDED.temporal_relation, discovery_relation = EXCLUDED.discovery_relation,
            summary = EXCLUDED.summary, counterpoints = EXCLUDED.counterpoints,
            hypotheses = EXCLUDED.hypotheses,
            next_check_at = EXCLUDED.next_check_at, next_check_session = EXCLUDED.next_check_session,
            next_check_condition = EXCLUDED.next_check_condition,
            company_coverage_id = EXCLUDED.company_coverage_id
        WHERE %s OR previous.analysis_cutoff < %s OR
            ROW(previous.market_session, previous.review_status, previous.attribution_grade,
                previous.temporal_relation, previous.discovery_relation, previous.summary,
                previous.counterpoints, previous.hypotheses,
                previous.next_check_at, previous.next_check_session, previous.next_check_condition,
                previous.company_coverage_id)
            IS DISTINCT FROM
            ROW(EXCLUDED.market_session, EXCLUDED.review_status, EXCLUDED.attribution_grade,
                EXCLUDED.temporal_relation, EXCLUDED.discovery_relation, EXCLUDED.summary,
                EXCLUDED.counterpoints, EXCLUDED.hypotheses,
                EXCLUDED.next_check_at, EXCLUDED.next_check_session, EXCLUDED.next_check_condition,
                EXCLUDED.company_coverage_id)
        RETURNING analysis_cutoff, accepted_at, review_status, attribution_grade
        """,
        (
            limit_id,
            research_date,
            received,
            market_session,
            review_status,
            attribution_grade,
            next(iter(temporal)) if len(temporal) == 1 else "UNKNOWN",
            next(iter(discovery)) if len(discovery) == 1 else "UNKNOWN",
            _text(item, "summary", 2400),
            _text(item, "counterpoints", 2400) if "counterpoints" in item else None,
            hypotheses,
            check_at,
            check_session,
            check_condition,
            coverage_id if review_status != "PARTIAL" else None,
            links_changed,
            proof_clock,
        ),
    )
    state = cursor.fetchone()
    changed = state is not None
    if state is None:
        cursor.execute(
            """
            SELECT analysis_cutoff, accepted_at, review_status, attribution_grade
            FROM stock.limit_catalyst_assessment WHERE limit_event_id = %s AND research_date = %s
            """,
            (limit_id, research_date),
        )
        state = cursor.fetchone()
    if links_changed:
        cursor.execute(
            "DELETE FROM stock.limit_catalyst_link WHERE limit_event_id = %s AND research_date = %s",
            (limit_id, research_date),
        )
    if links_changed and links:
        cursor.executemany(
            """
            INSERT INTO stock.limit_catalyst_link
                (limit_event_id, research_date, catalyst_event_id, evidence_id, role)
            VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING
            """,
            links,
        )
    return (
        limit_id,
        set(links),
        {
            "limit_event_id": limit_id,
            "analysis_cutoff": state[0],
            "accepted_at": state[1],
            "review_status": state[2],
            "attribution_grade": state[3],
            "write_status": "SAVED" if changed else "ALREADY_EXISTS",
            "pending_reason": (
                "TRUSTED_COMPANY_COVERAGE_REQUIRED"
                if not coverage_verified
                else "ATTRIBUTION_BASIS_UNVERIFIED"
            )
            if state[2] == "PARTIAL"
            else None,
        },
    )


def _save_stock_review(
    cursor: Any,
    item: Mapping[str, Any],
    *,
    received: datetime,
    market_session: date | None,
    rejected_relations: set[tuple[int, str]],
) -> dict[str, Any]:
    symbol = normalize_baostock_symbol(item.get("source_symbol"))
    research_date = received.astimezone(_CHINA_TIME).date()
    if symbol is None:
        raise ValueError("公司日报须关联真实证券")
    listing_start = read_financial_listing_start(
        cursor, symbol=symbol, as_of=research_date, cutoff=received
    )
    if listing_start is None:
        raise ValueError("公司日报缺少日期有效的上市段证据")
    cursor.execute(
        """
        SELECT catalyst_event_id, evidence_id FROM stock.catalyst_stock_relation
        WHERE source_symbol = %s AND listing_start = %s
        """,
        (symbol, listing_start),
    )
    relations = cursor.fetchall()
    if any((event_id, symbol) in rejected_relations for event_id, _ in relations):
        raise ValueError("公司日报依赖的本批公司关系未获接受")
    hypotheses = _hypotheses(
        cursor,
        item,
        event_ids={key[0] for key in relations},
        allowed_evidence={key[1] for key in relations},
    )
    requested_status = item.get("review_status")
    coverage_id = item.get("company_coverage_id")
    review_status = "PARTIAL"
    proof_clock = None
    if (
        requested_status in ("REVIEWED", "NO_FINDING")
        and type(coverage_id) is int
        and 0 < coverage_id < 2**63
    ):
        cursor.execute(
            """
            SELECT cov.result_count, cov.completed_at, EXISTS (
                SELECT 1 FROM stock.catalyst_stock_relation rel
                JOIN stock.catalyst_evidence ev USING (catalyst_event_id, evidence_id)
                JOIN stock.catalyst_event fact USING (catalyst_event_id)
                WHERE rel.source_symbol = cov.scope_key AND rel.listing_start = cov.listing_start
                  AND ev.access_status = 'ACCESSED' AND ev.access_attested_at <= %s
                  AND ev.stance = 'SUPPORT' AND fact.verification_status = 'VERIFIED'
                  AND fact.verification_at <= %s
                  AND ev.published_date BETWEEN cov.requested_from AND cov.completed_through
            )
            FROM stock.catalyst_source_coverage cov
            WHERE cov.coverage_id = %s AND cov.scope_key = %s AND cov.listing_start = %s
              AND cov.scope_kind = 'STOCK' AND cov.source_domain = 'COMPANY_DISCLOSURE'
              AND cov.coverage_status = 'COMPLETE' AND cov.completed_through = %s AND cov.completed_at <= %s
            """,
            (
                received,
                received,
                coverage_id,
                symbol,
                listing_start,
                research_date,
                received,
            ),
        )
        proof = cursor.fetchone()
        if proof is not None and (
            (requested_status == "NO_FINDING" and proof[0] == 0)
            or (requested_status == "REVIEWED" and proof[0] > 0 and proof[2])
        ):
            review_status = requested_status
            proof_clock = proof[1]
    cursor.execute(
        """
        INSERT INTO stock.catalyst_stock_day AS previous
            (source_symbol, listing_start, research_date, market_session, analysis_cutoff,
             accepted_at, summary, hypotheses, risk_summary, review_status, company_coverage_id)
        VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP, %s, %s::jsonb, %s, %s, %s)
        ON CONFLICT (source_symbol, listing_start, research_date) DO UPDATE SET
            market_session = EXCLUDED.market_session, analysis_cutoff = EXCLUDED.analysis_cutoff,
            accepted_at = EXCLUDED.accepted_at, summary = EXCLUDED.summary,
            hypotheses = EXCLUDED.hypotheses, risk_summary = EXCLUDED.risk_summary,
            review_status = EXCLUDED.review_status, company_coverage_id = EXCLUDED.company_coverage_id
        WHERE COALESCE(previous.analysis_cutoff < %s, FALSE) OR
            ROW(previous.market_session, previous.summary, previous.hypotheses,
                previous.risk_summary, previous.review_status, previous.company_coverage_id)
            IS DISTINCT FROM
            ROW(EXCLUDED.market_session, EXCLUDED.summary, EXCLUDED.hypotheses,
                EXCLUDED.risk_summary, EXCLUDED.review_status, EXCLUDED.company_coverage_id)
        RETURNING analysis_cutoff, accepted_at, review_status
        """,
        (
            symbol,
            listing_start,
            research_date,
            market_session,
            received,
            _text(item, "summary", 2500),
            hypotheses,
            _text(item, "risk_summary", 1800)
            if item.get("risk_summary") is not None
            else None,
            review_status,
            coverage_id if review_status != "PARTIAL" else None,
            proof_clock,
        ),
    )
    state = cursor.fetchone()
    changed = state is not None
    if state is None:
        cursor.execute(
            """
            SELECT analysis_cutoff, accepted_at, review_status FROM stock.catalyst_stock_day
            WHERE (source_symbol, listing_start, research_date) = (%s, %s, %s)
            """,
            (symbol, listing_start, research_date),
        )
        state = cursor.fetchone()
    return {
        "source_symbol": symbol,
        "listing_start": listing_start,
        "analysis_cutoff": state[0],
        "accepted_at": state[1],
        "review_status": state[2],
        "write_status": "SAVED" if changed else "ALREADY_EXISTS",
        "pending_reason": "COMPANY_REVIEW_PROOF_INCOMPLETE"
        if state[2] == "PARTIAL"
        else None,
    }


def submit_research_facts(
    config: Mapping[str, Any],
    payload: Mapping[str, Any],
    *,
    cutoff: date,
    source_receipts: Mapping[tuple[str, str, str, str, str], SourceSearchReceipt]
    | None = None,
    verified_expectations: tuple[VerifiedExpectation, ...] = (),
    verified_evidence: tuple[VerifiedPublicEvidence, ...] = (),
) -> dict[str, Any]:
    """只收实际研究数据，模型自报时钟与覆盖成功不能写入可信事实列。"""
    if set(payload) - {
        "market_overview",
        "events",
        "themes",
        "coverage",
        "stock_relations",
        "stock_reviews",
        "assessments",
    }:
        raise ValueError("研究提交仅接受已接入的结构化事实字段")
    market_overview_item = payload.get("market_overview")
    if market_overview_item is not None and not isinstance(
        market_overview_item, Mapping
    ):
        raise ValueError("market_overview 须为 JSON 对象")
    events = _items(payload, "events", 24)
    themes = _items(payload, "themes", 16)
    coverage = _items(payload, "coverage", 24)
    relations = _items(payload, "stock_relations", 48)
    stock_reviews = _items(payload, "stock_reviews", 24)
    assessments = _items(payload, "assessments", 24)
    if not (
        market_overview_item
        or events
        or themes
        or coverage
        or relations
        or stock_reviews
        or assessments
        or verified_expectations
        or verified_evidence
    ):
        raise ValueError("研究批次不能为空")
    refs = [_text(item, "client_ref", 64) for item in events]
    if len(refs) != len(set(refs)):
        raise ValueError("同批 client_ref 必须唯一")
    # INSERT 的数据库事务时钟必须晚于应用接收时钟。
    received = datetime.now(timezone.utc)
    submission_research_day = received.astimezone(_CHINA_TIME).date()
    from stock_a.research.auto_research_budget import (
        load_auto_research_budget,
        resolve_effective_daily_budget,
        stock_dedup_key,
        validate_daily_submission_budget,
    )

    from .auto_research_admission import (
        bind_admitted_theme_id,
        read_daily_admission_state,
        save_market_overview_result,
    )

    daily_budget_cfg = load_auto_research_budget(config)
    with _transaction(config, write=True) as (_, cursor, _):
        admission_state = read_daily_admission_state(
            cursor, research_date=submission_research_day
        )
        effective_budget = resolve_effective_daily_budget(
            admission_state, daily_budget_cfg
        )
        latest_market_session = _market_anchor(cursor, cutoff=cutoff, clock=received)
        market_session = (
            admission_state["market_session"]
            if admission_state.get("admitted")
            and admission_state.get("market_session") is not None
            else latest_market_session
        )
        accepted = []
        rejected: list[dict[str, Any]] = []
        rejected_refs: set[str] = set()
        rejected_events: set[int] = set()
        rejected_evidence: set[int] = set()
        rejected_coverage: set[int] = set()
        seen: dict[str, set[Any]] = {}

        def save_object(collection, key, save, *, identity=None):
            cursor.execute("SAVEPOINT catalyst_object_submit")
            try:
                result = save()
                if identity is not None:
                    unique = identity(result)
                    keys = seen.setdefault(collection, set())
                    if unique in keys:
                        raise ValueError("同批重复提交同一业务对象")
                    keys.add(unique)
            except ValueError as error:
                cursor.execute("ROLLBACK TO SAVEPOINT catalyst_object_submit")
                if isinstance(error, _EvidenceConflict):
                    rejected_events.update(error.event_ids)
                    if error.evidence_id is not None:
                        rejected_evidence.add(error.evidence_id)
                    key = {
                        **key,
                        "conflicting_event_ids": error.event_ids,
                        "conflicting_evidence_id": error.evidence_id,
                    }
                rejected.append({"collection": collection, **key, "reason": str(error)})
                result = None
            cursor.execute("RELEASE SAVEPOINT catalyst_object_submit")
            return result

        def validate_dependencies(value):
            if isinstance(value, Mapping):
                ref = value.get("event_ref")
                if any(
                    type(value.get(field)) is int and value[field] in rejected_events
                    for field in (
                        "catalyst_event_id",
                        "related_event_id",
                        "next_check_event_id",
                    )
                ):
                    raise ValueError("所引用的实际事件存在本批冲突")
                evidence = value.get("evidence_id")
                coverage_key = value.get("company_coverage_id")
                if (
                    (isinstance(ref, str) and ref in rejected_refs)
                    or (type(evidence) is int and evidence in rejected_evidence)
                    or (type(coverage_key) is int and coverage_key in rejected_coverage)
                ):
                    raise ValueError("所引用的本批事件、证据或覆盖未获接受")
                for key, child in value.items():
                    if key in (
                        "supporting_evidence_ids",
                        "counter_evidence_ids",
                    ) and isinstance(child, list):
                        if any(
                            type(item) is int and item in rejected_evidence
                            for item in child
                        ):
                            raise ValueError("竞争解释引用的本批证据未获接受")
                    validate_dependencies(child)
            elif isinstance(value, list):
                for child in value:
                    validate_dependencies(child)

        for index, (ref, event) in enumerate(zip(refs, events, strict=True)):

            def save_event():
                validate_dependencies(event)
                return _save_event(cursor, event, received)

            saved = save_object(
                "events",
                {"index": index, "client_ref": ref},
                save_event,
            )
            if saved is None:
                rejected_refs.add(ref)
            else:
                accepted.append(saved)

        saved_receipts = []
        for receipt in verified_evidence:

            def verify():
                if (
                    receipt.event_id in rejected_events
                    or receipt.evidence_id in rejected_evidence
                ):
                    raise ValueError("原文回执引用的本批事实存在冲突")
                _verify_public_evidence(cursor, receipt, received)
                return True

            if save_object(
                "verified_evidence",
                {
                    "catalyst_event_id": receipt.event_id,
                    "evidence_id": receipt.evidence_id,
                },
                verify,
            ):
                saved_receipts.append(receipt)
            else:
                rejected_evidence.add(receipt.evidence_id)
        verified_evidence = tuple(saved_receipts)
        expectation_ids = []
        saved_expectations = []
        for item in verified_expectations:

            def save_expectation():
                if (
                    item.evidence_id in rejected_evidence
                    or item.event_id in rejected_events
                ):
                    raise ValueError("量化预期引用的本批证据未获接受")
                return _save_verified_expectation(cursor, item, received)

            key = save_object(
                "verified_expectations",
                {"catalyst_event_id": item.event_id, "evidence_id": item.evidence_id},
                save_expectation,
                identity=lambda value: value,
            )
            if key is not None:
                expectation_ids.append(key)
                saved_expectations.append(item)
        verified_expectations = tuple(saved_expectations)
        events_by_ref = {
            item["client_ref"].strip(): item["catalyst_event_id"] for item in accepted
        }
        saved_market_overview: dict[str, Any] | None = None
        if market_overview_item is not None:

            def save_market_overview():
                validate_daily_submission_budget(
                    kind="MARKET_OVERVIEW",
                    admission_state=admission_state,
                    budget=effective_budget,
                    is_new_market_report=bool(
                        market_overview_item.get("is_new_report", True)
                    ),
                )
                return save_market_overview_result(
                    cursor,
                    research_date=submission_research_day,
                    received=received,
                    item=market_overview_item,
                )

            saved_market_overview = save_object(
                "market_overview",
                {"research_date": submission_research_day.isoformat()},
                save_market_overview,
            )
            if saved_market_overview is not None:
                admission_state["market_overview_status"] = saved_market_overview[
                    "status"
                ]

        coverage_ids = []
        trusted_coverage: dict[int, SourceSearchReceipt] = {}
        coverage_fields = (
            "source_domain",
            "scope_kind",
            "scope_key",
            "requested_from",
            "requested_through",
        )
        for index, item in enumerate(coverage):

            def save_coverage():
                key = tuple(_text(item, field, 64) for field in coverage_fields)
                _domain, scope_kind, scope_key, req_from, _req_through = key
                if scope_kind == "THEME":
                    tid = int(scope_key) if scope_key.isdecimal() else None
                    validate_daily_submission_budget(
                        kind="COVERAGE_THEME",
                        admission_state=admission_state,
                        budget=effective_budget,
                        theme_id=tid,
                        theme_key=scope_key if tid is None else None,
                    )
                elif scope_kind == "STOCK":
                    norm_sym = normalize_baostock_symbol(scope_key)
                    ls = (
                        read_financial_listing_start(
                            cursor,
                            symbol=norm_sym,
                            as_of=date.fromisoformat(req_from),
                            cutoff=received,
                        )
                        if norm_sym
                        else None
                    )
                    validate_daily_submission_budget(
                        kind="COVERAGE_STOCK",
                        admission_state=admission_state,
                        budget=effective_budget,
                        stock_key=stock_dedup_key(norm_sym or scope_key, ls),
                    )
                receipt = (
                    source_receipts.get(key) if source_receipts is not None else None
                )
                return _save_coverage(cursor, item, received, receipt), receipt

            saved = save_object(
                "coverage", {"index": index}, save_coverage, identity=lambda row: row[0]
            )
            if saved is not None:
                coverage_id, receipt = saved
                coverage_ids.append(coverage_id)
                if receipt is not None:
                    trusted_coverage[coverage_id] = receipt
            else:
                # 已有覆盖键可能由同批对象引用。拒绝复用此次未获接受的覆盖更新。
                domain, kind, key, start, end = (
                    item.get(field) for field in coverage_fields
                )
                if all(
                    isinstance(value, str) and len(value) <= 64
                    for value in (domain, kind, key, start, end)
                ):
                    cursor.execute(
                        """
                        SELECT coverage_id FROM stock.catalyst_source_coverage
                        WHERE source_domain = %s AND scope_kind = %s AND scope_key = %s
                          AND requested_from::text = %s AND requested_through::text = %s
                        """,
                        (domain, kind, key, start, end),
                    )
                    rejected_coverage.update(row[0] for row in cursor.fetchall())

        theme_rows = []
        theme_ids = []
        for index, item in enumerate(themes):

            def save_theme():
                validate_dependencies(item)
                theme_id = _resolve_theme(cursor, item, received)
                matched_key = validate_daily_submission_budget(
                    kind="THEME",
                    admission_state=admission_state,
                    budget=effective_budget,
                    theme_id=theme_id,
                    theme_key=item.get("theme_key"),
                    theme_name=item.get("name"),
                    is_historical_review=bool(item.get("is_historical_review")),
                )
                saved_theme = _save_theme(
                    cursor, item, theme_id, received, events_by_ref, market_session
                )
                if matched_key and (
                    admission_state["themes_by_key"]
                    .get(matched_key, {})
                    .get("theme_id")
                    is None
                ):
                    bind_admitted_theme_id(
                        cursor,
                        research_date=submission_research_day,
                        theme_key=matched_key,
                        theme_id=theme_id,
                    )
                return theme_id, saved_theme, matched_key

            saved = save_object(
                "themes", {"index": index}, save_theme, identity=lambda row: row[0]
            )
            if saved is not None:
                tid_val, saved_theme_row, matched_key = saved
                if matched_key:
                    admission_state["theme_key_by_id"][int(tid_val)] = matched_key
                    admission_state["theme_ids"].add(int(tid_val))
                    if matched_key in admission_state["themes_by_key"]:
                        admission_state["themes_by_key"][matched_key]["theme_id"] = int(
                            tid_val
                        )
                theme_ids.append(tid_val)
                theme_rows.append(saved_theme_row)

        relation_rows = []
        rejected_relations: set[tuple[int, str]] = set()
        for index, item in enumerate(relations):

            def save_relation():
                if not admission_state.get("admitted"):
                    raise ValueError(
                        "RESEARCH_ADMISSION_REQUIRED: 当日尚未执行研究准入（admit），拒绝直接提交公司事件关系。"
                    )
                validate_dependencies(item)
                # 共享公开事实可合法支持多公司（默认 UNVERIFIED 且不使未准入股呈已完成），
                # 但不得借未准入对象绕过 stock_reviews / assessments / coverage 预算约束。
                return _save_stock_relation(cursor, item, events_by_ref)

            saved = save_object(
                "stock_relations",
                {"index": index},
                save_relation,
                identity=lambda row: row[:2],
            )
            if saved is not None:
                relation_rows.append(saved)
            else:
                ref = item.get("event_ref")
                event_id = (
                    events_by_ref.get(ref)
                    if isinstance(ref, str)
                    else item.get("catalyst_event_id")
                )
                symbol = normalize_baostock_symbol(item.get("source_symbol"))
                if type(event_id) is int and symbol:
                    rejected_relations.add((event_id, symbol))
        relation_keys = [(event_id, symbol) for event_id, symbol, _ in relation_rows]
        stock_review_rows = []
        for index, item in enumerate(stock_reviews):

            def save_review():
                validate_dependencies(item)
                res = _save_stock_review(
                    cursor,
                    item,
                    received=received,
                    market_session=market_session,
                    rejected_relations=rejected_relations,
                )
                sk = stock_dedup_key(res["source_symbol"], res["listing_start"])
                validate_daily_submission_budget(
                    kind="STOCK",
                    admission_state=admission_state,
                    budget=effective_budget,
                    stock_key=sk,
                    is_historical_review=bool(item.get("is_historical_review")),
                    related_theme_key=item.get("theme_key"),
                )
                return res

            saved = save_object(
                "stock_reviews",
                {"index": index},
                save_review,
                identity=lambda row: (row["source_symbol"], row["listing_start"]),
            )
            if saved is not None:
                stock_review_rows.append(saved)
        stock_review_keys = [
            (row["source_symbol"], row["listing_start"]) for row in stock_review_rows
        ]

        assessment_rows = []
        for index, item in enumerate(assessments):

            def save_assessment():
                validate_dependencies(item)
                raw_limit_id = item.get("limit_event_id")
                if type(raw_limit_id) is not int or not 0 < raw_limit_id < 2**63:
                    raise ValueError("归因须提供真实涨停样本ID")
                cursor.execute(
                    """
                    SELECT e.source_symbol, e.listing_start, e.t0_session
                    FROM stock.limit_research_event e
                    JOIN stock.limit_research_coverage_day cov
                      ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
                    WHERE e.limit_event_id = %s AND e.currently_confirmed
                    """,
                    (raw_limit_id,),
                )
                ev_row = cursor.fetchone()
                if ev_row is None:
                    raise ValueError("归因样本不存在或已失效")
                ev_sym, ev_ls, ev_t0_session = ev_row
                sk = stock_dedup_key(ev_sym, ev_ls)
                validate_daily_submission_budget(
                    kind="STOCK",
                    admission_state=admission_state,
                    budget=effective_budget,
                    stock_key=sk,
                    is_historical_review=bool(item.get("is_historical_review")),
                    related_theme_key=item.get("theme_key"),
                )
                # 严格约束提交的 limit_event_id 必须属于当日准入允许研究的 T0 对象（当前有效行情锚 T0 或已承诺 primary_limit_event_id），
                # 防止同一已准入公司提交任意未选中历史 T0（先校验后写，拒绝时 SAVEPOINT 回滚保证零写残留）
                stock_meta = admission_state["stocks_by_key"].get(sk, {})
                primary_ev_id = stock_meta.get("primary_limit_event_id")
                admitted_anchor = market_session
                is_primary_t0 = (
                    primary_ev_id is not None and int(primary_ev_id) == raw_limit_id
                )
                is_anchor_t0 = (
                    admitted_anchor is not None and ev_t0_session == admitted_anchor
                )
                if not (is_primary_t0 or is_anchor_t0):
                    raise ValueError(
                        "RESEARCH_TARGET_NOT_ADMITTED: 提交的涨停样本 limit_event_id 不属于当日准入的当前行情锚 T0 或已承诺历史复核 T0，拒绝越界提交。"
                    )
                res = _save_limit_assessment(
                    cursor,
                    item,
                    received,
                    events_by_ref,
                    market_session,
                    rejected_relations=rejected_relations,
                )
                return res, (ev_sym, ev_ls)

            saved = save_object(
                "assessments",
                {"index": index},
                save_assessment,
                identity=lambda row: row[0][0],
            )
            if saved is not None:
                res_tuple, _ev_row = saved
                assessment_rows.append(res_tuple)
        assessment_ids = [limit_id for limit_id, _, _ in assessment_rows]
    expected_assessment_links = set().union(*(links for _, links, _ in assessment_rows))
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
            """
            SELECT d.source_symbol, d.listing_start, d.analysis_cutoff, d.accepted_at, d.review_status
            FROM stock.catalyst_stock_day d
            JOIN unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
              USING (source_symbol, listing_start)
            WHERE d.research_date = %s
            """,
            (
                [key[0] for key in stock_review_keys],
                [key[1] for key in stock_review_keys],
                research_date,
            ),
        )
        if set(cursor.fetchall()) != {
            (
                row["source_symbol"],
                row["listing_start"],
                row["analysis_cutoff"],
                row["accepted_at"],
                row["review_status"],
            )
            for row in stock_review_rows
        }:
            raise RuntimeError("公司研究独立读回与批次实际公司键不一致")
        cursor.execute(
            "SELECT catalyst_event_id FROM stock.catalyst_event WHERE catalyst_event_id = ANY(%s::bigint[])",
            (event_ids,),
        )
        actual_events = {row[0] for row in cursor.fetchall()}
        if verified_expectations:
            cursor.execute(
                """
                SELECT expectation_id, catalyst_event_id, evidence_id, source_symbol,
                       metric_code, period_start, period_end, unit, accounting_basis,
                       consolidation_scope, baseline_kind, low_value, high_value, published_at
                FROM stock.catalyst_expectation_baseline WHERE expectation_id = ANY(%s::bigint[])
                """,
                (expectation_ids,),
            )
            actual_expectations = set(cursor.fetchall())
            expected_expectations = {
                (
                    key,
                    item.event_id,
                    item.evidence_id,
                    item.source_symbol,
                    item.metric_code,
                    item.period_start,
                    item.period_end,
                    item.unit,
                    item.accounting_basis,
                    item.consolidation_scope,
                    item.baseline_kind,
                    item.low,
                    item.high,
                    item.published_at,
                )
                for key, item in zip(
                    expectation_ids, verified_expectations, strict=True
                )
            }
            if actual_expectations != expected_expectations:
                raise RuntimeError("量化预期基准独立读回与可信来源回执不一致")
        if verified_evidence:
            cursor.execute(
                """
                SELECT catalyst_event_id, evidence_id, normalized_url, supports_fact
                FROM stock.catalyst_evidence
                WHERE evidence_id = ANY(%s::bigint[]) AND access_status = 'ACCESSED'
                  AND retrieved_at <= access_attested_at AND access_attested_at <= %s
                """,
                ([item.evidence_id for item in verified_evidence], received),
            )
            expected_verified = {
                (
                    item.event_id,
                    item.evidence_id,
                    _link({"url": item.url})[1],
                    item.supports_fact,
                )
                for item in verified_evidence
            }
            if set(cursor.fetchall()) != expected_verified:
                raise RuntimeError("可信原文独立读回与本次实际核证内容不一致")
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
            """
            SELECT coverage_id, completed_at, completed_through, query_scope, query_count,
                   result_count, coverage_status
            FROM stock.catalyst_source_coverage WHERE coverage_id = ANY(%s::bigint[])
            """,
            (coverage_ids,),
        )
        saved_coverage = {row[0]: row[1:] for row in cursor.fetchall()}
        actual_coverage = set(saved_coverage)
        for coverage_id, receipt in trusted_coverage.items():
            row = saved_coverage.get(coverage_id)
            if (
                row is None
                or row[0] is None
                or (row[1], row[0]) < (receipt.completed_through, receipt.completed_at)
            ):
                raise RuntimeError("可信覆盖独立读回缺少本次完成时钟")
            if row[:2] == (receipt.completed_at, receipt.completed_through) and (
                row[1:5]
                != (
                    receipt.completed_through,
                    receipt.query_scope,
                    receipt.query_count,
                    len(receipt.result_keys),
                )
                or (row[5] == "COMPLETE")
                != (receipt.completed_through == receipt.requested_through)
            ):
                raise RuntimeError("可信覆盖独立读回与实际回执范围或数量不一致")
        cursor.execute(
            """
            SELECT limit_event_id, analysis_cutoff, accepted_at, review_status, attribution_grade
            FROM stock.limit_catalyst_assessment
            WHERE limit_event_id = ANY(%s::bigint[]) AND research_date = %s
            """,
            (assessment_ids, research_date),
        )
        actual_assessments = set(cursor.fetchall())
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
        actual_assessments
        != {
            (
                key,
                row["analysis_cutoff"],
                row["accepted_at"],
                row["review_status"],
                row["attribution_grade"],
            )
            for key, _, row in assessment_rows
        }
        or actual_assessment_links != expected_assessment_links
    ):
        raise RuntimeError("涨停归因或其证据链接独立读回与本次提交键不一致")
    if actual_relations != set(relation_rows):
        raise RuntimeError("个股关系及其证据独立读回与本次提交键不一致")
    saved_any = any(
        (
            saved_market_overview,
            event_ids,
            theme_ids,
            coverage_ids,
            expectation_ids,
            verified_evidence,
            relation_keys,
            stock_review_keys,
            assessment_ids,
        )
    )
    return {
        "stage_code": "CATALYST_RESEARCH",
        "status": "PARTIAL" if saved_any else "FAILED",
        "submission_mode": "TRUSTED_INPUT"
        if trusted_coverage or verified_evidence or verified_expectations
        else "CANDIDATE_FACTS",
        "submission_status": ("PARTIALLY_ACCEPTED" if rejected else "ACCEPTED")
        if saved_any
        else "REJECTED",
        "research_date": research_date,
        "received_at": received,
        "market_overview": saved_market_overview,
        "events": accepted,
        "rejected": rejected,
        "theme_ids": theme_ids,
        "coverage_ids": coverage_ids,
        "expectation_ids": expectation_ids,
        "relation_keys": relation_keys,
        "stock_review_keys": stock_review_keys,
        "assessment_ids": assessment_ids,
        "stock_reviews": stock_review_rows,
        "assessments": [row for _, _, row in assessment_rows],
        "coverage_results": [
            {
                "coverage_id": key,
                "status": value[5],
                "completed_through": value[1],
                "completed_at": value[0],
                "result_count": value[4],
            }
            for key, value in sorted(saved_coverage.items())
        ],
        "reason": "RESEARCH_OBJECT_REJECTED"
        if rejected
        else None
        if trusted_coverage or verified_evidence or verified_expectations
        else "TRUSTED_TOOL_EVIDENCE_UNAVAILABLE",
    }
