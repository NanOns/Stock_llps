"""共享基本面事实的 PostgreSQL 读写。"""

from calendar import monthrange
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import date, datetime, time, timedelta, timezone
from json import dumps
from typing import TYPE_CHECKING, Any

from stock_a.research.fundamental import PROFIT_TRANSITIONS, valuation_rank
from stock_a.sources.baostock.financial import (
    ADJACENT_QUARTER_FIELDS,
    FINANCIAL_FIELDS,
    QUARTER_COLUMNS as _QUARTER_COLUMNS,
    VALUATION_FIELDS,
    quarter_field_contract,
)

from .source_raw import _transaction

if TYPE_CHECKING:
    from stock_a.application.baostock_daily_jobs import BaoStockPriceWindowRecord
    from stock_a.sources.baostock.client import BaoStockQuarterResponse


_VALUATION_COLUMNS = ("pe_ttm", "pb_mrq", "ps_ttm", "pcf_ncf_ttm")
_VALUATION_CLOCKS = tuple(f"{column}_observed_at" for column in _VALUATION_COLUMNS)
_VALUATION_GAP = """
    v.source_symbol IS NULL OR EXISTS (
        SELECT 1 FROM jsonb_each_text(COALESCE(v.field_issues, '{}'::jsonb)) issue
        WHERE issue.value IN ('MISSING_FIELD', 'BAD_VALUE')
    )
"""
_VALUATION_RAW_SCOPE = """
    raw.session_date <= %s AND capture.range_end_session <= %s
    AND capture.provider = 'BAOSTOCK'
    AND raw.bar_status = 'TARGET_PRESENT' AND raw.raw_response_source_code IS NOT NULL
    AND raw.raw_tradestatus_quality = 'OBSERVED' AND raw.raw_tradestatus_value = '1'
"""
_CHINA_TIME = timezone(timedelta(hours=8))
FundChangeScope = tuple[str, date, date, str, str]


def read_valuation_coverage(
    config: Mapping[str, Any], *, session: date, cutoff: date | None = None
) -> dict[str, Any]:
    """对已落库 RAW3 键逐一匹配估值，缺价格范围时不声明零覆盖。"""
    cutoff = cutoff or session
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT COUNT(*), COUNT(v.source_symbol),
                   COUNT(v.pe_ttm), COUNT(v.pb_mrq), COUNT(v.ps_ttm),
                   COUNT(v.pcf_ncf_ttm), COUNT(retry.source_symbol),
                   COUNT(v.pe_ttm_observed_at), COUNT(v.pb_mrq_observed_at),
                   COUNT(v.ps_ttm_observed_at), COUNT(v.pcf_ncf_ttm_observed_at)
            FROM stock.source_raw_daily AS raw
            JOIN stock.source_captures capture ON capture.capture_id = raw.raw_source_capture_id
            LEFT JOIN stock.fund_valuation_day AS v
              ON v.source_symbol = raw.source_symbol AND v.trade_date = raw.session_date
            LEFT JOIN stock.fund_valuation_retry AS retry
              ON retry.source_symbol = raw.source_symbol AND retry.trade_date = raw.session_date
            WHERE raw.session_date = %s AND {_VALUATION_RAW_SCOPE}
            """,
            (session, cutoff, cutoff),
        )
        raw_count, response_count, *column_counts = cursor.fetchone()
        field_counts = column_counts[: len(_VALUATION_COLUMNS)]
        pending_retries = column_counts[len(_VALUATION_COLUMNS)]
        field_responses = column_counts[len(_VALUATION_COLUMNS) + 1 :]
        cursor.execute(
            """
            SELECT family, last_result, COUNT(*),
                   COUNT(*) FILTER (WHERE next_check_at <= CURRENT_TIMESTAMP),
                   MAX(checked_at)
            FROM stock.fund_quarter_check
            GROUP BY family, last_result ORDER BY family, last_result
            """
        )
        reports = [
            {
                "family": family,
                "last_result": status,
                "checked_keys": count,
                "due_checked_keys": due,
                "last_checked_at": checked_at,
            }
            for family, status, count, due, checked_at in cursor.fetchall()
        ]
    policy = config.get("fundamental_source")
    return {
        "target_session": session,
        "status": (
            "NOT_COMPUTED"
            if raw_count == 0
            else "COMPLETE"
            if response_count == raw_count
            and all(count == raw_count for count in field_counts)
            else "PARTIAL"
        ),
        "scope": "PERSISTED_RAW3_KEYS",
        "response_status": (
            "NOT_COMPUTED"
            if not raw_count
            else "COMPLETE"
            if raw_count == response_count
            else "PARTIAL"
        ),
        "quarter_checks": {
            "network_authorized": isinstance(policy, Mapping)
            and policy.get("network_authorized") is True,
            "status": "AVAILABLE" if reports else "NOT_COMPUTED",
            "items": reports,
        },
        "raw_keys": raw_count or None,
        "valuation_rows": response_count if raw_count else None,
        "pending_retries": pending_retries if raw_count else None,
        "fields": dict(zip(_VALUATION_COLUMNS, field_counts, strict=True))
        if raw_count
        else None,
        "field_responses": dict(zip(_VALUATION_COLUMNS, field_responses, strict=True))
        if raw_count
        else None,
    }


def due_quarter_checks(
    cursor: Any,
    *,
    family: str,
    candidates: Sequence[tuple[str, date, date]],
    as_of: datetime,
) -> dict[tuple[str, date, date], datetime | None]:
    """按实际上市段与季度键核对到期及已找到却缺事实的检查。"""
    if not candidates:
        return {}
    if family not in _QUARTER_COLUMNS:
        raise ValueError("未知财务族")
    symbols, listing_starts, report_ends = zip(*candidates, strict=True)
    table = f"stock.fund_{family.lower()}_quarter"
    cursor.execute(
        f"""
        SELECT wanted.source_symbol, wanted.listing_start, wanted.report_end, checked.checked_at
        FROM unnest(%s::text[], %s::date[], %s::date[])
            AS wanted(source_symbol, listing_start, report_end)
        LEFT JOIN stock.fund_quarter_check AS checked
            ON (checked.source_symbol, checked.listing_start, checked.report_end)
             = (wanted.source_symbol, wanted.listing_start, wanted.report_end)
            AND checked.family = %s
        LEFT JOIN {table} AS fact
            ON (fact.source_symbol, fact.listing_start, fact.report_end)
             = (wanted.source_symbol, wanted.listing_start, wanted.report_end)
        WHERE checked.checked_at IS NULL OR checked.next_check_at <= %s
           OR (checked.last_result = 'FOUND' AND fact.report_end IS NULL)
        """,
        (list(symbols), list(listing_starts), list(report_ends), family, as_of),
    )
    return {
        (symbol, listing_start, report_end): checked_at
        for symbol, listing_start, report_end, checked_at in cursor.fetchall()
    }


def save_quarter_check(
    cursor: Any,
    *,
    symbol: str,
    listing_start: date,
    report_end: date,
    family: str,
    response: "BaoStockQuarterResponse",
    next_check_at: datetime,
) -> dict[FundChangeScope, set[str]]:
    """在同一来源事务中更新实际报告及检查结果。"""
    metrics = _QUARTER_COLUMNS[family]
    source_fields = FINANCIAL_FIELDS[family]
    key = (symbol, listing_start, report_end)
    change_keys: dict[FundChangeScope, set[str]] = {}
    if listing_start > report_end or next_check_at < response.captured_at:
        raise ValueError("财务报告不在上市段内或检查时钟倒置")
    observation = response.observation
    if response.status == "FOUND":
        if (
            observation is None
            or observation.source_symbol != symbol
            or observation.report_end != report_end
        ):
            raise ValueError("财务响应与检查业务键不一致")
        table = f"stock.fund_{family.lower()}_quarter"
        cursor.execute(
            f"""
            SELECT published_date, field_issues, COALESCE(value_available_at, captured_at), field_clocks,
                   {", ".join(metrics)}
            FROM {table}
            WHERE source_symbol = %s AND listing_start = %s AND report_end = %s
            """,
            key,
        )
        previous_report = cursor.fetchone()
        published_date = observation.published_date
        field_issues = dict(observation.field_issues)
        native_values = [observation.native_values[field] for field in source_fields]
        first_seen = response.captured_at
        field_clocks = {}
        old_publication = None
        changed_values = False
        if previous_report is not None:
            old_publication, old_issues, old_clock, old_clocks, *old_values = (
                previous_report
            )
            old_issues, old_clocks = old_issues or {}, old_clocks or {}
            published_date = published_date or old_publication
            same_publication = observation.published_date == old_publication
            incomplete = {"MISSING_FIELD", "BAD_VALUE", "NOT_RETURNED_BY_SOURCE"}
            changed_values = any(
                value != old and field_issues.get(field) not in incomplete
                for field, value, old in zip(
                    source_fields, native_values, old_values, strict=True
                )
            )
            for index, (field, old) in enumerate(
                zip(source_fields, old_values, strict=True)
            ):
                issue = field_issues.get(field)
                if issue in incomplete and old is not None:
                    native_values[index] = old
                    if (
                        same_publication
                        and old_publication is not None
                        and not changed_values
                        and old_issues.get(field) != "PRIOR_RESPONSE_CONFLICT"
                    ):
                        field_issues[field] = "PRIOR_RESPONSE_RETAINED"
                        field_clocks[field] = old_clocks.get(
                            field, old_clock.isoformat()
                        )
                    else:
                        field_issues[field] = "PRIOR_RESPONSE_CONFLICT"
                elif native_values[index] == old and old_issues.get(field) in {
                    issue,
                    "PRIOR_RESPONSE_RETAINED",
                }:
                    field_clocks[field] = old_clocks.get(field, old_clock.isoformat())
            if published_date is not None and published_date == old_publication:
                field_clocks["pubDate"] = old_clocks.get(
                    "pubDate", old_clock.isoformat()
                )
            first_seen = None
        if published_date is not None:
            field_clocks.setdefault("pubDate", response.captured_at.isoformat())
        for field, value in zip(source_fields, native_values, strict=True):
            if (
                value is not None
                and field_issues.get(field) != "PRIOR_RESPONSE_CONFLICT"
            ):
                field_clocks.setdefault(field, response.captured_at.isoformat())
        columns = (
            "published_date",
            "field_issues",
            "quality",
            "field_clocks",
            *metrics,
        )
        assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns)
        old_values = ", ".join(f"previous.{column}" for column in columns)
        new_values = ", ".join(f"EXCLUDED.{column}" for column in columns)
        metric_parameters = ", ".join("%s" for _ in metrics)
        cursor.execute(
            f"""
            INSERT INTO {table} AS previous
                (source_symbol, listing_start, report_end, captured_at,
                 value_available_at, first_observed_at, {", ".join(columns)})
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s::jsonb, {metric_parameters})
            ON CONFLICT (source_symbol, listing_start, report_end) DO UPDATE SET
                captured_at = EXCLUDED.captured_at,
                value_available_at = EXCLUDED.value_available_at,
                first_observed_at = COALESCE(previous.first_observed_at, previous.value_available_at),
                {assignments}
            WHERE EXCLUDED.captured_at > previous.captured_at
              AND ROW({old_values}) IS DISTINCT FROM ROW({new_values})
            RETURNING report_end
            """,
            (
                *key,
                response.captured_at,
                response.captured_at,
                first_seen,
                published_date,
                dumps(field_issues) if field_issues else None,
                "PARTIAL" if field_issues else "NON_PIT",
                dumps(field_clocks),
                *native_values,
            ),
        )
        if cursor.fetchone() is not None:
            if published_date is not None and (
                old_publication is None or changed_values
            ):
                if _record_report_change(
                    cursor,
                    (*key, family),
                    response.captured_at,
                    "DISCLOSED" if old_publication is None else "REVISED",
                ):
                    change_keys[(*key, family, "REPORT")] = {"REPORT"}
            affected = [report_end, report_end.replace(year=report_end.year + 1)]
            if ADJACENT_QUARTER_FIELDS.intersection(source_fields):
                year, month = (
                    report_end.year + report_end.month // 12,
                    report_end.month % 12 + 3,
                )
                affected.append(date(year, month, monthrange(year, month)[1]))
            for day in affected:
                change_keys.update(
                    _replace_fund_changes(cursor, (symbol, listing_start, day, family))
                )
    elif (
        response.status not in {"EMPTY", "FAILED", "NOT_DUE"} or observation is not None
    ):
        raise ValueError("财务检查结果与报告内容不一致")

    cursor.execute(
        """
        INSERT INTO stock.fund_quarter_check AS previous
            (source_symbol, listing_start, report_end, family, checked_at,
             next_check_at, last_result, last_error)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_symbol, listing_start, report_end, family) DO UPDATE SET
            checked_at = EXCLUDED.checked_at,
            next_check_at = EXCLUDED.next_check_at,
            last_result = EXCLUDED.last_result,
            last_error = EXCLUDED.last_error
        WHERE EXCLUDED.checked_at > previous.checked_at
        """,
        (
            *key,
            family,
            response.captured_at,
            next_check_at,
            response.status,
            response.error,
        ),
    )
    return change_keys


def _fund_change_projection(family: str, *, report: str = "") -> str:
    """在正常保存、补缺和读回中投影同一组派生事实。"""
    table = f"stock.fund_{family.lower()}_quarter"
    metrics = []
    for field, column in FINANCIAL_FIELDS[family].items():
        kind = "SOURCE_YOY" if column.startswith("yoy_") else "YOY"
        unit, reason = quarter_field_contract(field)
        modes = (
            (kind, "PRIOR_COMPARABLE") if field in ADJACENT_QUARTER_FIELDS else (kind,)
        )
        for mode in modes:
            prior = f"a.{column}" if mode == "PRIOR_COMPARABLE" else f"q.{column}"
            metrics.append(
                f"('{field}', '{column}', '{mode}', '{unit}', '{reason}', p.{column}, {prior})"
            )
    adjacent_join = (
        f"""LEFT JOIN {table} a ON a.source_symbol = p.source_symbol
            AND a.listing_start = p.listing_start
            AND a.report_end = (date_trunc('quarter', p.report_end::timestamp) - INTERVAL '1 day')::date"""
        if ADJACENT_QUARTER_FIELDS.intersection(FINANCIAL_FIELDS[family])
        else ""
    )
    prior_end = (
        "CASE WHEN m.comparison_kind = 'PRIOR_COMPARABLE' THEN a.report_end ELSE q.report_end END"
        if adjacent_join
        else "q.report_end"
    )
    prior_clock = (
        "CASE WHEN m.comparison_kind = 'PRIOR_COMPARABLE' THEN COALESCE((a.field_clocks ->> m.source_field)::timestamptz, a.value_available_at) ELSE COALESCE((q.field_clocks ->> m.source_field)::timestamptz, q.value_available_at) END"
        if adjacent_join
        else "COALESCE((q.field_clocks ->> m.source_field)::timestamptz, q.value_available_at)"
    )
    prior_issues = (
        "CASE WHEN m.comparison_kind = 'PRIOR_COMPARABLE' THEN a.field_issues ELSE q.field_issues END"
        if adjacent_join
        else "q.field_issues"
    )
    profit_branches = []
    if family == "PROFIT":
        for before, after, transition in PROFIT_TRANSITIONS:
            signs = [
                f"SIGN(m.{column}) = {sign}"
                for column, sign in (("prior_value", before), ("current_value", after))
                if sign is not None
            ]
            profit_branches.append(
                f"WHEN m.source_field = 'netProfit' AND {' AND '.join(signs)} "
                f"THEN '{transition}'"
            )
    return f"""
        SELECT p.source_symbol, p.listing_start, p.report_end,
               '{family}'::text AS family, m.metric_code, m.comparison_kind,
               CASE WHEN m.comparison_kind = 'SOURCE_YOY' THEN 'SOURCE_REPORTED_YOY'
                    {" ".join(profit_branches)}
                    WHEN m.unit <> 'SOURCE_NATIVE' THEN 'COMPARABLE_DELTA'
                    ELSE 'SAME_SOURCE_DELTA' END AS change_kind,
               CASE WHEN m.comparison_kind = 'SOURCE_YOY' THEN clock.current_at
                    ELSE GREATEST(clock.current_at, clock.prior_at) END AS available_at,
               CASE WHEN m.comparison_kind <> 'SOURCE_YOY' THEN {prior_end} END AS prior_report_end,
               CASE WHEN m.comparison_kind <> 'SOURCE_YOY' THEN m.prior_value END AS prior_value,
               m.current_value,
               CASE WHEN m.comparison_kind <> 'SOURCE_YOY'
                    THEN (m.current_value - m.prior_value)
                         * CASE WHEN m.unit = 'PERCENTAGE_POINTS' THEN 100 ELSE 1 END END AS delta_value,
               CASE WHEN m.comparison_kind = 'YOY' AND m.unit <> 'SOURCE_NATIVE'
                         AND m.prior_value > 0
                    THEN (m.current_value - m.prior_value) / m.prior_value END AS native_relative_change,
               m.unit AS delta_unit,
               CASE WHEN m.unit = 'SOURCE_NATIVE' THEN 'NATIVE_UNIT_UNVERIFIED'
                    ELSE 'OBSERVED' END AS quality,
               m.reason
        FROM {"LATERAL " if report.startswith("(") else ""}{report or table} p
        LEFT JOIN {table} q ON q.source_symbol = p.source_symbol
         AND q.listing_start = p.listing_start
         AND q.report_end = (p.report_end - INTERVAL '1 year')::date
        {adjacent_join}
        CROSS JOIN LATERAL (VALUES {", ".join(metrics)})
            m(source_field, metric_code, comparison_kind, unit, reason, current_value, prior_value)
        CROSS JOIN LATERAL (SELECT
            COALESCE((p.field_clocks ->> m.source_field)::timestamptz, p.value_available_at) AS current_at,
            {prior_clock} AS prior_at
        ) clock
        WHERE m.current_value IS NOT NULL AND clock.current_at IS NOT NULL
          AND COALESCE(p.field_issues ->> m.source_field, '') <> 'PRIOR_RESPONSE_CONFLICT'
          AND (m.comparison_kind = 'SOURCE_YOY' OR (
              m.prior_value IS NOT NULL AND clock.prior_at IS NOT NULL
              AND COALESCE(({prior_issues}) ->> m.source_field, '') <> 'PRIOR_RESPONSE_CONFLICT'
          ))
    """


_CHANGE_COLUMNS = """
    source_symbol, listing_start, report_end, family, metric_code, comparison_kind,
    change_kind, available_at, prior_report_end, prior_value, current_value, delta_value,
    native_relative_change, delta_unit, quality, reason
"""


def _record_report_change(
    cursor: Any, key: tuple[str, date, date, str], clock: datetime, kind: str
) -> bool:
    cursor.execute(
        """
        INSERT INTO stock.fund_change_fact AS f
            (source_symbol, listing_start, report_end, family, metric_code,
             comparison_kind, available_at, change_kind, quality, reason)
        VALUES (%s, %s, %s, %s, 'REPORT', 'REPORT', %s, %s, 'NON_PIT',
                CASE WHEN %s = 'RECOVERED_REPORT' THEN '原始披露或修订历史无法恢复' END)
        ON CONFLICT (source_symbol, listing_start, report_end, family, metric_code, comparison_kind)
        DO UPDATE SET available_at = EXCLUDED.available_at, change_kind = EXCLUDED.change_kind,
                      quality = EXCLUDED.quality, reason = EXCLUDED.reason
        WHERE EXCLUDED.change_kind <> 'RECOVERED_REPORT' AND EXCLUDED.available_at > f.available_at
        RETURNING metric_code
        """,
        (*key, clock, kind, kind),
    )
    return cursor.fetchone() is not None


def _replace_fund_changes(
    cursor: Any, key: tuple[str, date, date, str]
) -> dict[FundChangeScope, set[str]]:
    cursor.execute(
        """
        DELETE FROM stock.fund_change_fact
        WHERE (source_symbol, listing_start, report_end, family) = (%s, %s, %s, %s)
          AND comparison_kind <> 'REPORT'
        """,
        key,
    )
    cursor.execute(
        f"""
        INSERT INTO stock.fund_change_fact ({_CHANGE_COLUMNS})
        {_fund_change_projection(key[3])}
          AND (p.source_symbol, p.listing_start, p.report_end) = (%s, %s, %s)
        RETURNING comparison_kind, metric_code
        """,
        key[:3],
    )
    scopes = {(*key, kind): set() for kind in ("YOY", "SOURCE_YOY", "PRIOR_COMPARABLE")}
    for kind, metric in cursor.fetchall():
        scopes[(*key, kind)].add(metric)
    return scopes


def verify_fund_change_keys(
    cursor: Any, *, expected: Mapping[FundChangeScope, set[str]]
) -> int:
    """按本批实际替换范围对账，空范围内遗留旧指标也会被检出。"""
    if not expected:
        return 0
    bindings = tuple(map(list, zip(*expected, strict=True)))
    cursor.execute(
        """
        SELECT f.source_symbol, f.listing_start, f.report_end, f.family,
               f.comparison_kind, f.metric_code
        FROM stock.fund_change_fact f
        JOIN unnest(%s::text[], %s::date[], %s::date[], %s::text[], %s::text[])
             AS k(source_symbol, listing_start, report_end, family, comparison_kind)
          USING (source_symbol, listing_start, report_end, family, comparison_kind)
        """,
        bindings,
    )
    actual = set(cursor.fetchall())
    if actual != {
        (*scope, metric) for scope, metrics in expected.items() for metric in metrics
    }:
        raise RuntimeError("经营变化独立读回与本批应保存或撤销的业务键不一致")
    for family in {scope[3] for scope in expected if scope[4] != "REPORT"}:
        keys = list(
            {
                scope[:3]
                for scope in expected
                if scope[3] == family and scope[4] != "REPORT"
            }
        )
        key_arrays = tuple(map(list, zip(*keys, strict=True)))
        table = f"stock.fund_{family.lower()}_quarter"
        cursor.execute(
            f"""
            WITH keys AS (
                SELECT * FROM unnest(%s::text[], %s::date[], %s::date[])
                      AS k(source_symbol, listing_start, report_end)
            ), reports AS (
                SELECT p.* FROM {table} p JOIN keys k USING (source_symbol, listing_start, report_end)
            ), wanted AS (
                {_fund_change_projection(family, report="reports")}
            ), actual AS (
                SELECT {_CHANGE_COLUMNS} FROM stock.fund_change_fact f
                JOIN keys k USING (source_symbol, listing_start, report_end)
                WHERE f.family = %s AND f.comparison_kind <> 'REPORT'
            )
            SELECT EXISTS (SELECT * FROM wanted EXCEPT SELECT * FROM actual)
                OR EXISTS (SELECT * FROM actual EXCEPT SELECT * FROM wanted)
            """,
            (*key_arrays, family),
        )
        if cursor.fetchone()[0]:
            raise RuntimeError("经营变化独立读回与来源投影的数值或质量不一致")
    return len(actual)


def repair_missing_fund_changes(
    config: Mapping[str, Any], *, through: date, budget: int, inspect_only: bool = False
) -> dict[str, Any]:
    """在既存事实中发现不一致的报告键，仅替换有缺口的派生。"""
    expected: dict[FundChangeScope, set[str]] = {}
    remaining = budget
    pending_after = False
    with _transaction(config, write=not inspect_only) as (_, cursor, _):
        for family in _QUARTER_COLUMNS:
            table = f"stock.fund_{family.lower()}_quarter"
            projection = _fund_change_projection(family, report="(SELECT report.*)")
            cursor.execute(
                f"""
                SELECT report.source_symbol, report.listing_start,
                       report.report_end, report.value_available_at
                FROM {table} report
                WHERE report.report_end <= %s
                  AND (
                    NOT EXISTS (
                        SELECT 1 FROM stock.fund_change_fact f
                        WHERE (f.source_symbol, f.listing_start, f.report_end)
                            = (report.source_symbol, report.listing_start, report.report_end)
                          AND f.family = %s AND f.comparison_kind = 'REPORT'
                          AND f.metric_code = 'REPORT'
                    ) AND report.value_available_at IS NOT NULL
                    OR EXISTS (
                        WITH wanted AS MATERIALIZED ({projection}), existing AS MATERIALIZED (
                            SELECT {_CHANGE_COLUMNS} FROM stock.fund_change_fact f
                            WHERE (f.source_symbol, f.listing_start, f.report_end)
                                = (report.source_symbol, report.listing_start, report.report_end)
                              AND f.family = %s AND f.comparison_kind <> 'REPORT'
                        )
                        (SELECT * FROM wanted EXCEPT SELECT * FROM existing)
                        UNION ALL
                        (SELECT * FROM existing EXCEPT SELECT * FROM wanted)
                    )
                  )
                ORDER BY report.report_end, report.source_symbol, report.listing_start LIMIT %s
                """,
                (through, family, family, 1 if inspect_only else remaining + 1),
            )
            pending = cursor.fetchall()
            if inspect_only and pending:
                return {"pending": True}
            pending_after |= len(pending) > remaining
            for symbol, listing_start, report_end, clock in pending[:remaining]:
                key = (symbol, listing_start, report_end, family)
                if clock is not None and _record_report_change(
                    cursor, key, clock, "RECOVERED_REPORT"
                ):
                    expected[(*key, "REPORT")] = {"REPORT"}
                expected.update(_replace_fund_changes(cursor, key))
            remaining -= min(remaining, len(pending))
            if not remaining and pending_after:
                break
    if inspect_only:
        return {"pending": False}
    with _transaction(config, write=False) as (_, cursor, _):
        verified = verify_fund_change_keys(cursor, expected=expected)
    return {"verified_rows": verified, "budget_exhausted": pending_after}


def read_financial_listing_start(
    cursor: Any, *, symbol: str, as_of: date, cutoff: datetime
) -> date | None:
    """不同捕获可证明同一上市段，冲突或缺证时不能拼接报告。"""
    cursor.execute(
        """
        SELECT DISTINCT b.ipo_date
        FROM stock.source_baostock_stock_basic b
        WHERE b.source_symbol = %s AND b.security_type = 'STOCK'
          AND b.field_quality = 'OBSERVED' AND b.ipo_date <= %s
          AND (b.out_date IS NULL OR %s < b.out_date)
          AND b.captured_at <= %s
        """,
        (symbol, as_of, as_of, cutoff),
    )
    listings = cursor.fetchall()
    return listings[0][0] if len(listings) == 1 else None


def read_stock_fundamental(
    config: Mapping[str, Any],
    *,
    symbol: str,
    as_of: date,
    quarters: int,
    valuation_from: date | None,
    view: str,
    research_date: date | None = None,
    research_clock: datetime | None = None,
) -> dict[str, Any]:
    """读取一个来源代码的财务、估值序列及各项实际分位。"""
    historical = view == "AS_KNOWN"
    cutoff = research_clock or (
        datetime.combine(as_of, time(15), tzinfo=_CHINA_TIME)
        if historical
        else datetime.now(timezone.utc)
    )
    report_day = research_date or as_of
    reports = {}
    with _transaction(config, write=False) as (_, cursor, _):
        listing_start = read_financial_listing_start(
            cursor, symbol=symbol, as_of=report_day, cutoff=cutoff
        )
        valuation_listing = (
            read_financial_listing_start(
                cursor, symbol=symbol, as_of=as_of, cutoff=cutoff
            )
            if as_of != report_day and valuation_from is not None
            else listing_start
        )
        sample_from = (
            max(valuation_from, valuation_listing)
            if valuation_from
            and valuation_listing is not None
            and valuation_listing == listing_start
            else None
        )
        for family, fields in FINANCIAL_FIELDS.items():
            table = f"stock.fund_{family.lower()}_quarter"
            cursor.execute(
                f"""
                SELECT * FROM {table}
                WHERE source_symbol = %s AND report_end <= %s AND listing_start = %s
                  AND COALESCE(first_observed_at, value_available_at) <= %s
                ORDER BY report_end DESC
                LIMIT %s
                """,
                (symbol, report_day, listing_start, cutoff, quarters),
            )
            columns = [column.name for column in cursor.description]
            reports[family] = []
            for row in cursor.fetchall():
                report = dict(zip(columns, row, strict=True))
                stored_clocks = report.pop("field_clocks") or {}
                issues = report.get("field_issues") or {}
                visible_issues = {}
                visible_clocks = {}
                current_report_visible = report["captured_at"] <= cutoff
                report_clock = report["value_available_at"]
                for field, column in (*fields.items(), ("pubDate", "published_date")):
                    clock = (
                        datetime.fromisoformat(stored_clocks[field])
                        if field in stored_clocks
                        else report_clock
                    )
                    issue = issues.get(field)
                    if issue == "PRIOR_RESPONSE_CONFLICT":
                        report[column] = None
                        visible_issues[field] = (
                            issue if current_report_visible else "HISTORY_UNAVAILABLE"
                        )
                    elif clock is None or clock > cutoff:
                        report[column] = None
                        visible_issues[field] = "HISTORY_UNAVAILABLE"
                    else:
                        if report[column] is not None:
                            visible_clocks[column] = clock
                        if issue and current_report_visible:
                            visible_issues[field] = issue
                report["field_issues"] = visible_issues
                report["field_availability"] = visible_clocks
                if not current_report_visible:
                    report["captured_at"] = None
                    report["value_available_at"] = None
                    report["quality"] = "PARTIAL"
                reports[family].append(report)

        visible_values = ", ".join(
            f"CASE WHEN v.{clock} <= b.cutoff THEN v.{column} END AS {column}"
            for column, clock in zip(_VALUATION_COLUMNS, _VALUATION_CLOCKS, strict=True)
        )
        visible_clocks = ", ".join(
            f"CASE WHEN v.{clock} <= b.cutoff THEN v.{clock} END AS {clock}"
            for clock in _VALUATION_CLOCKS
        )
        cursor.execute(
            f"""
            SELECT v.trade_date, {visible_values}, {visible_clocks},
                   CASE WHEN v.captured_at <= b.cutoff THEN v.captured_at END AS captured_at,
                   CASE WHEN v.captured_at <= b.cutoff THEN v.field_issues END AS field_issues
            FROM stock.fund_valuation_day v
            CROSS JOIN (SELECT %s::timestamptz AS cutoff) b
            WHERE v.source_symbol = %s AND v.trade_date BETWEEN %s AND %s
              AND (%s::date IS NOT NULL)
              AND (v.captured_at <= b.cutoff OR LEAST({", ".join(_VALUATION_CLOCKS)}) <= b.cutoff)
            ORDER BY trade_date
            """,
            (cutoff, symbol, sample_from, as_of, valuation_listing),
        )
        columns = [column.name for column in cursor.description]
        series = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        selected_periods = [
            (family, report["report_end"])
            for family, items in reports.items()
            for report in items
        ]
        families, periods = (
            tuple(map(list, zip(*selected_periods, strict=True)))
            if selected_periods
            else ([], [])
        )
        cursor.execute(
            """
            SELECT f.* FROM stock.fund_change_fact f
            JOIN unnest(%s::text[], %s::date[]) AS k(family, report_end)
                USING (family, report_end)
            WHERE f.source_symbol = %s AND f.listing_start = %s AND f.available_at <= %s
            ORDER BY f.report_end DESC, f.family, f.metric_code, f.comparison_kind
            """,
            (families, periods, symbol, listing_start, cutoff),
        )
        columns = [column.name for column in cursor.description]
        changes = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    current = series[-1] if series and series[-1]["trade_date"] == as_of else {}
    return {
        "source_symbol": symbol,
        "as_of": as_of if valuation_from is not None else None,
        **({"research_date": research_date} if research_date is not None else {}),
        "view": view,
        "cutoff": cutoff,
        "quality": ("NON_PIT" if not historical else "AVAILABLE_BY_CUTOFF")
        if series or any(reports.values())
        else "NOT_COMPUTED",
        "reports": reports,
        "listing_start": listing_start,
        "identity_status": "OBSERVED" if listing_start else "UNKNOWN",
        "valuation_listing_start": valuation_listing
        if valuation_from is not None
        else None,
        "changes": changes,
        "historical_limitation": (
            "当前有效值按字段实际可得时钟筛选，已替换且未留存的历史值不可还原"
        ),
        "field_contracts": {
            family: {
                column: {
                    "source_field": field,
                    "unit": unit,
                    "reason": reason,
                }
                for field, column in fields.items()
                for unit, reason in (quarter_field_contract(field),)
            }
            for family, fields in FINANCIAL_FIELDS.items()
        },
        "valuation": {
            "from": valuation_from,
            "sample_from": sample_from,
            "series": series,
            "current": current or None,
            "ranks": {
                column: asdict(
                    valuation_rank(
                        current.get(column),
                        (
                            (row["trade_date"], row[column])
                            for row in series
                            if listing_start is not None
                        ),
                        as_of=as_of,
                    )
                )
                for column in _VALUATION_COLUMNS
            },
        },
    }


def persist_raw_valuations(
    cursor: Any, records: Sequence["BaoStockPriceWindowRecord"]
) -> None:
    """同一来源批提交估值；已存价格和复权坐标独立处理。"""
    rows = [
        (
            record.source_symbol,
            record.session_date,
            *(valuation.values[field] for field in VALUATION_FIELDS),
            *(
                valuation.field_clocks.get(field)
                if valuation.issues.get(field) not in {"MISSING_FIELD", "BAD_VALUE"}
                else None
                for field in VALUATION_FIELDS
            ),
            valuation.captured_at,
            dumps(dict(valuation.issues)) if valuation.issues else None,
        )
        for record in records
        if record.raw_observation is not None
        and (valuation := record.valuation) is not None
    ]
    if not rows:
        return
    newer = {
        clock: (
            f"EXCLUDED.{clock} IS NOT NULL AND (current_value.{clock} IS NULL OR "
            f"(EXCLUDED.{clock} >= current_value.captured_at "
            f"AND EXCLUDED.{clock} > current_value.{clock} AND "
            f"ROW(EXCLUDED.{column}, EXCLUDED.field_issues ->> '{field}') IS DISTINCT FROM "
            f"ROW(current_value.{column}, current_value.field_issues ->> '{field}')))"
        )
        for field, column, clock in zip(
            VALUATION_FIELDS, _VALUATION_COLUMNS, _VALUATION_CLOCKS, strict=True
        )
    }
    assignments = ",\n".join(
        f"{column} = CASE WHEN {newer[clock]} THEN EXCLUDED.{column} ELSE current_value.{column} END"
        for value, clock in zip(_VALUATION_COLUMNS, _VALUATION_CLOCKS, strict=True)
        for column in (value, clock)
    )
    issues = ",\n".join(
        f"""('{field}', CASE
                WHEN ({newer[clock]}) OR (current_value.{clock} IS NULL AND EXCLUDED.captured_at > current_value.captured_at)
                    THEN EXCLUDED.field_issues ->> '{field}'
                ELSE current_value.field_issues ->> '{field}' END)"""
        for field, clock in zip(VALUATION_FIELDS, _VALUATION_CLOCKS, strict=True)
    )
    cursor.executemany(
        f"""
        INSERT INTO stock.fund_valuation_day AS current_value
            (source_symbol, trade_date, pe_ttm, pb_mrq, ps_ttm, pcf_ncf_ttm,
             {", ".join(_VALUATION_CLOCKS)},
             captured_at, field_issues)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (source_symbol, trade_date) DO UPDATE SET
            {assignments},
            captured_at = GREATEST(EXCLUDED.captured_at, current_value.captured_at),
            field_issues = NULLIF((
                SELECT jsonb_object_agg(field.key, field.reason)
                FROM (VALUES {issues}) AS field(key, reason)
                WHERE field.reason IS NOT NULL
            ), '{{}}'::jsonb)
        WHERE EXCLUDED.captured_at > current_value.captured_at
           OR {" OR ".join(f"({condition})" for condition in newer.values())}
        """,
        rows,
    )
    cursor.execute(
        """
        DELETE FROM stock.fund_valuation_retry retry
        USING unnest(%s::text[], %s::date[]) AS key(source_symbol, trade_date)
        WHERE retry.source_symbol = key.source_symbol AND retry.trade_date = key.trade_date
          AND EXISTS (
              SELECT 1 FROM stock.fund_valuation_day v
              WHERE v.source_symbol = key.source_symbol AND v.trade_date = key.trade_date
                AND NOT EXISTS (
                    SELECT 1 FROM jsonb_each_text(COALESCE(v.field_issues, '{}'::jsonb)) issue
                    WHERE issue.value IN ('MISSING_FIELD', 'BAD_VALUE')
                )
          )
        """,
        ([row[0] for row in rows], [row[1] for row in rows]),
    )
    cursor.execute(
        f"""
        INSERT INTO stock.fund_valuation_retry AS retry
            (source_symbol, trade_date, attempted_at, last_result)
        SELECT v.source_symbol, v.trade_date, v.captured_at, 'PARTIAL_FIELDS'
        FROM stock.fund_valuation_day v
        JOIN (SELECT DISTINCT * FROM unnest(%s::text[], %s::date[])) AS key(source_symbol, trade_date)
          USING (source_symbol, trade_date)
        WHERE {_VALUATION_GAP}
        ON CONFLICT (source_symbol, trade_date) DO UPDATE SET
            attempted_at = EXCLUDED.attempted_at, last_result = EXCLUDED.last_result
        WHERE EXCLUDED.attempted_at > retry.attempted_at
           OR (EXCLUDED.attempted_at = retry.attempted_at
               AND EXCLUDED.last_result IS DISTINCT FROM retry.last_result)
        """,
        ([row[0] for row in rows], [row[1] for row in rows]),
    )


def read_missing_valuation_keys(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date,
    limit: int,
    due_only: bool = True,
) -> list[tuple[date, str]]:
    """只计划已有合法 RAW3 实际 Bar、估值响应或字段仍有缺口的证券日。"""
    if not sessions:
        return []
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT raw.session_date, raw.source_symbol
            FROM stock.source_raw_daily raw
            JOIN stock.source_captures capture ON capture.capture_id = raw.raw_source_capture_id
            LEFT JOIN stock.fund_valuation_retry retry
              ON retry.trade_date = raw.session_date AND retry.source_symbol = raw.source_symbol
            LEFT JOIN stock.fund_valuation_day v
              ON v.trade_date = raw.session_date AND v.source_symbol = raw.source_symbol
            WHERE raw.session_date = ANY(%s::date[]) AND {_VALUATION_RAW_SCOPE}
              AND ({_VALUATION_GAP})
              AND (NOT %s OR retry.attempted_at IS NULL
                   OR retry.attempted_at < CURRENT_TIMESTAMP - INTERVAL '1 day')
            ORDER BY retry.attempted_at NULLS FIRST, raw.session_date, raw.source_symbol
            LIMIT %s
            """,
            (list(sessions), cutoff, cutoff, due_only, limit),
        )
        return cursor.fetchall()
