"""共享基本面事实的 PostgreSQL 读写。"""

from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import date, datetime, time, timedelta, timezone
from json import dumps
from typing import TYPE_CHECKING, Any

from stock_a.research.fundamental import compare_reports, valuation_rank
from stock_a.sources.baostock.financial import FINANCIAL_FAMILIES, VALUATION_FIELDS

from .source_raw import _transaction

if TYPE_CHECKING:
    from stock_a.application.baostock_daily_jobs import BaoStockPriceWindowRecord
    from stock_a.sources.baostock.client import BaoStockQuarterResponse


_VALUATION_COLUMNS = ("pe_ttm", "pb_mrq", "ps_ttm", "pcf_ncf_ttm")
_VALUATION_RAW_SCOPE = """
    raw.session_date <= %s AND capture.range_end_session <= %s
    AND capture.provider = 'BAOSTOCK'
    AND raw.bar_status = 'TARGET_PRESENT' AND raw.raw_response_source_code IS NOT NULL
"""
_CHINA_TIME = timezone(timedelta(hours=8))
FundChangeScope = tuple[str, date, date, str, str]
_QUARTER_COLUMNS = {
    "PROFIT": (
        "roe_avg",
        "np_margin",
        "gp_margin",
        "net_profit",
        "eps_ttm",
        "main_revenue",
        "total_shares",
        "liquid_shares",
    ),
    "OPERATION": (
        "receivable_turnover",
        "receivable_days",
        "inventory_turnover",
        "inventory_days",
        "current_asset_turnover",
        "asset_turnover",
    ),
    "GROWTH": (
        "yoy_equity",
        "yoy_assets",
        "yoy_ni",
        "yoy_eps_basic",
        "yoy_pni",
        "yoy_net_profit",
    ),
    "BALANCE": (
        "current_ratio",
        "quick_ratio",
        "cash_ratio",
        "yoy_liabilities",
        "liability_to_asset",
        "asset_to_equity",
    ),
    "CASHFLOW": (
        "current_asset_to_asset",
        "noncurrent_asset_to_asset",
        "tangible_asset",
        "ebit_to_interest",
        "cfo_to_revenue",
        "cfo_to_profit",
        "cfo_to_gross_revenue",
    ),
    "DUPONT": (
        "dupont_roe",
        "asset_to_equity",
        "asset_turnover",
        "parent_ni_to_ni",
        "ni_to_revenue",
        "tax_burden",
        "interest_burden",
        "ebit_to_revenue",
    ),
}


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
                   COUNT(v.pcf_ncf_ttm), COUNT(retry.source_symbol)
            FROM stock.source_raw_daily AS raw
            JOIN stock.source_captures capture ON capture.capture_id = raw.raw_source_capture_id
            LEFT JOIN stock.fund_valuation_day AS v
              ON v.source_symbol = raw.source_symbol AND v.trade_date = raw.session_date
            LEFT JOIN stock.fund_valuation_retry AS retry
              ON retry.source_symbol = raw.source_symbol AND retry.trade_date = raw.session_date
             AND v.source_symbol IS NULL
            WHERE raw.session_date = %s AND {_VALUATION_RAW_SCOPE}
            """,
            (session, cutoff, cutoff),
        )
        raw_count, response_count, *field_counts, pending_retries = cursor.fetchone()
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
    _, source_fields = FINANCIAL_FAMILIES[family]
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
            f"SELECT 1 FROM {table} WHERE source_symbol = %s AND listing_start = %s AND report_end = %s",
            key,
        )
        had_report = cursor.fetchone() is not None
        columns = ("published_date", "field_issues", "quality", *metrics)
        assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns)
        old_values = ", ".join(f"previous.{column}" for column in columns)
        new_values = ", ".join(f"EXCLUDED.{column}" for column in columns)
        metric_parameters = ", ".join("%s" for _ in metrics)
        native_values = tuple(
            observation.native_values[source_field]
            for _, source_field in zip(metrics, source_fields, strict=True)
        )
        cursor.execute(
            f"""
            INSERT INTO {table} AS previous
                (source_symbol, listing_start, report_end, captured_at,
                 value_available_at, {", ".join(columns)})
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, {metric_parameters})
            ON CONFLICT (source_symbol, listing_start, report_end) DO UPDATE SET
                captured_at = EXCLUDED.captured_at,
                value_available_at = EXCLUDED.value_available_at,
                {assignments}
            WHERE EXCLUDED.captured_at > previous.captured_at
              AND ROW({old_values}) IS DISTINCT FROM ROW({new_values})
            RETURNING report_end
            """,
            (
                *key,
                response.captured_at,
                response.captured_at,
                observation.published_date,
                dumps(observation.field_issues) if observation.field_issues else None,
                "PARTIAL" if observation.field_issues else "NON_PIT",
                *native_values,
            ),
        )
        if cursor.fetchone() is not None:
            cursor.execute(
                """
                DELETE FROM stock.fund_change_fact
                WHERE source_symbol = %s AND listing_start = %s AND report_end = %s
                  AND family = %s AND comparison_kind IN ('REPORT', 'SOURCE_YOY')
                """,
                (*key, family),
            )
            changes = [
                (
                    "REPORT",
                    "REPORT",
                    "REVISED" if had_report else "DISCLOSED",
                    None,
                    "NON_PIT",
                    None,
                )
            ]
            changes.extend(
                (
                    metric,
                    "SOURCE_YOY",
                    "SOURCE_REPORTED_YOY",
                    value,
                    "NATIVE_UNIT_UNVERIFIED",
                    "供应方原生同比值，单位、基期和会计口径需独立核证",
                )
                for metric, value in zip(metrics, native_values, strict=True)
                if metric.startswith("yoy_") and value is not None
            )
            cursor.executemany(
                """
                INSERT INTO stock.fund_change_fact
                    (source_symbol, listing_start, report_end, family, available_at,
                     metric_code, comparison_kind, change_kind, current_value, quality, reason)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [(*key, family, response.captured_at, *change) for change in changes],
            )
            change_keys.update(
                {
                    (*key, family, comparison): {
                        metric for metric, kind, *_ in changes if kind == comparison
                    }
                    for comparison in ("REPORT", "SOURCE_YOY")
                }
            )
            yoy_keys = _refresh_same_quarter_changes(
                cursor,
                symbol=symbol,
                listing_start=listing_start,
                report_end=report_end,
                family=family,
            )
            change_keys.update(yoy_keys)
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


def _refresh_same_quarter_changes(
    cursor: Any, *, symbol: str, listing_start: date, report_end: date, family: str
) -> dict[FundChangeScope, set[str]]:
    """同上市段、同接口同字段比较，修订同时替换下一年引用该基期的结果。"""
    metrics = tuple(
        metric for metric in _QUARTER_COLUMNS[family] if not metric.startswith("yoy_")
    )
    if not metrics:
        return {}
    next_report_end = report_end.replace(year=report_end.year + 1)
    affected = [report_end, next_report_end]
    expected: dict[FundChangeScope, set[str]] = {
        (symbol, listing_start, day, family, "YOY"): set() for day in affected
    }
    cursor.execute(
        """
        DELETE FROM stock.fund_change_fact
        WHERE source_symbol = %s AND listing_start = %s AND family = %s
          AND report_end = ANY(%s::date[]) AND comparison_kind = 'YOY'
        """,
        (symbol, listing_start, family, affected),
    )
    current_values = ", ".join(f"current_report.{metric}" for metric in metrics)
    prior_values = ", ".join(f"prior.{metric}" for metric in metrics)
    table = f"stock.fund_{family.lower()}_quarter"
    cursor.execute(
        f"""
        SELECT current_report.report_end, prior.report_end,
               GREATEST(current_report.value_available_at, prior.value_available_at),
               {current_values}, {prior_values}
        FROM {table} current_report
        JOIN {table} prior
          ON prior.source_symbol = current_report.source_symbol
         AND prior.listing_start = current_report.listing_start
         AND prior.report_end = (current_report.report_end - INTERVAL '1 year')::date
        WHERE current_report.source_symbol = %s AND current_report.listing_start = %s
          AND current_report.report_end = ANY(%s::date[])
        """,
        (symbol, listing_start, affected),
    )
    changes = []
    for current_end, prior_end, available_at, *values in cursor.fetchall():
        for metric, current, previous in zip(
            metrics, values[: len(metrics)], values[len(metrics) :], strict=True
        ):
            comparison = compare_reports(
                current, previous, profit=metric == "net_profit"
            )
            if comparison.difference is None:
                continue
            expected[symbol, listing_start, current_end, family, "YOY"].add(metric)
            changes.append(
                (
                    symbol,
                    listing_start,
                    current_end,
                    family,
                    metric,
                    comparison.profit_transition or "SAME_SOURCE_DELTA",
                    available_at,
                    prior_end,
                    previous,
                    current,
                    comparison.difference,
                    comparison.relative_change
                    if metric in {"net_profit", "main_revenue"}
                    else None,
                )
            )
    if changes:
        cursor.executemany(
            """
            INSERT INTO stock.fund_change_fact
                (source_symbol, listing_start, report_end, family, metric_code,
                 change_kind, available_at, prior_report_end, prior_value,
                 current_value, delta_value, native_relative_change, comparison_kind, delta_unit, quality, reason)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'YOY',
                    'SOURCE_NATIVE', 'NATIVE_UNIT_UNVERIFIED',
                    '只比较同上市段、同接口同字段同期原生值；会计口径及单位待核证')
            """,
            changes,
        )
    return expected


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
    return len(actual)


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
    valuation_from: date,
    view: str,
) -> dict[str, Any]:
    """读取一个来源代码的财务、估值序列及各项实际分位。"""
    historical = view == "AS_KNOWN"
    cutoff = (
        datetime.combine(as_of, time(15), tzinfo=_CHINA_TIME)
        if historical
        else datetime.now(timezone.utc)
    )
    reports = {}
    with _transaction(config, write=False) as (_, cursor, _):
        listing_start = read_financial_listing_start(
            cursor, symbol=symbol, as_of=as_of, cutoff=cutoff
        )
        sample_from = max(valuation_from, listing_start) if listing_start else as_of
        for family in FINANCIAL_FAMILIES:
            table = f"stock.fund_{family.lower()}_quarter"
            cursor.execute(
                f"""
                SELECT * FROM {table}
                WHERE source_symbol = %s AND report_end <= %s AND captured_at <= %s
                  AND (NOT %s OR value_available_at <= %s)
                  AND listing_start = %s
                ORDER BY report_end DESC, listing_start DESC
                LIMIT %s
                """,
                (
                    symbol,
                    as_of,
                    cutoff,
                    historical,
                    cutoff,
                    listing_start,
                    quarters,
                ),
            )
            columns = [column.name for column in cursor.description]
            reports[family] = [
                dict(zip(columns, row, strict=True)) for row in cursor.fetchall()
            ]

        cursor.execute(
            """
            SELECT trade_date, pe_ttm, pb_mrq, ps_ttm, pcf_ncf_ttm,
                   captured_at, field_issues
            FROM stock.fund_valuation_day
            WHERE source_symbol = %s AND trade_date BETWEEN %s AND %s
              AND captured_at <= %s
            ORDER BY trade_date
            """,
            (symbol, sample_from, as_of, cutoff),
        )
        columns = [column.name for column in cursor.description]
        series = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT * FROM stock.fund_change_fact
            WHERE source_symbol = %s AND report_end <= %s AND available_at <= %s
              AND listing_start = %s
            ORDER BY available_at DESC, report_end DESC, family, metric_code, comparison_kind LIMIT %s
            """,
            (symbol, as_of, cutoff, listing_start, quarters * 6),
        )
        columns = [column.name for column in cursor.description]
        changes = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    current = series[-1] if series and series[-1]["trade_date"] == as_of else {}
    return {
        "source_symbol": symbol,
        "as_of": as_of,
        "view": view,
        "cutoff": cutoff,
        "quality": ("NON_PIT" if not historical else "AVAILABLE_BY_CUTOFF")
        if series or any(reports.values())
        else "NOT_COMPUTED",
        "reports": reports,
        "listing_start": listing_start,
        "identity_status": "OBSERVED" if listing_start else "UNKNOWN",
        "changes": changes,
        "valuation": {
            "from": valuation_from,
            "sample_from": sample_from if listing_start else None,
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
            valuation.captured_at,
            dumps(dict(valuation.issues)) if valuation.issues else None,
        )
        for record in records
        if record.raw_observation is not None
        and (valuation := record.valuation) is not None
    ]
    if not rows:
        return
    cursor.executemany(
        """
        INSERT INTO stock.fund_valuation_day AS current_value
            (source_symbol, trade_date, pe_ttm, pb_mrq, ps_ttm, pcf_ncf_ttm,
             captured_at, field_issues)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (source_symbol, trade_date) DO UPDATE SET
            pe_ttm = EXCLUDED.pe_ttm,
            pb_mrq = EXCLUDED.pb_mrq,
            ps_ttm = EXCLUDED.ps_ttm,
            pcf_ncf_ttm = EXCLUDED.pcf_ncf_ttm,
            captured_at = EXCLUDED.captured_at,
            field_issues = EXCLUDED.field_issues
        WHERE EXCLUDED.captured_at > current_value.captured_at
        """,
        rows,
    )
    cursor.execute(
        """
        DELETE FROM stock.fund_valuation_retry retry
        USING unnest(%s::text[], %s::date[]) AS key(source_symbol, trade_date)
        WHERE retry.source_symbol = key.source_symbol AND retry.trade_date = key.trade_date
        """,
        ([row[0] for row in rows], [row[1] for row in rows]),
    )


def read_missing_valuation_keys(
    config: Mapping[str, Any], *, sessions: Sequence[date], cutoff: date, limit: int
) -> list[tuple[date, str]]:
    """只计划已存在合法 RAW3 实际 Bar 且尚无估值响应的证券日。"""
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
            WHERE raw.session_date = ANY(%s::date[]) AND {_VALUATION_RAW_SCOPE}
              AND NOT EXISTS (
                  SELECT 1 FROM stock.fund_valuation_day v
                  WHERE v.trade_date = raw.session_date AND v.source_symbol = raw.source_symbol
              )
            ORDER BY retry.attempted_at NULLS FIRST, raw.session_date, raw.source_symbol
            LIMIT %s
            """,
            (list(sessions), cutoff, cutoff, limit),
        )
        return cursor.fetchall()
