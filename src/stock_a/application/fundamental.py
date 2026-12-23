"""季频财务计划与现役来源护栏内的批量生产。"""

from calendar import monthrange
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from heapq import nsmallest
from typing import Any

from stock_a.sources.baostock.client import (
    BaoStockQuarterResponse,
    _run_with_baostock_guard,
    query_financial_quarter,
)
from stock_a.sources.baostock.financial import FINANCIAL_FAMILIES, parse_financial_row
from stock_a.sources.local_cache import (
    _atomic_write_json_gz,
    _read_json_gz,
    baostock_quarter_cache_path,
)
from stock_a.storage.postgres.fundamental import (
    FundChangeScope,
    due_quarter_checks,
    persist_raw_valuations,
    read_missing_valuation_keys,
    save_quarter_check,
    verify_fund_change_keys,
)
from stock_a.storage.postgres.source_raw import _transaction
from stock_a.storage.postgres.baostock_universe import read_baostock_stock_basic_scope


def refresh_missing_valuations(
    config: Mapping[str, Any], *, session: date, cutoff: date
) -> dict[str, Any]:
    """复用 RAW3 响应校验，只落估值，已有行情保持原来源和坐标。"""
    from stock_a.application.baostock_daily_jobs import (
        _response_time,
        fetch_baostock_price_window,
    )
    from stock_a.sources.baostock.evidence import _UNITS

    policy = config.get("fundamental_source")
    if (
        not isinstance(policy, Mapping)
        or policy.get("valuation_network_authorized") is not True
    ):
        return {"status": "NOT_COMPUTED", "reason": "VALUATION_SOURCE_NOT_AUTHORIZED"}
    if session > cutoff:
        raise ValueError("估值补缺会话超过任务截止")
    budget = config["source_policy"]["baostock_primary"]["request_budget"]
    max_calls = int(budget["max_api_calls_per_batch"])
    keys = read_missing_valuation_keys(
        config, sessions=(session,), cutoff=cutoff, limit=max_calls
    )
    if not keys:
        return {"status": "NO_CHANGE", "verified_rows": 0}
    symbols = tuple(symbol for _, symbol in keys)
    result = fetch_baostock_price_window(
        symbols,
        (session,),
        cutoff=cutoff,
        units=_UNITS,
        max_api_calls_per_batch=max_calls,
        max_login_batches=1,
        query_timeout_seconds=float(budget["query_timeout_seconds"]),
        max_history_session_count=1,
        max_retry_attempts=0,
        retry_backoff_seconds=0,
        coordinates=("RAW_UNADJUSTED",),
        config=config,
        enforce_quota=True,
        bypass_cache=True,
    )
    records = [
        record
        for record in result["records"]
        if record.valuation is not None and record.raw_observation is not None
    ]
    expected = {
        (record.source_symbol, record.valuation.captured_at) for record in records
    }
    found_symbols = {symbol for symbol, _ in expected}
    raw_symbols = {
        record.source_symbol
        for record in result["records"]
        if record.raw_observation is not None
    }
    attempted = result["request_attempts"].get("RAW_UNADJUSTED", {})
    retries = [
        (
            symbol,
            session,
            _response_time(started),
            "NO_VALUATION_FIELDS" if symbol in raw_symbols else "NO_VALID_RESPONSE",
        )
        for symbol in symbols
        if symbol not in found_symbols
        and (started := attempted.get(symbol, {}).get("request_started_at")) is not None
    ]
    with _transaction(config, write=True) as (_, cursor, _):
        persist_raw_valuations(cursor, records)
        if retries:
            cursor.executemany(
                """
                INSERT INTO stock.fund_valuation_retry AS prior
                    (source_symbol, trade_date, attempted_at, last_result)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (source_symbol, trade_date) DO UPDATE
                    SET attempted_at = EXCLUDED.attempted_at, last_result = EXCLUDED.last_result
                WHERE EXCLUDED.attempted_at > prior.attempted_at
                """,
                retries,
            )
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT source_symbol, captured_at FROM stock.fund_valuation_day
            WHERE trade_date = %s AND source_symbol = ANY(%s::text[])
            """,
            (session, list(symbols)),
        )
        actual = dict(cursor.fetchall())
        if any(
            symbol not in actual or actual[symbol] < captured_at
            for symbol, captured_at in expected
        ):
            raise RuntimeError("估值补缺的独立读回与本批实际响应键不一致")
        cursor.execute(
            """
            SELECT source_symbol, trade_date, attempted_at, last_result
            FROM stock.fund_valuation_retry
            WHERE trade_date = %s AND source_symbol = ANY(%s::text[])
            """,
            (session, [row[0] for row in retries]),
        )
        if set(cursor.fetchall()) != set(retries):
            raise RuntimeError("估值补缺的独立读回与本次真实重试键不一致")
    pending = read_missing_valuation_keys(
        config, sessions=(session,), cutoff=cutoff, limit=1, due_only=False
    )
    return {
        "status": "PARTIAL" if pending else "COMPLETED",
        "verified_rows": len(expected),
    }


def _configured_quarter_scope(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> tuple[list["ListingPeriod"], date] | str:
    policy = config.get("fundamental_source")
    if not isinstance(policy, Mapping) or policy.get("network_authorized") is not True:
        return "SOURCE_NOT_AUTHORIZED"
    first_report = policy.get("first_report_end")
    if not isinstance(first_report, str):
        raise ValueError("获准采集财务时必须配置首次报告期起点")
    if target_session > cutoff:
        raise ValueError("财务来源目标日超过任务截止日期")
    if stock_basic_capture_id is None:
        return "STOCK_BASIC_SCOPE_UNAVAILABLE"
    scope = read_baostock_stock_basic_scope(
        config, source_capture_id=stock_basic_capture_id, cutoff=cutoff
    )
    listings = [
        ListingPeriod(row["source_symbol"], row["ipo_date"], row["out_date"])
        for row in scope
        if row["security_type"] == "STOCK"
        and row["field_quality"] == "OBSERVED"
        and row["ipo_date"] is not None
    ]
    if not listings:
        return "LISTING_PERIODS_UNAVAILABLE"
    return listings, date.fromisoformat(first_report)


def count_configured_due_quarters(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> int | None:
    """日更仅只读核对同一实际上市段、报告期及财务族待查集合。"""
    scope = _configured_quarter_scope(
        config,
        target_session=target_session,
        cutoff=cutoff,
        stock_basic_capture_id=stock_basic_capture_id,
    )
    if isinstance(scope, str):
        return None
    listings, first_report_end = scope
    candidates = quarter_candidates(
        listings, as_of=target_session, first_report_end=first_report_end
    )
    due = _read_due_quarters(config, candidates, clock=datetime.now(timezone.utc))
    return sum(map(len, due.values()))


def refresh_configured_quarters(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> dict[str, Any]:
    """由现役初始化和日更协调器调用；来源授权单独判断。"""
    scope = _configured_quarter_scope(
        config,
        target_session=target_session,
        cutoff=cutoff,
        stock_basic_capture_id=stock_basic_capture_id,
    )
    if isinstance(scope, str):
        return {"status": "NOT_COMPUTED", "reason": scope}
    listings, first_report_end = scope
    policy = config["fundamental_source"]
    budget = config["source_policy"]["baostock_primary"]["request_budget"]
    return refresh_due_quarters(
        config,
        listings=listings,
        as_of=target_session,
        first_report_end=first_report_end,
        request_limit=int(budget["max_api_calls_per_batch"]),
        timeout_seconds=float(budget["query_timeout_seconds"]),
        active_check_days=int(policy["active_check_days"]),
        regular_check_days=int(policy["regular_check_days"]),
        authorized=True,
    )


@dataclass(frozen=True)
class ListingPeriod:
    symbol: str
    start: date
    end: date | None = None


def quarter_candidates(
    listings: Sequence[ListingPeriod], *, as_of: date, first_report_end: date
) -> list[tuple[str, date, date]]:
    """列出真实上市段内的已结束季度，并优先处理近期与上年同期。"""
    if first_report_end > as_of:
        return []
    ends = []
    for year in range(as_of.year, first_report_end.year - 1, -1):
        for month in (12, 9, 6, 3):
            end = date(year, month, monthrange(year, month)[1])
            if first_report_end <= end <= as_of:
                ends.append(end)
    if len(ends) > 4:
        ends.insert(1, ends.pop(4))
    candidates = {}
    for end in ends:
        for listing in listings:
            if listing.start <= end and (listing.end is None or end < listing.end):
                candidates.setdefault((listing.symbol, end), set()).add(listing.start)
    return [
        (symbol, next(iter(starts)), end)
        for (symbol, end), starts in candidates.items()
        if len(starts) == 1
    ]


def _read_due_quarters(
    config: Mapping[str, Any],
    candidates: Sequence[tuple[str, date, date]],
    *,
    clock: datetime,
) -> dict[str, dict[tuple[str, date, date], datetime | None]]:
    with _transaction(config, write=False) as (_, cursor, _):
        return {
            family: due_quarter_checks(
                cursor, family=family, candidates=candidates, as_of=clock
            )
            for family in FINANCIAL_FAMILIES
        }


def refresh_due_quarters(
    config: Mapping[str, Any],
    *,
    listings: Sequence[ListingPeriod],
    as_of: date,
    first_report_end: date,
    request_limit: int,
    timeout_seconds: float,
    active_check_days: int,
    regular_check_days: int,
    authorized: bool,
) -> dict[str, Any]:
    """使用调用方的已授权来源范围及总预算生产到期财务事实。"""
    if not authorized:
        return {"status": "NOT_COMPUTED", "reason": "SOURCE_NOT_AUTHORIZED"}
    if min(request_limit, active_check_days, regular_check_days) < 1:
        raise ValueError("财务请求额度和检查间隔必须为正")
    candidates = quarter_candidates(
        listings, as_of=as_of, first_report_end=first_report_end
    )
    clock = datetime.now(timezone.utc)
    due_by_family = _read_due_quarters(config, candidates, clock=clock)
    pending_count = sum(map(len, due_by_family.values()))
    if not pending_count:
        return {"status": "NO_CHANGE", "pending": 0}
    latest_period = max(item[2] for item in candidates)
    priority_periods = {latest_period}
    if latest_period.year > 1:
        priority_periods.add(latest_period.replace(year=latest_period.year - 1))
    unchecked = datetime.min.replace(tzinfo=timezone.utc)

    def due_items():
        return (
            (symbol, listing_start, report_end, family)
            for symbol, listing_start, report_end in candidates
            for family, due in due_by_family.items()
            if (symbol, listing_start, report_end) in due
        )

    def prior_check(item: tuple[str, date, date, str]) -> datetime:
        symbol, listing_start, report_end, family = item
        return due_by_family[family][symbol, listing_start, report_end] or unchecked

    # 用现有检查记录区分披露优先和最久未检查，两队共享同一网络预算。
    fast = nsmallest(
        request_limit * 2,
        due_items(),
        key=lambda item: (item[2] not in priority_periods, prior_check(item)),
    )
    old = nsmallest(
        request_limit * 2,
        due_items(),
        key=lambda item: (
            item[2] in priority_periods,
            prior_check(item),
            item[2],
            item[0],
            item[3],
        ),
    )
    if (
        request_limit == 1
        and fast[0][2] in priority_periods
        and old[0][2] not in priority_periods
    ):
        # 只有一格时按真实最近已完成检查轮换，重启和跨日不重置优先级。
        symbols, starts, ends = map(list, zip(*candidates, strict=True))
        with _transaction(config, write=False) as (_, cursor, _):
            cursor.execute(
                """
                SELECT checked.report_end
                FROM stock.fund_quarter_check checked
                JOIN unnest(%s::text[], %s::date[], %s::date[])
                    AS wanted(source_symbol, listing_start, report_end)
                    USING (source_symbol, listing_start, report_end)
                WHERE checked.checked_at <= %s
                ORDER BY checked.checked_at DESC, checked.report_end DESC
                LIMIT 1
                """,
                (symbols, starts, ends, clock),
            )
            last_checked = cursor.fetchone()
        if last_checked is not None and last_checked[0] in priority_periods:
            fast, old = old, fast
    shortlist = list(
        dict.fromkeys(item for pair in zip(fast, old, strict=True) for item in pair)
    )[: request_limit * 2]
    cached = {}
    requests = []
    for item in shortlist:
        symbol, listing_start, report_end, family = item
        path = baostock_quarter_cache_path(
            config,
            symbol=symbol,
            family=family,
            listing_start=listing_start,
            report_end=report_end,
        )
        payload = _read_json_gz(path) if path is not None else None
        if payload and payload.get("api") == FINANCIAL_FAMILIES[family][0]:
            try:
                captured = datetime.fromisoformat(payload["captured_at"])
                fields, values = payload["fields"], payload["row"]
                if (
                    captured.utcoffset() is not None
                    and max(clock - timedelta(days=1), prior_check(item))
                    < captured
                    <= clock
                    and isinstance(fields, list)
                    and isinstance(values, list)
                    and all(isinstance(value, str) for value in [*fields, *values])
                    and len(fields) == len(values) == len(set(fields))
                ):
                    observation = parse_financial_row(
                        dict(zip(fields, values, strict=True)),
                        family=family,
                        source_symbol=symbol,
                        report_end=report_end,
                        captured_at=captured,
                    )
                    cached[item] = BaoStockQuarterResponse(
                        "FOUND", captured, observation
                    )
                    continue
            except (ValueError, TypeError, KeyError):
                pass
        if len(requests) < request_limit:
            requests.append(item)
    selected = cached.keys() | set(requests)
    planned = [item for item in shortlist if item in selected]

    def collect(request_sdk_call: Callable[..., Any] | None) -> dict[str, Any]:
        counts = {"FOUND": 0, "EMPTY": 0, "FAILED": 0}
        network_failures = 0
        expected_checks = set()
        expected_changes: dict[FundChangeScope, set[str]] = {}
        for item in planned:
            symbol, listing_start, report_end, family = item
            response = cached.get(item)
            if response is None:
                if request_sdk_call is None:
                    raise RuntimeError("季频来源护栏缺失")
                response = query_financial_quarter(
                    family=family,
                    source_symbol=symbol,
                    report_end=report_end,
                    timeout_seconds=timeout_seconds,
                    request_sdk_call=request_sdk_call,
                )
                if response.status == "FOUND":
                    path = baostock_quarter_cache_path(
                        config,
                        symbol=symbol,
                        family=family,
                        listing_start=listing_start,
                        report_end=report_end,
                        for_write=True,
                    )
                    if path is not None:
                        _atomic_write_json_gz(
                            path,
                            {
                                "api": FINANCIAL_FAMILIES[family][0],
                                "captured_at": response.captured_at.isoformat(),
                                "fields": response.fields,
                                "row": response.raw_values,
                            },
                        )
                elif response.status == "FAILED":
                    network_failures += 1
            recoverable_gap = response.observation is not None and any(
                issue in {"MISSING_FIELD", "BAD_VALUE"}
                for issue in response.observation.field_issues.values()
            )
            if response.status == "FAILED":
                check_days = 1
            elif report_end == latest_period or recoverable_gap:
                check_days = active_check_days
            else:
                check_days = regular_check_days
            if request_sdk_call is not None:
                request_sdk_call._verify_lock_alive()
            with _transaction(config, write=True) as (_, cursor, _):
                expected_changes.update(
                    save_quarter_check(
                        cursor,
                        symbol=symbol,
                        listing_start=listing_start,
                        report_end=report_end,
                        family=family,
                        response=response,
                        next_check_at=response.captured_at + timedelta(days=check_days),
                    )
                )
            expected_checks.add((*item, response.captured_at, response.status))
            counts[response.status] += 1
        symbols, starts, ends, families = map(list, zip(*planned, strict=True))
        with _transaction(config, write=False) as (_, cursor, _):
            cursor.execute(
                """
                SELECT c.source_symbol, c.listing_start, c.report_end, c.family,
                       c.checked_at, c.last_result
                FROM stock.fund_quarter_check c
                JOIN unnest(%s::text[], %s::date[], %s::date[], %s::text[])
                     AS k(source_symbol, listing_start, report_end, family)
                  USING (source_symbol, listing_start, report_end, family)
                """,
                (symbols, starts, ends, families),
            )
            if set(cursor.fetchall()) != expected_checks:
                raise RuntimeError("季频财务检查的独立读回与本批实际检查键不一致")
            verified_changes = verify_fund_change_keys(
                cursor, expected=expected_changes
            )
        remaining = pending_count - len(planned)
        return {
            "status": "PARTIAL" if remaining or counts["FAILED"] else "COMPLETED",
            "counts": counts,
            "pending": remaining,
            "failed_calls": network_failures,
            "planned_network_keys": len(requests),
            "cache_hits": len(cached),
            "verified_checks": len(expected_checks),
            "verified_changes": verified_changes,
            "change_scopes": len(expected_changes),
        }

    if not requests:
        return collect(None)
    return _run_with_baostock_guard(
        config=config,
        planned_calls=len(requests),
        api_name="query_financial_quarter",
        injected_transport=False,
        enforce_quota=True,
        action=collect,
    )
