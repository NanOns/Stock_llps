"""BaoStock 日线采集请求预算规划、会话拆段与分段响应合并（M03）。

从 application/baostock_daily_jobs.py 按真实职责迁出，保持唯一实现。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from typing import Any
from uuid import UUID

from stock_a.domain import ContractError, FieldValue
from stock_a.sources.baostock.daily import (
    BaoDailyObservation,
    BaoStockResponseContractError,
    BaoUnitContract,
    normalize_daily_row,
)
from stock_a.sources.baostock.financial import VALUATION_FIELDS, parse_native_metrics
from stock_a.sources.baostock.identity import normalize_baostock_symbol
from stock_a.storage.postgres import baostock as postgres_baostock

_FIELD_MAP = {
    "session_date": "date",
    "source_code": "code",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "preclose": "preclose",
    "volume": "volume",
    "amount": "amount",
    "turn": "turn",
    "tradestatus": "tradestatus",
    "isST": "isST",
}
_MAX_CALENDAR_DAYS_PER_RANGE = 14
_MAX_ROWS_PER_SYMBOL = 20
_MAX_QUERIES_PER_TARGET_SESSION = 10
_MAX_LOGIN_BATCHES_PER_JOB = 10000
_MAX_RAW_SOURCE_ROWS_PER_SYMBOL = 250
_CAPTURE_CLOCK_ROLE = "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE"
_FIELD_NAMES = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "turn",
    "tradestatus",
    "is_st",
)


class BaoStockDailyJobError(ValueError):
    """BaoStock手动来源作业的请求或响应合同错误。"""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class BaoStockQfqOhlc:
    """BaoStock前复权价格坐标，保持原始精度并与未复权事实隔离。"""

    open: FieldValue
    high: FieldValue
    low: FieldValue
    close: FieldValue
    preclose: FieldValue


@dataclass(frozen=True)
class BaoStockPriceWindowRecord:
    """一证券一官方会话的双坐标内存配对；缺Bar保持未知，不推断停牌。"""

    source_symbol: str
    requested_source_code: str
    source_code: str
    session_date: date
    raw_observation: BaoDailyObservation | None
    qfq_ohlc: BaoStockQfqOhlc | None
    qfq_observation: BaoDailyObservation | None
    response_fields_by_coordinate: Mapping[str, tuple[str, ...]]
    raw_captured_at: datetime | None
    qfq_captured_at: datetime | None
    coverage_status: str
    time_role: str = "NON_PIT_RETROSPECTIVE"
    valuation: BaoStockDailyValuation | None = None


@dataclass(frozen=True)
class BaoStockDailyValuation:
    captured_at: datetime
    values: Mapping[str, Decimal | None]
    issues: Mapping[str, str]
    field_clocks: Mapping[str, datetime]


def _read_raw_valuations(
    response: Mapping[str, Any],
    session_clocks: Mapping[date, datetime],
) -> dict[date, BaoStockDailyValuation]:
    """提取已通过价格窗口校验的 RAW3 响应中的独立估值。"""
    merged = response.get("valuation_rows_by_date", {})
    merged_clocks = response.get("valuation_completed_at_by_date", {})
    merged_field_clocks = response.get("valuation_field_completed_at_by_date", {})
    raw_by_date = {row["date"]: row for row in response["rows"]}
    result = {}
    for session, raw_clock in session_clocks.items():
        key = session.isoformat()
        row = merged.get(key, raw_by_date[key])
        if not any(field in row for field in VALUATION_FIELDS):
            continue
        try:
            captured_at = (
                _response_time(merged_clocks[key]) if key in merged else raw_clock
            )
            clocks = {
                field: _response_time(merged_field_clocks[key][field])
                if field in merged_field_clocks.get(key, {})
                else captured_at
                for field in VALUATION_FIELDS
                if field in row
            }
        except (BaoStockDailyJobError, KeyError):
            continue
        values, issues = parse_native_metrics(row, VALUATION_FIELDS)
        result[session] = BaoStockDailyValuation(captured_at, values, issues, clocks)
    return result


def _readback_record_matches(
    row: Mapping[str, Any],
    record: postgres_baostock.BaoStockDailyRecord,
    *,
    capture_id: UUID,
    units: BaoUnitContract,
) -> bool:
    """逐字段核对BaoStock PG读回，不用逐行摘要替代typed事实。"""
    observation = record.observation
    expected_identity = {
        "capture_id": str(capture_id),
        "source_code": observation.source_code,
        "source_symbol": record.source_symbol,
        "session_date": observation.session_date.isoformat(),
        "captured_at": record.captured_at,
        "capture_clock_role": _CAPTURE_CLOCK_ROLE,
        "adjustment_flag": record.adjustment_flag,
        "price_coordinate": record.price_coordinate,
        "unit_contract_version": units.version,
        "returned_fields": list(observation.returned_fields),
        "close_input_unit": units.close_input_unit,
        "close_to_cny": units.close_to_cny,
        "amount_input_unit": units.amount_input_unit,
        "amount_to_cny": units.amount_to_cny,
        "volume_input_unit": units.volume_input_unit,
        "volume_to_shares": units.volume_to_shares,
        "turn_input_unit": units.turn_input_unit,
    }
    if any(row.get(name) != value for name, value in expected_identity.items()):
        return False

    fields = row.get("fields")
    if not isinstance(fields, Mapping):
        return False
    for name in _FIELD_NAMES:
        expected = getattr(observation, name)
        actual = fields.get(name)
        if not isinstance(expected, FieldValue) or not isinstance(actual, FieldValue):
            return False
        expected_value = expected.value
        if name in {"tradestatus", "is_st"} and expected.quality == "OBSERVED":
            expected_value = str(expected_value)
        if (
            actual.value != expected_value
            or actual.quality != expected.quality
            or actual.reason != expected.reason
        ):
            return False
    return True


def _valid_sessions(
    target_sessions: Sequence[date],
    official_sessions: Sequence[date],
    *,
    cutoff: date,
) -> tuple[date, ...]:
    if (
        not isinstance(target_sessions, Sequence)
        or isinstance(target_sessions, (str, bytes))
        or not isinstance(official_sessions, Sequence)
        or isinstance(official_sessions, (str, bytes))
        or not target_sessions
        or type(cutoff) is not date
    ):
        raise BaoStockDailyJobError(
            "SESSION_PLAN_INVALID", "必须显式提供官方会话、目标会话和截止日"
        )
    targets = tuple(target_sessions)
    calendar = tuple(official_sessions)
    if (
        any(type(value) is not date for value in targets)
        or any(type(value) is not date for value in calendar)
        or tuple(sorted(set(calendar))) != calendar
        or tuple(sorted(set(targets))) != targets
        or any(value > cutoff for value in targets)
    ):
        raise BaoStockDailyJobError(
            "SESSION_PLAN_INVALID", "会话日期必须唯一、递增并不超过显式截止日"
        )
    if len(targets) > _MAX_ROWS_PER_SYMBOL:
        raise BaoStockDailyJobError(
            "SESSION_BUDGET_EXCEEDED", "目标会话超过BaoStock单证券响应上限"
        )
    positions = [calendar.index(value) for value in targets if value in calendar]
    if len(positions) != len(targets) or positions != list(
        range(positions[0], positions[0] + len(positions))
    ):
        raise BaoStockDailyJobError(
            "OFFICIAL_SESSION_REQUIRED", "目标日期必须是官方日历中的连续会话范围"
        )
    if (targets[-1] - targets[0]).days > _MAX_CALENDAR_DAYS_PER_RANGE:
        raise BaoStockDailyJobError(
            "SESSION_RANGE_TOO_WIDE", "BaoStock单次范围最多跨14个日历日"
        )
    return targets


def _request_budget(config: Mapping[str, Any]) -> tuple[int, int, float]:
    source_policy = config.get("source_policy")
    bao = (
        source_policy.get("baostock_supplement")
        if isinstance(source_policy, Mapping)
        else None
    )
    if not isinstance(bao, Mapping):
        raise BaoStockDailyJobError(
            "BAOSTOCK_POLICY_INVALID", "缺少BaoStock来源与请求预算配置"
        )
    budget = bao.get("request_budget")
    if not isinstance(budget, Mapping):
        raise BaoStockDailyJobError("REQUEST_BUDGET_INVALID", "缺少BaoStock请求预算")
    max_logins = budget.get("max_logins")
    max_queries = budget.get("max_queries_per_target_session")
    timeout = budget.get("query_timeout_seconds")
    if (
        type(max_logins) is not int
        or not 1 <= max_logins <= _MAX_LOGIN_BATCHES_PER_JOB
        or type(max_queries) is not int
        or not 1 <= max_queries <= _MAX_QUERIES_PER_TARGET_SESSION
        or isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not 0.2 <= float(timeout) <= 30.0
    ):
        raise BaoStockDailyJobError(
            "REQUEST_BUDGET_INVALID", "BaoStock请求预算超出有界合同"
        )
    return max_logins, max_queries, float(timeout)


def _request_budget_plan(
    *,
    requested_symbols: int,
    target_session_count: int,
    calendar_day_span: int,
    max_login_batches: int,
    max_queries_per_target_session: int,
) -> dict[str, int]:
    """按每个登录批次可用的单会话查询预算核算来源范围。"""
    request_units_per_symbol = target_session_count
    max_symbols_per_batch = max_queries_per_target_session
    requests_required = requested_symbols * request_units_per_symbol
    required_login_batches = (
        requested_symbols + max_symbols_per_batch - 1
    ) // max_symbols_per_batch
    total_request_budget = (
        max_queries_per_target_session * target_session_count * max_login_batches
    )
    over_batch_bound = (
        requested_symbols if required_login_batches > max_login_batches else 0
    )
    return {
        "requested_symbols": requested_symbols,
        "target_session_count": target_session_count,
        "calendar_day_span": calendar_day_span,
        "request_units_per_symbol": request_units_per_symbol,
        "max_login_batches": max_login_batches,
        "required_login_batches": required_login_batches,
        "max_queries_per_target_session": max_queries_per_target_session,
        "total_request_budget": total_request_budget,
        "requests_required": requests_required,
        "max_symbols_per_batch": max_symbols_per_batch,
        "symbols_over_batch_bound": over_batch_bound,
        "not_attempted_symbols": (requested_symbols if over_batch_bound else 0),
    }


def plan_baostock_capture_batches(
    target_sessions: Sequence[date],
    symbols_by_session: Mapping[str, Sequence[str]],
    *,
    max_login_batches: int,
    max_queries_per_target_session: int,
) -> dict[str, Any]:
    """按准确Raw成员的连续会话段切分有预算的BaoStock登录批次。"""
    sessions = tuple(target_sessions)
    if (
        not sessions
        or any(type(value) is not date for value in sessions)
        or tuple(sorted(set(sessions))) != sessions
        or not isinstance(symbols_by_session, Mapping)
        or type(max_login_batches) is not int
        or not 1 <= max_login_batches <= _MAX_LOGIN_BATCHES_PER_JOB
        or type(max_queries_per_target_session) is not int
        or not 1 <= max_queries_per_target_session <= _MAX_QUERIES_PER_TARGET_SESSION
    ):
        raise BaoStockDailyJobError(
            "BATCH_PLAN_INVALID", "BaoStock批次计划输入或登录预算无效"
        )

    ranges: list[tuple[date, ...]] = []
    for session in sessions:
        if not ranges or (session - ranges[-1][0]).days > _MAX_CALENDAR_DAYS_PER_RANGE:
            ranges.append((session,))
        else:
            ranges[-1] = (*ranges[-1], session)

    batches: list[dict[str, Any]] = []
    symbol_session_units = 0
    for date_range in ranges:
        presence: dict[str, set[date]] = {}
        for session in date_range:
            raw_symbols = symbols_by_session.get(session.isoformat(), ())
            if not isinstance(raw_symbols, Sequence) or isinstance(
                raw_symbols, (str, bytes)
            ):
                raise BaoStockDailyJobError(
                    "BATCH_SYMBOLS_INVALID", "BaoStock每会话来源代码池必须是序列"
                )
            if any(
                not isinstance(symbol, str)
                or normalize_baostock_symbol(symbol) != symbol
                for symbol in raw_symbols
            ):
                raise BaoStockDailyJobError(
                    "BATCH_SYMBOLS_INVALID", "BaoStock来源代码必须规范且不重复"
                )
            unique = set(raw_symbols)
            if len(unique) != len(raw_symbols):
                raise BaoStockDailyJobError(
                    "BATCH_SYMBOLS_INVALID", "BaoStock来源代码必须规范且不重复"
                )
            symbol_session_units += len(unique)
            for symbol in unique:
                presence.setdefault(symbol, set()).add(session)

        symbols_by_run: dict[tuple[date, ...], list[str]] = {}
        position_by_session = {
            session: index for index, session in enumerate(date_range)
        }
        for symbol, present_sessions in presence.items():
            ordered = sorted(present_sessions, key=position_by_session.__getitem__)
            run: list[date] = []
            previous_position: int | None = None
            for session in ordered:
                position = position_by_session[session]
                if previous_position is not None and position != previous_position + 1:
                    symbols_by_run.setdefault(tuple(run), []).append(symbol)
                    run = []
                run.append(session)
                previous_position = position
            if run:
                symbols_by_run.setdefault(tuple(run), []).append(symbol)

        for run_sessions, run_symbols in sorted(
            symbols_by_run.items(),
            key=lambda item: (item[0][0], item[0][-1]),
        ):
            ordered_symbols = tuple(sorted(run_symbols))
            for offset in range(
                0, len(ordered_symbols), max_queries_per_target_session
            ):
                batches.append(
                    {
                        "range_start": date_range[0],
                        "range_end": date_range[-1],
                        "target_sessions": run_sessions,
                        "source_symbols": ordered_symbols[
                            offset : offset + max_queries_per_target_session
                        ],
                    }
                )

    required_batches = len(batches)
    return {
        "status": (
            "READY" if required_batches <= max_login_batches else "BLOCKED_BUDGET"
        ),
        "target_session_count": len(sessions),
        "symbol_session_units": symbol_session_units,
        "required_login_batches": required_batches,
        "allowed_login_batches": max_login_batches,
        "max_queries_per_target_session": max_queries_per_target_session,
        "batch_count": required_batches,
        "batches": tuple(batches),
    }


def _response_time(value: object) -> datetime:
    if not isinstance(value, str):
        raise BaoStockDailyJobError("CAPTURE_CLOCK_INVALID", "来源响应缺少实际捕获时钟")
    try:
        captured_at = datetime.fromisoformat(value)
    except ValueError as error:
        raise BaoStockDailyJobError(
            "CAPTURE_CLOCK_INVALID", "来源捕获时钟不是有效ISO时间"
        ) from error
    if captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise BaoStockDailyJobError("CAPTURE_CLOCK_INVALID", "来源捕获时钟必须包含时区")
    return captured_at


def _cacheable_daily_response(
    symbol: str,
    response: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date,
    units: BaoUnitContract,
    adjustflag: str,
) -> bool:
    """仅缓存可通过实际日历与规范化合同的完整来源响应。"""
    fields = response.get("response_fields")
    rows = response.get("rows")
    coordinate = "RAW_UNADJUSTED" if adjustflag == "3" else "FORWARD_ADJUSTED"
    required_fields = set(_FIELD_MAP.values()) | {"adjustflag"}
    if (
        not isinstance(fields, list)
        or any(not isinstance(field, str) for field in fields)
        or len(fields) != len(set(fields))
        or not required_fields.issubset(fields)
        or not isinstance(rows, list)
        or response.get("adjustflag") != adjustflag
        or response.get("coordinate") != coordinate
    ):
        return False
    try:
        _response_time(response.get("request_completed_at"))
    except BaoStockDailyJobError:
        return False
    row_clocks = response.get("row_completed_at_by_date")
    if row_clocks is not None:
        if not isinstance(row_clocks, Mapping):
            return False
        for row in rows:
            if isinstance(row, Mapping):
                row_date = row.get("date")
                if isinstance(row_date, str) and row_date in row_clocks:
                    try:
                        _response_time(row_clocks[row_date])
                    except BaoStockDailyJobError:
                        return False
    _, invalid_reason = _normalize_daily_response_rows(
        symbol,
        rows,
        fields,
        sessions=sessions,
        cutoff=cutoff,
        units=units,
        adjustflag=adjustflag,
    )
    return invalid_reason is None


def _normalize_daily_response_rows(
    symbol: str,
    rows: list[Any],
    fields: list[str],
    *,
    sessions: Sequence[date],
    cutoff: date,
    units: BaoUnitContract,
    adjustflag: str,
) -> tuple[dict[date, BaoDailyObservation], str | None]:
    """共享缓存准入和实际消费的逐行合同与错误分类。"""
    observations: dict[date, BaoDailyObservation] = {}
    skipped_unadjusted_in_qfq = 0
    for row in rows:
        if not isinstance(row, Mapping):
            return observations, "ROW_NOT_MAPPING"
        raw_date = row.get("date")
        try:
            session = date.fromisoformat(raw_date)
        except (TypeError, ValueError):
            return observations, "ROW_DATE_INVALID"
        if (
            session.isoformat() != raw_date
            or session not in sessions
            or session > cutoff
            or normalize_baostock_symbol(row.get("code")) != symbol
        ):
            return observations, "ROW_OUTSIDE_OFFICIAL_WINDOW_OR_COORDINATE"
        row_adj = row.get("adjustflag")
        if row_adj != adjustflag:
            # BaoStock 上游偶发在 adjustflag=2 响应中对个别日（如新股上市首日）漏算前复权并原样返回 adjustflag=3：
            # 严禁混入未复权价，仅丢弃该异常行（由下游按 TARGET_MISSING 诚实记缺）；若整响应全为 3 则仍整股拒收。
            if adjustflag == "2" and row_adj == "3":
                skipped_unadjusted_in_qfq += 1
                continue
            return observations, "ROW_OUTSIDE_OFFICIAL_WINDOW_OR_COORDINATE"
        if session in observations:
            return observations, "DUPLICATE_SYMBOL_SESSION"
        try:
            observation = normalize_daily_row(
                row, fields, _FIELD_MAP, units, adjustflag=adjustflag
            )
        except BaoStockResponseContractError:
            return observations, "SOURCE_RESPONSE_CONTRACT_INVALID"
        if observation.session_date != session:
            return observations, "NORMALIZED_SESSION_MISMATCH"
        observations[session] = observation
    if skipped_unadjusted_in_qfq > 0 and not observations:
        return observations, "ROW_OUTSIDE_OFFICIAL_WINDOW_OR_COORDINATE"
    return observations, None


def _split_sessions_for_daily_range_query(
    sessions: Sequence[date],
) -> tuple[tuple[date, ...], ...]:
    """按 BaoStock 范围查询跨度合同把稀疏非连续目标日拆分为若干紧凑子段。

    client.query_daily_range_rows 要求 calendar_day_span <= (len(seg) * 7 + 4) // 5 + 30。
    正常连续交易日窗口恒返回单段 (tuple(sessions),)，零额外调用。
    """
    ordered = tuple(sessions)
    if len(ordered) <= 1:
        return (ordered,) if ordered else ()

    def _fits(seg: Sequence[date]) -> bool:
        span = (seg[-1] - seg[0]).days + 1
        return span <= (len(seg) * 7 + 4) // 5 + 30

    if _fits(ordered):
        return (ordered,)
    segments: list[tuple[date, ...]] = []
    current: list[date] = [ordered[0]]
    for day in ordered[1:]:
        candidate = [*current, day]
        if _fits(candidate):
            current = candidate
        else:
            segments.append(tuple(current))
            current = [day]
    if current:
        segments.append(tuple(current))
    return tuple(segments)


def _merge_segmented_range_responses(
    symbols: Sequence[str],
    segment_responses: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """合并多个紧凑子段的 query_daily_range_rows 响应为单批次统一视图。"""
    if len(segment_responses) == 1 and isinstance(segment_responses[0], Mapping):
        return dict(segment_responses[0])
    merged_responses: dict[str, dict[str, Any]] = {}
    cached_syms: set[str] = set()
    network_syms: set[str] = set()
    login_attempted = False
    login_calls = 0
    query_calls = 0
    cache_hits = 0
    cache_misses = 0
    extra_rebase_calls = 0
    logout_failed = False
    logout_error_code = None
    last_status = "RESPONSE_RECEIVED"

    for seg_res in segment_responses:
        if not isinstance(seg_res, Mapping):
            continue
        if seg_res.get("status") == "LOGOUT_FAILED":
            logout_failed = True
            logout_error_code = seg_res.get("logout_error_code") or logout_error_code
        elif seg_res.get("status") and seg_res.get("status") != "RESPONSE_RECEIVED":
            last_status = str(seg_res.get("status"))
        if seg_res.get("login_attempted") is True:
            login_attempted = True
        raw_lc = seg_res.get("login_calls")
        if type(raw_lc) is int and raw_lc >= 0:
            login_calls += raw_lc
        elif seg_res.get("login_attempted") is True:
            login_calls += 1
        raw_qc = seg_res.get("query_calls")
        if type(raw_qc) is int and raw_qc >= 0:
            query_calls += raw_qc
        raw_er = seg_res.get("qfq_rebase_refetch_calls")
        if type(raw_er) is int and raw_er >= 0:
            extra_rebase_calls += raw_er
        seg_cached = set(seg_res.get("cached_symbols") or ())
        seg_net = set(seg_res.get("network_symbols") or ())
        cached_syms.update(seg_cached)
        network_syms.update(seg_net)
        cache_hits += int(seg_res.get("cache_hits") or len(seg_cached))
        cache_misses += int(seg_res.get("cache_misses") or len(seg_net))

    for sym in symbols:
        sym_seg_resps = [
            seg_res.get("responses", {}).get(sym)
            for seg_res in segment_responses
            if isinstance(seg_res, Mapping)
            and isinstance(seg_res.get("responses"), Mapping)
        ]
        if not sym_seg_resps or any(
            not isinstance(item, Mapping) for item in sym_seg_resps
        ):
            continue
        failed_item = next(
            (
                item
                for item in sym_seg_resps
                if item.get("status") != "RESPONSE_RECEIVED"
                or item.get("complete") is not True
            ),
            None,
        )
        if failed_item is not None:
            merged_responses[sym] = dict(failed_item)
            continue
        combined_rows: list[Any] = []
        seen_dates: set[str] = set()
        started_vals: list[str] = []
        completed_vals: list[str] = []
        row_clocks: dict[str, str] = {}
        base = dict(sym_seg_resps[-1])
        for item in sym_seg_resps:
            if isinstance(item.get("request_started_at"), str):
                started_vals.append(item["request_started_at"])
            if isinstance(item.get("request_completed_at"), str):
                completed_vals.append(item["request_completed_at"])
            item_row_clocks = item.get("row_completed_at_by_date")
            if isinstance(item_row_clocks, Mapping):
                for d_k, clk_v in item_row_clocks.items():
                    if isinstance(d_k, str) and isinstance(clk_v, str):
                        row_clocks[d_k] = clk_v
            for row in item.get("rows") or ():
                if isinstance(row, Mapping):
                    d_str = str(row.get("date") or "")
                    if d_str and d_str in seen_dates:
                        continue
                    if d_str:
                        seen_dates.add(d_str)
                        if d_str not in row_clocks and isinstance(
                            item.get("request_completed_at"), str
                        ):
                            row_clocks[d_str] = item["request_completed_at"]
                combined_rows.append(row)
        base["rows"] = combined_rows
        if started_vals:
            base["request_started_at"] = min(started_vals)
        if completed_vals:
            base["request_completed_at"] = max(completed_vals)
        if row_clocks:
            base["row_completed_at_by_date"] = row_clocks
        merged_responses[sym] = base

    return {
        "status": "LOGOUT_FAILED" if logout_failed else last_status,
        "logout_error_code": logout_error_code,
        "login_attempted": login_attempted,
        "login_calls": login_calls,
        "query_calls": query_calls,
        "qfq_rebase_refetch_calls": extra_rebase_calls,
        "cached_symbols": sorted(cached_syms - network_syms),
        "network_symbols": sorted(network_syms),
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "responses": merged_responses,
    }
