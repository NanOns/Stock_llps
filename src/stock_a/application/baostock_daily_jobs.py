"""用户手动触发的有界BaoStock日线读取、规范化与PG保存。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from time import perf_counter, sleep
from typing import Any
from uuid import UUID

from stock_a.domain import ContractError, FieldValue
from stock_a.sources.baostock.client import query_daily_range_rows
from stock_a.sources.baostock.daily import (
    BaoStockResponseContractError,
    BaoDailyObservation,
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


def _sanitize_error_text(raw: Any, *, max_len: int = 240) -> str:
    """精炼并脱敏错误文本，避免泄露口令、令牌或私密连接串。"""
    import re

    text = str(raw or "").strip()
    if not text:
        return ""
    text = re.sub(
        r"(?i)(password|passwd|pwd|token|secret|api_key)\s*[=:]\s*[^\s,;'\"]+",
        r"\1=***",
        text,
    )
    text = re.sub(r"postgresql://[^@\s]+@", "postgresql://***@", text)
    return text[:max_len]


def _classify_baostock_batch_exception(error: Exception) -> tuple[str, str, bool]:
    """S03：按可恢复网络/分页、合同/SQL/配置不可恢复、未知客户端异常三类精确归类。

    返回 (status_code, original_error_code, retryable)。
    """
    orig_code = str(getattr(error, "code", "") or type(error).__name__)
    err_type = type(error).__name__
    msg_l = str(error or "").lower()
    # 1. 合同、响应解析、参数、SQL、配置等确定性不可恢复错误：绝不吞为 CLIENT_EXCEPTION，绝不盲目重试
    non_retryable_types = (
        ContractError,
        BaoStockResponseContractError,
        BaoStockDailyJobError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        SyntaxError,
    )
    is_pg_error = "psycopg" in type(error).__module__.lower() or any(
        tok in err_type.lower()
        for tok in (
            "undefinedcolumn",
            "undefinedtable",
            "checkviolation",
            "uniqueviolation",
            "foreignkeyviolation",
            "syntaxerror",
            "programmingerror",
            "dataerror",
            "integrityerror",
        )
    )
    if isinstance(error, non_retryable_types) or is_pg_error:
        return (orig_code, orig_code, False)
    # 2. 明确可恢复的传输/连接/超时/分页异常：允许按现役有界策略重试
    is_transport = isinstance(
        error,
        (
            TimeoutError,
            ConnectionError,
            BrokenPipeError,
            ConnectionResetError,
            OSError,
        ),
    ) or any(
        kw in msg_l
        for kw in (
            "timed out",
            "timeout",
            "连接超时",
            "网络",
            "socket",
            "10002007",
            "connection reset",
            "temporarily unavailable",
            "eof",
            "next_page",
        )
    )
    if is_transport:
        return ("TRANSPORT_EXCEPTION", orig_code, True)
    # 3. 真正未知客户端异常：保留原错误码与异常类型，使用兜底码但标记不可盲目重试
    return ("CLIENT_EXCEPTION", orig_code, False)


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


def fetch_baostock_price_window(
    symbols: Sequence[str],
    official_sessions: Sequence[date],
    *,
    cutoff: date,
    units: BaoUnitContract,
    max_api_calls_per_batch: int,
    max_login_batches: int,
    query_timeout_seconds: float,
    max_history_session_count: int,
    max_retry_attempts: int,
    retry_backoff_seconds: float,
    coordinates: Sequence[str] | None = None,
    transport: object | None = None,
    request_attempt_offsets: Mapping[str, Mapping[str, int]] | None = None,
    config: Mapping[str, Any] | None = None,
    progress_callback: Any | None = None,
    enforce_quota: bool = False,
    bypass_cache: bool = False,
    observation_context: str | None = None,
) -> dict[str, Any]:
    """按显式证券和官方会话读取并配对BaoStock未复权/前复权价格。"""
    if (
        not isinstance(symbols, Sequence)
        or isinstance(symbols, (str, bytes))
        or not symbols
    ):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_REQUIRED", "必须显式提供BaoStock证券代码"
        )
    normalized_symbols = tuple(normalize_baostock_symbol(value) for value in symbols)
    if any(value is None for value in normalized_symbols) or len(
        set(normalized_symbols)
    ) != len(normalized_symbols):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_INVALID", "BaoStock证券代码须有效且不重复"
        )
    if (
        not isinstance(official_sessions, Sequence)
        or isinstance(official_sessions, (str, bytes))
        or not official_sessions
        or any(type(value) is not date for value in official_sessions)
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
        or type(max_history_session_count) is not int
        or not 1 <= max_history_session_count <= 250
        or len(official_sessions) > max_history_session_count
        or type(cutoff) is not date
        or any(value > cutoff for value in official_sessions)
    ):
        raise BaoStockDailyJobError(
            "OFFICIAL_SESSION_REQUIRED",
            "必须提供唯一、递增且不超过cutoff的1至250个官方会话",
        )
    if not isinstance(units, BaoUnitContract):
        raise BaoStockDailyJobError("UNIT_CONTRACT_REQUIRED", "缺少BaoStock单位合同")
    if (
        type(max_api_calls_per_batch) is not int
        or not 1 <= max_api_calls_per_batch <= 100
        or type(max_login_batches) is not int
        or not 1 <= max_login_batches <= _MAX_LOGIN_BATCHES_PER_JOB
        or type(max_retry_attempts) is not int
        or not 0 <= max_retry_attempts <= 3
        or isinstance(query_timeout_seconds, bool)
        or not isinstance(query_timeout_seconds, (int, float))
        or not isfinite(float(query_timeout_seconds))
        or not 0.2 <= float(query_timeout_seconds) <= 30.0
        or isinstance(retry_backoff_seconds, bool)
        or not isinstance(retry_backoff_seconds, (int, float))
        or not isfinite(float(retry_backoff_seconds))
        or not 0 <= float(retry_backoff_seconds) <= 60.0
    ):
        raise BaoStockDailyJobError(
            "REQUEST_BUDGET_INVALID",
            "API/登录预算、重试次数、超时或退避时间超出有界合同",
        )

    target_sessions = tuple(official_sessions)
    session_segments = _split_sessions_for_daily_range_query(target_sessions)
    source_symbols = tuple(normalized_symbols)
    all_coordinate_specs = (
        ("3", "RAW_UNADJUSTED"),
        ("2", "FORWARD_ADJUSTED"),
    )
    selected_coordinates = (
        tuple(coordinates)
        if coordinates is not None
        else tuple(coordinate for _, coordinate in all_coordinate_specs)
    )
    if (
        not selected_coordinates
        or len(set(selected_coordinates)) != len(selected_coordinates)
        or any(
            coordinate not in {item[1] for item in all_coordinate_specs}
            for coordinate in selected_coordinates
        )
    ):
        raise BaoStockDailyJobError(
            "PRICE_COORDINATES_INVALID",
            "价格坐标请求必须是未重复的RAW/QFQ坐标子集。",
        )
    coordinate_specs = tuple(
        item for item in all_coordinate_specs if item[1] in selected_coordinates
    )
    request_attempt_offsets = request_attempt_offsets or {}
    if not isinstance(request_attempt_offsets, Mapping) or any(
        not isinstance(attempts, Mapping)
        or any(
            symbol not in source_symbols
            or type(attempt_count) is not int
            or attempt_count < 0
            for symbol, attempt_count in attempts.items()
        )
        for attempts in request_attempt_offsets.values()
    ):
        raise BaoStockDailyJobError(
            "REQUEST_ATTEMPT_OFFSETS_INVALID",
            "来源请求台账中的历史尝试次数无效。",
        )
    request_attempts: dict[str, dict[str, dict[str, Any]]] = {
        coordinate: {
            symbol: {
                "request_started_at": None,
                "request_completed_at": None,
                "status": "NOT_ATTEMPTED",
                "response_row_count": 0,
                "attempt_count": int(
                    request_attempt_offsets.get(coordinate, {}).get(symbol, 0)
                ),
                "local_error": None,
                "returned_fields": None,
            }
            for symbol in normalized_symbols
        }
        for _, coordinate in coordinate_specs
    }
    initial_batches_per_coordinate = (
        len(source_symbols) + max_api_calls_per_batch - 1
    ) // max_api_calls_per_batch
    initial_login_batches = initial_batches_per_coordinate * len(coordinate_specs)
    total_api_budget = max_login_batches * max_api_calls_per_batch
    planned_api_calls = len(source_symbols) * len(coordinate_specs)
    started = perf_counter()

    if (
        initial_login_batches > max_login_batches
        or planned_api_calls > total_api_budget
    ):
        for by_symbol in request_attempts.values():
            for attempt in by_symbol.values():
                attempt["status"] = "NOT_ATTEMPTED_BUDGET"
                attempt["local_error"] = "REQUEST_BUDGET_EXCEEDED"
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "time_role": "NON_PIT_RETROSPECTIVE",
            "capture_clock_role": _CAPTURE_CLOCK_ROLE,
            "cutoff": cutoff.isoformat(),
            "target_sessions": [session.isoformat() for session in target_sessions],
            "requested_symbols": len(source_symbols),
            "planned_api_calls": planned_api_calls,
            "total_api_budget": total_api_budget,
            "max_api_calls_per_batch": max_api_calls_per_batch,
            "max_login_batches": max_login_batches,
            "required_initial_login_batches": initial_login_batches,
            "login_batches": 0,
            "login_budget_batches": 0,
            "login_batch_count_unknown": 0,
            "api_call_count_unknown_batches": 0,
            "api_calls": 0,
            "retry_count": 0,
            "retry_passes_used": 0,
            "records": (),
            "record_count": 0,
            "errors": (),
            "request_attempts": request_attempts,
            "unattempted_symbols": {
                coordinate: list(source_symbols) for _, coordinate in coordinate_specs
            },
            "coordinate_stats": {
                coordinate: {
                    "adjustflag": flag,
                    "api_calls": 0,
                    "login_batches": 0,
                    "elapsed_seconds": 0.0,
                    "successful_symbols": [],
                    "failed_symbols": [],
                    "unattempted_symbols": list(source_symbols),
                    "first_captured_at": None,
                    "last_captured_at": None,
                }
                for flag, coordinate in coordinate_specs
            },
            "reason": "初始双坐标请求超过显式登录/API预算，未登录、未发送查询",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
            "elapsed_seconds": perf_counter() - started,
        }

    raw_valuations: dict[str, dict[date, BaoStockDailyValuation]] = {}
    coordinate_rows: dict[str, dict[str, dict[date, BaoDailyObservation]]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    coordinate_capture_times: dict[str, dict[str, datetime]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    coordinate_session_capture_times: dict[str, dict[str, dict[date, datetime]]] = {
        coordinate: {} for _, coordinate in coordinate_specs
    }
    attempted_symbols: dict[str, set[str]] = {
        coordinate: set() for _, coordinate in coordinate_specs
    }
    coordinate_stats: dict[str, dict[str, Any]] = {
        coordinate: {
            "adjustflag": flag,
            "api_calls": 0,
            "login_batches": 0,
            "elapsed_seconds": 0.0,
            "successful_symbols": [],
            "failed_symbols": [],
            "unattempted_symbols": [],
            "first_captured_at": None,
            "last_captured_at": None,
        }
        for flag, coordinate in coordinate_specs
    }
    errors: list[dict[str, Any]] = []
    login_batches = 0
    login_budget_batches = 0
    login_batch_count_unknown = 0
    api_call_count_unknown_batches = 0
    api_calls = 0
    cache_hits = 0
    cache_misses = 0
    retry_api_calls = 0
    retry_passes_used = 0
    required_fields = {
        "date",
        "code",
        "open",
        "high",
        "low",
        "close",
        "preclose",
        "volume",
        "amount",
        "adjustflag",
        "turn",
        "tradestatus",
        "isST",
    }

    for attempt in range(max_retry_attempts + 1):
        if attempt > 0:
            if all(
                len(coordinate_rows[coordinate]) == len(source_symbols)
                for _, coordinate in coordinate_specs
            ):
                break
            if login_budget_batches >= max_login_batches:
                break
            retry_passes_used = attempt
            delay = min(float(retry_backoff_seconds) * (2 ** (attempt - 1)), 60.0)
            if delay > 0:
                sleep(delay)

        for adjustflag, coordinate in coordinate_specs:
            pending_symbols = [
                symbol
                for symbol in source_symbols
                if symbol not in coordinate_rows[coordinate]
            ]
            coordinate_started = perf_counter()
            for offset in range(0, len(pending_symbols), max_api_calls_per_batch):
                batch_symbols = tuple(
                    pending_symbols[offset : offset + max_api_calls_per_batch]
                )
                symbols_to_query = list(batch_symbols)

                network_response: Mapping[str, Any] = {}
                network_responses: Mapping[str, Any] = {}
                remote_attempted: set[str] = set()
                if symbols_to_query:
                    if login_budget_batches >= max_login_batches:
                        break
                    remaining_login_batches = max_login_batches - login_budget_batches
                    try:
                        if len(session_segments) == 1:
                            seg = session_segments[0]
                            network_response = query_daily_range_rows(
                                symbols=tuple(symbols_to_query),
                                start_date=seg[0].isoformat(),
                                end_date=seg[-1].isoformat(),
                                timeout_seconds=float(query_timeout_seconds),
                                max_rows_per_symbol=_MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
                                adjustflag=adjustflag,
                                max_api_calls=max_api_calls_per_batch,
                                target_session_count=len(seg),
                                transport=transport,
                                config=config,
                                enforce_quota=enforce_quota,
                                bypass_cache=bypass_cache,
                                observation_context=observation_context,
                                cache_response_valid=lambda symbol, response, _s=seg: (
                                    _cacheable_daily_response(
                                        symbol,
                                        response,
                                        sessions=_s,
                                        cutoff=cutoff,
                                        units=units,
                                        adjustflag=adjustflag,
                                    )
                                ),
                                required_sessions=seg,
                                max_login_batches=remaining_login_batches,
                            )
                        else:
                            seg_results: list[Mapping[str, Any]] = []
                            seg_login_left = remaining_login_batches
                            for seg in session_segments:
                                seg_res = query_daily_range_rows(
                                    symbols=tuple(symbols_to_query),
                                    start_date=seg[0].isoformat(),
                                    end_date=seg[-1].isoformat(),
                                    timeout_seconds=float(query_timeout_seconds),
                                    max_rows_per_symbol=_MAX_RAW_SOURCE_ROWS_PER_SYMBOL,
                                    adjustflag=adjustflag,
                                    max_api_calls=max_api_calls_per_batch,
                                    target_session_count=len(seg),
                                    transport=transport,
                                    config=config,
                                    enforce_quota=enforce_quota,
                                    bypass_cache=bypass_cache,
                                    observation_context=observation_context,
                                    cache_response_valid=lambda symbol, response, _s=seg: (
                                        _cacheable_daily_response(
                                            symbol,
                                            response,
                                            sessions=_s,
                                            cutoff=cutoff,
                                            units=units,
                                            adjustflag=adjustflag,
                                        )
                                    ),
                                    required_sessions=seg,
                                    max_login_batches=max(0, seg_login_left),
                                )
                                seg_results.append(seg_res)
                                if isinstance(seg_res, Mapping):
                                    raw_slc = seg_res.get("login_calls")
                                    used_slc = (
                                        raw_slc
                                        if type(raw_slc) is int and raw_slc >= 0
                                        else (
                                            1
                                            if seg_res.get("login_attempted") is True
                                            else 0
                                        )
                                    )
                                    seg_login_left = max(0, seg_login_left - used_slc)
                            network_response = _merge_segmented_range_responses(
                                symbols_to_query, seg_results
                            )
                    except Exception as error:
                        login_budget_batches += 1
                        login_batch_count_unknown += 1
                        api_call_count_unknown_batches += 1
                        status_code, orig_err_code, retryable = (
                            _classify_baostock_batch_exception(error)
                        )
                        sanitized_msg = _sanitize_error_text(error, max_len=240)
                        err_detail = f"{orig_err_code}:{sanitized_msg[:120]}"
                        for symbol in symbols_to_query:
                            request_attempt = request_attempts[coordinate][symbol]
                            request_attempt["attempt_count"] += 1
                            request_attempt["status"] = status_code
                            request_attempt["local_error"] = err_detail
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "session_range": (
                                    f"{session_segments[0][0].isoformat()}..{session_segments[-1][-1].isoformat()}"
                                    if session_segments
                                    else None
                                ),
                                "symbols": list(symbols_to_query),
                                "status": status_code,
                                "error_code": orig_err_code,
                                "error_type": type(error).__name__,
                                "error_message": sanitized_msg,
                                "retryable": retryable,
                            }
                        )
                        if not retryable:
                            break
                        continue
                    if not isinstance(network_response, Mapping):
                        network_response = {}
                    session_cleanup_failed = (
                        network_response.get("status") == "LOGOUT_FAILED"
                    )
                    login_attempted = network_response.get("login_attempted") is True
                    raw_login_calls = network_response.get("login_calls")
                    if type(raw_login_calls) is int and raw_login_calls >= 0:
                        actual_login_calls = raw_login_calls
                    else:
                        actual_login_calls = 1 if login_attempted else 0
                    query_count = network_response.get("query_calls", 0)
                    extra_rebase_calls = network_response.get(
                        "qfq_rebase_refetch_calls", 0
                    )
                    seg_count = len(session_segments)
                    max_allowed_calls = min(
                        max_api_calls_per_batch * seg_count,
                        len(symbols_to_query) * seg_count
                        + (
                            extra_rebase_calls
                            if type(extra_rebase_calls) is int
                            and 0
                            <= extra_rebase_calls
                            <= len(symbols_to_query) * seg_count
                            else 0
                        ),
                    )
                    if (
                        type(query_count) is not int
                        or not 0 <= query_count <= max_allowed_calls
                    ):
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbols": list(symbols_to_query),
                                "status": "API_CALL_COUNT_INVALID",
                            }
                        )
                        query_count = (
                            min(max_allowed_calls, max(0, query_count))
                            if type(query_count) is int
                            else 0
                        )
                    if query_count > 0 and not login_attempted:
                        errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbols": list(symbols_to_query),
                                "status": "API_CALLS_WITHOUT_LOGIN",
                            }
                        )
                        query_count = 0
                    if actual_login_calls > 0:
                        login_batches += actual_login_calls
                        login_budget_batches += actual_login_calls
                        coordinate_stats[coordinate]["login_batches"] += (
                            actual_login_calls
                        )
                    api_calls += query_count
                    coordinate_stats[coordinate]["api_calls"] += query_count
                    if attempt > 0:
                        retry_api_calls += query_count
                    cached_syms = set(network_response.get("cached_symbols") or ())
                    net_syms = set(
                        network_response.get("network_symbols")
                        if network_response.get("network_symbols") is not None
                        else symbols_to_query[:query_count]
                    )
                    cache_hits += int(
                        network_response.get("cache_hits") or len(cached_syms)
                    )
                    cache_misses += int(
                        network_response.get("cache_misses") or len(net_syms)
                    )
                    remote_attempted = cached_syms | net_syms
                    attempted_symbols[coordinate].update(remote_attempted)
                    remote_responses = network_response.get("responses")
                    if isinstance(remote_responses, Mapping):
                        network_responses = remote_responses
                response_map = network_responses
                batch_errors: list[dict[str, Any]] = []
                for symbol in batch_symbols:
                    if symbol not in remote_attempted:
                        if symbol in network_responses:
                            batch_errors.append(
                                {
                                    "adjustflag": adjustflag,
                                    "coordinate": coordinate,
                                    "attempt": attempt,
                                    "symbol": symbol,
                                    "status": "RESPONSE_FOR_UNATTEMPTED_SYMBOL",
                                }
                            )
                        continue
                    symbol_response = response_map.get(symbol)
                    request_attempt = request_attempts[coordinate][symbol]
                    request_attempt["attempt_count"] += 1
                    if isinstance(symbol_response, Mapping):
                        request_started_at = symbol_response.get("request_started_at")
                        request_completed_at = symbol_response.get(
                            "request_completed_at"
                        )
                        if request_attempt["request_started_at"] is None and isinstance(
                            request_started_at, str
                        ):
                            request_attempt["request_started_at"] = request_started_at
                        if isinstance(request_completed_at, str):
                            request_attempt["request_completed_at"] = (
                                request_completed_at
                            )
                    if isinstance(symbol_response, Mapping):
                        response_rows = symbol_response.get("rows")
                        request_attempt["response_row_count"] = (
                            len(response_rows) if isinstance(response_rows, list) else 0
                        )
                        request_attempt["status"] = (
                            "LOGOUT_FAILED"
                            if session_cleanup_failed
                            else symbol_response.get("status", "QUERY_FAILED")
                        )
                        request_attempt["local_error"] = (
                            network_response.get("logout_error_code") or "LOGOUT_FAILED"
                            if session_cleanup_failed
                            else symbol_response.get("local_error")
                            or symbol_response.get("query_error_code")
                        )
                        if isinstance(symbol_response.get("response_fields"), list):
                            request_attempt["returned_fields"] = tuple(
                                symbol_response["response_fields"]
                            )
                    else:
                        request_attempt["status"] = "NO_SYMBOL_RESPONSE"
                        request_attempt["response_row_count"] = 0
                        request_attempt["local_error"] = network_response.get("status")
                    if (
                        session_cleanup_failed
                        or not isinstance(symbol_response, Mapping)
                        or symbol_response.get("status") != "RESPONSE_RECEIVED"
                        or symbol_response.get("complete") is not True
                    ):
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": (
                                    "LOGOUT_FAILED"
                                    if session_cleanup_failed
                                    else symbol_response.get(
                                        "status", "NO_SYMBOL_RESPONSE"
                                    )
                                    if isinstance(symbol_response, Mapping)
                                    else "NO_SYMBOL_RESPONSE"
                                ),
                                "error_code": (
                                    network_response.get("logout_error_code")
                                    or "LOGOUT_FAILED"
                                    if session_cleanup_failed
                                    else symbol_response.get("local_error")
                                    if isinstance(symbol_response, Mapping)
                                    else network_response.get("status")
                                ),
                                "query_error_code": (
                                    symbol_response.get("query_error_code")
                                    if isinstance(symbol_response, Mapping)
                                    else None
                                ),
                            }
                        )
                        continue

                    response_fields = symbol_response.get("response_fields")
                    rows = symbol_response.get("rows")
                    if (
                        not isinstance(response_fields, list)
                        or len(response_fields) != len(set(response_fields))
                        or not required_fields.issubset(response_fields)
                        or not isinstance(rows, list)
                        or symbol_response.get("adjustflag") != adjustflag
                        or symbol_response.get("coordinate") != coordinate
                    ):
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = (
                            "RESPONSE_FIELDS_OR_COORDINATE_INVALID"
                        )
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": "RESPONSE_FIELDS_OR_COORDINATE_INVALID",
                            }
                        )
                        continue

                    request_attempt["returned_fields"] = tuple(response_fields)

                    try:
                        captured_at = _response_time(
                            symbol_response.get("request_completed_at")
                        )
                    except BaoStockDailyJobError as error:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = error.code
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": error.code,
                            }
                        )
                        continue

                    symbol_rows, invalid_reason = _normalize_daily_response_rows(
                        symbol,
                        rows,
                        response_fields,
                        sessions=target_sessions,
                        cutoff=cutoff,
                        units=units,
                        adjustflag=adjustflag,
                    )

                    if invalid_reason is not None:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = invalid_reason
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": invalid_reason,
                            }
                        )
                        continue

                    raw_row_clocks = symbol_response.get("row_completed_at_by_date")
                    session_clocks: dict[date, datetime] = {}
                    clock_invalid_code: str | None = None
                    if raw_row_clocks is not None:
                        if not isinstance(raw_row_clocks, Mapping):
                            clock_invalid_code = "CAPTURE_CLOCK_INVALID"
                        else:
                            for sess in symbol_rows:
                                sess_iso = sess.isoformat()
                                if sess_iso in raw_row_clocks:
                                    try:
                                        session_clocks[sess] = _response_time(
                                            raw_row_clocks[sess_iso]
                                        )
                                    except BaoStockDailyJobError as error:
                                        clock_invalid_code = error.code
                                        break
                                else:
                                    session_clocks[sess] = captured_at
                    else:
                        for sess in symbol_rows:
                            session_clocks[sess] = captured_at

                    if clock_invalid_code is not None:
                        request_attempt["status"] = "RESPONSE_REJECTED"
                        request_attempt["local_error"] = clock_invalid_code
                        batch_errors.append(
                            {
                                "adjustflag": adjustflag,
                                "coordinate": coordinate,
                                "attempt": attempt,
                                "symbol": symbol,
                                "status": clock_invalid_code,
                            }
                        )
                        continue

                    coordinate_rows[coordinate][symbol] = symbol_rows
                    if adjustflag == "3":
                        raw_valuations[symbol] = _read_raw_valuations(
                            symbol_response, session_clocks
                        )
                    coordinate_capture_times[coordinate][symbol] = captured_at
                    coordinate_session_capture_times[coordinate][symbol] = (
                        session_clocks
                    )
                    stats = coordinate_stats[coordinate]
                    all_times = list(session_clocks.values()) or [captured_at]
                    sym_min_t = min(all_times)
                    sym_max_t = max(all_times)
                    first = stats["first_captured_at"]
                    last = stats["last_captured_at"]
                    stats["first_captured_at"] = (
                        sym_min_t if first is None else min(first, sym_min_t)
                    )
                    stats["last_captured_at"] = (
                        sym_max_t if last is None else max(last, sym_max_t)
                    )
                errors.extend(batch_errors)
                if callable(progress_callback):
                    try:
                        batch_succeeded = sum(
                            1
                            for sym in batch_symbols
                            if sym in coordinate_rows[coordinate]
                        )
                        progress_callback(
                            {
                                "phase": "FETCHING",
                                "coordinate": coordinate,
                                "batch_index": (offset // max_api_calls_per_batch) + 1,
                                "total_batches": max(
                                    1,
                                    (len(pending_symbols) + max_api_calls_per_batch - 1)
                                    // max_api_calls_per_batch,
                                ),
                                "processed_symbols": min(
                                    len(pending_symbols), offset + len(batch_symbols)
                                ),
                                "total_symbols": len(pending_symbols),
                                "succeeded_symbols": len(coordinate_rows[coordinate]),
                                "batch_succeeded": batch_succeeded,
                                "batch_failed": len(batch_errors),
                                "retry_count": attempt,
                                "api_calls": api_calls,
                            }
                        )
                    except Exception:  # noqa: BLE001 - 进度回调不得阻断价格采集
                        pass

            coordinate_stats[coordinate]["elapsed_seconds"] += max(
                0.0, perf_counter() - coordinate_started
            )
            if login_budget_batches >= max_login_batches:
                break

        if login_budget_batches >= max_login_batches:
            break

    records: list[BaoStockPriceWindowRecord] = []
    for symbol in source_symbols:
        raw_rows = coordinate_rows.get("RAW_UNADJUSTED", {}).get(symbol, {})
        qfq_rows = coordinate_rows.get("FORWARD_ADJUSTED", {}).get(symbol, {})
        raw_default_captured_at = coordinate_capture_times.get(
            "RAW_UNADJUSTED", {}
        ).get(symbol)
        qfq_default_captured_at = coordinate_capture_times.get(
            "FORWARD_ADJUSTED", {}
        ).get(symbol)
        raw_session_times = coordinate_session_capture_times.get(
            "RAW_UNADJUSTED", {}
        ).get(symbol, {})
        qfq_session_times = coordinate_session_capture_times.get(
            "FORWARD_ADJUSTED", {}
        ).get(symbol, {})
        for session in target_sessions:
            raw_observation = raw_rows.get(session)
            qfq_observation = qfq_rows.get(session)
            raw_captured_at = raw_session_times.get(session, raw_default_captured_at)
            qfq_captured_at = qfq_session_times.get(session, qfq_default_captured_at)
            response_fields_by_coordinate = {
                coordinate: tuple(
                    request_attempts[coordinate][symbol]["returned_fields"]
                )
                for _, coordinate in coordinate_specs
                if request_attempts[coordinate][symbol].get("returned_fields")
                is not None
            }
            qfq_ohlc = (
                BaoStockQfqOhlc(
                    open=qfq_observation.open,
                    high=qfq_observation.high,
                    low=qfq_observation.low,
                    close=qfq_observation.close,
                    preclose=qfq_observation.preclose,
                )
                if qfq_observation is not None
                else None
            )
            if raw_observation is not None and qfq_ohlc is not None:
                coverage_status = "PAIRED_RAW_AND_QFQ"
            elif raw_observation is not None:
                coverage_status = "QFQ_BAR_MISSING_UNKNOWN"
            elif qfq_ohlc is not None:
                coverage_status = "RAW_BAR_MISSING_UNKNOWN"
            else:
                coverage_status = "NO_BAR_IN_EITHER_COORDINATE_UNKNOWN"
            records.append(
                BaoStockPriceWindowRecord(
                    source_symbol=symbol,
                    requested_source_code=symbol.lower(),
                    source_code=(
                        raw_observation.source_code
                        if raw_observation is not None
                        else qfq_observation.source_code
                        if qfq_observation is not None
                        else symbol.lower()
                    ),
                    session_date=session,
                    raw_observation=raw_observation,
                    qfq_ohlc=qfq_ohlc,
                    qfq_observation=qfq_observation,
                    response_fields_by_coordinate=response_fields_by_coordinate,
                    raw_captured_at=raw_captured_at,
                    qfq_captured_at=qfq_captured_at,
                    coverage_status=coverage_status,
                    valuation=raw_valuations.get(symbol, {}).get(session),
                )
            )

    unattempted_by_coordinate: dict[str, list[str]] = {}
    failed_by_coordinate: dict[str, list[str]] = {}
    all_queries_completed = True
    for _, coordinate in coordinate_specs:
        successful = set(coordinate_rows[coordinate])
        attempted = attempted_symbols[coordinate]
        unattempted = [symbol for symbol in source_symbols if symbol not in attempted]
        failed = [
            symbol
            for symbol in source_symbols
            if symbol in attempted and symbol not in successful
        ]
        unattempted_by_coordinate[coordinate] = unattempted
        failed_by_coordinate[coordinate] = failed
        stats = coordinate_stats[coordinate]
        stats["successful_symbols"] = [
            symbol for symbol in source_symbols if symbol in successful
        ]
        stats["failed_symbols"] = failed
        stats["unattempted_symbols"] = unattempted
        if len(successful) != len(source_symbols):
            all_queries_completed = False

    pair_count = sum(
        record.coverage_status == "PAIRED_RAW_AND_QFQ" for record in records
    )
    missing_bar_count = len(records) - pair_count
    return {
        "status": "COMPLETED" if all_queries_completed else "INCOMPLETE",
        "completion_status": "COMPLETED" if all_queries_completed else "INCOMPLETE",
        "source": "BAOSTOCK",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "capture_clock_role": _CAPTURE_CLOCK_ROLE,
        "cutoff": cutoff.isoformat(),
        "target_sessions": [session.isoformat() for session in target_sessions],
        "requested_symbols": len(source_symbols),
        "planned_api_calls": planned_api_calls,
        "total_api_budget": total_api_budget,
        "max_api_calls_per_batch": max_api_calls_per_batch,
        "max_login_batches": max_login_batches,
        "required_initial_login_batches": initial_login_batches,
        "login_batches": login_batches,
        "login_budget_batches": login_budget_batches,
        "login_batch_count_unknown": login_batch_count_unknown,
        "api_call_count_unknown_batches": api_call_count_unknown_batches,
        "api_calls": api_calls,
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "retry_count": retry_api_calls,
        "retry_passes_used": retry_passes_used,
        "records": tuple(records),
        "record_count": len(records),
        "paired_record_count": pair_count,
        "missing_bar_pair_count": missing_bar_count,
        "coverage_status": (
            "COMPLETE_COORDINATE_ROWS"
            if missing_bar_count == 0
            else "INCOMPLETE_NO_BAR_UNKNOWN"
        ),
        "errors": tuple(errors),
        "request_attempts": request_attempts,
        "failed_symbols": failed_by_coordinate,
        "unattempted_symbols": unattempted_by_coordinate,
        "coordinate_stats": coordinate_stats,
        "source_network_called": transport is None
        and (login_batches > 0 or login_batch_count_unknown > 0),
        "database_write": False,
        "database_write_attempted": False,
        "elapsed_seconds": perf_counter() - started,
    }


def run_manual_baostock_daily_capture(
    config: Mapping[str, Any],
    *,
    manual_start: bool,
    capture_id: UUID,
    source_symbols: Sequence[str],
    target_sessions: Sequence[date],
    official_sessions: Sequence[date],
    cutoff: date,
    units: BaoUnitContract,
    transport: object | None = None,
    persist: Callable[..., Mapping[str, int]] | None = None,
    readback: Callable[..., Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """读取一个有界官方会话区间；无Bar及字段未知保留未知语义。"""
    if not isinstance(config, Mapping):
        raise BaoStockDailyJobError("RUNTIME_CONFIG_INVALID", "缺少唯一运行配置")
    if manual_start is not True:
        raise BaoStockDailyJobError(
            "MANUAL_START_REQUIRED", "BaoStock采集必须由用户手动启动"
        )
    if not isinstance(capture_id, UUID):
        raise BaoStockDailyJobError("CAPTURE_ID_INVALID", "BaoStock捕获标识必须是UUID")
    if not isinstance(units, BaoUnitContract):
        raise BaoStockDailyJobError(
            "UNIT_CONTRACT_REQUIRED", "BaoStock来源需要显式单位合同"
        )
    sessions = _valid_sessions(target_sessions, official_sessions, cutoff=cutoff)
    if (
        not isinstance(source_symbols, Sequence)
        or isinstance(source_symbols, (str, bytes))
        or not source_symbols
    ):
        raise BaoStockDailyJobError(
            "SOURCE_SYMBOLS_REQUIRED", "必须显式提供来源证券代码"
        )
    symbols = tuple(normalize_baostock_symbol(value) for value in source_symbols)
    if any(value is None for value in symbols) or len(set(symbols)) != len(symbols):
        raise BaoStockDailyJobError("SOURCE_SYMBOLS_INVALID", "证券代码须有效且不重复")
    max_logins, max_queries, timeout = _request_budget(config)
    budget_plan = _request_budget_plan(
        requested_symbols=len(symbols),
        target_session_count=len(sessions),
        calendar_day_span=(sessions[-1] - sessions[0]).days + 1,
        max_login_batches=max_logins,
        max_queries_per_target_session=max_queries,
    )
    planned_symbol_sessions = len(symbols) * len(sessions)
    if budget_plan["required_login_batches"] > max_logins:
        session_symbol_counts = {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": 0,
                "not_attempted": len(symbols),
            }
            for value in sessions
        }
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "capture_id": str(capture_id),
            "cutoff": cutoff.isoformat(),
            "target_sessions": [value.isoformat() for value in sessions],
            "requested_symbols": len(symbols),
            "planned_symbol_sessions": planned_symbol_sessions,
            "attempted_symbol_queries": 0,
            "attempted_symbol_sessions": 0,
            "successful_bar_rows": 0,
            "unknown_symbol_sessions": 0,
            "no_bar_unknown_sessions": 0,
            "failed_symbol_queries": 0,
            "not_attempted_symbols": len(symbols),
            "not_attempted_symbol_sessions": planned_symbol_sessions,
            "session_symbol_counts": session_symbol_counts,
            "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
            "rejected_rows": 0,
            "non_observed_field_values": 0,
            "succeeded_symbol_sessions": 0,
            "unknown_count": planned_symbol_sessions,
            "query_status": "REQUEST_BUDGET_EXCEEDED",
            "query_calls": 0,
            "retry_count": 0,
            "budget_plan": budget_plan,
            "reason": (
                "BaoStock目标证券数超出当前逐会话查询预算；未抽样、未登录且未发送网络请求"
            ),
            "adjustment_flag": "3",
            "price_coordinate": "RAW_UNADJUSTED",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
        }
    if len(symbols) > max_queries:
        raise BaoStockDailyJobError(
            "SYMBOL_BATCH_REQUIRED",
            "本批来源代码超过单批查询预算；数据任务必须先按预算拆分证券批次。",
        )

    response = query_daily_range_rows(
        symbols=symbols,
        start_date=sessions[0].isoformat(),
        end_date=sessions[-1].isoformat(),
        timeout_seconds=timeout,
        max_rows_per_symbol=min(_MAX_ROWS_PER_SYMBOL, len(sessions)),
        max_api_calls=max_queries,
        target_session_count=len(sessions),
        transport=transport,
        config=config,
        cache_response_valid=lambda symbol, response: _cacheable_daily_response(
            symbol,
            response,
            sessions=sessions,
            cutoff=cutoff,
            units=units,
            adjustflag="3",
        ),
        required_sessions=sessions,
        max_login_batches=max_logins,
    )
    response_status = response.get("status")
    if (
        response_status == "REQUEST_BUDGET_EXCEEDED"
        and int(response.get("query_calls") or 0) == 0
    ):
        session_symbol_counts = {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": 0,
                "not_attempted": len(symbols),
            }
            for value in sessions
        }
        return {
            "status": "NOT_ATTEMPTED_BUDGET",
            "completion_status": "INCOMPLETE",
            "source": "BAOSTOCK",
            "capture_id": str(capture_id),
            "cutoff": cutoff.isoformat(),
            "target_sessions": [value.isoformat() for value in sessions],
            "requested_symbols": len(symbols),
            "planned_symbol_sessions": planned_symbol_sessions,
            "attempted_symbol_queries": 0,
            "attempted_symbol_sessions": 0,
            "successful_bar_rows": 0,
            "unknown_symbol_sessions": 0,
            "no_bar_unknown_sessions": 0,
            "failed_symbol_queries": 0,
            "not_attempted_symbols": len(symbols),
            "not_attempted_symbol_sessions": planned_symbol_sessions,
            "session_symbol_counts": session_symbol_counts,
            "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
            "rejected_rows": 0,
            "non_observed_field_values": 0,
            "succeeded_symbol_sessions": 0,
            "unknown_count": planned_symbol_sessions,
            "query_status": response_status,
            "query_calls": 0,
            "retry_count": 0,
            "budget_plan": response.get("budget_plan", budget_plan),
            "reason": response.get("reason", "超出BaoStock逐会话查询预算；未发起请求"),
            "adjustment_flag": "3",
            "price_coordinate": "RAW_UNADJUSTED",
            "source_network_called": False,
            "database_write": False,
            "database_write_attempted": False,
        }
    symbol_responses = response.get("responses")
    if not isinstance(symbol_responses, Mapping):
        symbol_responses = {}
    attempted_queries = response.get("query_calls", 0)
    if type(attempted_queries) is not int or attempted_queries < 0:
        attempted_queries = 0

    session_set = set(sessions)
    session_cleanup_failed = response_status == "LOGOUT_FAILED"
    records: list[postgres_baostock.BaoStockDailyRecord] = []
    returned_by_symbol: dict[str, set[date]] = {}
    query_failed_symbols = 0
    no_bar_sessions = 0
    rejected_rows = 0
    for symbol in symbols:
        result = symbol_responses.get(symbol)
        if not isinstance(result, Mapping):
            continue
        if (
            session_cleanup_failed
            or result.get("status") != "RESPONSE_RECEIVED"
            or result.get("complete") is not True
        ):
            query_failed_symbols += 1
            continue
        rows = result.get("rows")
        fields = result.get("response_fields")
        if not isinstance(rows, list) or not isinstance(fields, list):
            query_failed_symbols += 1
            continue
        if (
            result.get("adjustflag") != "3"
            or result.get("coordinate") != "RAW_UNADJUSTED"
        ):
            query_failed_symbols += 1
            continue
        captured_at = _response_time(result.get("request_completed_at"))
        raw_row_clocks = result.get("row_completed_at_by_date")
        if raw_row_clocks is not None and not isinstance(raw_row_clocks, Mapping):
            query_failed_symbols += 1
            continue
        observed_dates: set[date] = set()
        returned_dates: set[date] = set()
        duplicates: set[date] = set()
        symbol_records: list[postgres_baostock.BaoStockDailyRecord] = []
        for row in rows:
            if isinstance(row, Mapping):
                raw_session = row.get("date")
                if isinstance(raw_session, str):
                    try:
                        parsed_raw_session = date.fromisoformat(raw_session)
                    except ValueError:
                        parsed_raw_session = None
                    if parsed_raw_session in session_set:
                        returned_dates.add(parsed_raw_session)
            try:
                if not isinstance(row, Mapping) or row.get("adjustflag") != "3":
                    raise ContractError("响应行缺少未复权adjustflag=3合同")
                observation = normalize_daily_row(
                    row,
                    fields,
                    _FIELD_MAP,
                    units,
                )
                if (
                    observation.session_date not in session_set
                    or observation.session_date > cutoff
                    or normalize_baostock_symbol(observation.source_code) != symbol
                ):
                    raise ContractError("响应交易日或来源证券代码超出显式请求范围")
                if observation.session_date in observed_dates:
                    duplicates.add(observation.session_date)
                    rejected_rows += 1
                    continue
                sess_iso = observation.session_date.isoformat()
                if isinstance(raw_row_clocks, Mapping) and sess_iso in raw_row_clocks:
                    try:
                        row_captured_at = _response_time(raw_row_clocks[sess_iso])
                    except BaoStockDailyJobError as clock_err:
                        raise ContractError("逐日捕获时钟非法") from clock_err
                else:
                    row_captured_at = captured_at
                observed_dates.add(observation.session_date)
                symbol_records.append(
                    postgres_baostock.BaoStockDailyRecord(
                        source_symbol=symbol,
                        observation=observation,
                        captured_at=row_captured_at,
                        adjustment_flag=str(result.get("adjustflag", "3")),
                        price_coordinate=str(
                            result.get("coordinate", "RAW_UNADJUSTED")
                        ),
                    )
                )
            except ContractError:
                rejected_rows += 1
        if duplicates:
            rejected_rows += sum(
                1
                for item in symbol_records
                if item.observation.session_date in duplicates
            )
            symbol_records = [
                item
                for item in symbol_records
                if item.observation.session_date not in duplicates
            ]
        returned_by_symbol[symbol] = returned_dates
        records.extend(symbol_records)

    if "cached_symbols" in response or "network_symbols" in response:
        attempted_symbol_set = (
            set(response.get("cached_symbols") or ())
            | set(response.get("network_symbols") or ())
        ) & set(symbols)
        attempted_symbol_list = [s for s in symbols if s in attempted_symbol_set]
    else:
        attempted_symbol_list = list(symbols[: min(attempted_queries, len(symbols))])
    attempted_symbols = len(attempted_symbol_list)
    query_failed_symbols += sum(
        1 for symbol in attempted_symbol_list if symbol not in symbol_responses
    )
    attempted_symbol_sessions = attempted_symbols * len(sessions)
    successful_bar_rows = len(records)
    unknown_symbol_sessions = max(0, attempted_symbol_sessions - successful_bar_rows)
    for symbol in attempted_symbol_list:
        if symbol not in returned_by_symbol:
            continue
        no_bar_sessions += len(session_set - returned_by_symbol[symbol])

    field_unknown_count = sum(
        1
        for record in records
        for field_name in (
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
        if getattr(record.observation, field_name).quality != "OBSERVED"
    )
    outcome: dict[str, Any] = {
        "status": "NOT_AVAILABLE" if not records else "SOURCE_OBSERVED_NOT_PERSISTED",
        "source": "BAOSTOCK",
        "capture_id": str(capture_id),
        "cutoff": cutoff.isoformat(),
        "target_sessions": [value.isoformat() for value in sessions],
        "requested_symbols": len(symbols),
        "planned_symbol_sessions": planned_symbol_sessions,
        "attempted_symbol_queries": attempted_queries,
        "attempted_symbol_sessions": attempted_symbol_sessions,
        "successful_bar_rows": successful_bar_rows,
        "unknown_symbol_sessions": unknown_symbol_sessions,
        "no_bar_unknown_sessions": no_bar_sessions,
        "failed_symbol_queries": query_failed_symbols,
        "not_attempted_symbol_sessions": max(
            0, planned_symbol_sessions - attempted_symbol_sessions
        ),
        "not_attempted_symbols": max(0, len(symbols) - attempted_symbols),
        "session_symbol_counts": {
            value.isoformat(): {
                "requested": len(symbols),
                "attempted": attempted_symbols,
                "not_attempted": max(0, len(symbols) - attempted_symbols),
            }
            for value in sessions
        },
        "persisted_rows_by_session": {value.isoformat(): 0 for value in sessions},
        "rejected_rows": rejected_rows,
        "non_observed_field_values": field_unknown_count,
        "succeeded_symbol_sessions": successful_bar_rows,
        "unknown_count": unknown_symbol_sessions,
        "query_status": response_status,
        "query_calls": response.get("query_calls", 0),
        "retry_count": response.get("retry_count", 0),
        "budget_plan": budget_plan,
        "adjustment_flag": "3",
        "price_coordinate": "RAW_UNADJUSTED",
        "no_bar_means_suspension": False,
        "source_network_called": (
            bool(response.get("source_network_called"))
            if "source_network_called" in response
            else transport is None
        ),
        "synthetic_transport_injected": transport is not None,
        "database_write": False,
        "database_write_attempted": False,
    }
    if not records:
        outcome["status"] = "NOT_AVAILABLE"
        outcome["reason"] = "未取得可验证目标日Bar；缺Bar不推断停牌或退市"
        return outcome

    writer = persist or postgres_baostock.persist_baostock_daily_capture
    try:
        persisted = writer(
            config,
            capture_id=capture_id,
            records=records,
            units=units,
            cutoff=cutoff,
        )
    except Exception as error:
        outcome.update(
            {
                "status": "SOURCE_OBSERVED_PERSIST_FAILED",
                "persistence_error_type": type(error).__name__,
                "persistence_error_code": getattr(error, "code", "PG_WRITE_FAILED"),
                "database_write": False,
                "database_write_attempted": persist is None,
                "persistence_sink_injected": persist is not None,
            }
        )
        return outcome
    if not isinstance(persisted, Mapping):
        raise BaoStockDailyJobError(
            "PERSIST_RESULT_INVALID", "BaoStock来源写入器未返回typed计数"
        )
    inserted = persisted.get("inserted_rows", 0)
    unchanged = persisted.get("unchanged_rows", 0)
    if (
        type(inserted) is not int
        or inserted < 0
        or type(unchanged) is not int
        or unchanged < 0
    ):
        raise BaoStockDailyJobError(
            "PERSIST_RESULT_INVALID", "来源写入行数必须为非负整数"
        )
    if inserted + unchanged != successful_bar_rows:
        outcome["status"] = "PG_READBACK_MISMATCH"
    else:
        outcome["status"] = (
            "COMPLETED"
            if unknown_symbol_sessions == 0
            and field_unknown_count == 0
            and query_failed_symbols == 0
            and attempted_symbols == len(symbols)
            and response_status == "RESPONSE_RECEIVED"
            else "INCOMPLETE"
        )
    outcome.update(
        {
            "inserted_rows": inserted,
            "unchanged_rows": unchanged,
            "persisted_rows": inserted + unchanged,
            "database_write": persist is None,
            "database_write_attempted": persist is None,
            "persistence_sink_injected": persist is not None,
            "pg_readback_verified": False,
        }
    )
    inserted_by_session = persisted.get("inserted_rows_by_session")
    if (
        not isinstance(inserted_by_session, Mapping)
        or any(
            not isinstance(key, str) or type(value) is not int or value < 0
            for key, value in inserted_by_session.items()
        )
        or sum(inserted_by_session.values()) != inserted
    ):
        outcome.update(
            {
                "status": "PERSIST_RESULT_INVALID",
                "persistence_error_code": "PERSIST_SESSION_COUNTS_INVALID",
                "reason": "BaoStock写入回执缺少按官方会话分解的插入行数；结果不可闭合。",
            }
        )
        return outcome
    reader = readback or postgres_baostock.read_baostock_daily_capture
    expected_records = {
        (
            record.source_symbol,
            record.observation.session_date.isoformat(),
            units.version,
        ): record
        for record in records
    }
    read_rows: list[Mapping[str, Any]] = []
    readback_total: int | None = None
    readback_available = True
    pagination_complete = True
    page_offset = 0
    while True:
        try:
            verified = reader(
                config,
                capture_id=capture_id,
                source_symbols=symbols,
                start_session=sessions[0],
                end_session=sessions[-1],
                cutoff=cutoff,
                limit=500,
                offset=page_offset,
            )
        except Exception as error:
            outcome.update(
                {
                    "status": "PERSISTED_READBACK_FAILED",
                    "readback_error_type": type(error).__name__,
                    "readback_error_code": getattr(error, "code", "PG_READ_FAILED"),
                    "pg_readback_verified": False,
                    "pg_readback_rows": len(read_rows),
                    "pg_readback_total": readback_total,
                }
            )
            return outcome
        if not isinstance(verified, Mapping):
            raise BaoStockDailyJobError(
                "READBACK_RESULT_INVALID", "BaoStock独立读回未返回typed结果"
            )
        page_rows = verified.get("rows")
        page = verified.get("page")
        if not isinstance(page_rows, list) or not isinstance(page, Mapping):
            raise BaoStockDailyJobError(
                "READBACK_RESULT_INVALID", "BaoStock独立读回缺少分页行和计数"
            )
        page_count = page.get("count")
        page_total = page.get("total")
        next_offset = page.get("next_offset")
        if (
            type(page_count) is not int
            or page_count < 0
            or page_count > 500
            or page_count != len(page_rows)
            or type(page_total) is not int
            or page_total < 0
            or type(page.get("offset")) is not int
            or page.get("offset") != page_offset
            or (next_offset is not None and type(next_offset) is not int)
            or page_total != len(expected_records)
        ):
            pagination_complete = False
            if readback_total is None and type(page_total) is int and page_total >= 0:
                readback_total = page_total
            break
        if readback_total is None:
            readback_total = page_total
        elif page_total != readback_total:
            pagination_complete = False
            break
        readback_available = (
            readback_available and verified.get("status") == "AVAILABLE"
        )
        if any(not isinstance(row, Mapping) for row in page_rows):
            pagination_complete = False
            break
        read_rows.extend(page_rows)
        expected_next_offset = (
            page_offset + page_count if page_offset + page_count < page_total else None
        )
        if next_offset != expected_next_offset:
            pagination_complete = False
            break
        if next_offset is None:
            break
        if page_count == 0:
            pagination_complete = False
            break
        page_offset = next_offset

    actual_rows: dict[tuple[object, ...], Mapping[str, Any]] = {}
    duplicate_readback_key = False
    for row in read_rows:
        key = (
            row.get("source_symbol"),
            row.get("session_date"),
            row.get("unit_contract_version"),
        )
        if key in actual_rows:
            duplicate_readback_key = True
        actual_rows[key] = row
    readback_matches = (
        pagination_complete
        and readback_available
        and readback_total == len(expected_records)
        and len(read_rows) == readback_total
        and len(read_rows) == len(expected_records)
        and not duplicate_readback_key
        and set(actual_rows) == set(expected_records)
        and all(
            _readback_record_matches(
                actual_rows[key],
                expected_record,
                capture_id=capture_id,
                units=units,
            )
            for key, expected_record in expected_records.items()
        )
    )
    outcome.update(
        {
            "pg_readback_verified": readback_matches,
            "pg_readback_rows": len(read_rows),
            "pg_readback_total": readback_total,
        }
    )
    if not readback_matches:
        outcome["status"] = "PG_READBACK_MISMATCH"
        return outcome
    persisted_rows_by_session = {value.isoformat(): 0 for value in sessions}
    for record in records:
        session_key = record.observation.session_date.isoformat()
        persisted_rows_by_session[session_key] += 1
    outcome["persisted_rows_by_session"] = persisted_rows_by_session
    outcome["inserted_rows_by_session"] = {
        value.isoformat(): int(inserted_by_session.get(value.isoformat(), 0))
        for value in sessions
    }
    if (
        unknown_symbol_sessions > 0
        or field_unknown_count > 0
        or query_failed_symbols > 0
        or attempted_symbols < len(symbols)
        or response_status != "RESPONSE_RECEIVED"
    ):
        outcome["status"] = "INCOMPLETE"
    else:
        outcome["status"] = "COMPLETED"
    return outcome


def detect_ex_dividend_events_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, tuple[date, ...]]:
    """委托 baostock_exdiv_rebase 全量扫描每股全部除权断口日。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_events_for_sessions as _impl,
    )

    return _impl(config, target_sessions=target_sessions)


def detect_ex_dividend_symbols_for_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, date]:
    """委托 baostock_exdiv_rebase 筛出需换基股票及其最早除权断口日。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_symbols_for_sessions as _impl,
    )

    return _impl(config, target_sessions=target_sessions)


def detect_ex_dividend_symbols_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None = None,
) -> tuple[str, ...]:
    """兼容单日签名：委托 baostock_exdiv_rebase 检出单日需换基股票代码。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_symbols_for_session as _impl,
    )

    return _impl(config, target_session=target_session, prev_session=prev_session)


def backfill_ex_dividend_qfq_history(
    config: Mapping[str, Any],
    *,
    target_session: date,
    prev_session: date | None,
    cutoff: date,
    target_sessions: Sequence[date] | None = None,
    official_sessions: Sequence[date] | None = None,
    unit_contract: BaoUnitContract | None = None,
    symbols_override: Sequence[str] | None = None,
    transport: object | None = None,
    enforce_quota: bool = True,
    raw_changed_symbols: Sequence[str] | None = None,
    on_rebased_in_tx: Callable[[Any, dict[str, Any]], Any] | None = None,
) -> dict[str, Any]:
    """委托 baostock_exdiv_rebase 执行除权换基检测、分类、同事务失效与独立读回。"""
    from stock_a.application.baostock_exdiv_rebase import (
        backfill_ex_dividend_qfq_history as _impl,
    )

    return _impl(
        config,
        target_session=target_session,
        prev_session=prev_session,
        cutoff=cutoff,
        target_sessions=target_sessions,
        official_sessions=official_sessions,
        unit_contract=unit_contract,
        symbols_override=symbols_override,
        transport=transport,
        enforce_quota=enforce_quota,
        raw_changed_symbols=raw_changed_symbols,
        on_rebased_in_tx=on_rebased_in_tx,
    )


def fetch_baostock_market_day_window(
    *,
    sessions: Sequence[date],
    pending_raw_symbols: Sequence[str],
    pending_qfq_symbols: Sequence[str],
    eligible_sessions_by_symbol: Mapping[str, Sequence[date]],
    cutoff: date,
    units: BaoUnitContract,
    config: Mapping[str, Any] | None = None,
    official_sessions: Sequence[date] | None = None,
    query_timeout_seconds: float = 60.0,
    enforce_quota: bool = True,
    bypass_cache: bool = False,
    request_attempt_offsets: Mapping[str, Mapping[str, int]] | None = None,
    progress_callback: Callable[[Mapping[str, Any]], None] | None = None,
    sdk_loader: Callable[[], tuple[Any, str | None]] | None = None,
) -> dict[str, Any]:
    """按官方交易日调用 BaoStock query_daily_history_k_AStock 与 query_daily_adjust_factor：
    - 未复权（adjustflag=3）：每天仅 1 次请求覆盖全市场全部股票并严格规范化；
    - 前复权（adjustflag=2）：仅在满足合法盘后基准且完整连续官方日历的每日复权因子全部校验通过时，
      对窗口内及至基准日无除权除息的股票按数学等价闭合，有除权股或无完整证据时交由调用方走
      query_history_k_data_plus(adjustflag=2) 官方逐股路径。
    """
    from dataclasses import replace as _dc_replace
    from stock_a.application.trading_day_resolver import (
        BAOSTOCK_READY_HOUR,
        BAOSTOCK_READY_MINUTE,
        SHANGHAI_TZ,
        _is_baostock_risk_control_10001011,
        _load_sessions_through,
        resolve_clock_latest_session,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.client import (
        query_daily_market_adjust_factor,
        query_daily_market_k_astock,
    )

    started = perf_counter()
    ordered_sessions = tuple(sorted(set(sessions)))
    raw_syms = tuple(dict.fromkeys(str(s) for s in pending_raw_symbols))
    qfq_syms = tuple(dict.fromkeys(str(s) for s in pending_qfq_symbols))
    if not ordered_sessions or (not raw_syms and not qfq_syms):
        return {
            "status": "SKIPPED",
            "api_calls": 0,
            "login_batches": 0,
            "raw_symbols": (),
            "raw_records_by_symbol": {},
            "raw_attempts": {},
            "raw_failed_symbols": (),
            "raw_missing_symbols": (),
            "qfq_direct_symbols": (),
            "qfq_direct_records_by_symbol": {},
            "qfq_direct_attempts": {},
            "qfq_ex_dividend_symbols": (),
            "qfq_source_mode": None,
            "qfq_factor_window": None,
            "qfq_factor_completed_at": None,
            "ex_dividend_symbols": (),
            "errors": (),
            "elapsed_seconds": 0.0,
        }

    def _valid_clock_pair(
        resp: Mapping[str, Any],
    ) -> tuple[str, str, datetime, datetime] | None:
        raw_s = resp.get("request_started_at")
        raw_c = resp.get("request_completed_at")
        if not isinstance(raw_s, str) or not isinstance(raw_c, str):
            return None
        try:
            dt_s = _response_time(raw_s)
            dt_c = _response_time(raw_c)
        except (BaoStockDailyJobError, ValueError):
            return None
        if (
            dt_s is None
            or dt_c is None
            or dt_s.tzinfo is None
            or dt_c.tzinfo is None
            or dt_c < dt_s
        ):
            return None
        return raw_s, raw_c, dt_s, dt_c

    def _early_abort(status_val: str) -> dict[str, Any]:
        return {
            "status": status_val,
            "api_calls": total_api_calls,
            "login_batches": total_login_batches,
            "raw_symbols": (),
            "raw_records_by_symbol": {},
            "raw_attempts": {},
            "raw_failed_symbols": (),
            "raw_missing_symbols": (),
            "qfq_direct_symbols": (),
            "qfq_direct_records_by_symbol": {},
            "qfq_direct_attempts": {},
            "qfq_ex_dividend_symbols": (),
            "qfq_source_mode": None,
            "qfq_factor_window": None,
            "qfq_factor_completed_at": None,
            "ex_dividend_symbols": (),
            "errors": tuple(errors),
            "elapsed_seconds": perf_counter() - started,
        }

    required_k_fields = frozenset(
        ("date", "code", "open", "high", "low", "close", "preclose", "adjustflag")
    )
    required_adj_fields = frozenset(("code", "dividOperateDate"))

    timeout_s = max(60.0, float(query_timeout_seconds))
    total_api_calls = 0
    total_login_batches = 0
    errors: list[dict[str, Any]] = []
    # 按日缓存已规范化的全市场未复权行（去冗余 raw_dict 降内存）：
    # {session: {symbol: (BaoDailyObservation, fields_tuple, captured_at, started_iso, completed_iso)}}
    market_day_rows_by_session: dict[
        date,
        dict[
            str,
            tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str],
        ],
    ] = {}
    day_meta: dict[date, tuple[tuple[str, ...], str, str, datetime, datetime]] = {}
    raw_contract_failed_symbols: set[str] = set()
    raw_missing_symbols: set[str] = set()

    for day_idx, day in enumerate(ordered_sessions, start=1):
        day_iso = day.isoformat()
        cached_k = (
            None
            if bypass_cache
            else local_cache.read_baostock_market_day_k_cache(
                config, session_date=day_iso
            )
        )
        from_cache_k = cached_k is not None
        if from_cache_k:
            res_k = cached_k
        else:
            res_k = query_daily_market_k_astock(
                day,
                timeout_seconds=timeout_s,
                config=config,
                enforce_quota=enforce_quota,
                sdk_loader=sdk_loader,
            )
            total_api_calls += int(res_k.get("api_calls") or 0)
            total_login_batches += int(res_k.get("login_batches") or 0)

        is_k_risk_blocked = bool(
            res_k.get("risk_control_blocked")
        ) or _is_baostock_risk_control_10001011(
            res_k.get("query_error_code"), res_k.get("query_error_message")
        )
        if is_k_risk_blocked:
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": res_k.get("status"),
                    "error_code": res_k.get("query_error_code"),
                    "error_message": res_k.get("query_error_message"),
                    "risk_control_blocked": True,
                }
            )
            return _early_abort("RISK_CONTROL_BLOCKED")

        if (
            res_k.get("complete") is not True
            or res_k.get("status") != "RESPONSE_RECEIVED"
            or res_k.get("query_error_code") != "0"
            or not res_k.get("raw_row_values")
        ):
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": res_k.get("status"),
                    "error_code": res_k.get("query_error_code"),
                    "error_message": res_k.get("query_error_message"),
                }
            )
            return _early_abort("INCOMPLETE")

        clock_k = _valid_clock_pair(res_k)
        fields_k = tuple(str(f) for f in (res_k.get("response_fields") or ()))
        if (
            clock_k is None
            or not fields_k
            or len(fields_k) != len(set(fields_k))
            or not required_k_fields.issubset(fields_k)
        ):
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": "RESPONSE_CONTRACT_INVALID",
                    "error_code": "MARKET_DAY_K_HEADER_OR_CLOCK_INVALID",
                    "error_message": "按日全市场 K 线响应表头缺字段或捕获时钟缺失/非法",
                }
            )
            return _early_abort("INCOMPLETE")

        started_iso, completed_iso, started_dt, captured_dt = clock_k
        field_count = len(fields_k)
        date_idx = fields_k.index("date")
        code_idx = fields_k.index("code")
        adj_idx = fields_k.index("adjustflag")

        day_map: dict[
            str,
            tuple[BaoDailyObservation, tuple[str, ...], datetime, str, str],
        ] = {}
        seen_raw_codes: dict[str, list[str]] = {}
        struct_error: str | None = None
        for raw_vals in res_k.get("raw_row_values") or ():
            if not isinstance(raw_vals, (list, tuple)) or len(raw_vals) != field_count:
                struct_error = "行长度与表头字段数不一致"
                break
            vals_list = [str(v) for v in raw_vals]
            if vals_list[date_idx] != day_iso:
                struct_error = (
                    f"行交易日 {vals_list[date_idx]} 与目标日 {day_iso} 不一致"
                )
                break
            if vals_list[adj_idx] != "3":
                struct_error = f"未复权响应出现非法坐标 adjustflag={vals_list[adj_idx]}"
                break
            code_key = vals_list[code_idx].strip().lower()
            if not code_key:
                struct_error = "存在空证券代码行"
                break
            prev_vals = seen_raw_codes.get(code_key)
            if prev_vals is not None:
                if prev_vals != vals_list:
                    struct_error = f"同日同证券 {code_key} 存在内容冲突重复行"
                    break
                continue
            seen_raw_codes[code_key] = vals_list
            norm_sym = normalize_baostock_symbol(vals_list[code_idx])
            if norm_sym is None:
                continue
            row_dict = dict(zip(fields_k, vals_list, strict=True))
            try:
                obs = normalize_daily_row(
                    row_dict,
                    returned_fields=fields_k,
                    field_map=_FIELD_MAP,
                    units=units,
                    adjustflag="3",
                )
            except (BaoStockResponseContractError, ContractError):
                raw_contract_failed_symbols.add(norm_sym)
                continue
            if obs.session_date != day:
                struct_error = f"规范化日期 {obs.session_date} 与目标日 {day} 不一致"
                break
            day_map[norm_sym] = (
                obs,
                fields_k,
                captured_dt,
                started_iso,
                completed_iso,
            )

        if struct_error is not None or not day_map:
            errors.append(
                {
                    "api": "query_daily_history_k_AStock",
                    "session_date": day_iso,
                    "status": "RESPONSE_CONTRACT_INVALID",
                    "error_code": "MARKET_DAY_K_BODY_INVALID",
                    "error_message": struct_error or "按日全市场 K 线有效规范化行为空",
                }
            )
            return _early_abort("INCOMPLETE")

        if not from_cache_k:
            local_cache.write_baostock_market_day_k_cache(
                config,
                session_date=day_iso,
                response=res_k,
                sdk_version=res_k.get("sdk_version"),
            )

        day_meta[day] = (fields_k, started_iso, completed_iso, started_dt, captured_dt)
        market_day_rows_by_session[day] = day_map

        if callable(progress_callback):
            try:
                progress_callback(
                    {
                        "phase": "FETCHING",
                        "coordinate": "RAW_UNADJUSTED",
                        "batch_index": day_idx,
                        "total_batches": len(ordered_sessions),
                        "processed_symbols": len(raw_syms)
                        if day_idx == len(ordered_sessions)
                        else int(len(raw_syms) * day_idx / len(ordered_sessions)),
                        "total_symbols": max(len(raw_syms), len(qfq_syms)),
                        "succeeded_symbols": len(day_map),
                        "batch_failed": 0,
                        "retry_count": 0,
                        "api_calls": total_api_calls,
                    }
                )
            except Exception:  # noqa: BLE001
                pass

    # 构造未复权（RAW_UNADJUSTED）同构记录与请求尝试台账：
    # 合同失败股与全市场接口未返回的合法总体成员均留给现役逐股路径核实，绝不冒充逐股成功无数据。
    raw_offsets = (
        request_attempt_offsets.get("RAW_UNADJUSTED", {})
        if isinstance(request_attempt_offsets, Mapping)
        else {}
    )
    raw_ok_syms: list[str] = []
    raw_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    raw_attempts: dict[str, dict[str, Any]] = {}
    for sym in raw_syms:
        if sym in raw_contract_failed_symbols:
            continue
        sym_eligible = tuple(
            d
            for d in eligible_sessions_by_symbol.get(sym, ())
            if d in market_day_rows_by_session
        )
        if not sym_eligible:
            continue
        if any(market_day_rows_by_session[d].get(sym) is None for d in sym_eligible):
            raw_missing_symbols.add(sym)
            continue
        sym_records: list[BaoStockPriceWindowRecord] = []
        sym_row_cnt = 0
        sym_started_pairs: list[tuple[datetime, str]] = []
        sym_completed_pairs: list[tuple[datetime, str]] = []
        sym_fields: tuple[str, ...] | None = None
        for d in sym_eligible:
            entry = market_day_rows_by_session[d][sym]
            meta_fields, meta_start, meta_end, meta_start_dt, meta_dt = day_meta[d]
            sym_started_pairs.append((meta_start_dt, meta_start))
            sym_completed_pairs.append((meta_dt, meta_end))
            obs, f_tup, cap_dt, _s_iso, _c_iso = entry
            sym_row_cnt += 1
            sym_fields = f_tup
            sym_records.append(
                BaoStockPriceWindowRecord(
                    source_symbol=sym,
                    requested_source_code=sym.lower(),
                    source_code=obs.source_code,
                    session_date=d,
                    raw_observation=obs,
                    qfq_ohlc=None,
                    qfq_observation=None,
                    response_fields_by_coordinate={"RAW_UNADJUSTED": f_tup},
                    raw_captured_at=cap_dt,
                    qfq_captured_at=None,
                    coverage_status="QFQ_BAR_MISSING_UNKNOWN",
                )
            )
        raw_ok_syms.append(sym)
        raw_records_by_symbol[sym] = sym_records
        raw_attempts[sym] = {
            "request_started_at": min(sym_started_pairs, key=lambda x: x[0])[1],
            "request_completed_at": max(sym_completed_pairs, key=lambda x: x[0])[1],
            "status": "RESPONSE_RECEIVED",
            "response_row_count": sym_row_cnt,
            "attempt_count": int(raw_offsets.get(sym, 0) or 0) + 1,
            "local_error": None,
            "returned_fields": sym_fields or (),
            "raw_source_mode": "MARKET_DAY_ASTOCK",
        }

    # 检查复权因子：必须覆盖从 earliest session 到合法已发布基准（clock_session 且 <= cutoff）的完整连续官方日历
    qfq_direct_symbols: list[str] = []
    qfq_ex_dividend_symbols: list[str] = []
    qfq_direct_records_by_symbol: dict[str, list[BaoStockPriceWindowRecord]] = {}
    qfq_direct_attempts: dict[str, dict[str, Any]] = {}
    ex_dividend_set: set[str] = set()
    max_factor_completed: tuple[datetime, str] | None = None
    verified_factor_window: tuple[str, str] | None = None

    if qfq_syms:
        clock_info = resolve_clock_latest_session()
        clock_session = clock_info["clock_session"]
        # 授权与盘后就绪边界：
        # 1) cutoff < clock_session：真实官方前复权基准已超过授权 cutoff，绝不越过 cutoff 发起请求，回退官方逐股 QFQ；
        # 2) ordered_sessions[-1] > clock_session：存在盘后尚未就绪的交易日，不得把未发布空响应伪装为零除权，回退官方逐股 QFQ。
        factor_check_ok = (
            cutoff >= clock_session and ordered_sessions[-1] <= clock_session
        )
        factor_days: tuple[date, ...] = ()
        if factor_check_ok:
            factor_end = min(cutoff, clock_session)
            cal_source: tuple[date, ...]
            if (
                official_sessions
                and min(official_sessions) <= ordered_sessions[0]
                and max(official_sessions) >= factor_end
            ):
                cal_source = tuple(sorted(set(official_sessions)))
            else:
                cal_source = _load_sessions_through(factor_end)
            factor_days = tuple(
                d for d in cal_source if ordered_sessions[0] <= d <= factor_end
            )
            tail_count = sum(1 for d in factor_days if d > ordered_sessions[-1])
            if (
                not factor_days
                or not set(ordered_sessions).issubset(factor_days)
                or tail_count > 30
            ):
                factor_check_ok = False

        if factor_check_ok:
            for fd in factor_days:
                fd_iso = fd.isoformat()
                cached_adj = (
                    None
                    if bypass_cache
                    else local_cache.read_baostock_market_day_adjust_factor_cache(
                        config, session_date=fd_iso
                    )
                )
                from_cache_adj = cached_adj is not None
                if from_cache_adj:
                    res_adj = cached_adj
                else:
                    res_adj = query_daily_market_adjust_factor(
                        fd,
                        timeout_seconds=timeout_s,
                        config=config,
                        enforce_quota=enforce_quota,
                        sdk_loader=sdk_loader,
                    )
                    total_api_calls += int(res_adj.get("api_calls") or 0)
                    total_login_batches += int(res_adj.get("login_batches") or 0)

                is_adj_risk_blocked = bool(
                    res_adj.get("risk_control_blocked")
                ) or _is_baostock_risk_control_10001011(
                    res_adj.get("query_error_code"),
                    res_adj.get("query_error_message"),
                )
                if is_adj_risk_blocked:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": res_adj.get("status"),
                            "error_code": res_adj.get("query_error_code"),
                            "error_message": res_adj.get("query_error_message"),
                            "risk_control_blocked": True,
                        }
                    )
                    return _early_abort("RISK_CONTROL_BLOCKED")

                if (
                    res_adj.get("complete") is not True
                    or res_adj.get("status") != "RESPONSE_RECEIVED"
                    or res_adj.get("query_error_code") != "0"
                ):
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": res_adj.get("status"),
                            "error_code": res_adj.get("query_error_code"),
                            "error_message": res_adj.get("query_error_message"),
                        }
                    )
                    factor_check_ok = False
                    break

                clock_adj = _valid_clock_pair(res_adj)
                adj_fields = tuple(
                    str(f) for f in (res_adj.get("response_fields") or ())
                )
                if (
                    clock_adj is None
                    or not adj_fields
                    or len(adj_fields) != len(set(adj_fields))
                    or not required_adj_fields.issubset(adj_fields)
                ):
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_CONTRACT_INVALID",
                            "error_code": "MARKET_DAY_ADJ_HEADER_OR_CLOCK_INVALID",
                            "error_message": "按日复权因子响应表头缺字段或捕获时钟缺失/非法",
                        }
                    )
                    factor_check_ok = False
                    break

                adj_ready_dt = datetime(
                    fd.year,
                    fd.month,
                    fd.day,
                    BAOSTOCK_READY_HOUR,
                    BAOSTOCK_READY_MINUTE,
                    tzinfo=SHANGHAI_TZ,
                )
                if clock_adj[3].astimezone(SHANGHAI_TZ) < adj_ready_dt:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_NOT_READY",
                            "error_code": "MARKET_DAY_ADJ_NOT_READY_YET",
                            "error_message": (
                                f"复权因子捕获完成时刻 {clock_adj[1]} 早于 {fd_iso} "
                                f"{BAOSTOCK_READY_HOUR:02d}:{BAOSTOCK_READY_MINUTE:02d} 盘后就绪门槛，"
                                "不得将未成熟响应当作合法零除权证据"
                            ),
                        }
                    )
                    factor_check_ok = False
                    break

                adj_field_count = len(adj_fields)
                code_idx = adj_fields.index("code")
                div_date_idx = adj_fields.index("dividOperateDate")
                day_ex_syms: set[str] = set()
                adj_body_ok = True
                for adj_vals in res_adj.get("raw_row_values") or ():
                    if (
                        not isinstance(adj_vals, (list, tuple))
                        or len(adj_vals) != adj_field_count
                    ):
                        adj_body_ok = False
                        break
                    code_cell = str(adj_vals[code_idx]).strip()
                    norm_ex = normalize_baostock_symbol(code_cell)
                    if not code_cell or norm_ex is None:
                        adj_body_ok = False
                        break
                    div_date_cell = str(adj_vals[div_date_idx]).strip()
                    if not div_date_cell or div_date_cell != fd_iso:
                        adj_body_ok = False
                        break
                    try:
                        date.fromisoformat(div_date_cell)
                    except ValueError:
                        adj_body_ok = False
                        break
                    day_ex_syms.add(norm_ex)

                if not adj_body_ok:
                    errors.append(
                        {
                            "api": "query_daily_adjust_factor",
                            "session_date": fd_iso,
                            "status": "RESPONSE_CONTRACT_INVALID",
                            "error_code": "MARKET_DAY_ADJ_BODY_INVALID",
                            "error_message": "按日复权因子响应存在非法行长、非法证券代码、缺失或不匹配的除权日期",
                        }
                    )
                    factor_check_ok = False
                    break

                if not from_cache_adj:
                    local_cache.write_baostock_market_day_adjust_factor_cache(
                        config,
                        session_date=fd_iso,
                        response=res_adj,
                        sdk_version=res_adj.get("sdk_version"),
                    )
                ex_dividend_set.update(day_ex_syms)
                if (
                    max_factor_completed is None
                    or clock_adj[3] > max_factor_completed[0]
                ):
                    max_factor_completed = (clock_adj[3], clock_adj[1])

        if not factor_check_ok or max_factor_completed is None:
            # 复权因子检查不可用、未就绪或受历史 cutoff 限制时，保守退回全量逐股官方前复权
            qfq_ex_dividend_symbols = list(qfq_syms)
        else:
            verified_factor_window = (
                factor_days[0].isoformat(),
                factor_days[-1].isoformat(),
            )
            max_factor_dt, max_factor_iso = max_factor_completed
            qfq_offsets = (
                request_attempt_offsets.get("FORWARD_ADJUSTED", {})
                if isinstance(request_attempt_offsets, Mapping)
                else {}
            )
            for sym in qfq_syms:
                if (
                    sym in ex_dividend_set
                    or sym in raw_contract_failed_symbols
                    or sym in raw_missing_symbols
                ):
                    qfq_ex_dividend_symbols.append(sym)
                    continue
                sym_eligible = tuple(
                    d
                    for d in eligible_sessions_by_symbol.get(sym, ())
                    if d in market_day_rows_by_session
                )
                if not sym_eligible:
                    continue
                if any(
                    market_day_rows_by_session[d].get(sym) is None for d in sym_eligible
                ):
                    raw_missing_symbols.add(sym)
                    qfq_ex_dividend_symbols.append(sym)
                    continue
                sym_qfq_records: list[BaoStockPriceWindowRecord] = []
                sym_row_cnt = 0
                sym_started_pairs: list[tuple[datetime, str]] = []
                sym_completed_pairs: list[tuple[datetime, str]] = []
                sym_fields: tuple[str, ...] | None = None
                for d in sym_eligible:
                    entry = market_day_rows_by_session[d][sym]
                    meta_fields, meta_start, meta_end, meta_start_dt, meta_dt = (
                        day_meta[d]
                    )
                    sym_started_pairs.append((meta_start_dt, meta_start))
                    sym_completed_pairs.append((meta_dt, meta_end))
                    raw_obs, f_tup, cap_dt, _s_iso, _c_iso = entry
                    qfq_obs = _dc_replace(
                        raw_obs,
                        adjustment_flag="2",
                        price_coordinate="FORWARD_ADJUSTED",
                    )
                    # 逐行 QFQ 证据完成时间必须覆盖该日 RAW 与全部必要复权因子的最晚获得时间（带时区 datetime 比较）
                    row_qfq_captured_dt = (
                        max_factor_dt if max_factor_dt > cap_dt else cap_dt
                    )
                    sym_row_cnt += 1
                    sym_fields = f_tup
                    sym_qfq_records.append(
                        BaoStockPriceWindowRecord(
                            source_symbol=sym,
                            requested_source_code=sym.lower(),
                            source_code=qfq_obs.source_code,
                            session_date=d,
                            raw_observation=None,
                            qfq_ohlc=BaoStockQfqOhlc(
                                open=qfq_obs.open,
                                high=qfq_obs.high,
                                low=qfq_obs.low,
                                close=qfq_obs.close,
                                preclose=qfq_obs.preclose,
                            ),
                            qfq_observation=qfq_obs,
                            response_fields_by_coordinate={"FORWARD_ADJUSTED": f_tup},
                            raw_captured_at=None,
                            qfq_captured_at=row_qfq_captured_dt,
                            coverage_status="RAW_BAR_MISSING_UNKNOWN",
                        )
                    )
                sym_completed_pairs.append((max_factor_dt, max_factor_iso))
                qfq_direct_symbols.append(sym)
                qfq_direct_records_by_symbol[sym] = sym_qfq_records
                qfq_direct_attempts[sym] = {
                    "request_started_at": min(sym_started_pairs, key=lambda x: x[0])[1],
                    "request_completed_at": max(
                        sym_completed_pairs, key=lambda x: x[0]
                    )[1],
                    "status": "RESPONSE_RECEIVED",
                    "response_row_count": sym_row_cnt,
                    "attempt_count": int(qfq_offsets.get(sym, 0) or 0) + 1,
                    "local_error": None,
                    "returned_fields": sym_fields or (),
                    "qfq_source_mode": "MARKET_DAY_RAW_FACTOR_EQUIVALENT",
                    "factor_window": verified_factor_window,
                    "factor_completed_at": max_factor_iso,
                }

    return {
        "status": "COMPLETED",
        "api_calls": total_api_calls,
        "login_batches": total_login_batches,
        "raw_symbols": tuple(raw_ok_syms),
        "raw_records_by_symbol": raw_records_by_symbol,
        "raw_attempts": raw_attempts,
        "raw_failed_symbols": tuple(sorted(raw_contract_failed_symbols)),
        "raw_missing_symbols": tuple(sorted(raw_missing_symbols)),
        "qfq_direct_symbols": tuple(qfq_direct_symbols),
        "qfq_direct_records_by_symbol": qfq_direct_records_by_symbol,
        "qfq_direct_attempts": qfq_direct_attempts,
        "qfq_ex_dividend_symbols": tuple(qfq_ex_dividend_symbols),
        "qfq_source_mode": (
            "MARKET_DAY_RAW_FACTOR_EQUIVALENT" if qfq_direct_symbols else None
        ),
        "qfq_factor_window": verified_factor_window,
        "qfq_factor_completed_at": (
            max_factor_completed[1] if max_factor_completed is not None else None
        ),
        "ex_dividend_symbols": tuple(sorted(ex_dividend_set)),
        "errors": tuple(errors),
        "elapsed_seconds": perf_counter() - started,
    }
