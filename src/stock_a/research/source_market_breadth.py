"""固定来源代码集合的BaoStock QFQ价格市场宽度纯计算内核。"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from fractions import Fraction
import re
from typing import Any

_SOURCE_SYMBOL = re.compile(r"^(SH|SZ|BJ)\.[0-9]{6}$")
_PRICE_COORDINATE = "FORWARD_ADJUSTED"
SOURCE_MARKET_BREADTH_CONTRACT = "MKT-02_BAOSTOCK_QFQ_POSITIVE_RETURN_STATE_DELTA_R3"


@dataclass(frozen=True)
class SourceCohortIdentity:
    """目标日paired BaoStock捕获和实际时钟身份。"""

    target_session: date
    source_capture_id: int | None
    price_coordinate: str
    source_time_quality: str
    source_available_at: str | None
    capture_read_started_at: str | None
    capture_validated_at: str | None
    source_clock_role: str | None
    price_row_count: int
    capture_expected_price_row_count: int
    target_present_count: int
    target_missing_count: int
    read_failed_count: int
    calendar_id: str
    calendar_revision: str


@dataclass(frozen=True)
class QfqPriceObservation:
    """一个BaoStock QFQ来源捕获、官方会话和来源代码的收盘观察。"""

    source_symbol: str
    session_date: date
    source_capture_id: int | None
    selected_close: Decimal | Fraction | int | None
    price_quality: str
    price_reason: str | None
    bar_status: str
    price_coordinate: str = _PRICE_COORDINATE
    trade_status_state: str = "UNKNOWN"
    trade_status_reason: str | None = None


@dataclass(frozen=True)
class SourceMarketBreadthInput:
    """纯核全部输入；数据库、日历资源和文件读取由调用方负责。"""

    cohort: SourceCohortIdentity
    source_symbols: tuple[str, ...]
    research_cutoff: date
    calendar_id: str
    calendar_revision: str
    official_sessions: tuple[date, ...]
    observations: tuple[QfqPriceObservation, ...]
    comparable_pair_t_symbols: frozenset[str] = frozenset()
    comparable_pair_t3_symbols: frozenset[str] = frozenset()


@dataclass(frozen=True)
class SourceMarketBreadthSymbol:
    """单一来源代码的两端收益、正收益状态差和独立未知原因。"""

    source_symbol: str
    ret1_t: Fraction | None
    ret1_t_minus_3: Fraction | None
    positive_t: int | None
    positive_t_minus_3: int | None
    delta_indicator: int | None
    classification: str
    primary_unknown_reason: str | None
    unknown_reason_detail: str | None


@dataclass(frozen=True)
class SourceMarketBreadthResult:
    """来源代码固定篮宽度及互斥分母。"""

    target_session: date
    research_cutoff: date
    session_window: tuple[date, date, date, date, date]
    contract_version: str
    cohort: SourceCohortIdentity
    n_source: int
    n_eligible: int
    counts: dict[str, int]
    unknown_reason_counts: dict[str, int]
    coverage: Fraction | None
    b_fixed_source: Fraction | None
    symbols: tuple[SourceMarketBreadthSymbol, ...]


def _fraction(value: Any) -> Fraction:
    if isinstance(value, bool):
        raise ValueError("布尔值不能作为QFQ价格")
    if isinstance(value, Fraction):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("QFQ价格必须为有限值")
        return Fraction(value)
    if isinstance(value, int):
        return Fraction(value)
    raise ValueError("QFQ价格必须是精确Decimal、Fraction或整数")


def _validate_input(inputs: SourceMarketBreadthInput) -> tuple[date, ...]:
    cohort = inputs.cohort
    if type(inputs.research_cutoff) is not date:
        raise ValueError("研究截止日必须是date")
    if (
        type(cohort.target_session) is not date
        or cohort.target_session > inputs.research_cutoff
    ):
        raise ValueError("来源目标日必须是截止日前的明确会话")
    if (
        cohort.source_capture_id is not None
        and (type(cohort.source_capture_id) is not int or cohort.source_capture_id <= 0)
    ) or cohort.price_coordinate != _PRICE_COORDINATE:
        raise ValueError("市场宽度来源捕获溯源或QFQ坐标无效")
    if (
        inputs.calendar_id != cohort.calendar_id
        or inputs.calendar_revision != cohort.calendar_revision
    ):
        raise ValueError("官方日历身份与输入会话不一致")
    if (
        type(cohort.price_row_count) is not int
        or cohort.price_row_count < 0
        or type(cohort.capture_expected_price_row_count) is not int
        or cohort.capture_expected_price_row_count < 0
        or any(
            type(value) is not int or value < 0
            for value in (
                cohort.target_present_count,
                cohort.target_missing_count,
                cohort.read_failed_count,
            )
        )
        or cohort.price_row_count != cohort.capture_expected_price_row_count
        or cohort.price_row_count != len(inputs.source_symbols)
        or cohort.target_present_count
        + cohort.target_missing_count
        + cohort.read_failed_count
        != cohort.price_row_count
    ):
        raise ValueError("Raw行数或来源状态分母不闭合")
    if cohort.source_capture_id is not None and (
        not cohort.source_clock_role
        or not cohort.capture_read_started_at
        or not cohort.capture_validated_at
    ):
        raise ValueError("paired BaoStock捕获时钟身份不完整")
    if (
        cohort.source_available_at is not None
        and cohort.source_time_quality != "VERIFIED_SOURCE_TIME"
    ):
        raise ValueError("来源available_at与来源时间质量声明不一致")
    if (
        type(inputs.official_sessions) is not tuple
        or not inputs.official_sessions
        or any(type(session) is not date for session in inputs.official_sessions)
        or any(
            left >= right
            for left, right in zip(
                inputs.official_sessions, inputs.official_sessions[1:]
            )
        )
    ):
        raise ValueError("官方市场日历会话必须是唯一递增date序列")
    try:
        target_index = inputs.official_sessions.index(cohort.target_session)
    except ValueError as error:
        raise ValueError("目标日不在官方市场会话中") from error
    if target_index < 4:
        raise ValueError("官方会话历史不足以取得t至t-4")
    window = inputs.official_sessions[target_index - 4 : target_index + 1]
    if len(window) != 5 or window[-1] != cohort.target_session:
        raise ValueError("官方会话窗口未闭合")
    if any(session > inputs.research_cutoff for session in window):
        raise ValueError("官方会话窗口超过研究截止日")
    source_symbols = set(inputs.source_symbols)
    if any(
        not isinstance(symbol, str) or _SOURCE_SYMBOL.fullmatch(symbol) is None
        for symbol in inputs.source_symbols
    ) or len(source_symbols) != len(inputs.source_symbols):
        raise ValueError("来源代码集合必须唯一并使用SH./SZ./BJ.来源代码")
    needed_sessions = {window[0], window[1], window[3], window[4]}
    seen: set[tuple[str, date]] = set()
    for observation in inputs.observations:
        if not isinstance(observation, QfqPriceObservation):
            raise ValueError("价格观察必须使用QfqPriceObservation")
        key = (observation.source_symbol, observation.session_date)
        if observation.source_symbol not in source_symbols:
            raise ValueError("价格观察包含固定来源集合以外的代码")
        if observation.session_date not in needed_sessions:
            raise ValueError("价格观察不属于t、t-1、t-3、t-4官方会话")
        if observation.trade_status_state not in {
            "ACTUAL",
            "CONFIRMED_SUSPENSION",
            "UNKNOWN",
        }:
            raise ValueError(
                "BaoStock交易状态必须是ACTUAL、CONFIRMED_SUSPENSION或UNKNOWN"
            )
        if key in seen:
            raise ValueError("相同来源代码和官方会话存在重复QFQ价格")
        seen.add(key)
    return window


def _observed_close(
    observation: QfqPriceObservation | None,
    *,
    cohort: SourceCohortIdentity,
    expected_session: date,
) -> tuple[Fraction | None, str | None, str | None]:
    if observation is None:
        return None, "QFQ_SESSION_ROW_MISSING", None
    if observation.session_date != expected_session:
        return None, "OFFICIAL_SESSION_MISMATCH", None
    if observation.source_capture_id is None:
        return None, "QFQ_SOURCE_CAPTURE_ID_MISSING", None
    if observation.price_coordinate != _PRICE_COORDINATE:
        return None, "PRICE_COORDINATE_NOT_FORWARD_ADJUSTED", None
    if observation.bar_status == "CONFIRMED_SUSPENSION":
        return None, "CONFIRMED_SUSPENSION_NO_LEGAL_QFQ_PRICE", observation.price_reason
    if observation.bar_status == "TARGET_MISSING":
        return None, "TARGET_BAR_MISSING", observation.price_reason
    if observation.bar_status == "READ_FAILED":
        return None, "QFQ_READ_FAILED", observation.price_reason
    if observation.bar_status != "TARGET_PRESENT":
        return None, "BAR_STATUS_NOT_OBSERVED", observation.price_reason
    if observation.trade_status_state == "CONFIRMED_SUSPENSION":
        return (
            None,
            "CONFIRMED_SUSPENSION_NO_LEGAL_QFQ_PRICE",
            observation.trade_status_reason,
        )
    if observation.trade_status_state != "ACTUAL":
        return (
            None,
            "TRADE_STATUS_UNKNOWN",
            observation.trade_status_reason or observation.price_reason,
        )
    if observation.price_quality != "OBSERVED":
        reason = (
            observation.price_reason or f"PRICE_QUALITY_{observation.price_quality}"
        )
        return None, reason, observation.price_reason
    try:
        close = _fraction(observation.selected_close)
    except (ValueError, TypeError, ZeroDivisionError):
        return None, "QFQ_CLOSE_INVALID", observation.price_reason
    if close <= 0:
        return None, "QFQ_CLOSE_NOT_POSITIVE", observation.price_reason
    return close, None, None


def calculate_source_market_breadth(
    inputs: SourceMarketBreadthInput,
) -> SourceMarketBreadthResult:
    """按MKT-02计算固定来源篮的正收益状态差，不读取外部状态。"""
    window = _validate_input(inputs)
    target_session = window[4]
    t_minus_1 = window[3]
    t_minus_3 = window[1]
    t_minus_4 = window[0]
    bars = {
        (observation.source_symbol, observation.session_date): observation
        for observation in inputs.observations
    }
    symbols: list[SourceMarketBreadthSymbol] = []
    counts = {
        "COMPARABLE_GAIN": 0,
        "COMPARABLE_LOSS": 0,
        "COMPARABLE_BOTH_POSITIVE": 0,
        "COMPARABLE_BOTH_NONPOSITIVE": 0,
        "UNKNOWN": 0,
    }
    unknown_reasons: Counter[str] = Counter()

    for source_symbol in inputs.source_symbols:
        current_t, reason_t, detail_t = _observed_close(
            bars.get((source_symbol, target_session)),
            cohort=inputs.cohort,
            expected_session=target_session,
        )
        previous_t, reason_t1, detail_t1 = _observed_close(
            bars.get((source_symbol, t_minus_1)),
            cohort=inputs.cohort,
            expected_session=t_minus_1,
        )
        current_t3, reason_t3, detail_t3 = _observed_close(
            bars.get((source_symbol, t_minus_3)),
            cohort=inputs.cohort,
            expected_session=t_minus_3,
        )
        previous_t3, reason_t4, detail_t4 = _observed_close(
            bars.get((source_symbol, t_minus_4)),
            cohort=inputs.cohort,
            expected_session=t_minus_4,
        )

        ret_t = (
            current_t / previous_t - 1
            if current_t is not None and previous_t is not None
            else None
        )
        ret_t3 = (
            current_t3 / previous_t3 - 1
            if current_t3 is not None and previous_t3 is not None
            else None
        )
        pair_t = (
            bars.get((source_symbol, target_session)),
            bars.get((source_symbol, t_minus_1)),
        )
        pair_t3 = (
            bars.get((source_symbol, t_minus_3)),
            bars.get((source_symbol, t_minus_4)),
        )
        pair_t_comparable = (
            pair_t[0] is not None
            and pair_t[1] is not None
            and pair_t[0].source_capture_id is not None
            and pair_t[1].source_capture_id is not None
            and (
                pair_t[0].source_capture_id == pair_t[1].source_capture_id
                or source_symbol in inputs.comparable_pair_t_symbols
            )
        )
        pair_t3_comparable = (
            pair_t3[0] is not None
            and pair_t3[1] is not None
            and pair_t3[0].source_capture_id is not None
            and pair_t3[1].source_capture_id is not None
            and (
                pair_t3[0].source_capture_id == pair_t3[1].source_capture_id
                or source_symbol in inputs.comparable_pair_t3_symbols
            )
        )
        if ret_t is not None and not pair_t_comparable:
            ret_t = None
            reason_t = "QFQ_SOURCE_CAPTURE_MISMATCH"
        if ret_t3 is not None and not pair_t3_comparable:
            ret_t3 = None
            reason_t3 = "QFQ_SOURCE_CAPTURE_MISMATCH"
        if ret_t is not None and ret_t3 is not None:
            qfq_sources = {
                observation.source_capture_id
                for observation in (*pair_t, *pair_t3)
                if observation is not None
            }
            both_pairs_proven = pair_t_comparable and pair_t3_comparable
            if (len(qfq_sources) != 1 or None in qfq_sources) and not both_pairs_proven:
                ret_t = None
                ret_t3 = None
                reason_t = "QFQ_CROSS_PERIOD_BASIS_UNPROVEN"
                reason_t3 = "QFQ_CROSS_PERIOD_BASIS_UNPROVEN"
        positive_t = int(ret_t > 0) if ret_t is not None else None
        positive_t3 = int(ret_t3 > 0) if ret_t3 is not None else None
        missing_t = reason_t or reason_t1
        missing_t_detail = detail_t or detail_t1
        missing_t3 = reason_t3 or reason_t4
        missing_t3_detail = detail_t3 or detail_t4

        if ret_t is None or ret_t3 is None:
            if ret_t is None:
                primary_reason = f"RET1_T:{missing_t or 'PRICE_UNAVAILABLE'}"
                detail = missing_t_detail
            else:
                primary_reason = f"RET1_T_MINUS_3:{missing_t3 or 'PRICE_UNAVAILABLE'}"
                detail = missing_t3_detail
            counts["UNKNOWN"] += 1
            unknown_reasons[primary_reason] += 1
            symbols.append(
                SourceMarketBreadthSymbol(
                    source_symbol=source_symbol,
                    ret1_t=ret_t,
                    ret1_t_minus_3=ret_t3,
                    positive_t=positive_t,
                    positive_t_minus_3=positive_t3,
                    delta_indicator=None,
                    classification="UNKNOWN",
                    primary_unknown_reason=primary_reason,
                    unknown_reason_detail=detail,
                )
            )
            continue

        delta = positive_t - positive_t3
        if delta == 1:
            classification = "COMPARABLE_GAIN"
        elif delta == -1:
            classification = "COMPARABLE_LOSS"
        elif positive_t == 1:
            classification = "COMPARABLE_BOTH_POSITIVE"
        else:
            classification = "COMPARABLE_BOTH_NONPOSITIVE"
        counts[classification] += 1
        symbols.append(
            SourceMarketBreadthSymbol(
                source_symbol=source_symbol,
                ret1_t=ret_t,
                ret1_t_minus_3=ret_t3,
                positive_t=positive_t,
                positive_t_minus_3=positive_t3,
                delta_indicator=delta,
                classification=classification,
                primary_unknown_reason=None,
                unknown_reason_detail=None,
            )
        )

    n_source = len(inputs.source_symbols)
    n_eligible = n_source - counts["UNKNOWN"]
    if sum(counts.values()) != n_source:
        raise ValueError("来源集合未被互斥分类完整覆盖")
    breadth = (
        Fraction(counts["COMPARABLE_GAIN"] - counts["COMPARABLE_LOSS"], n_eligible)
        if n_eligible
        else None
    )
    coverage = Fraction(n_eligible, n_source) if n_source else None
    if breadth is not None and not Fraction(-1) <= breadth <= Fraction(1):
        raise ValueError("固定来源宽度超出[-1,1]fraction范围")
    return SourceMarketBreadthResult(
        target_session=inputs.cohort.target_session,
        research_cutoff=inputs.research_cutoff,
        session_window=window,
        contract_version=SOURCE_MARKET_BREADTH_CONTRACT,
        cohort=inputs.cohort,
        n_source=n_source,
        n_eligible=n_eligible,
        counts=counts,
        unknown_reason_counts=dict(sorted(unknown_reasons.items())),
        coverage=coverage,
        b_fixed_source=breadth,
        symbols=tuple(symbols),
    )
