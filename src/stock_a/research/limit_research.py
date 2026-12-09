"""以现役限价事实归类涨停专题样本与覆盖。"""

from collections import Counter
from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.domain.formal_forward_benchmarks import evaluate_suspension_marked_estimate
from stock_a.research.d0_price_facts import qfq_series_economically_comparable
from stock_a.research.entry_history.support import trade_status_state_from_pg_row
from stock_a.research.source_forward_path import (
    exploratory_raw_path,
    _qfq_row_metric_field,
    _row_qfq_coordinate_id,
)


TARGET_BOARDS = ("MAIN_BOARD", "GEM", "STAR_BOARD")
ACTIVE_SESSION_COUNT = 30
OUTCOME_HORIZONS = (1, 3, 5, 10, 20, 30)


def pre_limit_profile(
    sessions: Sequence[date], rows: Mapping[date, Mapping[str, Any]]
) -> tuple[tuple[Fraction | None, ...], Fraction | None, str, Fraction | None]:
    """按T0前最后官方会话为端点计算出生前特征。"""
    if not sessions:
        return (None, None, None, None), None, "UNKNOWN", None
    last = sessions[-1]
    close, _, _ = _qfq_row_metric_field(rows.get(last), "close")
    if close is None:
        return (None, None, None, None), None, "UNKNOWN", None

    def comparable(start: date) -> bool:
        return start == last or qfq_series_economically_comparable(
            rows, start, last, official_sessions=sessions
        )

    returns = []
    for size in (5, 10, 20, 30):
        if len(sessions) <= size:
            returns.append(None)
            continue
        day = sessions[-size - 1]
        prior = rows.get(day)
        current = rows[last]
        baseline, _, _ = _qfq_row_metric_field(prior, "close")
        symbol = current.get("source_symbol")
        coordinate = (
            _row_qfq_coordinate_id(current, symbol=symbol)
            if isinstance(symbol, str)
            and prior
            and prior.get("source_symbol") == symbol
            else None
        )
        same_coordinate = (
            coordinate is not None
            and coordinate == _row_qfq_coordinate_id(prior, symbol=symbol)
        )
        returns.append(
            close / baseline - 1
            if baseline is not None and (same_coordinate or comparable(day))
            else None
        )
    if len(sessions) < 20 or not comparable(sessions[-20]):
        return tuple(returns), None, "UNKNOWN", None
    closes = [
        _qfq_row_metric_field(rows.get(day), "close")[0] for day in sessions[-20:]
    ]
    highest_close = (
        max(value for value in closes if value is not None)
        if None not in closes
        else None
    )
    lows = [_qfq_row_metric_field(rows.get(day), "low")[0] for day in sessions[-20:]]
    highs = [_qfq_row_metric_field(rows.get(day), "high")[0] for day in sessions[-20:]]
    if any(value is None for value in (*lows, *highs)):
        return tuple(returns), None, "UNKNOWN", highest_close
    low, high = min(lows), max(highs)
    if low == high:
        return tuple(returns), None, "NOT_APPLICABLE", highest_close
    if not low <= close <= high:
        return tuple(returns), None, "UNKNOWN", highest_close
    return tuple(returns), (close - low) / (high - low), "NON_PIT", highest_close


def calculate_limit_outcome(
    *,
    sessions: Sequence[date],
    rows: Sequence[Mapping[str, Any]],
    relimit_by_session: Mapping[date, str],
    horizon: int,
    due_session: date | None,
    source_capture_id: int | None,
) -> dict[str, Any]:
    """复用 Forward 价格数学，独立结算续板证据和首次达峰日。"""
    if horizon not in OUTCOME_HORIZONS:
        raise ValueError("涨停专题期限无效")
    path = exploratory_raw_path(
        sessions,
        rows,
        horizon,
        target_session=due_session,
        source_capture_id=source_capture_id,
        price_coordinate="FORWARD_ADJUSTED",
        include_chart_points=False,
    )
    if len(sessions) <= horizon:
        return {"status": "NOT_DUE", "due_session": due_session}
    returns = path["endpoint"]["qfq_close_relative_change"]
    value = returns["value"]
    by_day = {row["session_date"]: row for row in rows}
    endpoint_kind = "ACTUAL_CLOSE" if value is not None else "UNKNOWN"
    endpoint_quality = returns["quality"]
    end_return = Fraction(value["exact"]) if value is not None else None
    quote_age = None
    endpoint_reason = returns.get("reason")
    if end_return is None and due_session == sessions[-1]:
        estimate = _suspension_endpoint_estimate(sessions, by_day)
        if estimate is not None:
            endpoint_reason = estimate["reason"]
            if estimate["quality"] == "MARKED_ESTIMATE":
                endpoint_kind = "SUSPENSION_ESTIMATE"
                endpoint_quality = estimate["quality"]
                end_return = estimate["return_value"]
                quote_age = estimate["quote_age_sessions"]
    metrics = path["path_values"] or {}
    mdd = metrics.get("mdd")
    peak_age = None
    closes = [_qfq_row_metric_field(by_day.get(day), "close")[0] for day in sessions]
    peak_reason = "QFQ_CLOSE_UNKNOWN"
    if all(close is not None for close in closes):
        peak_reason = "QFQ_CROSS_CAPTURE_CONTINUITY_UNPROVEN"
    if None not in closes and qfq_series_economically_comparable(
        by_day, sessions[0], sessions[-1], official_sessions=sessions
    ):
        peak_age = closes.index(max(closes))
        peak_reason = None
    flags = [relimit_by_session.get(day, "UNKNOWN") for day in sessions[1:]]
    lower_bound = flags.count("TRUE")
    all_known = all(flag in {"TRUE", "FALSE", "NA"} for flag in flags)
    return {
        "status": "EVALUATED",
        "due_session": due_session,
        "end_return": end_return,
        "endpoint_quality": endpoint_quality,
        "endpoint_kind": endpoint_kind,
        "endpoint_reason": endpoint_reason,
        "quote_age_sessions": quote_age,
        "mfe": Fraction(metrics["mfe"]) if metrics.get("mfe") is not None else None,
        "mae": Fraction(metrics["mae"]) if metrics.get("mae") is not None else None,
        "mdd": -Fraction(mdd) if mdd is not None else None,
        "peak_age": peak_age,
        "relimit_count": lower_bound if all_known else None,
        "relimit_count_lower_bound": lower_bound,
        "ever_relimit": "TRUE" if lower_bound else "FALSE" if all_known else "UNKNOWN",
        "metric_qualities": {
            **path["metric_qualities"],
            "peak_age": "OBSERVED" if peak_age is not None else "UNKNOWN",
        },
        "metric_reasons": {**path["metric_reasons"], "peak_age": peak_reason},
    }


def _suspension_endpoint_estimate(
    sessions: Sequence[date], rows: Mapping[date, Mapping[str, Any]]
) -> dict[str, Any] | None:
    """仅连续有证停牌且最近实际报价与T0经济坐标可比时估值。"""
    start = rows.get(sessions[0])
    symbol = start.get("source_symbol") if start else None
    if not isinstance(symbol, str):
        return None
    start_coordinate = _row_qfq_coordinate_id(start, symbol=symbol)
    quote_age = 0
    for day in reversed(sessions):
        row = rows.get(day)
        if row is None or row.get("source_symbol") != symbol:
            return None
        trade_status, _ = trade_status_state_from_pg_row(
            row, price_coordinate="FORWARD_ADJUSTED"
        )
        if trade_status == "CONFIRMED_SUSPENSION":
            quote_age += 1
            continue
        if trade_status != "ACTUAL" or quote_age == 0:
            return None
        return evaluate_suspension_marked_estimate(
            trade_status="CONFIRMED_SUSPENSION",
            t0_close=_qfq_row_metric_field(start, "close")[0],
            last_actual_close=_qfq_row_metric_field(row, "close")[0],
            quote_age_sessions=quote_age,
            basis_verified=(
                start_coordinate is not None
                and start_coordinate == _row_qfq_coordinate_id(row, symbol=symbol)
            )
            or qfq_series_economically_comparable(
                rows, sessions[0], day, official_sessions=sessions
            ),
        )
    return None


@dataclass(frozen=True)
class ActiveBirth:
    event_id: int
    source_symbol: str
    t0: date


@dataclass(frozen=True)
class IdentityAtObservation:
    current_symbol: str | None
    state: str


@dataclass(frozen=True)
class ActiveMembership:
    birth: ActiveBirth
    age: int
    current_symbol: str | None
    identity_state: str


def active_limit_memberships(
    *,
    sessions: Sequence[date],
    as_of: date,
    births: Sequence[ActiveBirth],
    identity: Mapping[int, IdentityAtObservation],
) -> tuple[dict[str, list[ActiveMembership]], list[ActiveMembership]]:
    """在官方会话窗口内，先按逐事件身份证据解析，再按当前代码汇聚。"""
    if any(left >= right for left, right in zip(sessions, sessions[1:])):
        raise ValueError("活动集合须使用严格递增的官方会话")
    index = {value: i for i, value in enumerate(sessions)}
    if as_of not in index:
        raise ValueError("观察日不在官方日历中")
    active: dict[str, list[ActiveMembership]] = {}
    unresolved = []
    for birth in sorted(births, key=lambda event: (event.t0, event.event_id)):
        if birth.t0 not in index:
            raise ValueError("涨停样本日期不在输入官方日历中")
        age = index[as_of] - index[birth.t0]
        if not 0 <= age <= ACTIVE_SESSION_COUNT:
            continue
        proof = identity.get(birth.event_id)
        if age == 0:
            member = ActiveMembership(birth, age, birth.source_symbol, "AT_BIRTH")
        elif proof is not None and proof.state == "CONTINUOUS" and proof.current_symbol:
            member = ActiveMembership(birth, age, proof.current_symbol, proof.state)
        else:
            member = ActiveMembership(
                birth, age, None, proof.state if proof else "UNKNOWN"
            )
        if member.current_symbol is None:
            unresolved.append(member)
        else:
            active.setdefault(member.current_symbol, []).append(member)
    return active, unresolved


@dataclass(frozen=True)
class LimitDayEvidence:
    board: str | None
    security_type: str | None
    listing_proven: bool
    is_st: bool | None
    limit_status: str | None
    close_limit_up: str | None
    touched_limit_up: str | None


@dataclass(frozen=True)
class LimitDayCoverage:
    directory_status: str
    assessment_status: str
    roster_counts: dict[str, int] | None
    board_counts: dict[str, dict[str, int]] | None
    confirmed: frozenset[str]
    extra_confirmed: frozenset[str] | None


def _classify(evidence: LimitDayEvidence | None) -> str:
    if (
        evidence is None
        or evidence.board in {None, "UNKNOWN"}
        or evidence.security_type in {None, "UNKNOWN"}
    ):
        return "unknown_eligibility"
    if evidence.board == "BEIJING_BOARD":
        return "excluded_bj"
    if evidence.board not in TARGET_BOARDS or evidence.security_type != "STOCK":
        return "outside_scope"
    if not evidence.listing_proven:
        return "unknown_eligibility"
    if evidence.is_st is True:
        return "excluded_st"
    if evidence.is_st is None:
        return "unknown_st"
    if evidence.limit_status is None:
        return "missing_raw_or_limit"
    if evidence.limit_status in {"NA_NO_PRICE_LIMIT", "NA_SUSPENDED"}:
        return "not_applicable"
    if evidence.limit_status != "ASSESSABLE":
        return "unknown_limit"
    if evidence.close_limit_up == "TRUE":
        return "close_limit_up"
    if evidence.close_limit_up == "FALSE":
        return "close_not_limit_up"
    return "unknown_limit"


_TARGET_LEAVES = (
    "excluded_st",
    "unknown_st",
    "not_applicable",
    "missing_raw_or_limit",
    "unknown_limit",
    "close_limit_up",
    "close_not_limit_up",
)
_UNCERTAIN_LEAVES = (
    "unknown_eligibility",
    "unknown_st",
    "missing_raw_or_limit",
    "unknown_limit",
)


def _totals(classes: Counter[str]) -> dict[str, int]:
    assessable = classes["close_limit_up"] + classes["close_not_limit_up"]
    target = sum(classes[key] for key in _TARGET_LEAVES)
    return {
        **{key: classes[key] for key in _TARGET_LEAVES},
        "excluded_bj": classes["excluded_bj"],
        "outside_scope": classes["outside_scope"],
        "unknown_eligibility": classes["unknown_eligibility"],
        "touched_not_closed": classes["touched_not_closed"],
        "assessable": assessable,
        "non_st_candidates": target - classes["excluded_st"] - classes["unknown_st"],
        "target_board": target,
        "roster_total": target
        + classes["excluded_bj"]
        + classes["outside_scope"]
        + classes["unknown_eligibility"],
    }


def classify_limit_day(
    *,
    roster: Set[str] | None,
    roster_reconciled: bool,
    evidence_by_symbol: Mapping[str, LimitDayEvidence],
) -> LimitDayCoverage:
    """名录守恒独立于逐股确认，名录外样本也须通过同一资格判定。"""
    if roster is None and roster_reconciled:
        raise ValueError("名录不可枚举，无法完成键对账")
    total: Counter[str] = Counter()
    by_board: dict[str, Counter[str]] = {board: Counter() for board in TARGET_BOARDS}
    confirmed = set()
    for symbol in roster or ():
        evidence = evidence_by_symbol.get(symbol)
        classification = _classify(evidence)
        total[classification] += 1
        if classification in _TARGET_LEAVES and evidence is not None:
            by_board[evidence.board][classification] += 1
        elif (
            classification == "unknown_eligibility"
            and evidence is not None
            and evidence.board in TARGET_BOARDS
        ):
            by_board[evidence.board]["unknown_eligibility"] += 1
        if classification == "close_limit_up":
            confirmed.add(symbol)
        elif (
            classification == "close_not_limit_up"
            and evidence is not None
            and evidence.touched_limit_up == "TRUE"
        ):
            total["touched_not_closed"] += 1
            by_board[evidence.board]["touched_not_closed"] += 1

    additional = frozenset(
        symbol
        for symbol, evidence in evidence_by_symbol.items()
        if (roster is None or symbol not in roster)
        and _classify(evidence) == "close_limit_up"
    )
    roster_reconciled = roster_reconciled and not (
        additional
        or any(
            symbol not in (roster or ())
            and evidence.listing_proven
            and evidence.board in TARGET_BOARDS
            and evidence.security_type == "STOCK"
            for symbol, evidence in evidence_by_symbol.items()
        )
    )
    return LimitDayCoverage(
        directory_status=(
            "NOT_COMPUTED"
            if roster is None
            else "RECONCILED"
            if roster_reconciled
            else "PARTIAL"
        ),
        assessment_status=(
            "COMPLETE"
            if roster_reconciled and not any(total[key] for key in _UNCERTAIN_LEAVES)
            else "PARTIAL"
        ),
        roster_counts=_totals(total) if roster is not None else None,
        board_counts=(
            {board: _totals(counts) for board, counts in by_board.items()}
            if roster is not None
            else None
        ),
        confirmed=frozenset(confirmed) | additional,
        extra_confirmed=additional if roster is not None else None,
    )
