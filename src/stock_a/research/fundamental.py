"""共享基本面的可比较数值计算。"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True)
class ReportChange:
    difference: Decimal | None
    relative_change: Decimal | None
    percentage_points: Decimal | None
    profit_transition: str | None


def compare_reports(
    current: Decimal | None,
    previous: Decimal | None,
    *,
    ratio: bool = False,
    profit: bool = False,
) -> ReportChange:
    """比较调用方已核对口径和会计期间的两个数值。"""
    if current is None or previous is None:
        return ReportChange(None, None, None, "UNKNOWN" if profit else None)
    difference = current - previous
    transition = None
    if profit:
        if current == 0 or previous == 0:
            transition = "BREAK_EVEN"
        elif previous < 0 < current:
            transition = "TURN_PROFIT"
        elif current < 0 < previous:
            transition = "TURN_LOSS"
    return ReportChange(
        difference,
        difference / previous if previous > 0 else None,
        difference * 100 if ratio else None,
        transition,
    )


@dataclass(frozen=True)
class ValuationRank:
    percentile: Decimal | None
    count: int
    first_session: date | None
    last_session: date | None


def valuation_rank(
    current: Decimal | None,
    samples: Iterable[tuple[date, Decimal | None]],
    *,
    as_of: date,
) -> ValuationRank:
    """计算同一估值指标的正值样本分位，保留实际覆盖区间。"""
    positive = [
        (day, value) for day, value in samples if day <= as_of and value and value > 0
    ]
    count = len(positive)
    if count == 0:
        return ValuationRank(None, 0, None, None)
    percentile = None
    if current is not None and current > 0:
        less = sum(value < current for _, value in positive)
        equal = sum(value == current for _, value in positive)
        percentile = Decimal(2 * less + equal) / (2 * count)
    return ValuationRank(
        percentile,
        count,
        min(day for day, _ in positive),
        max(day for day, _ in positive),
    )
