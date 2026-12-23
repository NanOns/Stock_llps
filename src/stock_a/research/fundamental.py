"""共享基本面的可比较数值计算。"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal


# 基期、当前值的符号。None 表示该端符号不限，按顺序匹配。
PROFIT_TRANSITIONS = (
    (0, 0, "UNCHANGED_ZERO"),
    (0, None, "FROM_BREAK_EVEN"),
    (None, 0, "TO_BREAK_EVEN"),
    (-1, 1, "TURN_PROFIT"),
    (1, -1, "TURN_LOSS"),
)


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
        before = previous.compare(0)
        after = current.compare(0)
        transition = next(
            (
                kind
                for old, new, kind in PROFIT_TRANSITIONS
                if (old is None or before == old) and (new is None or after == new)
            ),
            None,
        )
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
    count = less = equal = 0
    first = last = None
    comparable = current is not None and current > 0
    for day, value in samples:
        if day > as_of or value is None or value <= 0:
            continue
        count += 1
        first = day if first is None else min(first, day)
        last = day if last is None else max(last, day)
        if comparable:
            less += value < current
            equal += value == current
    percentile = (
        Decimal(2 * less + equal) / (2 * count) if comparable and count else None
    )
    return ValuationRank(percentile, count, first, last)
