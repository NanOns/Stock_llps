"""PORTFOLIO_SIM 日线撮合、四日权责账与封闭批次收益。"""

from __future__ import annotations

import math
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from threading import Timer
from typing import Any

import duckdb
import numpy as np
import polars as pl

from stock_a.pro_v2.compute.backtest_engine import (
    SignalStatsTimeoutError,
    _DeadlineGuard,
    _extract_sse_open_sessions,
    _read_leased_table,
    _resolve_empty_signal_state,
    _select_matched_controls_for_date,
    _to_cents,
    _validate_stock_signal_contract,
)
from stock_a.pro_v2.compute.decision_contract import (
    build_snapshot_table_projections,
    validate_decision_at_fields,
    verify_external_events_pit,
)
from stock_a.pro_v2.compute.limit_commonality_engine import resolve_board_group
from stock_a.pro_v2.compute.signal_templates import (
    compile_filter_kleene_expr,
    ensure_virtual_evening_3d_column,
    evaluate_resonance_template_with_tri_state,
)
from stock_a.pro_v2.compute.thresholds import (
    PORTFOLIO_BOOTSTRAP_DRAWS,
    PORTFOLIO_COMMISSION_RATE,
    PORTFOLIO_COST_MULTIPLIER,
    PORTFOLIO_HAC_BANDWIDTH_MULTIPLIERS,
    PORTFOLIO_MIN_COMMISSION_YUAN,
    PORTFOLIO_MIN_NONOVERLAPPING,
    PORTFOLIO_PRIOR_AMOUNT_FRACTION,
    PORTFOLIO_SLIPPAGE_BPS,
    PORTFOLIO_STANDARD_LOT,
    PORTFOLIO_STAR_MIN_LOT,
    SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
    SIGNAL_STATS_MATCH_LOG_MV_TOL,
    SIGNAL_STATS_MATCH_MAX_CONTROLS,
    SIGNAL_STATS_MATCH_MIN_CONTROLS,
)
from stock_a.pro_v2.config import RegimeCalendarContract
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.factors.protocol import FactorPanelResult, InputEvidence
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader, LeasedSnapshotCursor
from stock_a.pro_v2.lake.schemas import (
    CORPORATE_ACTION_MODES,
    DECISION_AT_EOD_1720,
    ENTRY_TIMING_T1_OPEN,
    FACTOR_SAMPLE_ORIGINS,
    PIT_WAVE_TAG_STRICT,
    SAMPLE_ORIGIN_REAL_LAKE,
    SIGNAL_EVENT_TYPE_STOCK,
    SIGNAL_STATE_INSUFFICIENT_INPUT,
    SIGNAL_STATE_LEGALLY_EMPTY,
    SIGNAL_STATE_READY,
    SIGNAL_STATE_WARMUP_NOT_READY,
    create_empty_polars_df,
)

_ZERO = Decimal(0)
_CENT = Decimal("0.01")
_KEYS = ("trade_date", "ts_code")
_STRICT_DIVIDEND = "STRICT_DIVIDEND_LEDGER"
_SIMPLIFIED_DIVIDEND = "SIMPLIFIED_EX_DATE_APPROX"
_ACCEPTED_LIMIT_REGIMES = {"ASSESSABLE", "NO_LIMIT_REGIME"}
_EXECUTION_OUTCOMES = (
    "filled_buys",
    "rejected_already_held",
    "rejected_open_limit_up",
    "rejected_suspended",
    "rejected_unknown_limit_or_price",
    "rejected_max_positions",
    "rejected_insufficient_cash",
    "rejected_lot_or_capacity_zero",
    "not_due_right_edge",
)
_CLOSURE_OUTCOMES = (
    "matured_closed_normal",
    "matured_closed_delayed",
    "forced_delisted_closed",
    "open_unclosed_at_end",
)
_PRICE_COLUMNS = (
    *_KEYS,
    "bar_state",
    "raw_open",
    "raw_close",
    "raw_amount",
    "hfq_close",
    "hfq_open",
)
_LIMIT_COLUMNS = (*_KEYS, "limit_regime_status", "is_limit_down")
_SECTION_COLUMNS = (
    *_KEYS,
    "is_research_universe",
    "up_limit",
    "down_limit",
    "is_st",
    "sw_l1_code",
    "sw_l2_code",
    "circ_mv",
)
_DIVIDEND_COLUMNS = ("ts_code", "ex_date", "cash_div_tax", "stk_div")
_DIVIDEND_DATES = ("record_date", "pay_date", "div_listdate")


@dataclass(frozen=True)
class PortfolioOptions:
    initial_cash: float
    horizon: int
    target_weight: float = 1.0
    max_positions: int = 10
    decision_at: str = DECISION_AT_EOD_1720
    entry_timing: str = ENTRY_TIMING_T1_OPEN
    strict_pit: bool = True
    corporate_action_mode: str = _STRICT_DIVIDEND
    board_lot_mode: str = "STANDARD_100"
    cash_shortfall_policy: str = "CONTINUE_NEXT_AFFORDABLE"
    commission_rate: float = PORTFOLIO_COMMISSION_RATE
    min_commission: float = PORTFOLIO_MIN_COMMISSION_YUAN
    slippage_bps: float = PORTFOLIO_SLIPPAGE_BPS
    cost_multiplier: float = PORTFOLIO_COST_MULTIPLIER
    scale_stamp_duty: bool = False
    prior_amount_fraction: float = PORTFOLIO_PRIOR_AMOUNT_FRACTION
    delist_zero_stress: bool = False
    bootstrap_draws: int = PORTFOLIO_BOOTSTRAP_DRAWS
    bootstrap_seed: int = 0
    min_nonoverlapping: int = PORTFOLIO_MIN_NONOVERLAPPING

    def __post_init__(self) -> None:
        if (
            any(
                type(x) is not int or x <= 0
                for x in (
                    self.horizon,
                    self.max_positions,
                    self.bootstrap_draws,
                    self.min_nonoverlapping,
                )
            )
            or not math.isfinite(self.initial_cash)
            or self.initial_cash <= 0
            or not 0 < self.target_weight <= 1
            or not 0 < self.prior_amount_fraction <= 1
            or not math.isfinite(self.cost_multiplier)
            or self.cost_multiplier <= 0
            or any(
                not math.isfinite(x) or x < 0
                for x in (self.commission_rate, self.min_commission, self.slippage_bps)
            )
            or (self.commission_rate + self.slippage_bps / 10_000)
            * self.cost_multiplier
            >= 1
        ):
            raise ValueError("组合回测资金、仓位、摩擦成本或统计阈值非法")
        if (
            self.corporate_action_mode not in CORPORATE_ACTION_MODES
            or self.board_lot_mode not in {"STANDARD_100", "STRICT_EXCHANGE"}
            or self.cash_shortfall_policy
            not in {"CONTINUE_NEXT_AFFORDABLE", "STOP_ON_FIRST_SHORTFALL"}
            or type(self.bootstrap_seed) is not int
            or self.bootstrap_seed < 0
        ):
            raise ValueError("组合回测模式或重抽随机种子非法")


@dataclass(frozen=True)
class Execution:
    lot_id: int
    trade_date: date
    ts_code: str
    side: str
    shares: int
    raw_price: Decimal
    gross: Decimal
    commission: Decimal
    slippage: Decimal
    stamp_duty: Decimal
    commission_rate: Decimal
    min_commission: Decimal
    slippage_bps: Decimal
    stamp_duty_rate: Decimal

    @property
    def net_cash(self) -> Decimal:
        return (
            (self.gross if self.side == "SELL" else -self.gross)
            - self.commission
            - self.slippage
            - self.stamp_duty
        )


@dataclass(frozen=True)
class PortfolioDay:
    trade_date: date
    available_cash: Decimal
    receivable_cash_dividend: Decimal
    tradable_shares: int
    pending_bonus_shares: int
    occupied_positions: int
    equity: Decimal
    estimated_marks: tuple[str, ...]

    @property
    def mark_state(self) -> str:
        return "MARKED_ESTIMATE" if self.estimated_marks else "ACTUAL"


@dataclass(frozen=True)
class PositionOutcome:
    lot_id: int
    ts_code: str
    decision_date: date
    buy_date: date
    due_date: date | None
    buy_point: str
    bought_shares: int
    tradable_shares: int
    pending_bonus_shares: int
    dividend_cash: Decimal
    outcome: str
    label_mature_date: date | None
    net_return: float | None


@dataclass(frozen=True)
class PortfolioResult:
    signal_state: str
    corporate_action_mode: str
    promotion_eligible: bool
    counts: Mapping[str, int]
    days: tuple[PortfolioDay, ...]
    executions: tuple[Execution, ...]
    positions: tuple[PositionOutcome, ...]
    orders: tuple[tuple[date, str, str], ...]
    benchmarks: Mapping[str, Any]
    statistics: Mapping[str, Any]
    assumptions: tuple[str, ...]
    sample_origin: str | None = None
    snapshot_seq: int | None = None
    schema_contract_version: str | None = None

    @property
    def cost_summary(self) -> dict[str, Decimal]:
        costs = dict.fromkeys(
            ("buy_commission", "sell_commission", "slippage", "stamp_duty"), _ZERO
        )
        for execution in self.executions:
            costs[
                "buy_commission" if execution.side == "BUY" else "sell_commission"
            ] += execution.commission
            costs["slippage"] += execution.slippage
            costs["stamp_duty"] += execution.stamp_duty
        return {**costs, "total": sum(costs.values(), _ZERO)}


class PortfolioSimTimeoutError(TimeoutError):
    """组合回测超过查询、撮合或稳健统计的共享时间预算。"""


@dataclass(frozen=True)
class _Signal:
    decision_date: date
    ts_code: str
    score: float
    rank: int

    @property
    def ordering(self) -> tuple[float, int, str]:
        return (-self.score, self.rank, self.ts_code)


@dataclass(frozen=True)
class _Distribution:
    ts_code: str
    record: date
    ex: date
    pay: date | None
    listing: date | None
    cash: Decimal
    bonus: Decimal


@dataclass
class _Lot:
    lot_id: int
    signal: _Signal
    buy_day: date
    due_index: int
    buy_point: str
    shares_bought: int
    buy_cost: Decimal
    shares: int
    mark: Decimal
    pending_shares: int = 0
    announced_shares: int = 0
    dividend_cash: Decimal = _ZERO
    sell_proceeds: Decimal = _ZERO
    partial_bonus_exit: bool = False
    closed: date | None = None
    forced: bool = False


@dataclass(frozen=True)
class _Entitlement:
    event: _Distribution
    lot: _Lot
    cash: Decimal
    shares: int


def _decimal(value: Any, *, positive: bool = False) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    if not amount.is_finite() or (positive and amount <= 0):
        return None
    return amount


def _money(amount: Decimal) -> Decimal:
    return amount.quantize(_CENT, rounding=ROUND_HALF_UP)


def _columns(
    frame: pl.DataFrame, required: Sequence[str], *, extra: Sequence[str] = ()
) -> pl.DataFrame:
    return frame.select(
        *required,
        *(pl.col(c) if c in frame.columns else pl.lit(None).alias(c) for c in extra),
    )


def _index_rows(frame: pl.DataFrame) -> dict[date, dict[str, dict[str, Any]]]:
    result = defaultdict(dict)
    for row in frame.iter_rows(named=True):
        day, code = row["trade_date"], row["ts_code"]
        if (
            type(day) is not date
            or not isinstance(code, str)
            or not code
            or code in result[day]
        ):
            raise ValueError(f"组合回测输入个股日期键为空、非法或重复：{day}, {code}")
        result[day][code] = row
    return result


def _distributions(
    frame: pl.DataFrame,
    sessions: Sequence[date],
    mode: str,
    start: date,
    through: date,
) -> tuple[_Distribution, ...]:
    required = _DIVIDEND_COLUMNS + (_DIVIDEND_DATES if mode == _STRICT_DIVIDEND else ())
    if any(column not in frame.columns for column in required):
        raise ValueError(
            f"当前分红交割模式缺输入列：{sorted(set(required) - set(frame.columns))}"
        )
    selected = _columns(frame, required, extra=("ann_date", "div_proc", "end_date"))
    seen = {}
    first = sessions[0]
    for row in selected.iter_rows(named=True):
        if row["div_proc"] not in (None, "实施"):
            continue
        ex = row["ex_date"]
        if type(ex) is date and not first <= ex <= through:
            continue
        if type(ex) is not date:
            if mode != _STRICT_DIVIDEND:
                continue
            record, announced = row["record_date"], row["ann_date"]
            if (type(record) is date and not start <= record <= through) or (
                type(announced) is date and announced > through
            ):
                continue
            raise ValueError("严格分红模式的实施记录缺有效除权日")
        cash = (
            _decimal(row["cash_div_tax"]) if row["cash_div_tax"] is not None else _ZERO
        )
        bonus = _decimal(row["stk_div"]) if row["stk_div"] is not None else _ZERO
        if cash is None or bonus is None or cash < 0 or bonus < 0:
            raise ValueError("实施分红记录的金额或送转比例非法")
        if not cash and not bonus:
            continue
        if row["ann_date"] is not None and row["ann_date"] > ex:
            raise ValueError("实施分红记录的公告晚于除权日")
        i = bisect_left(sessions, ex)
        if i == len(sessions) or sessions[i] != ex:
            raise ValueError("除权日缺失于官方交易日历")
        if mode == _STRICT_DIVIDEND:
            record, pay, listing = (row[c] for c in _DIVIDEND_DATES)
            if (
                type(record) is not date
                or record >= ex
                or (record >= first and record not in sessions)
                or (cash and (type(pay) is not date or pay < ex))
                or (bonus and (type(listing) is not date or listing < ex))
            ):
                raise ValueError("严格分红模式缺少有效登记、派息或上市日")
        else:
            if i == 0:
                continue  # 样本起始日前尚无本轮持仓。
            record = sessions[i - 1]
            pay = listing = sessions[i + 1] if i + 1 < len(sessions) else None
        event = _Distribution(
            row["ts_code"],
            record,
            ex,
            pay if cash else None,
            listing if bonus else None,
            cash,
            bonus,
        )
        key = (event.ts_code, event.ex, row["end_date"])
        if seen.setdefault(key, event) != event:
            raise ValueError(f"同一分红权益存在未消歧版本：{key}")
    return tuple(seen.values())


def _execution(
    lot_id: int,
    day: date,
    code: str,
    side: str,
    size: int,
    price: Decimal,
    options: PortfolioOptions,
    regime: RegimeCalendarContract,
) -> Execution:
    gross = price * size
    multiplier = Decimal(str(options.cost_multiplier))
    rate = Decimal(str(options.commission_rate)) * multiplier
    minimum = Decimal(str(options.min_commission)) * multiplier
    bps = Decimal(str(options.slippage_bps)) * multiplier
    tax = _ZERO
    if side == "SELL":
        tax = Decimal(
            str(
                regime.stamp_duty_before_halved
                if day < regime.stamp_duty_halved_effective
                else regime.stamp_duty_on_or_after_halved
            )
        )
        if options.scale_stamp_duty:
            tax *= multiplier
    return Execution(
        lot_id,
        day,
        code,
        side,
        size,
        price,
        gross,
        _money(max(gross * rate, minimum)),
        _money(gross * bps / 10_000),
        _money(gross * tax),
        rate,
        minimum,
        bps,
        tax,
    )


def _signals(
    frame: pl.DataFrame,
    universe: Mapping[date, Mapping[str, dict[str, Any]]],
    calendar: Sequence[date],
    start: date,
    end: date,
    options: PortfolioOptions,
    declared_fields: Sequence[str],
    counts: Counter[str],
) -> tuple[list[_Signal], Any]:
    contract = validate_decision_at_fields(
        options.decision_at, declared_fields, entry_timing=options.entry_timing
    )
    if frame.is_empty():
        return [], contract
    optional = (
        "signal_score",
        "factor_rank",
        "available_at",
        "evidence_source",
        "pit_wave_tag",
        "pit_reason",
    )
    selected = _columns(frame, _KEYS, extra=optional)
    if selected.filter(
        pl.col("trade_date").is_null()
        | pl.col("ts_code").is_null()
        | (pl.col("ts_code") == "")
    ).height:
        raise ValueError("信号日期或证券键为空")
    selected = selected.filter(pl.col("trade_date").is_between(start, end))
    counts["raw_signals"] = selected.height
    selected = selected.with_columns(
        pl.col("signal_score").cast(pl.Float64).fill_null(0),
        pl.col("factor_rank").cast(pl.Int64).fill_null(2**31 - 1),
    )
    if selected.filter(
        ~pl.col("signal_score").is_finite() | (pl.col("factor_rank") < 1)
    ).height:
        raise ValueError("组合信号分数或排名非法")
    # 同日同股仅占一笔订单。并列最高的相互冲突证据拒绝进入撮合。
    rank_keys = (*_KEYS, "signal_score", "factor_rank")
    conflicting = (
        pl.struct("available_at", "evidence_source", "pit_wave_tag", "pit_reason")
        .n_unique()
        .over(rank_keys)
        > 1
    )
    selected = selected.with_columns(
        pl.when(conflicting)
        .then(pl.lit("INPUT_VERSION_TIMESTAMP_CONFLICT"))
        .otherwise(pl.col("pit_reason"))
        .alias("pit_reason")
    )
    unique = selected.sort(
        ["signal_score", "factor_rank", "ts_code"], descending=[True, False, False]
    ).unique(
        subset=_KEYS,
        keep="first",
        maintain_order=True,
    )
    counts["duplicate_signals"] = selected.height - unique.height
    on_calendar = set(calendar)
    research = [
        (row["trade_date"], row["ts_code"])
        for row in unique.iter_rows(named=True)
        if universe.get(row["trade_date"], {})
        .get(row["ts_code"], {})
        .get("is_research_universe")
        is True
    ]
    eligible = unique.join(
        pl.DataFrame(
            research, schema={"trade_date": pl.Date, "ts_code": pl.String}, orient="row"
        ),
        on=_KEYS,
        how="semi",
    )
    counts["filtered_non_research_signals"] = unique.height - eligible.height
    supplied = eligible.filter(
        pl.col("trade_date").is_in(on_calendar)
        & ~pl.col("pit_reason")
        .is_in(["LATE_EVENT_AFTER_CUTOFF", "INPUT_VERSION_TIMESTAMP_CONFLICT"])
        .fill_null(False)
    )
    if options.strict_pit:
        supplied = supplied.filter(
            (pl.col("pit_wave_tag") == PIT_WAVE_TAG_STRICT).fill_null(True)
        )
    verified, _, _, _ = verify_external_events_pit(
        supplied,
        key_col="ts_code",
        decision_at=contract.decision_at,
        sessions=calendar,
        contract=contract,
        strict_pit=True,
    )
    if not options.strict_pit:
        approximate = supplied.filter(pl.col("available_at").is_null()).select(_KEYS)
        verified = pl.concat([verified, approximate])
    accepted = supplied.join(verified, on=_KEYS, how="semi")
    counts["filtered_pit_invalid_signals"] = eligible.height - accepted.height
    counts["eligible_signals"] = accepted.height
    return [
        _Signal(*r)
        for r in accepted.select(*_KEYS, "signal_score", "factor_rank").iter_rows()
    ], contract


class _PortfolioBook:
    def __init__(
        self,
        options: PortfolioOptions,
        regime: RegimeCalendarContract,
        sessions: Sequence[date],
    ) -> None:
        self.options = options
        self.regime = regime
        self.sessions = sessions
        self.cash = Decimal(str(options.initial_cash))
        self.receivable = _ZERO
        self.equity = self.cash
        self.held: dict[str, _Lot] = {}
        self.lots: list[_Lot] = []
        self.executions: list[Execution] = []
        self.on_ex: dict[date, list[_Entitlement]] = defaultdict(list)
        self.on_pay: dict[date, list[_Entitlement]] = defaultdict(list)
        self.on_list: dict[date, list[_Entitlement]] = defaultdict(list)

    def _release_session(self, day: date | None) -> date | None:
        i = bisect_left(self.sessions, day) if day is not None else len(self.sessions)
        return self.sessions[i] if i < len(self.sessions) else None

    def register_at_close(self, actions: Sequence[_Distribution]) -> None:
        for action in actions:
            lot = self.held.get(action.ts_code)
            if lot is None:
                continue
            owned = lot.shares + lot.pending_shares
            if not owned:
                continue
            right = _Entitlement(
                action,
                lot,
                action.cash * owned,
                int((action.bonus * owned).to_integral_value(rounding=ROUND_FLOOR)),
            )
            lot.dividend_cash += right.cash
            lot.announced_shares += right.shares
            self.on_ex[action.ex].append(right)

    def before_open(self, day: date, prices: Mapping[str, dict[str, Any]]) -> None:
        # 阶段 1a：先记收入与股份权利，再允许同日结转。
        price_adjustments = defaultdict(list)
        for right in self.on_ex.pop(day, ()):
            self.receivable += right.cash
            lot = right.lot
            lot.announced_shares -= right.shares
            lot.pending_shares += right.shares
            if (
                pay := self._release_session(right.event.pay)
            ) is not None and right.cash:
                self.on_pay[pay].append(right)
            if (
                listing := self._release_session(right.event.listing)
            ) is not None and right.shares:
                self.on_list[listing].append(right)
            if (
                lot.signal.ts_code in self.held
                and prices.get(lot.signal.ts_code, {}).get("bar_state") != "ACTUAL"
            ):
                price_adjustments[lot.signal.ts_code].append(right.event)
        for code, actions in price_adjustments.items():
            lot = self.held[code]
            lot.mark = max(
                (lot.mark - sum((r.cash for r in actions), _ZERO))
                / (1 + sum((r.bonus for r in actions), _ZERO)),
                _ZERO,
            )

        # 阶段 1b：到期可用。收盘卖款仍未进入现金余额。
        for right in self.on_pay.pop(day, ()):
            self.receivable -= right.cash
            self.cash += right.cash
        for right in self.on_list.pop(day, ()):
            if right.lot.closed is None:
                right.lot.pending_shares -= right.shares
                right.lot.shares += right.shares

    def enter(
        self,
        signal: _Signal,
        date_index: int,
        point: str,
        price_row: Mapping[str, Any],
        limit_row: Mapping[str, Any],
        section_row: Mapping[str, Any],
        prior_row: Mapping[str, Any],
    ) -> str:
        code = signal.ts_code
        day = self.sessions[date_index]
        if code in self.held:
            return "rejected_already_held"
        if price_row.get("bar_state") == "SUSPENDED":
            return "rejected_suspended"
        regime = limit_row.get("limit_regime_status")
        cents = _to_cents(price_row.get("raw_open" if point == "OPEN" else "raw_close"))
        upper = _to_cents(section_row.get("up_limit"))
        if (
            price_row.get("bar_state") != "ACTUAL"
            or cents is None
            or regime not in _ACCEPTED_LIMIT_REGIMES
        ):
            return "rejected_unknown_limit_or_price"
        if regime == "ASSESSABLE":
            if upper is None:
                return "rejected_unknown_limit_or_price"
            if cents >= upper:
                return "rejected_open_limit_up"
        if len(self.held) >= self.options.max_positions:
            return "rejected_max_positions"

        prior_amount = (
            _decimal(prior_row.get("raw_amount"), positive=True)
            if prior_row.get("bar_state") == "ACTUAL"
            else None
        )
        if prior_amount is None:
            return "rejected_lot_or_capacity_zero"
        cap = prior_amount * Decimal(str(self.options.prior_amount_fraction))
        price = Decimal(cents) / 100
        star = (
            self.options.board_lot_mode == "STRICT_EXCHANGE"
            and resolve_board_group(code) == "STAR_BOARD"
        )
        minimum = PORTFOLIO_STAR_MIN_LOT if star else PORTFOLIO_STANDARD_LOT
        step = 1 if star else PORTFOLIO_STANDARD_LOT
        target = self.equity * Decimal(str(self.options.target_weight))
        if cap < price * minimum:
            return "rejected_lot_or_capacity_zero"
        lot_id = len(self.lots) + 1
        minimum_buy = _execution(
            lot_id, day, code, "BUY", minimum, price, self.options, self.regime
        )
        if -minimum_buy.net_cash > self.cash:
            return "rejected_insufficient_cash"
        if target < price * minimum:
            return "rejected_lot_or_capacity_zero"
        # 二分在合法申报数量上寻找最大可支付值，包含佣金低消和滑点。
        units = int(min(cap, target, self.cash) // price)
        lower, upper_step = 0, (units - minimum) // step
        fill = minimum_buy
        while lower <= upper_step:
            middle = (lower + upper_step) // 2
            proposal = _execution(
                lot_id,
                day,
                code,
                "BUY",
                minimum + step * middle,
                price,
                self.options,
                self.regime,
            )
            if -proposal.net_cash <= self.cash:
                fill = proposal
                lower = middle + 1
            else:
                upper_step = middle - 1
        self.cash += fill.net_cash
        lot = _Lot(
            lot_id,
            signal,
            day,
            date_index + self.options.horizon,
            point,
            fill.shares,
            -fill.net_cash,
            fill.shares,
            price,
        )
        self.executions.append(fill)
        self.lots.append(lot)
        self.held[code] = lot
        return "filled_buys"

    def exit_and_mark(
        self,
        i: int,
        prices: Mapping[str, dict[str, Any]],
        limits: Mapping[str, dict[str, Any]],
        section: Mapping[str, dict[str, Any]],
    ) -> PortfolioDay:
        day = self.sessions[i]
        estimated = []
        for code, lot in tuple(self.held.items()):
            row, limit, daily = (
                prices.get(code, {}),
                limits.get(code, {}),
                section.get(code, {}),
            )
            state = row.get("bar_state")
            close = _to_cents(row.get("raw_close")) if state == "ACTUAL" else None
            regime = limit.get("limit_regime_status")
            if self.options.delist_zero_stress and state == "POST_DELISTING":
                lot.shares = lot.announced_shares = lot.pending_shares = 0
                lot.mark = _ZERO
                lot.closed, lot.forced = day, True
                del self.held[code]
                continue
            down = _to_cents(daily.get("down_limit"))
            off_limit = regime == "NO_LIMIT_REGIME" or (
                regime == "ASSESSABLE"
                and limit.get("is_limit_down") is False
                and down is not None
                and close is not None
                and close > down
            )
            if i >= lot.due_index and lot.shares and close is not None and off_limit:
                order = _execution(
                    lot.lot_id,
                    day,
                    code,
                    "SELL",
                    lot.shares,
                    Decimal(close) / 100,
                    self.options,
                    self.regime,
                )
                self.executions.append(order)
                self.cash += order.net_cash
                lot.sell_proceeds += order.net_cash
                lot.shares = 0
                if not lot.pending_shares and not lot.announced_shares:
                    lot.closed = day
                    del self.held[code]
                    continue
                lot.partial_bonus_exit = True
            if close is None:
                estimated.append(code)
            else:
                lot.mark = Decimal(close) / 100

        equity = (
            self.cash
            + self.receivable
            + sum(
                (
                    (lot.shares + lot.pending_shares) * lot.mark
                    for lot in self.held.values()
                ),
                _ZERO,
            )
        )
        self.equity = equity
        return PortfolioDay(
            day,
            self.cash,
            self.receivable,
            sum(p.shares for p in self.held.values()),
            sum(p.pending_shares for p in self.held.values()),
            len(self.held),
            equity,
            tuple(sorted(estimated)),
        )

    def outcomes(self, counts: Counter[str]) -> tuple[PositionOutcome, ...]:
        outputs = []
        for lot in self.lots:
            due = (
                self.sessions[lot.due_index]
                if lot.due_index < len(self.sessions)
                else None
            )
            if lot.closed is None:
                tag = "open_unclosed_at_end"
                if lot.partial_bonus_exit:
                    counts["partially_closed_pending_bonus_count"] += 1
            elif lot.forced:
                tag = "forced_delisted_closed"
            else:
                tag = (
                    "matured_closed_normal"
                    if lot.closed == due
                    else "matured_closed_delayed"
                )
            counts[tag] += 1
            net = (
                float((lot.sell_proceeds + lot.dividend_cash) / lot.buy_cost - 1)
                if lot.closed is not None
                else None
            )
            outputs.append(
                PositionOutcome(
                    lot.lot_id,
                    lot.signal.ts_code,
                    lot.signal.decision_date,
                    lot.buy_day,
                    due,
                    lot.buy_point,
                    lot.shares_bought,
                    lot.shares,
                    lot.pending_shares,
                    lot.dividend_cash,
                    tag,
                    lot.closed,
                    net,
                )
            )
        return tuple(outputs)


def _benchmarks(
    positions: Sequence[PositionOutcome],
    signals: Sequence[_Signal],
    price: Mapping[date, Mapping[str, dict[str, Any]]],
    section: Mapping[date, Mapping[str, dict[str, Any]]],
    industry: pl.DataFrame | None,
    index: pl.DataFrame | None,
    index_code: str | None,
    guard: _DeadlineGuard,
) -> dict[str, Any]:
    names = ("equal_weight", "matched_controls", "industry_index", "broad_price_index")
    available = {name: [] for name in names}
    signal_codes = defaultdict(list)
    for signal in signals:
        signal_codes[signal.decision_date].append(signal.ts_code)
    cohorts = {}
    sector = (
        {}
        if industry is None
        else {
            (day, str(level).upper(), code): _decimal(value, positive=True)
            for day, level, code, value in industry.select(
                "trade_date", "sector_level", "sector_code", "sector_index_val"
            ).iter_rows()
        }
    )
    broad = (
        {}
        if index is None or not index_code
        else {
            day: _decimal(value, positive=True)
            for day, value in index.filter(pl.col("ts_code") == index_code)
            .select("trade_date", "close")
            .iter_rows()
        }
    )
    settled = [position for position in positions if position.net_return is not None]
    for position in settled:
        guard.check("benchmark")
        t0, buy, sell = (
            position.decision_date,
            position.buy_date,
            position.label_mature_date,
        )
        assert sell is not None
        code = position.ts_code
        if t0 not in cohorts:
            universe = {}
            for sym, row in section.get(t0, {}).items():
                bar = price.get(t0, {}).get(sym, {})
                cap = _decimal(row.get("circ_mv"), positive=True)
                universe[sym] = {
                    **row,
                    "bar_state": bar.get("bar_state"),
                    "board_group": resolve_board_group(sym),
                    "t0_hfq_close": _decimal(bar.get("hfq_close"), positive=True),
                    "circ_mv": float(cap) if cap else None,
                }
            controls = _select_matched_controls_for_date(
                signal_codes=signal_codes[t0],
                day_rows=universe,
                match_log_mv_tol=SIGNAL_STATS_MATCH_LOG_MV_TOL,
                min_controls=SIGNAL_STATS_MATCH_MIN_CONTROLS,
                max_controls=SIGNAL_STATS_MATCH_MAX_CONTROLS,
            )
            pool = tuple(
                sym
                for sym, row in universe.items()
                if row["is_research_universe"] is True and row["bar_state"] == "ACTUAL"
            )
            cohorts[t0] = pool, controls
        pool, controls = cohorts[t0]

        def stock_return(
            symbol: str,
            *,
            _buy: date = buy,
            _sell: date = sell,
            _buy_point: str = position.buy_point,
        ) -> float | None:
            b, s = (
                price.get(_buy, {}).get(symbol, {}),
                price.get(_sell, {}).get(symbol, {}),
            )
            if b.get("bar_state") != "ACTUAL" or s.get("bar_state") != "ACTUAL":
                return None
            basis = "hfq_open" if _buy_point == "OPEN" else "hfq_close"
            return _relative(
                _decimal(b.get(basis), positive=True),
                _decimal(s.get("hfq_close"), positive=True),
            )

        matched = controls.get(code, {}).get("control_codes", ())
        industry_code = section.get(t0, {}).get(code, {}).get("sw_l2_code")
        baselines = (
            _complete_mean([stock_return(sym) for sym in pool]),
            _complete_mean([stock_return(sym) for sym in matched]),
            _relative(
                sector.get((t0, "L2", industry_code)),
                sector.get((sell, "L2", industry_code)),
            ),
            _relative(broad.get(t0), broad.get(sell)),
        )
        for label, value in zip(names, baselines, strict=True):
            if value is not None:
                available[label].append(
                    (position.lot_id, value, position.net_return - value)
                )
    return {
        key: {
            "settled_denominator": len(settled),
            "valid": len(samples),
            "returns": tuple(samples),
            "mean_excess": _complete_mean([row[2] for row in samples]),
        }
        for key, samples in available.items()
    }


def _relative(first: Decimal | None, last: Decimal | None) -> float | None:
    return float(last / first - 1) if first is not None and last is not None else None


def _complete_mean(values: Sequence[float | None]) -> float | None:
    if not values or any(v is None for v in values):
        return None
    return sum(v for v in values if v is not None) / len(values)


def _robust_statistics(
    positions: Sequence[PositionOutcome],
    sessions: Sequence[date],
    options: PortfolioOptions,
    guard: _DeadlineGuard,
) -> dict[str, Any]:
    dates = {day: i for i, day in enumerate(sessions)}
    returns: dict[int, list[float]] = defaultdict(list)
    mature = {}
    for p in positions:
        if p.net_return is not None and p.label_mature_date is not None:
            time_index = dates[p.decision_date]
            returns[time_index].append(p.net_return)
            mature[time_index] = max(
                mature.get(time_index, time_index), dates[p.label_mature_date]
            )
    daily = {i: float(np.mean(sample)) for i, sample in sorted(returns.items())}
    if not daily:
        return {
            "status": "INSUFFICIENT_EVIDENCE",
            "decision_days": 0,
            "hac": {},
            "bootstrap_ci_95": None,
            "nonoverlapping": (),
        }
    mean = float(np.mean(list(daily.values())))
    centered = {i: value - mean for i, value in daily.items()}
    n = len(daily)
    hac = {}
    for multiple in PORTFOLIO_HAC_BANDWIDTH_MULTIPLIERS:
        lag = (options.horizon - 1) * multiple
        variance = sum(v * v for v in centered.values()) / n
        for j in range(1, min(lag, max(daily) - min(daily)) + 1):
            guard.check("statistics_hac")
            gamma = sum(v * centered.get(i - j, 0.0) for i, v in centered.items()) / n
            variance += 2 * (1 - j / (lag + 1)) * gamma
        hac[lag] = mean / math.sqrt(variance / n) if n > 1 and variance > 0 else None
    phase_counts = []
    for phase in range(options.horizon):
        guard.check("statistics_nonoverlapping")
        last_end, picked = -1, []
        for i, value in daily.items():
            if i % options.horizon == phase and i > last_end:
                picked.append(value)
                last_end = mature[i]
        phase_counts.append((phase, len(picked), _complete_mean(picked)))
    adequate = max(row[1] for row in phase_counts) >= options.min_nonoverlapping
    ci = None
    if adequate:
        # 块沿官方会话连续移动，缺决策的日子保留间隔且不补零。
        observed = np.array(
            [daily.get(i, np.nan) for i in range(min(daily), max(daily) + 1)]
        )
        block = min(options.horizon, observed.size)
        draws = []
        rng = np.random.default_rng(options.bootstrap_seed)
        offsets = np.arange(block)
        for _ in range(options.bootstrap_draws):
            guard.check("statistics_bootstrap")
            starts = rng.integers(
                0, observed.size - block + 1, size=math.ceil(observed.size / block)
            )
            resampled = observed[(starts[:, None] + offsets).ravel()[: observed.size]]
            values = resampled[np.isfinite(resampled)]
            if values.size:
                draws.append(float(values.mean()))
        if draws:
            ci = tuple(float(v) for v in np.quantile(draws, (0.025, 0.975)))
    return {
        "status": "READY" if adequate else "INSUFFICIENT_EVIDENCE",
        "decision_days": n,
        "date_equal_return": mean,
        "hac": hac,
        "bootstrap_ci_95": ci,
        "nonoverlapping": tuple(phase_counts),
    }


def simulate_portfolio(
    *,
    signals: FactorPanelResult | pl.DataFrame,
    trade_cal: pl.DataFrame,
    prices: pl.DataFrame,
    limits: pl.DataFrame,
    section: pl.DataFrame,
    dividends: pl.DataFrame,
    options: PortfolioOptions,
    regime: RegimeCalendarContract,
    start_date: date,
    end_date: date,
    decision_end_date: date | None = None,
    declared_fields: Sequence[str] = (),
    industry: pl.DataFrame | None = None,
    benchmark_index: pl.DataFrame | None = None,
    benchmark_index_code: str | None = None,
    timeout_sec: float | None = None,
) -> PortfolioResult:
    """内存组合回测。样本结束日是撮合与盯市的硬上界。"""
    try:
        return _simulate(
            signals=signals,
            trade_cal=trade_cal,
            prices=prices,
            limits=limits,
            section=section,
            dividends=dividends,
            options=options,
            regime=regime,
            start_date=start_date,
            end_date=end_date,
            decision_end_date=decision_end_date,
            declared_fields=declared_fields,
            industry=industry,
            benchmark_index=benchmark_index,
            benchmark_index_code=benchmark_index_code,
            guard=_DeadlineGuard(timeout_sec),
        )
    except SignalStatsTimeoutError as exc:
        raise PortfolioSimTimeoutError(
            str(exc).replace("SIGNAL_STATS_TIMEOUT", "PORTFOLIO_SIM_TIMEOUT")
        ) from exc


def _simulate(
    *,
    signals: FactorPanelResult | pl.DataFrame,
    trade_cal: pl.DataFrame,
    prices: pl.DataFrame,
    limits: pl.DataFrame,
    section: pl.DataFrame,
    dividends: pl.DataFrame,
    options: PortfolioOptions,
    regime: RegimeCalendarContract,
    start_date: date,
    end_date: date,
    decision_end_date: date | None,
    declared_fields: Sequence[str],
    industry: pl.DataFrame | None,
    benchmark_index: pl.DataFrame | None,
    benchmark_index_code: str | None,
    guard: _DeadlineGuard,
    signal_source_state: str | None = None,
) -> PortfolioResult:
    last_signal = decision_end_date or end_date
    if not start_date <= last_signal <= end_date:
        raise ValueError("交易、信号区间或结算截止日不一致")
    guard.check("simulation_inputs")
    sessions = _extract_sse_open_sessions(trade_cal)
    if not sessions or not any(start_date <= d <= end_date for d in sessions):
        raise ValueError("组合回测区间缺少官方 SSE 会话")
    price_map = _index_rows(
        _columns(prices.filter(pl.col("trade_date") <= end_date), _PRICE_COLUMNS)
    )
    limit_map = _index_rows(
        _columns(limits.filter(pl.col("trade_date") <= end_date), _LIMIT_COLUMNS)
    )
    section_map = _index_rows(
        _columns(section.filter(pl.col("trade_date") <= end_date), _SECTION_COLUMNS)
    )
    actions = defaultdict(list)
    for action in _distributions(
        dividends, sessions, options.corporate_action_mode, start_date, end_date
    ):
        actions[action.record].append(action)

    start_state = signal_source_state
    if isinstance(signals, FactorPanelResult):
        if signals.decision_at != options.decision_at or signals.as_of_date > end_date:
            raise ValueError("因子面板与组合决策波段或截止不一致")
        start_state = signals.signal_state
        raw_signals = signals.events
    else:
        if not declared_fields and not signals.is_empty():
            raise ValueError("外部组合信号必须声明参与选入的白名单字段")
        raw_signals = signals

    counts: Counter[str] = Counter(
        dict.fromkeys(
            (
                *_EXECUTION_OUTCOMES,
                *_CLOSURE_OUTCOMES,
                "raw_signals",
                "duplicate_signals",
                "filtered_non_research_signals",
                "filtered_pit_invalid_signals",
                "eligible_signals",
                "partially_closed_pending_bonus_count",
            ),
            0,
        )
    )
    eligible, contract = _signals(
        raw_signals,
        section_map,
        sessions,
        start_date,
        last_signal,
        options,
        declared_fields,
        counts,
    )
    by_day = defaultdict(list)
    locations = {day: i for i, day in enumerate(sessions)}
    orders = []
    for signal in eligible:
        i = locations[signal.decision_date] + contract.entry_session_offset
        if i >= len(sessions) or sessions[i] > end_date:
            counts["not_due_right_edge"] += 1
            orders.append((signal.decision_date, signal.ts_code, "not_due_right_edge"))
        else:
            by_day[i].append(signal)

    account = _PortfolioBook(options, regime, sessions)
    ledger = []
    start_index = bisect_left(sessions, start_date)
    for i in range(start_index, bisect_right(sessions, end_date)):
        guard.check("simulation_session")
        day = sessions[i]
        bars = price_map.get(day, {})
        daily_limits = limit_map.get(day, {})
        daily_info = section_map.get(day, {})
        prior = price_map.get(sessions[i - 1], {}) if i else {}
        account.before_open(day, bars)
        stop = False
        for signal in sorted(by_day[i], key=lambda item: item.ordering):
            guard.check("simulation_entry")
            code = signal.ts_code
            outcome = (
                "rejected_insufficient_cash"
                if stop
                else account.enter(
                    signal,
                    i,
                    contract.entry_price_point,
                    bars.get(code, {}),
                    daily_limits.get(code, {}),
                    daily_info.get(code, {}),
                    prior.get(code, {}),
                )
            )
            counts[outcome] += 1
            orders.append((day, code, outcome))
            stop = (
                outcome == "rejected_insufficient_cash"
                and options.cash_shortfall_policy == "STOP_ON_FIRST_SHORTFALL"
            )
        ledger.append(account.exit_and_mark(i, bars, daily_limits, daily_info))
        account.register_at_close(actions.get(day, ()))

    outcomes = account.outcomes(counts)
    if (
        counts["raw_signals"]
        != sum(
            counts[key]
            for key in (
                "duplicate_signals",
                "filtered_non_research_signals",
                "filtered_pit_invalid_signals",
                "eligible_signals",
            )
        )
        or counts["eligible_signals"] != sum(counts[key] for key in _EXECUTION_OUTCOMES)
        or counts["filled_buys"] != sum(counts[key] for key in _CLOSURE_OUTCOMES)
    ):
        raise AssertionError(f"组合回测接入、执行或持仓闭合分母不守恒：{counts}")
    if not price_map or not section_map or not limit_map:
        state = SIGNAL_STATE_INSUFFICIENT_INPUT
    elif not counts["raw_signals"]:
        state = (
            start_state
            if start_state
            in {SIGNAL_STATE_INSUFFICIENT_INPUT, SIGNAL_STATE_WARMUP_NOT_READY}
            else SIGNAL_STATE_LEGALLY_EMPTY
        )
    elif not counts["eligible_signals"]:
        state = (
            SIGNAL_STATE_INSUFFICIENT_INPUT
            if counts["filtered_pit_invalid_signals"]
            else SIGNAL_STATE_LEGALLY_EMPTY
        )
    else:
        state = SIGNAL_STATE_READY
    benchmarks = _benchmarks(
        outcomes,
        eligible,
        price_map,
        section_map,
        industry,
        benchmark_index,
        benchmark_index_code,
        guard,
    )
    stats = _robust_statistics(outcomes, sessions, options, guard)
    guard.check("statistics_end")
    assumptions = (
        "日线开盘或收盘价格代理，收盘卖款次日开盘可用。",
        "分红为税前应计，未模拟持股期差异税。",
        "同池和匹配对照采用买入到最终结清的 HFQ 变化；申万和宽指采用决策日到最终结清的价格指数闭市值，宽指不含股息。",
    )
    return PortfolioResult(
        state,
        options.corporate_action_mode,
        False,
        dict(counts),
        tuple(ledger),
        tuple(account.executions),
        outcomes,
        tuple(orders),
        benchmarks,
        stats,
        assumptions,
    )


def _timed_snapshot_call(
    snapshot: LeasedSnapshotCursor, guard: _DeadlineGuard, call: Any
) -> Any:
    remaining = guard.remaining()
    if remaining is None:
        return call()
    timer = Timer(remaining, snapshot.cursor.interrupt)
    timer.start()
    try:
        result = call()
        guard.check("snapshot_query")
        return result
    except duckdb.InterruptException:
        guard.check("snapshot_query")
        raise
    finally:
        timer.cancel()
        timer.join()


def evaluate_portfolio_snapshot(
    snapshot: LeasedSnapshotCursor,
    *,
    regime: RegimeCalendarContract,
    options: PortfolioOptions,
    start_date: date,
    end_date: date,
    sample_origin: str,
    factor_engine: FactorEngine | None = None,
    factor_id: str | None = None,
    factor_params: Mapping[str, int] | None = None,
    evidence: InputEvidence | None = None,
    template_id: str | None = None,
    template_params: Mapping[str, Any] | None = None,
    filter_spec: Mapping[str, Any] | None = None,
    events: pl.DataFrame | None = None,
    declared_fields: Sequence[str] = (),
    decision_end_date: date | None = None,
    benchmark_index_code: str | None = None,
    timeout_sec: float | None = SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
    real_lake_root: Path | None = None,
) -> PortfolioResult:
    """在已锁定快照上执行个股组合，归还游标与租约由调用者管理。"""
    try:
        return _evaluate_portfolio_snapshot(
            snapshot,
            regime=regime,
            options=options,
            start_date=start_date,
            end_date=end_date,
            sample_origin=sample_origin,
            factor_engine=factor_engine,
            factor_id=factor_id,
            factor_params=factor_params,
            evidence=evidence,
            template_id=template_id,
            template_params=template_params,
            filter_spec=filter_spec,
            events=events,
            declared_fields=declared_fields,
            decision_end_date=decision_end_date,
            benchmark_index_code=benchmark_index_code,
            real_lake_root=real_lake_root,
            guard=_DeadlineGuard(timeout_sec),
        )
    except SignalStatsTimeoutError as exc:
        raise PortfolioSimTimeoutError(
            str(exc).replace("SIGNAL_STATS_TIMEOUT", "PORTFOLIO_SIM_TIMEOUT")
        ) from exc


def _evaluate_portfolio_snapshot(
    snapshot: LeasedSnapshotCursor,
    *,
    regime: RegimeCalendarContract,
    options: PortfolioOptions,
    start_date: date,
    end_date: date,
    sample_origin: str,
    factor_engine: FactorEngine | None,
    factor_id: str | None,
    factor_params: Mapping[str, int] | None,
    evidence: InputEvidence | None,
    template_id: str | None,
    template_params: Mapping[str, Any] | None,
    filter_spec: Mapping[str, Any] | None,
    events: pl.DataFrame | None,
    declared_fields: Sequence[str],
    decision_end_date: date | None,
    benchmark_index_code: str | None,
    real_lake_root: Path | None,
    guard: _DeadlineGuard,
) -> PortfolioResult:
    guard.check("snapshot_start")
    if (
        sum(val is not None for val in (factor_id, template_id, filter_spec, events))
        != 1
    ):
        raise ValueError("组合回测须且仅选择一种个股信号来源")
    if sample_origin not in FACTOR_SAMPLE_ORIGINS:
        raise ValueError("组合回测需显式声明快照来源")
    if sample_origin == SAMPLE_ORIGIN_REAL_LAKE:
        root = real_lake_root or (
            factor_engine.lake_root if factor_engine is not None else None
        )
        if (
            root is None
            or snapshot.snapshot_root.resolve().parent
            != (root / "derived" / "snapshots").resolve()
        ):
            raise ValueError("REAL_LAKE 组合快照必须位于配置的正式快照目录")
    if snapshot.latest_trade_date is not None and end_date > snapshot.latest_trade_date:
        raise ValueError("组合结算截止超出锁定快照的业务范围")
    if not start_date <= (decision_end_date or end_date) <= end_date:
        raise ValueError("组合回测信号区间无效")
    source_state = None
    if factor_id is not None:
        if factor_engine is None:
            raise ValueError("因子信号需要已配置的 FactorEngine")
        factor_engine.projected_columns(factor_id, options.decision_at)
        template_spec = None
    else:
        source_mode, template_spec, contract = _validate_stock_signal_contract(
            template_id=template_id,
            template_params=template_params,
            filter_spec=filter_spec,
            custom_predicate=None,
            events_df=events,
            declared_fields=declared_fields,
            decision_at=options.decision_at,
            entry_timing=options.entry_timing,
            require_research_universe=True,
            strict_pit=options.strict_pit,
        )

    def load(
        table: str, cols: Sequence[str], where: str = "", params: tuple[Any, ...] = ()
    ) -> pl.DataFrame:
        frame = _timed_snapshot_call(
            snapshot,
            guard,
            lambda: _read_leased_table(
                snapshot,
                table,
                projected_columns=cols,
                where_sql=where,
                params=params,
            ),
        )
        return (
            frame if frame is not None else create_empty_polars_df(table).select(cols)
        )

    calendar = load(
        "dims/trade_cal",
        ("exchange", "is_open", "trade_date"),
        "exchange = ?",
        ("SSE",),
    )
    calendar_days = _extract_sse_open_sessions(calendar)
    if not calendar_days:
        raise ValueError("快照缺少 SSE 日历")
    left = calendar_days[max(0, bisect_left(calendar_days, start_date) - 1)]
    bounded = "trade_date BETWEEN ? AND ?"
    dates = (left, end_date)
    prices = load("price_features_by_sym", _PRICE_COLUMNS, bounded, dates)
    limits = load("limit_daily_status", _LIMIT_COLUMNS, bounded, dates)
    section = load("daily_cross_section", _SECTION_COLUMNS, bounded, dates)
    div_fields = (*_DIVIDEND_COLUMNS, "ann_date", "end_date", "div_proc")
    div_where = "ex_date BETWEEN ? AND ?"
    div_dates = dates
    if options.corporate_action_mode == _STRICT_DIVIDEND:
        actual_columns = (
            _timed_snapshot_call(
                snapshot,
                guard,
                lambda: snapshot.cursor.execute(
                    f"DESCRIBE FROM {snapshot.read_parquet_sql('symbol_details/dividend')}"
                ).fetchall(),
            )
            if snapshot.has_table("symbol_details/dividend")
            else ()
        )
        if not set(_DIVIDEND_DATES).issubset(row[0] for row in actual_columns):
            raise ValueError("快照分红输入缺登记、派息或上市日期，严格交割不可用")
        div_fields += _DIVIDEND_DATES
        div_where += (
            " OR (ex_date IS NULL AND (record_date IS NULL OR record_date BETWEEN ? AND ?)"
            " AND (ann_date IS NULL OR ann_date <= ?))"
        )
        div_dates += (start_date, end_date, end_date)
    dividends = load("symbol_details/dividend", div_fields, div_where, div_dates)
    industry = load(
        "sector_daily_metrics",
        ("trade_date", "sector_level", "sector_code", "sector_index_val"),
        bounded,
        dates,
    )
    index = (
        load(
            "dims/index_daily",
            ("trade_date", "ts_code", "close"),
            f"{bounded} AND ts_code = ?",
            (*dates, benchmark_index_code),
        )
        if benchmark_index_code
        else None
    )
    if factor_id is not None:
        assert factor_engine is not None
        selected = _timed_snapshot_call(
            snapshot,
            guard,
            lambda: factor_engine.evaluate_snapshot(
                snapshot,
                factor_id,
                as_of_date=decision_end_date or end_date,
                sample_origin=sample_origin,
                decision_at=options.decision_at,
                params=factor_params,
                evidence=evidence,
                strict_pit=options.strict_pit,
            ),
        )
    elif template_spec is not None or filter_spec is not None:
        plan = build_snapshot_table_projections(
            SIGNAL_EVENT_TYPE_STOCK, contract, source_mode=source_mode
        )
        signal_dates = (start_date, decision_end_date or end_date)
        signal_inputs = load(
            "daily_cross_section",
            plan["daily_cross_section"]["signal_columns"],
            bounded,
            signal_dates,
        )
        for table in ("price_features_by_sym", "limit_daily_status", "limit_events"):
            columns = plan.get(table, {}).get("signal_columns", ())
            needed = set(columns) - set(signal_inputs.columns)
            if needed:
                extra = load(table, (*_KEYS, *sorted(needed)), bounded, signal_dates)
                signal_inputs = signal_inputs.join(
                    extra, on=_KEYS, how="left", validate="1:1"
                )
        if contract.uses_virtual_evening_3d:
            signal_inputs = ensure_virtual_evening_3d_column(signal_inputs)
        if template_spec is not None:
            evaluated = evaluate_resonance_template_with_tri_state(
                signal_inputs, template_spec, template_params
            )
            selected = evaluated.triggered_df
            source_state, _ = _resolve_empty_signal_state(
                evaluated.candidate_count,
                evaluated.unknown_count,
                evaluated.unknown_reasons,
            )
        else:
            candidates = signal_inputs.filter(
                pl.col("is_research_universe").eq(True)
                & pl.col("bar_state").eq("ACTUAL")
            )
            verdict = compile_filter_kleene_expr(filter_spec, candidates.schema)
            selected = candidates.filter(verdict).select(_KEYS)
            unknown = candidates.filter(verdict.is_null()).height
            source_state, _ = _resolve_empty_signal_state(
                candidates.height,
                unknown,
                {"INPUT_MISSING_OR_UNKNOWN": unknown} if unknown else {},
            )
        declared_fields = contract.validated_fields
    else:
        assert events is not None
        selected = events
    guard.check("simulation_start")
    result = _simulate(
        signals=selected,
        trade_cal=calendar,
        prices=prices,
        limits=limits,
        section=section,
        dividends=dividends,
        options=options,
        regime=regime,
        start_date=start_date,
        end_date=end_date,
        decision_end_date=decision_end_date,
        declared_fields=declared_fields,
        industry=industry,
        benchmark_index=index,
        benchmark_index_code=benchmark_index_code,
        guard=guard,
        signal_source_state=source_state,
    )
    return replace(
        result,
        sample_origin=sample_origin,
        snapshot_seq=snapshot.snapshot_seq,
        schema_contract_version=snapshot.schema_contract_version,
    )


def run_portfolio_sim_from_snapshot(
    reader: DuckDBReader,
    *,
    timeout_sec: float | None = SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
    **kwargs: Any,
) -> PortfolioResult:
    """正式读取入口，包含租约生存期和单次组合运行的完整清理。"""
    guard = _DeadlineGuard(timeout_sec)
    if kwargs.get("sample_origin") == SAMPLE_ORIGIN_REAL_LAKE:
        kwargs.setdefault("real_lake_root", reader.config.lake_root)
    try:
        with reader.leased_cursor() as snapshot:
            result = evaluate_portfolio_snapshot(
                snapshot, timeout_sec=guard.remaining(), **kwargs
            )
        guard.check("snapshot_release")
        return result
    except SignalStatsTimeoutError as exc:
        raise PortfolioSimTimeoutError(
            str(exc).replace("SIGNAL_STATS_TIMEOUT", "PORTFOLIO_SIM_TIMEOUT")
        ) from exc
