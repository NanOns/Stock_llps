"""Phase 6 五段式实战选股与轮动风控策略回测引擎（Strategy Backtest V2）。

核心设计原则：
1. 底层交易摩擦、四日权责分红送转、制度印花税、科创板 200+1 申报单位与三层分母守恒
   100% 复用 portfolio_sim.py 同源原语，绝不重复造第二套撮合账本；
2. 完整打通「基础池排雷与 Kleene 三态条件树 -> 单/多因子打分与单行业上限 ->
   定期轮动(N日/周/月)+排名缓冲带或固定持有 -> 等权/低波/打分仓位 ->
   固定/ATR 止损、止盈、移动追踪止盈、MA 破位与宽指/温度计择时」；
3. 严守中国 A 股 T+1（买入当日严禁触发卖出）、波段白名单（EOD_1720 物理拒斥温度计与
   晚波段字段）、跌停/停牌顺延、以及定期轮动日先卖后买资金当日可用规则；
4. 绩效指标与归因统一委托 backtest/performance.py 输出。
"""

from __future__ import annotations

import math
from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_FLOOR, Decimal
from typing import Any

import polars as pl

from stock_a.pro_v2.backtest.performance import compute_portfolio_performance
from stock_a.pro_v2.backtest.portfolio_sim import (
    Execution,
    PortfolioDay,
    PortfolioOptions,
    _decimal,
    _Distribution,
    _distributions,
    _execution,
    _index_rows,
)
from stock_a.pro_v2.compute.backtest_engine import (
    _extract_sse_open_sessions,
    _read_leased_table,
    _to_cents,
)
from stock_a.pro_v2.compute.limit_commonality_engine import resolve_board_group
from stock_a.pro_v2.compute.decision_contract import (
    DecisionAtViolationError,
    normalize_decision_at,
    validate_decision_at_fields,
)
from stock_a.pro_v2.compute.signal_templates import (
    RESONANCE_TEMPLATES,
    compile_filter_kleene_expr,
    ensure_virtual_evening_3d_column,
    evaluate_resonance_template_with_tri_state,
    extract_filter_fields,
)
from stock_a.pro_v2.compute.thresholds import (
    PORTFOLIO_COMMISSION_RATE,
    PORTFOLIO_COST_MULTIPLIER,
    PORTFOLIO_MIN_COMMISSION_YUAN,
    PORTFOLIO_PRIOR_AMOUNT_FRACTION,
    PORTFOLIO_SLIPPAGE_BPS,
    PORTFOLIO_STANDARD_LOT,
    PORTFOLIO_STAR_MIN_LOT,
)
from stock_a.pro_v2.config import (
    RegimeCalendarContract,
    get_primary_market_index_code,
)
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
from stock_a.pro_v2.factors.protocol import PANEL_KEYS
from stock_a.pro_v2.factors.registry import canonical_hash
from stock_a.pro_v2.lake.duckdb_reader import LeasedSnapshotCursor
from stock_a.pro_v2.lake.schemas import (
    CORPORATE_ACTION_MODES,
    DECISION_AT_EOD_1720,
    DECISION_AT_NEXT_OPEN_0905,
    SAMPLE_ORIGIN_REAL_LAKE,
    SIGNAL_STATE_LEGALLY_EMPTY,
    SIGNAL_STATE_READY,
    STRATEGY_EXIT_TIMING_MODES,
    STRATEGY_EXIT_TIMING_NEXT_OPEN,
    STRATEGY_EXIT_TIMING_SAME_CLOSE,
    STRATEGY_REBALANCE_FIXED_HOLD,
    STRATEGY_REBALANCE_MODES,
    STRATEGY_REBALANCE_PERIODIC,
    create_empty_polars_df,
)

_ZERO = Decimal("0")
_ACCEPTED_LIMIT_REGIMES = frozenset({"ASSESSABLE", "NO_LIMIT_REGIME"})
_VALID_BOARDS = frozenset({"MAIN", "CHINEXT", "STAR"})
_BOARD_GROUP_TO_KEY = {
    "MAIN_BOARD": "MAIN",
    "CHINEXT": "CHINEXT",
    "STAR_BOARD": "STAR",
}
_VALID_FREQUENCIES = frozenset({"EVERY_N_DAYS", "WEEKLY", "MONTHLY"})
_VALID_WEIGHTINGS = frozenset({"EQUAL_WEIGHT", "INV_VOL", "SCORE_WEIGHTED"})
_VALID_MA_EXITS = frozenset({"MA10", "MA20", "MA60"})
_MA_COL_MAP = {"MA10": "hfq_ma10", "MA20": "hfq_ma20", "MA60": "hfq_ma60"}
_VALID_TIMING_MODES = frozenset({"NONE", "INDEX_MA", "THERMOMETER"})
_DIVIDEND_DATES = ("record_date", "pay_date", "div_listdate")


@dataclass(frozen=True)
class StrategyConfig:
    """规范化五段式实战策略声明结构。"""

    decision_at: str
    universe: Mapping[str, Any]
    ranking: Mapping[str, Any]
    rebalance: Mapping[str, Any]
    sizing: Mapping[str, Any]
    risk: Mapping[str, Any]
    benchmark_index_code: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_at": self.decision_at,
            "universe": dict(self.universe),
            "ranking": dict(self.ranking),
            "rebalance": dict(self.rebalance),
            "sizing": dict(self.sizing),
            "risk": dict(self.risk),
            "benchmark_index_code": self.benchmark_index_code,
        }

    @property
    def config_hash(self) -> str:
        return canonical_hash(self.to_dict())


@dataclass(frozen=True)
class StrategyPositionOutcome:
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
    exit_reason: str | None
    label_mature_date: date | None
    net_return: float | None
    sw_l1_code: str | None = None


@dataclass
class _StrategyLot:
    lot_id: int
    ts_code: str
    decision_date: date
    buy_date: date
    buy_index: int
    due_index: int | None
    shares: int
    buy_cost: Decimal
    bought_shares: int
    mark: Decimal
    entry_hfq_price: float | None
    entry_hfq_atr20: float | None
    peak_hfq_close: float | None
    sw_l1_code: str | None
    pending_shares: int = 0
    announced_shares: int = 0
    dividend_cash: Decimal = _ZERO
    sell_proceeds: Decimal = _ZERO
    closed: date | None = None
    forced: bool = False
    delayed_exit: bool = False
    partial_bonus_exit: bool = False
    exit_reason: str | None = None
    pending_exit_reason: str | None = None
    pending_exit_from_index: int | None = None


@dataclass(frozen=True)
class _StrategyEntitlement:
    event: _Distribution
    lot: _StrategyLot
    cash: Decimal
    shares: int


@dataclass(frozen=True)
class _RankedCandidate:
    ts_code: str
    score: float
    rank: int
    volatility20: float | None
    sw_l1_code: str | None


@dataclass(frozen=True)
class StrategyBacktestResult:
    signal_state: str
    decision_at: str
    corporate_action_mode: str
    promotion_eligible: bool
    counts: Mapping[str, int]
    days: tuple[PortfolioDay, ...]
    executions: tuple[Execution, ...]
    positions: tuple[StrategyPositionOutcome, ...]
    cost_summary: Mapping[str, Decimal]
    performance: Mapping[str, Any]
    assumptions: tuple[str, ...] = field(default_factory=tuple)
    sample_origin: str | None = None
    snapshot_seq: int | None = None
    schema_contract_version: str | None = None


def validate_strategy_config(
    raw: Mapping[str, Any],
    *,
    factor_engine: FactorEngine | None = None,
) -> tuple[StrategyConfig, dict[str, Any]]:
    """严格校验五段式策略配置并执行全链 decision_at 波段白名单拦截。"""
    if not isinstance(raw, Mapping):
        raise ValueError("strategy_config 必须为对象")
    wave = normalize_decision_at(raw.get("decision_at") or DECISION_AT_EOD_1720)

    u_raw = dict(raw.get("universe") or {})
    r_raw = dict(raw.get("ranking") or {})
    reb_raw = dict(raw.get("rebalance") or {})
    s_raw = dict(raw.get("sizing") or {})
    rk_raw = dict(raw.get("risk") or {})

    # 1. Universe
    boards = [
        str(b).upper() for b in (u_raw.get("boards") or ["MAIN", "CHINEXT", "STAR"])
    ]
    if not boards or not set(boards).issubset(_VALID_BOARDS):
        raise ValueError(f"boards 仅支持 {sorted(_VALID_BOARDS)}")
    exclude_st = bool(u_raw.get("exclude_st", True))
    exclude_delist = bool(u_raw.get("exclude_delisting_period", True))
    min_mv = (
        float(u_raw["min_circ_mv"]) if u_raw.get("min_circ_mv") is not None else None
    )
    max_mv = (
        float(u_raw["max_circ_mv"]) if u_raw.get("max_circ_mv") is not None else None
    )
    min_amt = (
        float(u_raw["min_amount"]) if u_raw.get("min_amount") is not None else None
    )
    if min_mv is not None and max_mv is not None and min_mv > max_mv:
        raise ValueError("min_circ_mv 不能大于 max_circ_mv")
    exclude_fund_risk = bool(u_raw.get("exclude_any_fund_risk", False))
    exclude_tech_risk = bool(u_raw.get("exclude_any_tech_risk", False))
    template_id = (
        str(u_raw["template_id"]).strip() if u_raw.get("template_id") else None
    )
    template_params = dict(u_raw.get("template_params") or {}) if template_id else None
    filter_spec = u_raw.get("filter_spec")
    if filter_spec is not None and not isinstance(filter_spec, Mapping):
        raise ValueError("universe.filter_spec 必须为合法条件树对象")

    # 2. Ranking
    factor_id = str(r_raw["factor_id"]).strip() if r_raw.get("factor_id") else None
    factor_params = (
        dict(r_raw.get("factor_params") or {}) if r_raw.get("factor_params") else None
    )
    neutralize_raw = r_raw.get("neutralize")
    neutralize_spec = (
        NeutralizeSpec(**neutralize_raw)
        if isinstance(neutralize_raw, Mapping)
        else None
    )
    fallback_sort = str(r_raw.get("fallback_sort_field") or "score_price_base").strip()
    sort_desc = bool(r_raw.get("sort_descending", True))
    entry_top_k = int(r_raw.get("entry_top_k", 10))
    if entry_top_k <= 0 or entry_top_k > 500:
        raise ValueError("ranking.entry_top_k 必须在 [1, 500]")
    max_per_ind_raw = r_raw.get("max_per_industry")
    max_per_ind = int(max_per_ind_raw) if max_per_ind_raw is not None else None
    if max_per_ind is not None and max_per_ind <= 0:
        raise ValueError("ranking.max_per_industry 必须为正整数")

    # 3. Rebalance
    reb_mode = str(reb_raw.get("mode") or STRATEGY_REBALANCE_PERIODIC).strip().upper()
    if reb_mode not in STRATEGY_REBALANCE_MODES:
        raise ValueError(f"不支持的调仓模式：{reb_mode}")
    freq = str(reb_raw.get("frequency") or "EVERY_N_DAYS").strip().upper()
    if freq not in _VALID_FREQUENCIES:
        raise ValueError(f"不支持的定期调仓频率：{freq}")
    every_n = int(reb_raw.get("every_n_days", 5))
    if every_n <= 0 or every_n > 250:
        raise ValueError("every_n_days 必须在 [1, 250]")
    weekday = int(reb_raw.get("weekday", 0))
    if not (0 <= weekday <= 4):
        raise ValueError("weekday 必须在 0(周一)..4(周五)")
    month_rule = str(reb_raw.get("month_day_rule") or "FIRST").strip().upper()
    if month_rule not in {"FIRST", "LAST"}:
        raise ValueError("month_day_rule 仅支持 FIRST 或 LAST")
    hold_buf_raw = reb_raw.get("hold_buffer_k")
    hold_buf = int(hold_buf_raw) if hold_buf_raw is not None else None
    if hold_buf is not None and hold_buf < entry_top_k:
        raise ValueError("排名缓冲带 hold_buffer_k 不能小于 entry_top_k")
    fixed_hold = int(reb_raw.get("fixed_hold_days", 5))
    if fixed_hold <= 0 or fixed_hold > 250:
        raise ValueError("fixed_hold_days 必须在 [1, 250]")

    # 4. Sizing
    initial_cash = float(s_raw.get("initial_cash", 100_000.0))
    max_positions = int(s_raw.get("max_positions", entry_top_k))
    weighting = str(s_raw.get("weighting") or "EQUAL_WEIGHT").strip().upper()
    if weighting not in _VALID_WEIGHTINGS:
        raise ValueError(f"不支持的仓位分配方式：{weighting}")
    max_single_w = float(
        s_raw.get("max_single_weight", 1.0 / max(1, min(max_positions, 4)))
    )
    max_total_exp = float(s_raw.get("max_total_exposure", 1.0))
    if not (0.0 < max_single_w <= 1.0) or not (0.0 < max_total_exp <= 1.0):
        raise ValueError("max_single_weight 与 max_total_exposure 须在 (0, 1]")
    corp_mode = str(s_raw.get("corporate_action_mode") or "SIMPLIFIED_EX_DATE_APPROX")
    if corp_mode not in CORPORATE_ACTION_MODES:
        raise ValueError(f"不支持的分红交割模式：{corp_mode}")
    board_lot_mode = str(s_raw.get("board_lot_mode") or "STANDARD_100")
    commission_rate = float(s_raw.get("commission_rate", PORTFOLIO_COMMISSION_RATE))
    min_commission = float(s_raw.get("min_commission", PORTFOLIO_MIN_COMMISSION_YUAN))
    slippage_bps = float(s_raw.get("slippage_bps", PORTFOLIO_SLIPPAGE_BPS))
    cost_mult = float(s_raw.get("cost_multiplier", PORTFOLIO_COST_MULTIPLIER))
    scale_stamp = bool(s_raw.get("scale_stamp_duty", False))
    prior_amt_frac = float(
        s_raw.get("prior_amount_fraction", PORTFOLIO_PRIOR_AMOUNT_FRACTION)
    )
    delist_zero = bool(s_raw.get("delist_zero_stress", False))
    # 复用 PortfolioOptions 做全量资金/费率/模式合法性强校验
    PortfolioOptions(
        initial_cash=initial_cash,
        horizon=fixed_hold,
        target_weight=max_single_w,
        max_positions=max_positions,
        decision_at=wave,
        strict_pit=False,
        corporate_action_mode=corp_mode,
        board_lot_mode=board_lot_mode,
        commission_rate=commission_rate,
        min_commission=min_commission,
        slippage_bps=slippage_bps,
        cost_multiplier=cost_mult,
        scale_stamp_duty=scale_stamp,
        prior_amount_fraction=prior_amt_frac,
        delist_zero_stress=delist_zero,
    )

    # 5. Risk & Market Timing
    exit_timing = (
        str(rk_raw.get("exit_timing") or STRATEGY_EXIT_TIMING_NEXT_OPEN).strip().upper()
    )
    if exit_timing not in STRATEGY_EXIT_TIMING_MODES:
        raise ValueError(f"不支持的风控撮合时机：{exit_timing}")

    def _opt_pos_float(key: str, *, upper: float | None = None) -> float | None:
        v = rk_raw.get(key)
        if v is None:
            return None
        fv = float(v)
        if not math.isfinite(fv) or fv <= 0 or (upper is not None and fv >= upper):
            raise ValueError(f"risk.{key} 取值非法：{v}")
        return fv

    stop_loss = _opt_pos_float("stop_loss_pct", upper=1.0)
    atr_stop = _opt_pos_float("atr_stop_mult")
    take_profit = _opt_pos_float("take_profit_pct")
    trailing_stop = _opt_pos_float("trailing_stop_pct", upper=1.0)
    trailing_act = float(rk_raw.get("trailing_activate_pct", 0.0))
    if not math.isfinite(trailing_act) or trailing_act < 0:
        raise ValueError("risk.trailing_activate_pct 必须为非负实数")
    ma_exit = str(rk_raw["ma_exit"]).strip().upper() if rk_raw.get("ma_exit") else None
    if ma_exit is not None and ma_exit not in _VALID_MA_EXITS:
        raise ValueError(f"risk.ma_exit 仅支持 {sorted(_VALID_MA_EXITS)}")
    max_hold_raw = rk_raw.get("max_hold_days")
    max_hold = int(max_hold_raw) if max_hold_raw is not None else None
    if max_hold is not None and max_hold <= 0:
        raise ValueError("risk.max_hold_days 必须为正整数")

    mt_raw = dict(rk_raw.get("market_timing") or {})
    mt_mode = str(mt_raw.get("mode") or "NONE").strip().upper()
    if mt_mode not in _VALID_TIMING_MODES:
        raise ValueError(f"不支持的市场择时模式：{mt_mode}")
    mt_index = str(mt_raw.get("index_code") or "").strip() or (
        get_primary_market_index_code() if mt_mode == "INDEX_MA" else ""
    )
    mt_ma = int(mt_raw.get("ma_window", 20))
    if mt_mode == "INDEX_MA" and not (2 <= mt_ma <= 250):
        raise ValueError("market_timing.ma_window 必须在 [2, 250]")
    mt_off_th = float(mt_raw.get("risk_off_threshold", 35.0))
    mt_neu_th = float(mt_raw.get("neutral_threshold", 55.0))
    mt_off_exp = float(mt_raw.get("risk_off_exposure", 0.0))
    mt_neu_exp = float(mt_raw.get("neutral_exposure", 0.5))
    mt_force_red = bool(mt_raw.get("force_reduce_on_risk_off", False))
    if not (0.0 <= mt_off_exp <= 1.0) or not (0.0 <= mt_neu_exp <= 1.0):
        raise ValueError("择时仓位系数必须在 [0, 1]")

    # ---- 全链波段白名单静态强核验 ----
    checked_fields: set[str] = {
        "is_research_universe",
        "bar_state",
        "is_st",
        "is_delisting_period",
        "circ_mv",
        "raw_amount",
        "sw_l1_code",
        "volatility20",
    }
    if exclude_fund_risk:
        checked_fields.update({"risk_flags", "risk_valid_mask"})
    if exclude_tech_risk:
        checked_fields.update({"tech_risk_flags", "tech_risk_valid_mask"})
    if filter_spec is not None:
        checked_fields |= extract_filter_fields(filter_spec)
    if template_id is not None:
        if template_id not in RESONANCE_TEMPLATES:
            raise ValueError(f"未知共振模板：{template_id}")
        tpl = RESONANCE_TEMPLATES[template_id]
        checked_fields |= set(tpl.required_fields)
    if factor_id is None:
        checked_fields.add(fallback_sort)
    if ma_exit is not None:
        checked_fields.add(_MA_COL_MAP[ma_exit])
    if atr_stop is not None:
        checked_fields.add("hfq_atr20")
    if mt_mode == "THERMOMETER":
        if wave == DECISION_AT_EOD_1720:
            raise DecisionAtViolationError(
                "EOD_1720 纯 W1 波段物理禁止使用大盘温度计择时（请改用 INDEX_MA 宽指均线或切换至 EVENING_2110/NEXT_OPEN_0905）",
                code="DECISION_AT_THERMOMETER_VIOLATION",
                decision_at=wave,
                violating_fields=("thermometer_eod",),
            )
        checked_fields.add(
            "thermometer_full"
            if wave == DECISION_AT_NEXT_OPEN_0905
            else "thermometer_eod"
        )

    contract = validate_decision_at_fields(wave, sorted(checked_fields))
    if factor_id is not None and factor_engine is not None:
        if factor_id not in factor_engine.registry.factor_ids:
            raise ValueError(f"策略引用的因子未注册：{factor_id}")
        factor_engine.projected_columns(factor_id, wave, neutralize=neutralize_spec)

    bench_code = (
        str(raw["benchmark_index_code"]).strip()
        if raw.get("benchmark_index_code")
        else None
    )
    cfg = StrategyConfig(
        decision_at=wave,
        universe={
            "boards": sorted(set(boards)),
            "exclude_st": exclude_st,
            "exclude_delisting_period": exclude_delist,
            "min_circ_mv": min_mv,
            "max_circ_mv": max_mv,
            "min_amount": min_amt,
            "exclude_any_fund_risk": exclude_fund_risk,
            "exclude_any_tech_risk": exclude_tech_risk,
            "template_id": template_id,
            "template_params": template_params,
            "filter_spec": dict(filter_spec) if filter_spec is not None else None,
        },
        ranking={
            "factor_id": factor_id,
            "factor_params": factor_params,
            "neutralize": dict(neutralize_raw)
            if isinstance(neutralize_raw, Mapping)
            else None,
            "fallback_sort_field": fallback_sort,
            "sort_descending": sort_desc,
            "entry_top_k": entry_top_k,
            "max_per_industry": max_per_ind,
        },
        rebalance={
            "mode": reb_mode,
            "frequency": freq,
            "every_n_days": every_n,
            "weekday": weekday,
            "month_day_rule": month_rule,
            "hold_buffer_k": hold_buf,
            "fixed_hold_days": fixed_hold,
        },
        sizing={
            "initial_cash": initial_cash,
            "max_positions": max_positions,
            "weighting": weighting,
            "max_single_weight": max_single_w,
            "max_total_exposure": max_total_exp,
            "corporate_action_mode": corp_mode,
            "board_lot_mode": board_lot_mode,
            "commission_rate": commission_rate,
            "min_commission": min_commission,
            "slippage_bps": slippage_bps,
            "cost_multiplier": cost_mult,
            "scale_stamp_duty": scale_stamp,
            "prior_amount_fraction": prior_amt_frac,
            "delist_zero_stress": delist_zero,
        },
        risk={
            "exit_timing": exit_timing,
            "stop_loss_pct": stop_loss,
            "atr_stop_mult": atr_stop,
            "take_profit_pct": take_profit,
            "trailing_stop_pct": trailing_stop,
            "trailing_activate_pct": trailing_act,
            "ma_exit": ma_exit,
            "max_hold_days": max_hold,
            "market_timing": {
                "mode": mt_mode,
                "index_code": mt_index,
                "ma_window": mt_ma,
                "risk_off_threshold": mt_off_th,
                "neutral_threshold": mt_neu_th,
                "risk_off_exposure": mt_off_exp,
                "neutral_exposure": mt_neu_exp,
                "force_reduce_on_risk_off": mt_force_red,
            },
        },
        benchmark_index_code=bench_code,
    )
    meta = {
        "decision_at": wave,
        "pit_wave_tag": contract.pit_wave_tag,
        "validated_fields": list(contract.validated_fields),
        "uses_virtual_evening_3d": contract.uses_virtual_evening_3d,
        "config_hash": cfg.config_hash,
    }
    return cfg, meta


def _compute_rebalance_decision_dates(
    decision_sessions: Sequence[date],
    rebalance: Mapping[str, Any],
) -> set[date]:
    """根据调仓频率计算触发轮动再平衡的决策日集合（严格按官方交易日历）。"""
    if not decision_sessions:
        return set()
    mode = rebalance["mode"]
    if mode == STRATEGY_REBALANCE_FIXED_HOLD:
        return set(decision_sessions)
    freq = rebalance["frequency"]
    if freq == "EVERY_N_DAYS":
        step = int(rebalance["every_n_days"])
        return {decision_sessions[i] for i in range(0, len(decision_sessions), step)}
    if freq == "WEEKLY":
        target_wd = int(rebalance["weekday"])
        by_week: dict[tuple[int, int], list[date]] = defaultdict(list)
        for d in decision_sessions:
            iso = d.isocalendar()
            by_week[(iso.year, iso.week)].append(d)
        picked: set[date] = set()
        for wk_days in by_week.values():
            cand = next((d for d in wk_days if d.weekday() >= target_wd), wk_days[-1])
            picked.add(cand)
        return picked
    # MONTHLY
    rule = rebalance["month_day_rule"]
    by_ym: dict[tuple[int, int], list[date]] = defaultdict(list)
    for d in decision_sessions:
        by_ym[(d.year, d.month)].append(d)
    return {(days_m[0] if rule == "FIRST" else days_m[-1]) for days_m in by_ym.values()}


def _compute_market_timing_map(
    sessions: Sequence[date],
    timing_cfg: Mapping[str, Any],
    *,
    decision_at: str,
    max_total_exposure: float,
    index_closes: Mapping[date, float] | None,
    thermometer_rows: Mapping[date, float] | None,
) -> dict[date, tuple[float, bool]]:
    """计算每个决策日 T 收盘后决定的 T+1 目标总仓位上限与是否处于 Risk-Off。"""
    mode = timing_cfg["mode"]
    if mode == "NONE":
        return {d: (max_total_exposure, False) for d in sessions}

    off_exp = min(max_total_exposure, float(timing_cfg["risk_off_exposure"]))
    neu_exp = min(max_total_exposure, float(timing_cfg["neutral_exposure"]))
    out: dict[date, tuple[float, bool]] = {}

    if mode == "INDEX_MA":
        win = int(timing_cfg["ma_window"])
        closes = index_closes or {}
        hist: list[float] = []
        for d in sessions:
            px = closes.get(d)
            if px is not None and math.isfinite(px) and px > 0:
                hist.append(px)
                if len(hist) >= win:
                    ma = sum(hist[-win:]) / win
                    if px < ma:
                        out[d] = (off_exp, True)
                    else:
                        out[d] = (max_total_exposure, False)
                else:
                    out[d] = (max_total_exposure, False)
            else:
                out[d] = (max_total_exposure, False)
        return out

    # THERMOMETER
    off_th = float(timing_cfg["risk_off_threshold"])
    neu_th = float(timing_cfg["neutral_threshold"])
    tmap = thermometer_rows or {}
    for d in sessions:
        val = tmap.get(d)
        if val is None or not math.isfinite(val):
            out[d] = (max_total_exposure, False)
        elif val < off_th:
            out[d] = (off_exp, True)
        elif val < neu_th:
            out[d] = (neu_exp, False)
        else:
            out[d] = (max_total_exposure, False)
    return out


def _allocate_target_weights(
    candidates: Sequence[_RankedCandidate],
    *,
    weighting: str,
    max_single_weight: float,
    budget_exposure: float,
) -> dict[str, float]:
    """根据等权、波动率倒数或因子得分分配目标权重，并严守单股权重上限。"""
    if not candidates or budget_exposure <= 0:
        return {}
    raw: list[float] = []
    if weighting == "INV_VOL":
        for c in candidates:
            v = c.volatility20
            raw.append((1.0 / v) if (v is not None and v > 1e-6) else 1.0)
    elif weighting == "SCORE_WEIGHTED":
        # 用 1..N 线性正向秩权确保无负权重
        n = len(candidates)
        raw = [float(n - idx) for idx in range(n)]
    else:
        raw = [1.0] * len(candidates)

    total = sum(raw)
    if total <= 0:
        raw = [1.0] * len(candidates)
        total = float(len(candidates))
    weights = {
        c.ts_code: min(max_single_weight, (w / total) * budget_exposure)
        for c, w in zip(candidates, raw, strict=True)
    }
    return weights


def simulate_strategy(
    *,
    config: StrategyConfig,
    regime: RegimeCalendarContract,
    sessions: Sequence[date],
    start_date: date,
    decision_end_date: date,
    end_date: date,
    prices: pl.DataFrame,
    limits: pl.DataFrame,
    section: pl.DataFrame,
    dividends: pl.DataFrame,
    ranked_by_date: Mapping[date, Sequence[_RankedCandidate]],
    index_closes_timing: Mapping[date, float] | None = None,
    thermometer_values: Mapping[date, float] | None = None,
    benchmark_series: Mapping[date, float] | None = None,
    prev_benchmark_close: float | None = None,
    sample_origin: str | None = None,
    snapshot_seq: int | None = None,
    schema_contract_version: str | None = None,
    progress_cb: Callable[[int, str], None] | None = None,
) -> StrategyBacktestResult:
    """五段式实战策略核心纯仿真引擎（严守 T+1、四日权责账本、涨跌停顺延与三层分母守恒）。"""
    sess_list = [d for d in sessions if start_date <= d <= end_date]
    if not sess_list:
        raise ValueError("回测区间内无有效 SSE 交易日")

    sizing = config.sizing
    reb = config.rebalance
    rk = config.risk
    ranking = config.ranking

    sim_opts = PortfolioOptions(
        initial_cash=sizing["initial_cash"],
        horizon=reb["fixed_hold_days"],
        target_weight=sizing["max_single_weight"],
        max_positions=sizing["max_positions"],
        decision_at=config.decision_at,
        strict_pit=False,
        corporate_action_mode=sizing["corporate_action_mode"],
        board_lot_mode=sizing["board_lot_mode"],
        commission_rate=sizing["commission_rate"],
        min_commission=sizing["min_commission"],
        slippage_bps=sizing["slippage_bps"],
        cost_multiplier=sizing["cost_multiplier"],
        scale_stamp_duty=sizing["scale_stamp_duty"],
        prior_amount_fraction=sizing["prior_amount_fraction"],
        delist_zero_stress=sizing["delist_zero_stress"],
    )

    price_by = _index_rows(prices)
    limit_by = _index_rows(limits)
    section_by = _index_rows(section)

    all_sessions = list(sessions)
    by_record: dict[date, list[_Distribution]] = defaultdict(list)
    for action in _distributions(
        dividends,
        all_sessions,
        sizing["corporate_action_mode"],
        start_date,
        end_date,
    ):
        by_record[action.record].append(action)
    decision_days = [d for d in sess_list if d <= decision_end_date]
    rebalance_days = _compute_rebalance_decision_dates(decision_days, reb)

    timing_map = _compute_market_timing_map(
        all_sessions,
        rk["market_timing"],
        decision_at=config.decision_at,
        max_total_exposure=sizing["max_total_exposure"],
        index_closes=index_closes_timing,
        thermometer_rows=thermometer_values,
    )

    cash = Decimal(str(sizing["initial_cash"]))
    receivable = _ZERO
    equity = cash
    held: dict[str, _StrategyLot] = {}
    lots: list[_StrategyLot] = []
    executions: list[Execution] = []
    on_ex: dict[date, list[_StrategyEntitlement]] = defaultdict(list)
    on_pay: dict[date, list[_StrategyEntitlement]] = defaultdict(list)
    on_list: dict[date, list[_StrategyEntitlement]] = defaultdict(list)

    counts: Counter[str] = Counter(
        {
            "eligible_signals": 0,
            "filled_buys": 0,
            "rejected_already_held": 0,
            "rejected_open_limit_up": 0,
            "rejected_suspended": 0,
            "rejected_unknown_limit_or_price": 0,
            "rejected_max_positions": 0,
            "rejected_industry_cap": 0,
            "rejected_market_timing": 0,
            "rejected_insufficient_cash": 0,
            "rejected_lot_or_capacity_zero": 0,
            "not_due_right_edge": 0,
            "matured_closed_normal": 0,
            "matured_closed_delayed": 0,
            "forced_delisted_closed": 0,
            "open_unclosed_at_end": 0,
        }
    )
    days_out: list[PortfolioDay] = []

    # 计划于下一交易日开盘执行的待买队列（由 T 日收盘排定 -> T+1 开盘执行）
    next_open_buys: list[tuple[date, _RankedCandidate, float]] = []
    next_open_exposure_cap: float = float(sizing["max_total_exposure"])
    total_raw_candidates = 0

    def _release_session(day_opt: date | None) -> date | None:
        idx = (
            bisect_left(all_sessions, day_opt)
            if day_opt is not None
            else len(all_sessions)
        )
        return all_sessions[idx] if idx < len(all_sessions) else None

    def _can_sell_at(
        day_price: Mapping[str, Any],
        day_limit: Mapping[str, Any],
        day_sec: Mapping[str, Any],
        *,
        point: str,
    ) -> int | None:
        if day_price.get("bar_state") != "ACTUAL":
            return None
        px_cents = _to_cents(
            day_price.get("raw_open" if point == "OPEN" else "raw_close")
        )
        if px_cents is None:
            return None
        reg = day_limit.get("limit_regime_status")
        if reg == "NO_LIMIT_REGIME":
            return px_cents
        if reg == "ASSESSABLE":
            down = _to_cents(day_sec.get("down_limit"))
            if down is None:
                return None
            if point == "OPEN":
                return px_cents if px_cents > down else None
            if day_limit.get("is_limit_down") is False and px_cents > down:
                return px_cents
        return None

    def _execute_sell_lot(
        lot: _StrategyLot,
        day: date,
        day_idx: int,
        px_cents: int,
        reason: str,
    ) -> None:
        nonlocal cash
        order = _execution(
            lot.lot_id,
            day,
            lot.ts_code,
            "SELL",
            lot.shares,
            Decimal(px_cents) / 100,
            sim_opts,
            regime,
        )
        executions.append(order)
        cash += order.net_cash
        lot.sell_proceeds += order.net_cash
        lot.shares = 0
        if lot.exit_reason is None:
            lot.exit_reason = reason
        if (
            lot.pending_exit_from_index is not None
            and day_idx > lot.pending_exit_from_index
        ):
            lot.delayed_exit = True
        if lot.due_index is not None and day_idx > lot.due_index:
            lot.delayed_exit = True
        if not lot.pending_shares and not lot.announced_shares:
            lot.closed = day
            del held[lot.ts_code]
        else:
            lot.partial_bonus_exit = True

    n_sess = len(sess_list)
    for i, day in enumerate(sess_list):
        if progress_cb and (i % max(1, n_sess // 10) == 0):
            progress_cb(
                40 + int(40 * (i / max(1, n_sess))),
                f"正在仿真交易日 {day.isoformat()} ({i + 1}/{n_sess})",
            )
        day_prices = price_by.get(day, {})
        day_limits = limit_by.get(day, {})
        day_sec = section_by.get(day, {})
        prev_day = (
            all_sessions[bisect_left(all_sessions, day) - 1]
            if bisect_left(all_sessions, day) > 0
            else None
        )
        prev_prices = price_by.get(prev_day, {}) if prev_day is not None else {}

        # -------- 阶段 1a/1b：开盘前除权登记与到期释放（复用四日权责账） --------
        price_adjustments: dict[str, list[_Distribution]] = defaultdict(list)
        for right in on_ex.pop(day, ()):
            receivable += right.cash
            lot = right.lot
            lot.announced_shares -= right.shares
            lot.pending_shares += right.shares
            pay_d = _release_session(right.event.pay)
            if pay_d is not None and right.cash:
                on_pay[pay_d].append(right)
            list_d = _release_session(right.event.listing)
            if list_d is not None and right.shares:
                on_list[list_d].append(right)
            if (
                lot.ts_code in held
                and day_prices.get(lot.ts_code, {}).get("bar_state") != "ACTUAL"
            ):
                price_adjustments[lot.ts_code].append(right.event)
        for code, actions in price_adjustments.items():
            lot = held[code]
            lot.mark = max(
                (lot.mark - sum((a.cash for a in actions), _ZERO))
                / (1 + sum((a.bonus for a in actions), _ZERO)),
                _ZERO,
            )
        for right in on_pay.pop(day, ()):
            receivable -= right.cash
            cash += right.cash
        for right in on_list.pop(day, ()):
            if right.lot.closed is None:
                right.lot.pending_shares -= right.shares
                right.lot.shares += right.shares

        # -------- 阶段 2a：开盘先卖出（定期轮动调出 + 昨日确认止盈止损 + 顺延单） --------
        for code, lot in tuple(held.items()):
            # 严守 A 股 T+1：当日买入不可卖
            if lot.buy_date >= day or lot.shares <= 0:
                continue
            if lot.pending_exit_reason is None and not lot.partial_bonus_exit:
                continue
            sell_px = _can_sell_at(
                day_prices.get(code, {}),
                day_limits.get(code, {}),
                day_sec.get(code, {}),
                point="OPEN",
            )
            if sell_px is not None:
                _execute_sell_lot(
                    lot,
                    day,
                    i,
                    sell_px,
                    lot.pending_exit_reason or lot.exit_reason or "REBALANCE_OUT",
                )
            else:
                lot.delayed_exit = True

        # -------- 阶段 2b：开盘买入（A 股卖出所得净资金当日即可再买入） --------
        # 实时计算当日可用目标股池市值上限（受市场择时暴露约束）
        cur_stock_val = sum(
            ((lt.shares + lt.pending_shares) * lt.mark for lt in held.values()), _ZERO
        )
        cur_equity_est = cash + receivable + cur_stock_val
        max_stock_budget = cur_equity_est * Decimal(str(next_open_exposure_cap))
        ind_counts: Counter[str] = Counter(
            lt.sw_l1_code for lt in held.values() if lt.sw_l1_code
        )
        max_per_ind = ranking.get("max_per_industry")

        for dec_day, cand, target_w in next_open_buys:
            code = cand.ts_code
            p_row = day_prices.get(code, {})
            l_row = day_limits.get(code, {})
            s_row = day_sec.get(code, {})
            pr_row = prev_prices.get(code, {})

            if code in held:
                counts["rejected_already_held"] += 1
                continue
            if p_row.get("bar_state") == "SUSPENDED":
                counts["rejected_suspended"] += 1
                continue
            reg = l_row.get("limit_regime_status")
            open_cents = _to_cents(p_row.get("raw_open"))
            up_cents = _to_cents(s_row.get("up_limit"))
            if (
                p_row.get("bar_state") != "ACTUAL"
                or open_cents is None
                or reg not in _ACCEPTED_LIMIT_REGIMES
            ):
                counts["rejected_unknown_limit_or_price"] += 1
                continue
            if reg == "ASSESSABLE":
                if up_cents is None:
                    counts["rejected_unknown_limit_or_price"] += 1
                    continue
                if open_cents >= up_cents:
                    counts["rejected_open_limit_up"] += 1
                    continue
            if len(held) >= sizing["max_positions"]:
                counts["rejected_max_positions"] += 1
                continue
            if (
                max_per_ind is not None
                and cand.sw_l1_code
                and ind_counts[cand.sw_l1_code] >= max_per_ind
            ):
                counts["rejected_industry_cap"] += 1
                continue

            rem_timing_budget = max_stock_budget - cur_stock_val
            if rem_timing_budget <= _ZERO or target_w <= 0:
                counts["rejected_market_timing"] += 1
                continue

            prior_amt = (
                _decimal(pr_row.get("raw_amount"), positive=True)
                if pr_row.get("bar_state") == "ACTUAL"
                else None
            )
            if prior_amt is None:
                counts["rejected_lot_or_capacity_zero"] += 1
                continue
            cap = prior_amt * Decimal(str(sizing["prior_amount_fraction"]))
            price = Decimal(open_cents) / 100
            star = (
                sizing["board_lot_mode"] == "STRICT_EXCHANGE"
                and resolve_board_group(code) == "STAR_BOARD"
            )
            minimum = PORTFOLIO_STAR_MIN_LOT if star else PORTFOLIO_STANDARD_LOT
            step = 1 if star else PORTFOLIO_STANDARD_LOT
            target_yuan = min(
                cur_equity_est * Decimal(str(target_w)), rem_timing_budget
            )
            if cap < price * minimum or target_yuan < price * minimum:
                counts["rejected_lot_or_capacity_zero"] += 1
                continue

            lot_id = len(lots) + 1
            min_buy = _execution(
                lot_id, day, code, "BUY", minimum, price, sim_opts, regime
            )
            if -min_buy.net_cash > cash:
                counts["rejected_insufficient_cash"] += 1
                continue

            units = int(min(cap, target_yuan, cash) // price)
            lo_s, hi_s = 0, (units - minimum) // step
            fill = min_buy
            while lo_s <= hi_s:
                mid = (lo_s + hi_s) // 2
                prop = _execution(
                    lot_id,
                    day,
                    code,
                    "BUY",
                    minimum + step * mid,
                    price,
                    sim_opts,
                    regime,
                )
                if -prop.net_cash <= cash:
                    fill = prop
                    lo_s = mid + 1
                else:
                    hi_s = mid - 1

            cash += fill.net_cash
            cur_stock_val += Decimal(fill.shares) * price
            hfq_open = p_row.get("hfq_open")
            entry_hfq = (
                float(hfq_open)
                if hfq_open is not None and math.isfinite(hfq_open) and hfq_open > 0
                else None
            )
            atr_val = p_row.get("hfq_atr20")
            entry_atr = (
                float(atr_val)
                if atr_val is not None and math.isfinite(atr_val) and atr_val > 0
                else None
            )
            due_i = (
                (i + reb["fixed_hold_days"])
                if reb["mode"] == STRATEGY_REBALANCE_FIXED_HOLD
                else None
            )
            lot = _StrategyLot(
                lot_id=lot_id,
                ts_code=code,
                decision_date=dec_day,
                buy_date=day,
                buy_index=i,
                due_index=due_i,
                shares=fill.shares,
                buy_cost=-fill.net_cash,
                bought_shares=fill.shares,
                mark=price,
                entry_hfq_price=entry_hfq,
                entry_hfq_atr20=entry_atr,
                peak_hfq_close=entry_hfq,
                sw_l1_code=cand.sw_l1_code,
            )
            executions.append(fill)
            lots.append(lot)
            held[code] = lot
            if cand.sw_l1_code:
                ind_counts[cand.sw_l1_code] += 1
            counts["filled_buys"] += 1

        next_open_buys = []

        # -------- 阶段 3：收盘风控判定、收盘离场（含强制退市/固定到期）与收盘盯市 --------
        estimated: list[str] = []
        stop_loss_pct = rk["stop_loss_pct"]
        atr_stop_mult = rk["atr_stop_mult"]
        take_profit_pct = rk["take_profit_pct"]
        trailing_stop_pct = rk["trailing_stop_pct"]
        trailing_act_pct = rk["trailing_activate_pct"]
        ma_col = _MA_COL_MAP[rk["ma_exit"]] if rk["ma_exit"] else None
        max_hold_days = rk["max_hold_days"]
        same_close_exit = rk["exit_timing"] == STRATEGY_EXIT_TIMING_SAME_CLOSE

        for code, lot in tuple(held.items()):
            p_row = day_prices.get(code, {})
            l_row = day_limits.get(code, {})
            s_row = day_sec.get(code, {})
            bstate = p_row.get("bar_state")
            close_cents = (
                _to_cents(p_row.get("raw_close")) if bstate == "ACTUAL" else None
            )

            if sizing["delist_zero_stress"] and bstate == "POST_DELISTING":
                lot.shares = lot.announced_shares = lot.pending_shares = 0
                lot.mark = _ZERO
                lot.closed, lot.forced = day, True
                lot.exit_reason = "FORCED_DELIST"
                del held[code]
                continue

            # 更新盯市价（仅在收盘价有效时）
            if close_cents is None:
                estimated.append(code)
            else:
                lot.mark = Decimal(close_cents) / 100

            # 严守 A 股 T+1：当日买入持仓严禁在当日收盘判定或触发卖出！
            if lot.buy_date >= day:
                continue

            # 若有昨日未卖清的尾股待上市红股刚在今早解冻，今日收盘尝试结清
            if lot.partial_bonus_exit and lot.shares > 0:
                sell_px = _can_sell_at(p_row, l_row, s_row, point="CLOSE")
                if sell_px is not None:
                    _execute_sell_lot(
                        lot,
                        day,
                        i,
                        sell_px,
                        lot.exit_reason or "REBALANCE_OUT",
                    )
                    continue

            # 风控判定（仅在有真实收盘价且尚未排定退出时判定）
            triggered_reason: str | None = None
            if bstate == "ACTUAL" and lot.pending_exit_reason is None:
                hfq_c = p_row.get("hfq_close")
                cur_hfq = (
                    float(hfq_c)
                    if hfq_c is not None and math.isfinite(hfq_c) and hfq_c > 0
                    else None
                )
                if cur_hfq is not None:
                    if lot.peak_hfq_close is None or cur_hfq > lot.peak_hfq_close:
                        lot.peak_hfq_close = cur_hfq
                    if lot.entry_hfq_price is not None and lot.entry_hfq_price > 0:
                        ret_now = cur_hfq / lot.entry_hfq_price - 1.0
                        peak_ret = (lot.peak_hfq_close / lot.entry_hfq_price) - 1.0
                        if stop_loss_pct is not None and ret_now <= -stop_loss_pct:
                            triggered_reason = "STOP_LOSS"
                        elif (
                            atr_stop_mult is not None
                            and lot.entry_hfq_atr20 is not None
                            and cur_hfq
                            <= lot.entry_hfq_price - atr_stop_mult * lot.entry_hfq_atr20
                        ):
                            triggered_reason = "STOP_LOSS"
                        elif take_profit_pct is not None and ret_now >= take_profit_pct:
                            triggered_reason = "TAKE_PROFIT"
                        elif (
                            trailing_stop_pct is not None
                            and lot.peak_hfq_close > 0
                            and peak_ret >= trailing_act_pct
                            and (cur_hfq / lot.peak_hfq_close - 1.0)
                            <= -trailing_stop_pct
                        ):
                            triggered_reason = "TRAILING_STOP"
                    if triggered_reason is None and ma_col is not None:
                        ma_val = p_row.get(ma_col)
                        if (
                            ma_val is not None
                            and math.isfinite(ma_val)
                            and ma_val > 0
                            and cur_hfq < float(ma_val)
                        ):
                            triggered_reason = "MA_EXIT"

            held_sessions = i - lot.buy_index
            if (
                triggered_reason is None
                and lot.pending_exit_reason is None
                and max_hold_days is not None
                and held_sessions >= max_hold_days
            ):
                triggered_reason = "MAX_HOLD"
            if (
                triggered_reason is None
                and lot.pending_exit_reason is None
                and lot.due_index is not None
                and i >= lot.due_index
            ):
                triggered_reason = "FIXED_HOLD_DUE"

            if triggered_reason is not None:
                if (
                    same_close_exit or triggered_reason == "FIXED_HOLD_DUE"
                ) and lot.shares > 0:
                    sell_px = _can_sell_at(p_row, l_row, s_row, point="CLOSE")
                    if sell_px is not None:
                        _execute_sell_lot(lot, day, i, sell_px, triggered_reason)
                        continue
                    # 收盘跌停/停牌顺延至次日开盘
                    lot.pending_exit_reason = triggered_reason
                    lot.pending_exit_from_index = i
                    lot.delayed_exit = True
                else:
                    lot.pending_exit_reason = triggered_reason
                    lot.pending_exit_from_index = i + 1

        # 登记今日 record_date 分红送转
        for action in by_record.get(day, ()):
            lot = held.get(action.ts_code)
            if lot is None:
                continue
            owned = lot.shares + lot.pending_shares
            if not owned:
                continue
            right = _StrategyEntitlement(
                action,
                lot,
                action.cash * owned,
                int((action.bonus * owned).to_integral_value(rounding=ROUND_FLOOR)),
            )
            lot.dividend_cash += right.cash
            lot.announced_shares += right.shares
            on_ex[action.ex].append(right)

        # 计算收盘总权益
        equity = (
            cash
            + receivable
            + sum(
                ((lt.shares + lt.pending_shares) * lt.mark for lt in held.values()),
                _ZERO,
            )
        )
        days_out.append(
            PortfolioDay(
                trade_date=day,
                available_cash=cash,
                receivable_cash_dividend=receivable,
                tradable_shares=sum(lt.shares for lt in held.values()),
                pending_bonus_shares=sum(lt.pending_shares for lt in held.values()),
                occupied_positions=len(held),
                equity=equity,
                estimated_marks=tuple(sorted(estimated)),
            )
        )

        # -------- 阶段 4：收盘选股与调仓决策（排定明日 i+1 开盘执行队列） --------
        if day <= decision_end_date:
            mt_exp, is_risk_off = timing_map.get(
                day, (float(sizing["max_total_exposure"]), False)
            )
            next_open_exposure_cap = mt_exp

            # 若开启 Risk-Off 强制减仓：明日开盘全部清仓或降至目标暴露
            if (
                is_risk_off
                and rk["market_timing"]["force_reduce_on_risk_off"]
                and mt_exp <= 1e-9
            ):
                for lt in held.values():
                    if lt.pending_exit_reason is None:
                        lt.pending_exit_reason = "MARKET_TIMING"
                        lt.pending_exit_from_index = i + 1

            if day in rebalance_days:
                cands = list(ranked_by_date.get(day, ()))
                entry_k = int(ranking["entry_top_k"])
                buf_k = reb["hold_buffer_k"]

                if reb["mode"] == STRATEGY_REBALANCE_PERIODIC:
                    # 排名缓冲带：处于前 hold_buffer_k 且未触发风控的已持仓保留；跌出缓冲带则明日开盘调出
                    keep_cut = buf_k if buf_k is not None else entry_k
                    rank_lookup = {c.ts_code: c.rank for c in cands}
                    kept_codes: set[str] = set()
                    for code, lt in held.items():
                        if lt.pending_exit_reason is not None:
                            continue
                        rk_pos = rank_lookup.get(code)
                        if rk_pos is not None and rk_pos <= keep_cut:
                            kept_codes.add(code)
                        else:
                            lt.pending_exit_reason = "REBALANCE_OUT"
                            lt.pending_exit_from_index = i + 1

                    # 选择新调入候选（取前 entry_k 且非已保留持仓）
                    to_buy = [c for c in cands[:entry_k] if c.ts_code not in kept_codes]
                    target_pool = [c for c in cands if c.ts_code in kept_codes] + to_buy
                    w_map = _allocate_target_weights(
                        target_pool,
                        weighting=sizing["weighting"],
                        max_single_weight=float(sizing["max_single_weight"]),
                        budget_exposure=mt_exp,
                    )
                    total_raw_candidates += len(to_buy)
                    if i + 1 < n_sess:
                        next_open_buys = [
                            (day, c, w_map.get(c.ts_code, 0.0)) for c in to_buy
                        ]
                    else:
                        counts["not_due_right_edge"] += len(to_buy)
                else:
                    # FIXED_HOLD 每日信号进入
                    to_buy = cands[:entry_k]
                    w_map = _allocate_target_weights(
                        to_buy,
                        weighting=sizing["weighting"],
                        max_single_weight=float(sizing["max_single_weight"]),
                        budget_exposure=mt_exp,
                    )
                    total_raw_candidates += len(to_buy)
                    if i + 1 < n_sess:
                        next_open_buys = [
                            (day, c, w_map.get(c.ts_code, 0.0)) for c in to_buy
                        ]
                    else:
                        counts["not_due_right_edge"] += len(to_buy)

    # 结清统计与三层分母守恒断言
    positions_out: list[StrategyPositionOutcome] = []
    for lt in lots:
        due = (
            sess_list[lt.due_index]
            if (lt.due_index is not None and lt.due_index < n_sess)
            else None
        )
        if lt.closed is None:
            outcome = "open_unclosed_at_end"
            counts[outcome] += 1
            if lt.partial_bonus_exit:
                counts["partially_closed_pending_bonus_count"] += 1
            ret = None
        else:
            if lt.forced:
                outcome = "forced_delisted_closed"
            elif lt.delayed_exit or lt.partial_bonus_exit:
                outcome = "matured_closed_delayed"
            else:
                outcome = "matured_closed_normal"
            counts[outcome] += 1
            ret = float((lt.sell_proceeds + lt.dividend_cash) / lt.buy_cost - 1)
        positions_out.append(
            StrategyPositionOutcome(
                lot_id=lt.lot_id,
                ts_code=lt.ts_code,
                decision_date=lt.decision_date,
                buy_date=lt.buy_date,
                due_date=due,
                buy_point="OPEN",
                bought_shares=lt.bought_shares,
                tradable_shares=lt.shares,
                pending_bonus_shares=lt.pending_shares,
                dividend_cash=lt.dividend_cash,
                outcome=outcome,
                exit_reason=lt.exit_reason,
                label_mature_date=lt.closed,
                net_return=ret,
                sw_l1_code=lt.sw_l1_code,
            )
        )

    counts["eligible_signals"] = total_raw_candidates
    exec_sum = (
        counts["filled_buys"]
        + counts["rejected_already_held"]
        + counts["rejected_open_limit_up"]
        + counts["rejected_suspended"]
        + counts["rejected_unknown_limit_or_price"]
        + counts["rejected_max_positions"]
        + counts["rejected_industry_cap"]
        + counts["rejected_market_timing"]
        + counts["rejected_insufficient_cash"]
        + counts["rejected_lot_or_capacity_zero"]
        + counts["not_due_right_edge"]
    )
    assert counts["eligible_signals"] == exec_sum, (
        f"执行守恒违例：eligible={counts['eligible_signals']}, sum={exec_sum}"
    )
    close_sum = (
        counts["matured_closed_normal"]
        + counts["matured_closed_delayed"]
        + counts["forced_delisted_closed"]
        + counts["open_unclosed_at_end"]
    )
    assert counts["filled_buys"] == close_sum, (
        f"结清守恒违例：filled={counts['filled_buys']}, sum={close_sum}"
    )

    cost_map = dict.fromkeys(
        ("buy_commission", "sell_commission", "slippage", "stamp_duty"), _ZERO
    )
    for ex in executions:
        cost_map["buy_commission" if ex.side == "BUY" else "sell_commission"] += (
            ex.commission
        )
        cost_map["slippage"] += ex.slippage
        cost_map["stamp_duty"] += ex.stamp_duty
    cost_map["total"] = sum(cost_map.values(), _ZERO)

    perf = compute_portfolio_performance(
        initial_cash=float(sizing["initial_cash"]),
        days=days_out,
        executions=executions,
        positions=positions_out,
        benchmark_series=benchmark_series,
        prev_benchmark_close=prev_benchmark_close,
        benchmark_code=config.benchmark_index_code,
        industry_by_lot={p.lot_id: p.sw_l1_code for p in positions_out if p.sw_l1_code},
        exit_reason_by_lot={
            p.lot_id: p.exit_reason for p in positions_out if p.exit_reason
        },
        sessions=sess_list,
    )

    sig_state = (
        SIGNAL_STATE_READY if total_raw_candidates > 0 else SIGNAL_STATE_LEGALLY_EMPTY
    )
    promo_ok = (
        sizing["corporate_action_mode"] == "STRICT_DIVIDEND_LEDGER"
        and sample_origin == SAMPLE_ORIGIN_REAL_LAKE
    )
    assumptions = (
        f"调仓模式：{reb['mode']}（周期轮动开盘先卖后买，卖出净资金当日可用于再买入）",
        f"风控撮合：{rk['exit_timing']}（严守 A 股 T+1，买入当日不可卖出）",
        f"分红交割：{sizing['corporate_action_mode']}；交易单位：{sizing['board_lot_mode']}",
    )
    return StrategyBacktestResult(
        signal_state=sig_state,
        decision_at=config.decision_at,
        corporate_action_mode=sizing["corporate_action_mode"],
        promotion_eligible=promo_ok,
        counts=dict(counts),
        days=tuple(days_out),
        executions=tuple(executions),
        positions=tuple(positions_out),
        cost_summary=cost_map,
        performance=perf,
        assumptions=assumptions,
        sample_origin=sample_origin,
        snapshot_seq=snapshot_seq,
        schema_contract_version=schema_contract_version,
    )


def evaluate_strategy_snapshot(
    snapshot: LeasedSnapshotCursor,
    *,
    config: StrategyConfig,
    regime: RegimeCalendarContract,
    factor_engine: FactorEngine,
    start_date: date,
    decision_end_date: date,
    end_date: date,
    sample_origin: str,
    progress_cb: Callable[[int, str], None] | None = None,
) -> StrategyBacktestResult:
    """从已锁定快照投影加载所需表，构建每日过滤+打分候选榜并运行五段式策略回测。"""

    def _load(
        table: str, cols: Sequence[str], where: str = "", params: tuple[Any, ...] = ()
    ) -> pl.DataFrame:
        df = _read_leased_table(
            snapshot, table, projected_columns=cols, where_sql=where, params=params
        )
        return df if df is not None else create_empty_polars_df(table).select(cols)

    cal = _load(
        "dims/trade_cal",
        ("exchange", "is_open", "trade_date"),
        "exchange = ?",
        ("SSE",),
    )
    all_sessions = _extract_sse_open_sessions(cal)
    if not all_sessions:
        raise ValueError("快照缺少 SSE 交易日历")

    left_idx = max(0, bisect_left(all_sessions, start_date) - 1)
    left_day = all_sessions[left_idx]
    bounded = "trade_date BETWEEN ? AND ?"
    dates = (left_day, end_date)

    # 1. 决定最小化安全投影列
    price_cols = [
        "trade_date",
        "ts_code",
        "bar_state",
        "raw_open",
        "raw_close",
        "raw_amount",
        "hfq_open",
        "hfq_close",
    ]
    if config.risk["atr_stop_mult"] is not None:
        price_cols.append("hfq_atr20")
    if config.risk["ma_exit"] is not None:
        price_cols.append(_MA_COL_MAP[config.risk["ma_exit"]])

    sec_cols: set[str] = {
        "trade_date",
        "ts_code",
        "bar_state",
        "is_research_universe",
        "is_st",
        "is_delisting_period",
        "circ_mv",
        "raw_amount",
        "up_limit",
        "down_limit",
        "sw_l1_code",
        "volatility20",
    }
    u = config.universe
    rk = config.ranking
    if u["exclude_any_fund_risk"]:
        sec_cols.update({"risk_flags", "risk_valid_mask"})
    if u["exclude_any_tech_risk"]:
        sec_cols.update({"tech_risk_flags", "tech_risk_valid_mask"})
    if u["filter_spec"]:
        sec_cols |= extract_filter_fields(u["filter_spec"])
    if u["template_id"]:
        sec_cols |= set(RESONANCE_TEMPLATES[u["template_id"]].required_fields)
    if rk["factor_id"] is None:
        sec_cols.add(rk["fallback_sort_field"])

    # 只保留真实在 daily_cross_section 存在的列（虚拟列稍后合成）
    from stock_a.pro_v2.lake.schemas import LAKE_TABLE_SCHEMAS

    sec_schema_cols = set(LAKE_TABLE_SCHEMAS["daily_cross_section"].names)
    uses_virtual_3d = "evening_3d_composite_score" in sec_cols
    if uses_virtual_3d:
        sec_cols.discard("evening_3d_composite_score")
        sec_cols.update(
            {"score_momentum", "score_safety", "score_fundamental_group_pct"}
        )
    sec_proj = tuple(sorted(sec_cols & sec_schema_cols))

    if progress_cb:
        progress_cb(15, "正在投影加载行情、限价、截面与分红数据")

    prices = _load(
        "price_features_by_sym", tuple(dict.fromkeys(price_cols)), bounded, dates
    )
    limits = _load(
        "limit_daily_status",
        (
            "trade_date",
            "ts_code",
            "limit_regime_status",
            "is_limit_up",
            "is_limit_down",
        ),
        bounded,
        dates,
    )
    section = _load("daily_cross_section", sec_proj, bounded, dates)
    if uses_virtual_3d:
        section = ensure_virtual_evening_3d_column(section)

    div_cols = [
        "ts_code",
        "ex_date",
        "cash_div_tax",
        "stk_div",
        "ann_date",
        "end_date",
        "div_proc",
    ]
    if config.sizing["corporate_action_mode"] == "STRICT_DIVIDEND_LEDGER":
        div_cols.extend(_DIVIDEND_DATES)
    dividends = _load(
        "symbol_details/dividend", tuple(div_cols), "ex_date BETWEEN ? AND ?", dates
    )

    # 2. 可选基准指数与择时数据
    bench_series: dict[date, float] | None = None
    prev_bench_close: float | None = None
    timing_index_closes: dict[date, float] | None = None
    mt = config.risk["market_timing"]
    need_idx_codes: set[str] = set()
    if config.benchmark_index_code:
        need_idx_codes.add(config.benchmark_index_code)
    if mt["mode"] == "INDEX_MA":
        need_idx_codes.add(mt["index_code"])
    if need_idx_codes and snapshot.has_table("dims/index_daily"):
        ma_lookback = mt["ma_window"] if mt["mode"] == "INDEX_MA" else 1
        idx_left = all_sessions[
            max(0, bisect_left(all_sessions, start_date) - ma_lookback - 2)
        ]
        idx_df = _load(
            "dims/index_daily",
            ("trade_date", "ts_code", "close"),
            "trade_date BETWEEN ? AND ?",
            (idx_left, end_date),
        )
        if idx_df.height > 0:
            if config.benchmark_index_code:
                bench_series = {}
                for d, c in (
                    idx_df.filter(pl.col("ts_code") == config.benchmark_index_code)
                    .select("trade_date", "close")
                    .iter_rows()
                ):
                    if d is None or c is None:
                        continue
                    if d < start_date:
                        prev_bench_close = float(c)
                    else:
                        bench_series[d] = float(c)
            if mt["mode"] == "INDEX_MA":
                timing_index_closes = {
                    d: float(c)
                    for d, c in (
                        idx_df.filter(pl.col("ts_code") == mt["index_code"])
                        .select("trade_date", "close")
                        .iter_rows()
                    )
                    if d is not None and c is not None
                }

    thermo_map: dict[date, float] | None = None
    if mt["mode"] == "THERMOMETER" and snapshot.has_table("market_thermometer"):
        t_col = (
            "thermometer_full"
            if config.decision_at == DECISION_AT_NEXT_OPEN_0905
            else "thermometer_eod"
        )
        t_df = _load("market_thermometer", ("trade_date", t_col), bounded, dates)
        thermo_map = {
            d: float(v)
            for d, v in t_df.select("trade_date", t_col).iter_rows()
            if d is not None and v is not None and math.isfinite(v)
        }

    # 3. 构造每日过滤 + 因子打分排序候选表
    if progress_cb:
        progress_cb(28, "正在执行条件排雷过滤与因子打分排序")

    cand_df = section.filter(
        (pl.col("trade_date") >= start_date)
        & (pl.col("trade_date") <= decision_end_date)
        & pl.col("is_research_universe").eq(True)
        & (pl.col("bar_state") == "ACTUAL")
    )
    if u["exclude_st"]:
        cand_df = cand_df.filter(pl.col("is_st").eq(False))
    if u["exclude_delisting_period"]:
        cand_df = cand_df.filter(pl.col("is_delisting_period").eq(False))
    if u["min_circ_mv"] is not None:
        cand_df = cand_df.filter(pl.col("circ_mv") >= float(u["min_circ_mv"]))
    if u["max_circ_mv"] is not None:
        cand_df = cand_df.filter(pl.col("circ_mv") <= float(u["max_circ_mv"]))
    if u["min_amount"] is not None:
        cand_df = cand_df.filter(pl.col("raw_amount") >= float(u["min_amount"]))
    if u["exclude_any_fund_risk"]:
        cand_df = cand_df.filter(
            (
                (
                    pl.col("risk_flags").cast(pl.UInt8)
                    & pl.col("risk_valid_mask").cast(pl.UInt8)
                )
                == 0
            )
        )
    if u["exclude_any_tech_risk"]:
        cand_df = cand_df.filter(
            (
                (
                    pl.col("tech_risk_flags").cast(pl.UInt8)
                    & pl.col("tech_risk_valid_mask").cast(pl.UInt8)
                )
                == 0
            )
        )

    allowed_boards = set(u["boards"])
    if allowed_boards != _VALID_BOARDS and cand_df.height > 0:
        keep_syms = [
            sym
            for sym in cand_df["ts_code"].unique().to_list()
            if _BOARD_GROUP_TO_KEY.get(resolve_board_group(str(sym))) in allowed_boards
        ]
        cand_df = cand_df.filter(pl.col("ts_code").is_in(keep_syms))

    if u["template_id"] and cand_df.height > 0:
        tpl_res = evaluate_resonance_template_with_tri_state(
            cand_df, RESONANCE_TEMPLATES[u["template_id"]], u["template_params"]
        )
        cand_df = cand_df.join(
            tpl_res.triggered_df.select(PANEL_KEYS), on=PANEL_KEYS, how="inner"
        )

    if u["filter_spec"] and cand_df.height > 0:
        verdict = compile_filter_kleene_expr(u["filter_spec"], cand_df.schema)
        cand_df = cand_df.filter(verdict.eq(True))

    # 挂载排序得分列
    if rk["factor_id"] is not None:
        fid = rk["factor_id"]
        spec = factor_engine.registry.order(fid)[-1].spec
        neut = NeutralizeSpec(**rk["neutralize"]) if rk["neutralize"] else None
        panel_res = factor_engine.evaluate_snapshot(
            snapshot,
            fid,
            as_of_date=decision_end_date,
            sample_origin=sample_origin,
            decision_at=config.decision_at,
            params=rk["factor_params"],
            neutralize=neut,
            top_k=None,
            strict_pit=False,
            cache=True,
        )
        score_df = panel_res.panel.select(
            *PANEL_KEYS,
            (pl.col("factor_value").cast(pl.Float64) * float(spec.direction)).alias(
                "_rank_score"
            ),
        )
        cand_df = cand_df.join(score_df, on=PANEL_KEYS, how="inner")
        descending = True
    else:
        col = rk["fallback_sort_field"]
        cand_df = cand_df.with_columns(
            pl.col(col).cast(pl.Float64).alias("_rank_score")
        )
        descending = bool(rk["sort_descending"])

    cand_df = cand_df.filter(pl.col("_rank_score").is_finite())

    ranked_by_date: dict[date, list[_RankedCandidate]] = defaultdict(list)
    if cand_df.height > 0:
        ordered = cand_df.sort(
            ["trade_date", "_rank_score", "ts_code"],
            descending=[False, descending, False],
        )
        for day_key, grp in ordered.partition_by("trade_date", as_dict=True).items():
            d_val: date = day_key[0]  # type: ignore[assignment]
            items: list[_RankedCandidate] = []
            for rank_i, (sym, sc, vol, sw1) in enumerate(
                grp.select(
                    "ts_code", "_rank_score", "volatility20", "sw_l1_code"
                ).iter_rows(),
                start=1,
            ):
                items.append(
                    _RankedCandidate(
                        ts_code=str(sym),
                        score=float(sc),
                        rank=rank_i,
                        volatility20=(
                            float(vol)
                            if vol is not None and math.isfinite(vol)
                            else None
                        ),
                        sw_l1_code=str(sw1) if sw1 else None,
                    )
                )
            ranked_by_date[d_val] = items

    return simulate_strategy(
        config=config,
        regime=regime,
        sessions=all_sessions,
        start_date=start_date,
        decision_end_date=decision_end_date,
        end_date=end_date,
        prices=prices,
        limits=limits,
        section=section,
        dividends=dividends,
        ranked_by_date=ranked_by_date,
        index_closes_timing=timing_index_closes,
        thermometer_values=thermo_map,
        benchmark_series=bench_series,
        prev_benchmark_close=prev_bench_close,
        sample_origin=sample_origin,
        snapshot_seq=snapshot.snapshot_seq,
        schema_contract_version=snapshot.schema_contract_version,
        progress_cb=progress_cb,
    )


__all__ = [
    "StrategyBacktestResult",
    "StrategyConfig",
    "StrategyPositionOutcome",
    "evaluate_strategy_snapshot",
    "simulate_strategy",
    "validate_strategy_config",
]
