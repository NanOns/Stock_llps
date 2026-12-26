"""Phase 4 通用条件事件统计器 SIGNAL_STATS 引擎（V3.2；工作项 32 将在此扩展 PORTFOLIO_SIM）。

严格对齐 PRD §4 F05、TDD §8.1 / §8.3.1、ALG-35 / ALG-36 / ALG-38 与 G5 硬红线：
1. 字段级 `decision_at` 物理白名单与列裁剪（统一委托 `decision_contract` + `signal_templates`）；
2. T0 收盘观察路径（个股 `hfq_close` / 行业 `sector_index_val`），支持任意正整数期限（默认 `1/3/5/10/20/30`）；
3. 严格分离右端删失 `NOT_DUE`、真实观测 `ACTUAL`、停牌估价 `SUSPENDED_ESTIMATED`（`<=20` 会话不跨缺口）、
   超龄停牌 `SUSPENDED_OVER_AGE` 与 `DATA_MISSING`；主口径严仅聚 `ACTUAL`，同步输出含停牌估价敏感性对照；
4. MFE/MAE/MDD_CLOSE 严格遵循 ALG-35（排除 T0 高低、零锚、收盘回撤、缺价路径置空但不抹除合法端点收益）；
   行业净值事件标 `CLOSE_ONLY` 输出 `MFE_CLOSE / MAE_CLOSE / MDD_CLOSE`；
5. 强制双报 **事件平权（event_equal）** 与 **日期平权（date_equal，含 `-4.5%` 基准语义）**；
6. 同板 + 同 `is_st` + 同申万 L2 + `|ln(circ_mv_c / circ_mv_s)| <= 0.30`（取最近邻至多 5 只等权）匹配对照，
   同 L2 `< 3` 只降级 L1，仍 `< 3` 只标 `INSUFFICIENT_MATCH`；T0 冻结且严守 ALG-36 不删成员重归一化；
7. 强制双报 **ITT 全信号分母** 与 **可交易子集分母（`T+1` 开盘 RAW 整数分限价拒买 + 停牌/未知 Fail-Closed 排除）**；
8. 提供 `run_signal_stats_from_snapshot` 只读快照闭环入口，内置单次超时熔断（默认 10s）释放资源。
"""

from __future__ import annotations

import json
import math
import statistics
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from stock_a.pro_v2.api.serializers import sanitize_json_value
from stock_a.pro_v2.compute.decision_contract import (
    DecisionAtViolationError,
    DecisionContractValidation,
    LIMIT_DAILY_STATUS_AUTHORITATIVE_FIELDS,
    LIMIT_EVENTS_EXCLUSIVE_FIELDS,
    VIRTUAL_EVENING_3D_COMPOSITE_FIELD,
    build_snapshot_table_projections,
    validate_decision_at_fields,
    validate_entry_field_sources,
    verify_external_events_pit,
)
from stock_a.pro_v2.compute.limit_commonality_engine import resolve_board_group
from stock_a.pro_v2.compute.signal_templates import (
    RESONANCE_TEMPLATES,
    ResonanceTemplateSpec,
    compile_filter_expr,
    compile_filter_kleene_expr,
    ensure_virtual_evening_3d_column,
    evaluate_resonance_template_events,
    evaluate_resonance_template_with_tri_state,
    extract_filter_fields,
    list_resonance_templates,
)
from stock_a.pro_v2.compute.thresholds import (
    SECTOR_RRG_ALLOWED_LEVELS,
    SECTOR_RRG_DEFAULT_FROM_QUADRANTS,
    SECTOR_RRG_DEFAULT_LEVEL,
    SECTOR_RRG_DEFAULT_TO_QUADRANTS,
    SIGNAL_STATS_DEFAULT_HORIZONS,
    SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
    SIGNAL_STATS_MATCH_LOG_MV_TOL,
    SIGNAL_STATS_MATCH_MAX_CONTROLS,
    SIGNAL_STATS_MATCH_MIN_CONTROLS,
    SIGNAL_STATS_MAX_SUSPENSION_ESTIMATE_AGE,
)
from stock_a.pro_v2.config import get_primary_market_index_code
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EVENING_2110,
    ENTRY_TIMING_T1_OPEN,
    HORIZON_STATE_ACTUAL,
    HORIZON_STATE_DATA_MISSING,
    HORIZON_STATE_NOT_DUE,
    HORIZON_STATE_SUSPENDED_ESTIMATED,
    HORIZON_STATE_SUSPENDED_OVER_AGE,
    LAKE_TABLE_SCHEMAS,
    LEGACY_SCHEMA_CONTRACT_VERSION,
    MATCH_TIER_INSUFFICIENT,
    MATCH_TIER_L1_FALLBACK,
    MATCH_TIER_L2_EXACT,
    MATCH_TIER_NOT_APPLICABLE,
    PIT_WAVE_TAG_UNVERIFIED,
    RRG_QUADRANT_UNKNOWN,
    SIGNAL_EVENT_TYPE_SECTOR_INDEX,
    SIGNAL_EVENT_TYPE_STOCK,
    SIGNAL_STATE_INSUFFICIENT_INPUT,
    SIGNAL_STATE_LEGALLY_EMPTY,
    SIGNAL_STATE_READY,
    SIGNAL_STATE_WARMUP_NOT_READY,
    TRADABILITY_BLOCKED_CLOSE_LIMIT_UP,
    TRADABILITY_BLOCKED_OPEN_LIMIT_UP,
    TRADABILITY_BLOCKED_SUSPENDED,
    TRADABILITY_NOT_APPLICABLE,
    TRADABILITY_NOT_DUE,
    TRADABILITY_TRADABLE,
    TRADABILITY_UNKNOWN_LIMIT_STATUS,
    TRADABILITY_UNKNOWN_MISSING_PRICE,
    VALID_RRG_QUADRANTS,
)

# 正式研究沪深三板允许板别集合（排除北交所与 UNKNOWN）
_RESEARCH_BOARDS: frozenset[str] = frozenset({"MAIN_BOARD", "GEM", "STAR_BOARD"})
_DEFAULT_EVAL_TEMPLATE_EVENTS = evaluate_resonance_template_events
_BarTuple = tuple[
    str, float | None, float | None, float | None, float | None, float | None
]


class SignalStatsTimeoutError(TimeoutError):
    """SIGNAL_STATS 单次执行超出时间预算主动熔断并释放资源时抛出的异常。"""


class _DeadlineGuard:
    """单调时钟超时守卫，超时即中断并释放资源。"""

    def __init__(self, timeout_sec: float | None) -> None:
        if timeout_sec is not None:
            if not math.isfinite(timeout_sec) or timeout_sec <= 0:
                raise ValueError(f"timeout_sec 必须为正有限数，收到 {timeout_sec!r}")
            self._deadline: float | None = time.monotonic() + float(timeout_sec)
            self._timeout_sec: float | None = float(timeout_sec)
        else:
            self._deadline = None
            self._timeout_sec = None

    def check(self, stage: str) -> None:
        if self._deadline is not None and time.monotonic() > self._deadline:
            raise SignalStatsTimeoutError(
                f"SIGNAL_STATS_TIMEOUT: 阶段 {stage} 超过单次预算 {self._timeout_sec:.2f}s，已中止并释放资源"
            )

    def remaining(self) -> float | None:
        if self._deadline is None:
            return None
        rem = self._deadline - time.monotonic()
        if rem <= 0.0:
            raise SignalStatsTimeoutError(
                f"SIGNAL_STATS_TIMEOUT: 超过单次预算 {self._timeout_sec:.2f}s，已中止并释放资源"
            )
        return rem


def _to_cents(value: float | Decimal | None) -> int | None:
    """将正有限价格以 Decimal ROUND_HALF_UP 精确换算为整数分（对齐 limit_commonality_engine）。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    return int((dec * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _finite_pos_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if (math.isfinite(v) and v > 0.0) else None


def _normalize_horizons(horizons: Sequence[int]) -> tuple[int, ...]:
    if not horizons:
        raise ValueError("horizons 不能为空")
    cleaned: list[int] = []
    for h in horizons:
        if isinstance(h, bool) or not isinstance(h, int) or h <= 0:
            raise ValueError(f"horizons 每项必须为正整数，收到 {h!r}")
        cleaned.append(h)
    return tuple(sorted(set(cleaned)))


def _extract_sse_open_sessions(trade_cal_df: pl.DataFrame) -> list[date]:
    """严格提取 exchange == 'SSE' AND is_open == 1 的升序去重官方交易日历。"""
    missing = {"exchange", "trade_date", "is_open"} - set(trade_cal_df.columns)
    if missing:
        raise ValueError(
            f"trade_cal 缺少必要列 {sorted(missing)}（必须包含 exchange 列以防 SSE/SZSE 双日历重复）"
        )
    if trade_cal_df.is_empty():
        return []
    sse = (
        trade_cal_df.filter(
            (
                pl.col("exchange").cast(pl.String).str.strip_chars().str.to_uppercase()
                == "SSE"
            )
            & (pl.col("is_open").cast(pl.Int64) == 1)
            & pl.col("trade_date").is_not_null()
        )
        .select(pl.col("trade_date").cast(pl.Date))
        .unique()
        .sort("trade_date")
    )
    return sse["trade_date"].to_list()


def _assert_unique_keys(
    df: pl.DataFrame, keys: Sequence[str], table_label: str
) -> None:
    """拒绝含重复业务主键的脏输入，杜绝静默覆盖或双计。"""
    if df.is_empty():
        return
    dup_cnt = df.height - df.select(list(keys)).unique().height
    if dup_cnt > 0:
        raise ValueError(
            f"{table_label} 存在 {dup_cnt} 行重复业务主键 {tuple(keys)}，拒绝在脏数据上统计"
        )


def _resolve_effective_as_of(
    sessions: Sequence[date],
    as_of_date: date | None,
    candidate_max_dates: Sequence[date],
) -> date | None:
    if as_of_date is not None:
        cands = [d for d in sessions if d <= as_of_date]
        if not cands:
            raise ValueError(
                f"as_of_date={as_of_date.isoformat()} 早于官方日历最早交易日"
            )
        return cands[-1]
    if not candidate_max_dates:
        return None
    max_d = max(candidate_max_dates)
    cands = [d for d in sessions if d <= max_d]
    if not cands:
        raise ValueError("数据最大日期早于官方日历最早交易日")
    return cands[-1]


# =============================================================================
# 1. 路径计算、可交易性判定、同态匹配对照与双平权聚合核心
# =============================================================================


@dataclass(frozen=True)
class _EndpointOutcome:
    state: str
    ret_obs: float | None
    ret_incl_est: float | None
    quote_age: int | None


@dataclass(frozen=True)
class _StockPathResult:
    outcomes: dict[int, _EndpointOutcome]
    mfe: dict[int, float | None]
    mae: dict[int, float | None]
    mdd_close: dict[int, float | None]


def _evaluate_stock_endpoint_ret(
    *,
    sessions: Sequence[date],
    t0_idx: int,
    due_idx: int,
    as_of_idx: int,
    sym_bars: Mapping[date, _BarTuple],
    t0_close: float | None,
    max_suspension_age: int,
) -> _EndpointOutcome:
    """单只股票单期限的端点收益与五态判定（严格分离 ACTUAL 与 <=20 日停牌估价）。"""
    if due_idx > as_of_idx or due_idx >= len(sessions):
        return _EndpointOutcome(HORIZON_STATE_NOT_DUE, None, None, None)
    if t0_close is None or t0_close <= 0.0:
        return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)

    due_bar = sym_bars.get(sessions[due_idx])
    if due_bar is None:
        return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)

    b_state, h_close, *_ = due_bar
    if b_state == "ACTUAL":
        if h_close is not None and h_close > 0.0:
            r = float(h_close / t0_close - 1.0)
            return _EndpointOutcome(HORIZON_STATE_ACTUAL, r, r, None)
        return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)

    if b_state == "SUSPENDED":
        for back in range(1, max_suspension_age + 1):
            bi = due_idx - back
            if bi < t0_idx:
                return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)
            b_bar = sym_bars.get(sessions[bi])
            if b_bar is None:
                return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)
            st, cl, *_ = b_bar
            if st == "SUSPENDED":
                continue
            if st == "ACTUAL" and cl is not None and cl > 0.0:
                est_r = float(cl / t0_close - 1.0)
                return _EndpointOutcome(
                    HORIZON_STATE_SUSPENDED_ESTIMATED, None, est_r, back
                )
            return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)
        return _EndpointOutcome(HORIZON_STATE_SUSPENDED_OVER_AGE, None, None, None)

    return _EndpointOutcome(HORIZON_STATE_DATA_MISSING, None, None, None)


def _evaluate_stock_forward_path(
    *,
    sessions: Sequence[date],
    t0_idx: int,
    as_of_idx: int,
    horizons: Sequence[int],
    sym_bars: Mapping[date, _BarTuple],
    max_suspension_age: int,
) -> _StockPathResult:
    """计算单只信号股 T0 收盘基准多期限端点收益及完整 MFE / MAE / MDD_CLOSE（严格 ALG-35）。"""
    t0_bar = sym_bars.get(sessions[t0_idx])
    t0_close = (
        t0_bar[1]
        if (
            t0_bar is not None
            and t0_bar[0] == "ACTUAL"
            and t0_bar[1] is not None
            and t0_bar[1] > 0.0
        )
        else None
    )

    outcomes: dict[int, _EndpointOutcome] = {}
    mfe_map: dict[int, float | None] = {}
    mae_map: dict[int, float | None] = {}
    mdd_map: dict[int, float | None] = {}

    horizon_set = set(horizons)
    max_reachable = min(max(horizons), max(0, as_of_idx - t0_idx))

    for h in horizons:
        if t0_idx + h > as_of_idx or t0_idx + h >= len(sessions):
            outcomes[h] = _EndpointOutcome(HORIZON_STATE_NOT_DUE, None, None, None)
            mfe_map[h] = None
            mae_map[h] = None
            mdd_map[h] = None

    mfe_complete = t0_close is not None
    mae_complete = t0_close is not None
    mdd_complete = t0_close is not None
    mfe_obs_count = 0
    mae_obs_count = 0
    mdd_obs_count = 0
    mfe_acc = 0.0
    mae_acc = 0.0
    running_peak = t0_close if t0_close is not None else 0.0
    mdd_acc = 0.0

    for age in range(1, max_reachable + 1):
        obs_idx = t0_idx + age
        bar = sym_bars.get(sessions[obs_idx])
        if bar is None:
            mfe_complete = False
            mae_complete = False
            mdd_complete = False
        else:
            b_state, h_close, h_high, h_low, _ro, _rc = bar
            if b_state == "ACTUAL":
                if t0_close is not None and h_high is not None and h_high > 0.0:
                    mfe_obs_count += 1
                    hi_ret = float(h_high / t0_close - 1.0)
                    if hi_ret > mfe_acc:
                        mfe_acc = hi_ret
                else:
                    mfe_complete = False

                if t0_close is not None and h_low is not None and h_low > 0.0:
                    mae_obs_count += 1
                    lo_ret = float(h_low / t0_close - 1.0)
                    if lo_ret < mae_acc:
                        mae_acc = lo_ret
                else:
                    mae_complete = False

                if t0_close is not None and h_close is not None and h_close > 0.0:
                    mdd_obs_count += 1
                    if h_close > running_peak:
                        running_peak = h_close
                    dd_cur = float(h_close / running_peak - 1.0)
                    if dd_cur < mdd_acc:
                        mdd_acc = dd_cur
                else:
                    mdd_complete = False
            elif b_state != "SUSPENDED":
                mfe_complete = False
                mae_complete = False
                mdd_complete = False

        if age in horizon_set:
            outcomes[age] = _evaluate_stock_endpoint_ret(
                sessions=sessions,
                t0_idx=t0_idx,
                due_idx=obs_idx,
                as_of_idx=as_of_idx,
                sym_bars=sym_bars,
                t0_close=t0_close,
                max_suspension_age=max_suspension_age,
            )
            mfe_map[age] = mfe_acc if (mfe_complete and mfe_obs_count > 0) else None
            mae_map[age] = mae_acc if (mae_complete and mae_obs_count > 0) else None
            mdd_map[age] = mdd_acc if (mdd_complete and mdd_obs_count > 0) else None

    return _StockPathResult(
        outcomes=outcomes, mfe=mfe_map, mae=mae_map, mdd_close=mdd_map
    )


def _evaluate_tradability(
    *,
    ts_code: str,
    sessions: Sequence[date],
    t0_idx: int,
    as_of_idx: int,
    entry_offset: int,
    entry_point: str,
    sym_bars: Mapping[date, _BarTuple],
    up_limit_map: Mapping[tuple[date, str], float | None],
    limit_status_map: Mapping[tuple[date, str], tuple[str | None, bool | None]],
) -> str:
    """评估单事件在首个可交易入口点（默认 T+1 开盘）的可交易性（严格 Fail-Closed + 整数分限价）。"""
    entry_idx = t0_idx + entry_offset
    if entry_idx > as_of_idx or entry_idx >= len(sessions):
        return TRADABILITY_NOT_DUE

    entry_date = sessions[entry_idx]
    bar = sym_bars.get(entry_date)
    if bar is None:
        return TRADABILITY_UNKNOWN_MISSING_PRICE

    b_state, _hc, _hh, _hl, raw_open, raw_close = bar
    if b_state == "SUSPENDED":
        return TRADABILITY_BLOCKED_SUSPENDED
    if b_state != "ACTUAL":
        return TRADABILITY_UNKNOWN_MISSING_PRICE

    entry_px = raw_open if entry_point == "OPEN" else raw_close
    px_cents = _to_cents(entry_px)
    if px_cents is None:
        return TRADABILITY_UNKNOWN_MISSING_PRICE

    lim_info = limit_status_map.get((entry_date, ts_code))
    if lim_info is None:
        return TRADABILITY_UNKNOWN_LIMIT_STATUS

    lim_regime, is_lu_close = lim_info
    if lim_regime in ("NO_LIMIT_REGIME", "NO_LIMIT"):
        return TRADABILITY_TRADABLE
    if lim_regime == "SUSPENDED":
        return TRADABILITY_BLOCKED_SUSPENDED
    if lim_regime != "ASSESSABLE":
        return TRADABILITY_UNKNOWN_LIMIT_STATUS

    up_cents = _to_cents(up_limit_map.get((entry_date, ts_code)))
    if entry_point == "OPEN":
        if up_cents is None:
            return TRADABILITY_UNKNOWN_LIMIT_STATUS
        return (
            TRADABILITY_BLOCKED_OPEN_LIMIT_UP
            if px_cents >= up_cents
            else TRADABILITY_TRADABLE
        )

    if is_lu_close is True:
        return TRADABILITY_BLOCKED_CLOSE_LIMIT_UP
    if up_cents is not None:
        if px_cents >= up_cents:
            return TRADABILITY_BLOCKED_CLOSE_LIMIT_UP
        return (
            TRADABILITY_TRADABLE
            if is_lu_close is False
            else TRADABILITY_UNKNOWN_LIMIT_STATUS
        )
    return (
        TRADABILITY_TRADABLE
        if is_lu_close is False
        else TRADABILITY_UNKNOWN_LIMIT_STATUS
    )


def _quantile_linear(sorted_vals: Sequence[float], q: float) -> float | None:
    n = len(sorted_vals)
    if n == 0:
        return None
    if n == 1:
        return float(sorted_vals[0])
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(sorted_vals[lo])
    return float(sorted_vals[lo] + (pos - lo) * (sorted_vals[hi] - sorted_vals[lo]))


def _mean_or_none(vals: Sequence[float]) -> float | None:
    return float(sum(vals) / len(vals)) if vals else None


def _date_equal_mean(date_groups: Mapping[date, list[float]]) -> float | None:
    """按决策日先求当日等权均值，再对有效决策日等权平均（-4.5% 基准语义）。"""
    daily_means = [sum(vs) / len(vs) for _d, vs in sorted(date_groups.items()) if vs]
    return float(sum(daily_means) / len(daily_means)) if daily_means else None


def _date_equal_win_rate(date_groups: Mapping[date, list[float]]) -> float | None:
    daily_wr = [
        sum(1 for x in vs if x > 0.0) / len(vs)
        for _d, vs in sorted(date_groups.items())
        if vs
    ]
    return float(sum(daily_wr) / len(daily_wr)) if daily_wr else None


def _aggregate_horizon_cohort(
    records: Sequence[Mapping[str, Any]],
    horizons: Sequence[int],
    *,
    path_price_basis: str,
) -> dict[str, Any]:
    """对给定事件集合汇总全部期限的事件平权、日期平权与分母守恒统计。"""
    total_events = len(records)
    unique_signal_dates = sorted({r["trade_date"] for r in records})
    mfe_key = "mean_mfe_close" if path_price_basis == "CLOSE_ONLY" else "mean_mfe"
    mae_key = "mean_mae_close" if path_price_basis == "CLOSE_ONLY" else "mean_mae"

    by_horizon: dict[str, Any] = {}
    for h in horizons:
        matured_due = not_due = cnt_actual = cnt_susp_est = cnt_susp_over = 0
        cnt_missing = cnt_matched_t0 = cnt_all_path_complete = 0
        abs_obs: list[float] = []
        abs_obs_d: dict[date, list[float]] = {}
        abs_est: list[float] = []
        abs_est_d: dict[date, list[float]] = {}
        mfe_v: list[float] = []
        mfe_d: dict[date, list[float]] = {}
        mae_v: list[float] = []
        mae_d: dict[date, list[float]] = {}
        mdd_v: list[float] = []
        mdd_d: dict[date, list[float]] = {}
        p_obs_a: list[float] = []
        p_obs_b: list[float] = []
        p_obs_e: list[float] = []
        p_obs_a_d: dict[date, list[float]] = {}
        p_obs_b_d: dict[date, list[float]] = {}
        p_obs_e_d: dict[date, list[float]] = {}
        p_est_a: list[float] = []
        p_est_b: list[float] = []
        p_est_e: list[float] = []
        p_est_a_d: dict[date, list[float]] = {}
        p_est_b_d: dict[date, list[float]] = {}
        p_est_e_d: dict[date, list[float]] = {}

        for rec in records:
            td: date = rec["trade_date"]
            if rec.get("has_benchmark_match") is True:
                cnt_matched_t0 += 1
            hd = rec["horizons"][h]
            st = hd["state"]
            if st == HORIZON_STATE_NOT_DUE:
                not_due += 1
                continue
            matured_due += 1
            if st == HORIZON_STATE_ACTUAL:
                cnt_actual += 1
            elif st == HORIZON_STATE_SUSPENDED_ESTIMATED:
                cnt_susp_est += 1
            elif st == HORIZON_STATE_SUSPENDED_OVER_AGE:
                cnt_susp_over += 1
            else:
                cnt_missing += 1

            r_obs = hd["ret_obs"]
            if r_obs is not None:
                abs_obs.append(r_obs)
                abs_obs_d.setdefault(td, []).append(r_obs)
            r_est = hd["ret_incl_est"]
            if r_est is not None:
                abs_est.append(r_est)
                abs_est_d.setdefault(td, []).append(r_est)
            if hd["mfe"] is not None:
                mfe_v.append(hd["mfe"])
                mfe_d.setdefault(td, []).append(hd["mfe"])
            if hd["mae"] is not None:
                mae_v.append(hd["mae"])
                mae_d.setdefault(td, []).append(hd["mae"])
            if hd["mdd_close"] is not None:
                mdd_v.append(hd["mdd_close"])
                mdd_d.setdefault(td, []).append(hd["mdd_close"])
            if (
                hd["mfe"] is not None
                and hd["mae"] is not None
                and hd["mdd_close"] is not None
            ):
                cnt_all_path_complete += 1
            if r_obs is not None and hd["bench_ret_obs"] is not None:
                b_o = hd["bench_ret_obs"]
                e_o = float(r_obs - b_o)
                p_obs_a.append(r_obs)
                p_obs_b.append(b_o)
                p_obs_e.append(e_o)
                p_obs_a_d.setdefault(td, []).append(r_obs)
                p_obs_b_d.setdefault(td, []).append(b_o)
                p_obs_e_d.setdefault(td, []).append(e_o)
            if r_est is not None and hd["bench_ret_incl_est"] is not None:
                b_e = hd["bench_ret_incl_est"]
                e_e = float(r_est - b_e)
                p_est_a.append(r_est)
                p_est_b.append(b_e)
                p_est_e.append(e_e)
                p_est_a_d.setdefault(td, []).append(r_est)
                p_est_b_d.setdefault(td, []).append(b_e)
                p_est_e_d.setdefault(td, []).append(e_e)

        assert matured_due + not_due == total_events
        assert cnt_actual + cnt_susp_est + cnt_susp_over + cnt_missing == matured_due

        sorted_obs = sorted(abs_obs)
        daily_obs_means = [
            sum(vs) / len(vs) for _d, vs in sorted(abs_obs_d.items()) if vs
        ]

        by_horizon[str(h)] = {
            "horizon_sessions": h,
            "path_price_basis": path_price_basis,
            "counts": {
                "total_events": total_events,
                "matured_due_events": matured_due,
                "right_censored_not_due_events": not_due,
                "actual_observed_events": cnt_actual,
                "suspended_estimated_events": cnt_susp_est,
                "suspended_over_age_events": cnt_susp_over,
                "data_missing_events": cnt_missing,
                "path_complete_events": cnt_all_path_complete,
                "mfe_valid_events": len(mfe_v),
                "mae_valid_events": len(mae_v),
                "mdd_close_valid_events": len(mdd_v),
                "mfe_valid_dates": len(mfe_d),
                "mae_valid_dates": len(mae_d),
                "mdd_close_valid_dates": len(mdd_d),
                "matched_control_t0_events": cnt_matched_t0,
                "paired_excess_obs_events": len(p_obs_e),
                "paired_excess_incl_est_events": len(p_est_e),
                "total_signal_dates": len(unique_signal_dates),
                "valid_obs_dates": len(abs_obs_d),
                "paired_excess_obs_dates": len(p_obs_e_d),
                "valid_incl_est_dates": len(abs_est_d),
                "paired_excess_incl_est_dates": len(p_est_e_d),
            },
            "event_equal": {
                "mean_ret": _mean_or_none(abs_obs),
                "median_ret": (
                    float(statistics.median(sorted_obs)) if sorted_obs else None
                ),
                "p25_ret": _quantile_linear(sorted_obs, 0.25),
                "p75_ret": _quantile_linear(sorted_obs, 0.75),
                "win_rate": (
                    float(sum(1 for x in abs_obs if x > 0.0) / len(abs_obs))
                    if abs_obs
                    else None
                ),
                mfe_key: _mean_or_none(mfe_v),
                mae_key: _mean_or_none(mae_v),
                "mean_mdd_close": _mean_or_none(mdd_v),
                "paired_mean_abs_ret": _mean_or_none(p_obs_a),
                "paired_mean_bench_ret": _mean_or_none(p_obs_b),
                "paired_mean_excess_ret": _mean_or_none(p_obs_e),
                "paired_excess_win_rate": (
                    float(sum(1 for x in p_obs_e if x > 0.0) / len(p_obs_e))
                    if p_obs_e
                    else None
                ),
            },
            "date_equal": {
                "mean_ret": _date_equal_mean(abs_obs_d),
                "median_daily_ret": (
                    float(statistics.median(daily_obs_means))
                    if daily_obs_means
                    else None
                ),
                "win_rate": _date_equal_win_rate(abs_obs_d),
                "positive_date_rate": (
                    float(
                        sum(1 for x in daily_obs_means if x > 0.0)
                        / len(daily_obs_means)
                    )
                    if daily_obs_means
                    else None
                ),
                mfe_key: _date_equal_mean(mfe_d),
                mae_key: _date_equal_mean(mae_d),
                "mean_mdd_close": _date_equal_mean(mdd_d),
                "paired_mean_abs_ret": _date_equal_mean(p_obs_a_d),
                "paired_mean_bench_ret": _date_equal_mean(p_obs_b_d),
                "paired_mean_excess_ret": _date_equal_mean(p_obs_e_d),
                "paired_excess_win_rate": _date_equal_win_rate(p_obs_e_d),
            },
            "including_suspended_estimate": {
                "event_equal": {
                    "valid_events": len(abs_est),
                    "mean_ret": _mean_or_none(abs_est),
                    "win_rate": (
                        float(sum(1 for x in abs_est if x > 0.0) / len(abs_est))
                        if abs_est
                        else None
                    ),
                    "paired_valid_events": len(p_est_e),
                    "paired_mean_abs_ret": _mean_or_none(p_est_a),
                    "paired_mean_bench_ret": _mean_or_none(p_est_b),
                    "paired_mean_excess_ret": _mean_or_none(p_est_e),
                },
                "date_equal": {
                    "valid_dates": len(abs_est_d),
                    "mean_ret": _date_equal_mean(abs_est_d),
                    "win_rate": _date_equal_win_rate(abs_est_d),
                    "paired_valid_dates": len(p_est_e_d),
                    "paired_mean_abs_ret": _date_equal_mean(p_est_a_d),
                    "paired_mean_bench_ret": _date_equal_mean(p_est_b_d),
                    "paired_mean_excess_ret": _date_equal_mean(p_est_e_d),
                },
            },
        }

    return {
        "total_events": total_events,
        "total_signal_dates": len(unique_signal_dates),
        "by_horizon": by_horizon,
    }


def _select_matched_controls_for_date(
    *,
    signal_codes: Sequence[str],
    day_rows: Mapping[str, dict[str, Any]],
    match_log_mv_tol: float,
    min_controls: int,
    max_controls: int,
) -> dict[str, dict[str, Any]]:
    """为单个决策日 T0 冻结同板/同 is_st/同申万 L2->L1/流通市值容差匹配对照。"""
    sig_set = set(signal_codes)
    l2_buckets: dict[tuple[str, bool, str], list[tuple[str, float]]] = {}
    l1_buckets: dict[tuple[str, bool, str], list[tuple[str, float]]] = {}

    for code, row in day_rows.items():
        if (
            code in sig_set
            or row["is_research_universe"] is not True
            or row["bar_state"] != "ACTUAL"
            or row["t0_hfq_close"] is None
            or row["circ_mv"] is None
            or row["is_st"] is None
            or row["board_group"] not in _RESEARCH_BOARDS
        ):
            continue
        bg, is_st, mv = row["board_group"], row["is_st"], row["circ_mv"]
        if row["sw_l2_code"]:
            l2_buckets.setdefault((bg, is_st, row["sw_l2_code"]), []).append((code, mv))
        if row["sw_l1_code"]:
            l1_buckets.setdefault((bg, is_st, row["sw_l1_code"]), []).append((code, mv))

    results: dict[str, dict[str, Any]] = {}
    for code in signal_codes:
        srow = day_rows.get(code)
        if srow is None:
            results[code] = {
                "match_tier": MATCH_TIER_INSUFFICIENT,
                "control_codes": (),
                "fallback_reason": "SIGNAL_ROW_MISSING",
                "l2_candidate_count": 0,
                "l1_candidate_count": 0,
            }
            continue

        bg, is_st, s_mv = srow["board_group"], srow["is_st"], srow["circ_mv"]
        sw2, sw1 = srow["sw_l2_code"], srow["sw_l1_code"]
        if bg not in _RESEARCH_BOARDS or is_st is None or s_mv is None:
            results[code] = {
                "match_tier": MATCH_TIER_INSUFFICIENT,
                "control_codes": (),
                "fallback_reason": "SIGNAL_ATTR_MISSING",
                "l2_candidate_count": 0,
                "l1_candidate_count": 0,
            }
            continue

        l2_cands: list[tuple[float, str]] = []
        if sw2:
            for c_code, c_mv in l2_buckets.get((bg, is_st, sw2), ()):
                dist = abs(math.log(c_mv / s_mv))
                if dist <= match_log_mv_tol:
                    l2_cands.append((dist, c_code))
        l2_cands.sort(key=lambda x: (x[0], x[1]))

        if len(l2_cands) >= min_controls:
            results[code] = {
                "match_tier": MATCH_TIER_L2_EXACT,
                "control_codes": tuple(c for _d, c in l2_cands[:max_controls]),
                "fallback_reason": None,
                "l2_candidate_count": len(l2_cands),
                "l1_candidate_count": None,
            }
            continue

        l1_cands: list[tuple[float, str]] = []
        if sw1:
            for c_code, c_mv in l1_buckets.get((bg, is_st, sw1), ()):
                dist = abs(math.log(c_mv / s_mv))
                if dist <= match_log_mv_tol:
                    l1_cands.append((dist, c_code))
        l1_cands.sort(key=lambda x: (x[0], x[1]))

        if len(l1_cands) >= min_controls:
            results[code] = {
                "match_tier": MATCH_TIER_L1_FALLBACK,
                "control_codes": tuple(c for _d, c in l1_cands[:max_controls]),
                "fallback_reason": "L2_BELOW_MIN_CONTROLS",
                "l2_candidate_count": len(l2_cands),
                "l1_candidate_count": len(l1_cands),
            }
            continue

        reason = (
            "SW_INDUSTRY_MISSING" if (not sw2 and not sw1) else "L1_BELOW_MIN_CONTROLS"
        )
        results[code] = {
            "match_tier": MATCH_TIER_INSUFFICIENT,
            "control_codes": (),
            "fallback_reason": reason,
            "l2_candidate_count": len(l2_cands),
            "l1_candidate_count": len(l1_cands),
        }

    return results


# =============================================================================
# 2. 个股通用条件事件统计器主入口 compute_stock_signal_stats
# =============================================================================


def _resolve_empty_signal_state(
    candidate_count: int,
    unknown_count: int,
    unknown_reasons: Mapping[str, int],
) -> tuple[str, str]:
    """零触发时诚实区分合法零事件、预热未就绪与输入不足，绝不把未知混为 LEGALLY_EMPTY。"""
    if unknown_count <= 0:
        reason = "NO_CANDIDATES" if candidate_count == 0 else "ALL_CANDIDATES_REJECTED"
        return SIGNAL_STATE_LEGALLY_EMPTY, reason
    if (
        unknown_reasons.get("RRG_WARMUP_NOT_READY", 0) > 0
        or unknown_reasons.get("VALUATION_WARMUP_NOT_READY", 0) > 0
    ):
        return SIGNAL_STATE_WARMUP_NOT_READY, "WARMUP_NOT_READY"
    return SIGNAL_STATE_INSUFFICIENT_INPUT, "INSUFFICIENT_INPUT"


def _build_signal_evaluation_dict(
    *,
    candidate_count: int,
    triggered_count: int,
    rejected_count: int,
    unknown_count: int,
    unknown_reasons: Mapping[str, int] | None = None,
    empty_reason: str | None = None,
) -> dict[str, Any]:
    evaluable_count = triggered_count + rejected_count
    assert candidate_count == evaluable_count + unknown_count
    return {
        "candidate_count": candidate_count,
        "evaluable_count": evaluable_count,
        "triggered_count": triggered_count,
        "rejected_count": rejected_count,
        "unknown_count": unknown_count,
        "unknown_reasons": dict(unknown_reasons or {}),
        "empty_reason": empty_reason,
    }


def _validate_stock_signal_contract(
    *,
    template_id: str | None,
    template_params: Mapping[str, Any] | None,
    filter_spec: Mapping[str, Any] | None,
    custom_predicate: Callable[[pl.DataFrame], pl.Series | pl.Expr] | None,
    events_df: pl.DataFrame | None,
    declared_fields: Sequence[str] | None,
    decision_at: str | None,
    entry_timing: str,
    require_research_universe: bool,
    strict_pit: bool = False,
) -> tuple[str, ResonanceTemplateSpec | None, DecisionContractValidation]:
    """统一校验个股信号来源互斥性与字段级 decision_at 物理白名单。"""
    source_modes = [
        name
        for name, val in (
            ("template_id", template_id),
            ("filter_spec", filter_spec),
            ("custom_predicate", custom_predicate),
            ("events_df", events_df),
        )
        if val is not None
    ]
    if len(source_modes) != 1:
        raise ValueError(
            f"必须且仅能指定一种信号来源（template_id / filter_spec / custom_predicate / events_df），当前：{source_modes}"
        )
    source_mode = source_modes[0]
    template_spec: ResonanceTemplateSpec | None = None
    min_req: str | None = None
    fields: set[str] = set()

    if source_mode == "template_id":
        tid = str(template_id or "").strip().upper()
        if tid not in RESONANCE_TEMPLATES:
            raise ValueError(
                f"未知现代共振基准模板 {template_id!r}，允许值：{sorted(RESONANCE_TEMPLATES)}"
            )
        template_spec = RESONANCE_TEMPLATES[tid]
        min_req = template_spec.locked_decision_at
        eff_dec = decision_at or template_spec.locked_decision_at
        fields = set(template_spec.required_fields)
        if template_params and "exclude_st" in template_params:
            ex_st = template_params["exclude_st"]
            if not isinstance(ex_st, bool):
                raise ValueError(
                    f"模板 {template_spec.template_id} 参数 exclude_st 必须为 bool，收到 {ex_st!r}"
                )
            if ex_st:
                fields.add("is_st")
    elif source_mode == "filter_spec":
        if not decision_at:
            raise DecisionAtViolationError(
                "使用通用筛选表达式 filter_spec 时必须显式声明 decision_at",
                code="DECISION_AT_REQUIRED",
                decision_at="",
            )
        eff_dec = decision_at
        assert filter_spec is not None
        fields = extract_filter_fields(filter_spec)
        if require_research_universe:
            fields |= {"is_research_universe", "bar_state"}
    else:  # custom_predicate / events_df
        if not decision_at:
            raise DecisionAtViolationError(
                f"使用 {source_mode} 时必须显式声明 decision_at",
                code="DECISION_AT_REQUIRED",
                decision_at="",
            )
        if not declared_fields:
            raise DecisionAtViolationError(
                f"使用 {source_mode} 时必须显式声明 declared_fields 以便执行字段级白名单校验",
                code="DECLARED_FIELDS_REQUIRED",
                decision_at=str(decision_at),
            )
        eff_dec = decision_at
        fields = set(declared_fields)
        if source_mode == "custom_predicate" and require_research_universe:
            fields |= {"is_research_universe", "bar_state"}

    contract = validate_decision_at_fields(
        eff_dec,
        fields,
        entry_timing=entry_timing,
        min_required_decision_at=min_req,
    )
    if source_mode in ("template_id", "filter_spec", "custom_predicate"):
        validate_entry_field_sources(
            SIGNAL_EVENT_TYPE_STOCK, contract.validated_fields, contract.decision_at
        )
    if source_mode == "custom_predicate":
        if strict_pit:
            raise DecisionAtViolationError(
                "严格 PIT 路径拒绝不受控的任意 Python 回调 custom_predicate（闭包可能捕获未来信息），请改用声明式 filter_spec / template_id",
                code="STRICT_PIT_REJECTS_UNCONTROLLED_CALLBACK",
                decision_at=contract.decision_at,
            )
        contract = contract.with_pit_override(
            PIT_WAVE_TAG_UNVERIFIED,
            "UNCONTROLLED_PYTHON_CALLBACK",
        )
    return source_mode, template_spec, contract


def compute_stock_signal_stats(
    *,
    trade_cal_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    price_features_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame | None = None,
    limit_daily_status_df: pl.DataFrame | None = None,
    limit_events_df: pl.DataFrame | None = None,
    template_id: str | None = None,
    template_params: Mapping[str, Any] | None = None,
    filter_spec: Mapping[str, Any] | None = None,
    custom_predicate: Callable[[pl.DataFrame], pl.Series | pl.Expr] | None = None,
    events_df: pl.DataFrame | None = None,
    declared_fields: Sequence[str] | None = None,
    decision_at: str | None = None,
    entry_timing: str = ENTRY_TIMING_T1_OPEN,
    strict_pit: bool = False,
    horizons: Sequence[int] = SIGNAL_STATS_DEFAULT_HORIZONS,
    start_date: date | None = None,
    end_date: date | None = None,
    as_of_date: date | None = None,
    require_research_universe: bool = True,
    match_log_mv_tol: float = SIGNAL_STATS_MATCH_LOG_MV_TOL,
    match_min_controls: int = SIGNAL_STATS_MATCH_MIN_CONTROLS,
    match_max_controls: int = SIGNAL_STATS_MATCH_MAX_CONTROLS,
    max_suspension_estimate_age: int = SIGNAL_STATS_MAX_SUSPENSION_ESTIMATE_AGE,
    include_event_details: bool = True,
    timeout_sec: float | None = SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
) -> dict[str, Any]:
    """个股通用条件事件统计器 SIGNAL_STATS（T0 路径 + 双平权 + 同态匹配对照 + ITT/可交易双分母）。"""
    guard = _DeadlineGuard(timeout_sec)
    eff_horizons = _normalize_horizons(horizons)
    if not math.isfinite(match_log_mv_tol) or match_log_mv_tol < 0.0:
        raise ValueError(
            f"match_log_mv_tol 必须为非负有限数，收到 {match_log_mv_tol!r}"
        )
    if match_min_controls <= 0 or match_max_controls < match_min_controls:
        raise ValueError(
            f"对照数量边界非法：min={match_min_controls}, max={match_max_controls}"
        )
    if max_suspension_estimate_age < 0:
        raise ValueError(
            f"max_suspension_estimate_age 不得为负，收到 {max_suspension_estimate_age!r}"
        )

    source_mode, template_spec, contract = _validate_stock_signal_contract(
        template_id=template_id,
        template_params=template_params,
        filter_spec=filter_spec,
        custom_predicate=custom_predicate,
        events_df=events_df,
        declared_fields=declared_fields,
        decision_at=decision_at,
        entry_timing=entry_timing,
        require_research_universe=require_research_universe,
        strict_pit=strict_pit,
    )
    guard.check("decision_contract_validated")

    sessions = _extract_sse_open_sessions(trade_cal_df)
    if not sessions:
        raise ValueError("trade_cal 中无有效 SSE 交易日")
    sess_idx = {d: i for i, d in enumerate(sessions)}

    cand_max_dates: list[date] = []
    for df_tmp in (price_features_df, cross_section_df):
        if not df_tmp.is_empty() and "trade_date" in df_tmp.columns:
            md = df_tmp["trade_date"].cast(pl.Date).max()
            if isinstance(md, date):
                cand_max_dates.append(md)
    eff_as_of = _resolve_effective_as_of(sessions, as_of_date, cand_max_dates)

    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError(
            f"事件筛选窗口非法：start_date({start_date.isoformat()}) > end_date({end_date.isoformat()})"
        )
    if eff_as_of is None:
        empty_agg = _aggregate_horizon_cohort(
            [], eff_horizons, path_price_basis="INTRADAY_HL_AND_CLOSE"
        )
        return sanitize_json_value(
            {
                "mode": "SIGNAL_STATS",
                "event_type": SIGNAL_EVENT_TYPE_STOCK,
                "state": SIGNAL_STATE_LEGALLY_EMPTY,
                "source_mode": source_mode,
                "template": template_spec.to_metadata() if template_spec else None,
                "decision_contract": contract.to_metadata(),
                "window": {
                    "start_date": start_date.isoformat() if start_date else None,
                    "end_date": end_date.isoformat() if end_date else None,
                    "requested_as_of_date": None,
                    "effective_as_of_date": None,
                    "horizons": list(eff_horizons),
                },
                "signal_evaluation": _build_signal_evaluation_dict(
                    candidate_count=0,
                    triggered_count=0,
                    rejected_count=0,
                    unknown_count=0,
                    empty_reason="NO_CANDIDATES",
                ),
                "denominators": {
                    "raw_event_count": 0,
                    "duplicate_event_count": 0,
                    "filtered_late_events": 0,
                    "filtered_unverified_evidence_events": 0,
                    "filtered_non_research_events": 0,
                    "itt_total_events": 0,
                    "tradable_events": 0,
                    "blocked_open_limit_up_events": 0,
                    "blocked_close_limit_up_events": 0,
                    "blocked_suspended_events": 0,
                    "unknown_limit_status_events": 0,
                    "unknown_missing_price_events": 0,
                    "not_due_entry_events": 0,
                    "match_tier_counts": {
                        MATCH_TIER_L2_EXACT: 0,
                        MATCH_TIER_L1_FALLBACK: 0,
                        MATCH_TIER_INSUFFICIENT: 0,
                    },
                },
                "itt": empty_agg,
                "tradable_subset": empty_agg,
                "events": [] if include_event_details else None,
            }
        )
    if end_date is not None and end_date > eff_as_of:
        raise ValueError(
            f"事件筛选结束日 end_date({end_date.isoformat()}) 不得晚于观察截止日 as_of_date({eff_as_of.isoformat()})"
        )

    as_of_idx = sess_idx[eff_as_of]
    eff_end = end_date if end_date is not None else eff_as_of

    # 物理裁切一切 > eff_as_of 的未来行，彻底杜绝未来函数泄漏
    cs_cut = cross_section_df.with_columns(
        [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
    ).filter(pl.col("trade_date") <= eff_as_of)
    pf_cut = price_features_df.with_columns(
        [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
    ).filter(pl.col("trade_date") <= eff_as_of)

    lds_cut: pl.DataFrame | None = None
    if limit_daily_status_df is not None and not limit_daily_status_df.is_empty():
        lds_cut = limit_daily_status_df.with_columns(
            [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
        ).filter(pl.col("trade_date") <= eff_as_of)
        _assert_unique_keys(lds_cut, ("trade_date", "ts_code"), "limit_daily_status")

    le_cut: pl.DataFrame | None = None
    if limit_events_df is not None and not limit_events_df.is_empty():
        le_cut = limit_events_df.with_columns(
            [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
        ).filter(pl.col("trade_date") <= eff_as_of)
        _assert_unique_keys(le_cut, ("trade_date", "ts_code"), "limit_events")

    _assert_unique_keys(cs_cut, ("trade_date", "ts_code"), "daily_cross_section")
    _assert_unique_keys(pf_cut, ("trade_date", "ts_code"), "price_features_by_sym")
    guard.check("inputs_truncated_and_validated")

    # 在物理列裁剪后的白名单子集上提取事件，并完整保留三态与时点证据统计
    filtered_non_research_events = 0
    filtered_late_events = 0
    filtered_unverified_evidence_events = 0
    cand_cnt = 0
    rej_cnt = 0
    unk_cnt = 0
    unk_reasons: dict[str, int] = {}

    if source_mode == "events_df":
        assert events_df is not None
        if not {"trade_date", "ts_code"}.issubset(events_df.columns):
            raise ValueError("events_df 必须包含 trade_date 与 ts_code 列")
        ev_w = events_df.with_columns(
            [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
        ).filter(pl.col("trade_date").is_not_null() & pl.col("ts_code").is_not_null())
        if start_date is not None:
            ev_w = ev_w.filter(pl.col("trade_date") >= start_date)
        ev_w = ev_w.filter(pl.col("trade_date") <= eff_end)
        bad_d = [d for d in ev_w["trade_date"].unique().to_list() if d not in sess_idx]
        if bad_d:
            raise ValueError(
                f"events_df 包含非 SSE 官方交易日：{[d.isoformat() for d in sorted(bad_d)[:5]]}"
            )
        raw_event_count = ev_w.height
        dedup_df = ev_w.unique(subset=["trade_date", "ts_code"], keep="first").sort(
            ["trade_date", "ts_code"]
        )
        duplicate_event_count = raw_event_count - dedup_df.height

        (
            verified_df,
            filtered_late_events,
            filtered_unverified_evidence_events,
            contract,
        ) = verify_external_events_pit(
            dedup_df,
            key_col="ts_code",
            decision_at=contract.decision_at,
            sessions=sessions,
            contract=contract,
            strict_pit=strict_pit,
        )
        if require_research_universe and not verified_df.is_empty():
            if not {"is_research_universe", "bar_state"}.issubset(cs_cut.columns):
                raise ValueError(
                    "require_research_universe=True 时 daily_cross_section 必须包含 is_research_universe 与 bar_state 列"
                )
            valid_ru_keys = cs_cut.filter(
                pl.col("is_research_universe")
                .cast(pl.Boolean)
                .eq(True)
                .fill_null(False)
                & (pl.col("bar_state").cast(pl.String) == "ACTUAL").fill_null(False)
            ).select(["trade_date", "ts_code"])
            triggered_df = verified_df.join(
                valid_ru_keys, on=["trade_date", "ts_code"], how="semi"
            ).sort(["trade_date", "ts_code"])
            filtered_non_research_events = verified_df.height - triggered_df.height
        else:
            triggered_df = verified_df

        cand_cnt = dedup_df.height
        unk_cnt = filtered_unverified_evidence_events
        rej_cnt = filtered_late_events + filtered_non_research_events
        if filtered_unverified_evidence_events > 0:
            unk_reasons["EXTERNAL_EVENT_EVIDENCE_MISSING"] = (
                filtered_unverified_evidence_events
            )
    else:
        win_cs = cs_cut.filter(
            pl.col("trade_date").is_in(sessions) & (pl.col("trade_date") <= eff_end)
        )
        if start_date is not None:
            win_cs = win_cs.filter(pl.col("trade_date") >= start_date)

        extra_pf_cols = [
            c
            for c in contract.validated_fields
            if c not in win_cs.columns
            and c != VIRTUAL_EVENING_3D_COMPOSITE_FIELD
            and c in pf_cut.columns
        ]
        if extra_pf_cols and not win_cs.is_empty():
            win_cs = win_cs.join(
                pf_cut.select(["trade_date", "ts_code", *extra_pf_cols]),
                on=["trade_date", "ts_code"],
                how="left",
            )

        # 接通完整日限价状态（唯一以 limit_daily_status 为准，缺失行保留 NULL 未知）
        need_lds_cols = sorted(
            c
            for c in contract.validated_fields
            if c in LIMIT_DAILY_STATUS_AUTHORITATIVE_FIELDS and c not in win_cs.columns
        )
        if need_lds_cols:
            if lds_cut is not None:
                missing_lds = [c for c in need_lds_cols if c not in lds_cut.columns]
                if missing_lds:
                    raise ValueError(
                        f"limit_daily_status 缺少信号所需列：{missing_lds}"
                    )
                if not win_cs.is_empty():
                    win_cs = win_cs.join(
                        lds_cut.select(["trade_date", "ts_code", *need_lds_cols]),
                        on=["trade_date", "ts_code"],
                        how="left",
                    )
                else:
                    lds_pl_schema = pl.from_arrow(
                        LAKE_TABLE_SCHEMAS["limit_daily_status"].empty_table()
                    ).schema
                    win_cs = win_cs.with_columns(
                        [
                            pl.lit(None, dtype=lds_pl_schema[c]).alias(c)
                            for c in need_lds_cols
                        ]
                    )
            elif limit_daily_status_df is not None:
                lds_pl_schema = pl.from_arrow(
                    LAKE_TABLE_SCHEMAS["limit_daily_status"].empty_table()
                ).schema
                win_cs = win_cs.with_columns(
                    [
                        pl.lit(None, dtype=lds_pl_schema[c]).alias(c)
                        for c in need_lds_cols
                    ]
                )
            else:
                raise ValueError(
                    f"信号请求了限价状态字段 {need_lds_cols}，但未提供 limit_daily_status_df"
                )

        # 接通稀疏事件专属字段（limit_events，缺失行保留 NULL 稀疏未知，绝不覆盖 limit_daily_status）
        need_le_cols = sorted(
            c
            for c in contract.validated_fields
            if c in LIMIT_EVENTS_EXCLUSIVE_FIELDS and c not in win_cs.columns
        )
        if need_le_cols:
            if le_cut is not None:
                missing_le = [c for c in need_le_cols if c not in le_cut.columns]
                if missing_le:
                    raise ValueError(f"limit_events 缺少信号所需列：{missing_le}")
                if not win_cs.is_empty():
                    win_cs = win_cs.join(
                        le_cut.select(["trade_date", "ts_code", *need_le_cols]),
                        on=["trade_date", "ts_code"],
                        how="left",
                    )
                else:
                    le_pl_schema = pl.from_arrow(
                        LAKE_TABLE_SCHEMAS["limit_events"].empty_table()
                    ).schema
                    win_cs = win_cs.with_columns(
                        [
                            pl.lit(None, dtype=le_pl_schema[c]).alias(c)
                            for c in need_le_cols
                        ]
                    )
            else:
                le_pl_schema = pl.from_arrow(
                    LAKE_TABLE_SCHEMAS["limit_events"].empty_table()
                ).schema
                win_cs = win_cs.with_columns(
                    [pl.lit(None, dtype=le_pl_schema[c]).alias(c) for c in need_le_cols]
                )

        if contract.uses_virtual_evening_3d:
            win_cs = ensure_virtual_evening_3d_column(win_cs)

        keep_cols = sorted({"trade_date", "ts_code"} | set(contract.validated_fields))
        missing_c = [c for c in keep_cols if c not in win_cs.columns]
        if missing_c:
            raise ValueError(f"信号提取缺少必要列 {missing_c}")
        pruned_cs = win_cs.select(keep_cols)

        if source_mode == "template_id":
            assert template_spec is not None
            if evaluate_resonance_template_events is _DEFAULT_EVAL_TEMPLATE_EVENTS:
                tpl_res = evaluate_resonance_template_with_tri_state(
                    pruned_cs, template_spec, template_params
                )
                triggered_df = tpl_res.triggered_df
                cand_cnt = tpl_res.candidate_count
                rej_cnt = tpl_res.rejected_count
                unk_cnt = tpl_res.unknown_count
                unk_reasons = dict(tpl_res.unknown_reasons)
            else:
                triggered_df = evaluate_resonance_template_events(
                    pruned_cs, template_spec, template_params
                )
                cand_cnt = pruned_cs.filter(
                    pl.col("is_research_universe")
                    .cast(pl.Boolean)
                    .eq(True)
                    .fill_null(False)
                    & (pl.col("bar_state").cast(pl.String) == "ACTUAL").fill_null(False)
                ).height
                rej_cnt = max(0, cand_cnt - triggered_df.height)
                unk_cnt = 0
                unk_reasons = {}
        elif source_mode == "filter_spec":
            assert filter_spec is not None
            if require_research_universe:
                base_ok = pl.col("is_research_universe").cast(pl.Boolean).eq(
                    True
                ).fill_null(False) & (
                    pl.col("bar_state").cast(pl.String) == "ACTUAL"
                ).fill_null(False)
                cand_df = pruned_cs.filter(base_ok)
            else:
                cand_df = pruned_cs
            cand_cnt = cand_df.height
            if cand_cnt == 0:
                triggered_df = pl.DataFrame(
                    schema={"trade_date": pl.Date, "ts_code": pl.String}
                )
            else:
                tri_expr = compile_filter_kleene_expr(filter_spec, cand_df.schema)
                eval_df = cand_df.with_columns(tri_expr.alias("_tri"))
                triggered_df = (
                    eval_df.filter(pl.col("_tri").eq(True).fill_null(False))
                    .select(["trade_date", "ts_code"])
                    .unique()
                    .sort(["trade_date", "ts_code"])
                )
                rej_cnt = eval_df.filter(
                    pl.col("_tri").eq(False).fill_null(False)
                ).height
                unk_df = eval_df.filter(pl.col("_tri").is_null())
                unk_cnt = unk_df.height
                if unk_cnt > 0:
                    filter_flds = extract_filter_fields(filter_spec)
                    if (
                        "sw_l2_rrg_quadrant" in filter_flds
                        and "sw_l2_rrg_quadrant" in unk_df.columns
                    ):
                        q_u = unk_df.filter(
                            pl.col("sw_l2_rrg_quadrant").is_null()
                            | (
                                pl.col("sw_l2_rrg_quadrant").cast(pl.String)
                                == RRG_QUADRANT_UNKNOWN
                            )
                        ).height
                        if q_u > 0:
                            unk_reasons["RRG_WARMUP_NOT_READY"] = q_u
                        if unk_cnt - q_u > 0:
                            unk_reasons["INPUT_MISSING_OR_UNKNOWN"] = unk_cnt - q_u
                    elif filter_flds & {"pe_ttm_pct5y", "pb_pct5y"}:
                        unk_reasons["VALUATION_WARMUP_NOT_READY"] = unk_cnt
                    else:
                        unk_reasons["INPUT_MISSING_OR_UNKNOWN"] = unk_cnt
        else:  # custom_predicate：按决策日逐日物理切分，严禁跨日读取 T+1
            assert custom_predicate is not None
            trig_parts: list[pl.DataFrame] = []
            unique_days = (
                pruned_cs["trade_date"].unique().sort().to_list()
                if not pruned_cs.is_empty()
                else []
            )
            for td in unique_days:
                day_df = pruned_cs.filter(pl.col("trade_date") == td)
                mask_out = custom_predicate(day_df)
                if isinstance(mask_out, pl.Expr):
                    day_eval = day_df.with_columns(
                        mask_out.cast(pl.Boolean).alias("_tri")
                    )
                elif isinstance(mask_out, pl.Series):
                    if mask_out.len() != day_df.height:
                        raise ValueError(
                            f"custom_predicate 返回长度 {mask_out.len()} 与当日行数 {day_df.height} 不一致"
                        )
                    day_eval = day_df.with_columns(
                        mask_out.cast(pl.Boolean).alias("_tri")
                    )
                else:
                    raise TypeError(
                        f"custom_predicate 必须返回 pl.Expr 或 pl.Series，收到 {type(mask_out)!r}"
                    )
                if require_research_universe:
                    day_eval = day_eval.filter(
                        pl.col("is_research_universe")
                        .cast(pl.Boolean)
                        .eq(True)
                        .fill_null(False)
                        & (pl.col("bar_state").cast(pl.String) == "ACTUAL").fill_null(
                            False
                        )
                    )
                cand_cnt += day_eval.height
                day_trig = day_eval.filter(
                    pl.col("_tri").eq(True).fill_null(False)
                ).select(["trade_date", "ts_code"])
                rej_cnt += day_eval.filter(
                    pl.col("_tri").eq(False).fill_null(False)
                ).height
                unk_cnt += day_eval.filter(pl.col("_tri").is_null()).height
                if not day_trig.is_empty():
                    trig_parts.append(day_trig)
            if unk_cnt > 0:
                unk_reasons["INPUT_MISSING_OR_UNKNOWN"] = unk_cnt
            triggered_df = (
                pl.concat(trig_parts, how="vertical")
                .unique()
                .sort(["trade_date", "ts_code"])
                if trig_parts
                else pl.DataFrame(schema={"trade_date": pl.Date, "ts_code": pl.String})
            )
        raw_event_count = triggered_df.height
        duplicate_event_count = 0

    guard.check("events_extracted")

    window_meta = {
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": eff_end.isoformat(),
        "requested_as_of_date": as_of_date.isoformat() if as_of_date else None,
        "effective_as_of_date": eff_as_of.isoformat(),
        "horizons": list(eff_horizons),
    }

    if triggered_df.is_empty():
        empty_state, empty_reason = _resolve_empty_signal_state(
            cand_cnt, unk_cnt, unk_reasons
        )
        empty_agg = _aggregate_horizon_cohort(
            [], eff_horizons, path_price_basis="INTRADAY_HL_AND_CLOSE"
        )
        return sanitize_json_value(
            {
                "mode": "SIGNAL_STATS",
                "event_type": SIGNAL_EVENT_TYPE_STOCK,
                "state": empty_state,
                "source_mode": source_mode,
                "template": template_spec.to_metadata() if template_spec else None,
                "decision_contract": contract.to_metadata(),
                "window": window_meta,
                "signal_evaluation": _build_signal_evaluation_dict(
                    candidate_count=cand_cnt,
                    triggered_count=0,
                    rejected_count=rej_cnt,
                    unknown_count=unk_cnt,
                    unknown_reasons=unk_reasons,
                    empty_reason=empty_reason,
                ),
                "denominators": {
                    "raw_event_count": raw_event_count,
                    "duplicate_event_count": duplicate_event_count,
                    "filtered_late_events": filtered_late_events,
                    "filtered_unverified_evidence_events": filtered_unverified_evidence_events,
                    "filtered_non_research_events": filtered_non_research_events,
                    "itt_total_events": 0,
                    "tradable_events": 0,
                    "blocked_open_limit_up_events": 0,
                    "blocked_close_limit_up_events": 0,
                    "blocked_suspended_events": 0,
                    "unknown_limit_status_events": 0,
                    "unknown_missing_price_events": 0,
                    "not_due_entry_events": 0,
                    "match_tier_counts": {
                        MATCH_TIER_L2_EXACT: 0,
                        MATCH_TIER_L1_FALLBACK: 0,
                        MATCH_TIER_INSUFFICIENT: 0,
                    },
                },
                "itt": empty_agg,
                "tradable_subset": empty_agg,
                "events": [] if include_event_details else None,
            }
        )

    # 映射 stock_basic.market 以复用权威 resolve_board_group
    market_by_sym: dict[str, str | None] = {}
    if (
        stock_basic_df is not None
        and not stock_basic_df.is_empty()
        and {"ts_code", "market"}.issubset(stock_basic_df.columns)
    ):
        for scode, smkt in (
            stock_basic_df.select(
                [pl.col("ts_code").cast(pl.String), pl.col("market").cast(pl.String)]
            )
            .unique(subset=["ts_code"], keep="last")
            .iter_rows()
        ):
            if scode is not None:
                market_by_sym[str(scode)] = str(smkt) if smkt is not None else None

    signal_dates = triggered_df["trade_date"].unique().sort().to_list()
    signals_by_date: dict[date, list[str]] = {}
    for td, sym in triggered_df.iter_rows():
        signals_by_date.setdefault(td, []).append(str(sym))

    # T0 日价格与横截面用于冻结同态匹配对照
    t0_pf_close: dict[tuple[date, str], float | None] = {}
    for td, sym, bst, hc in (
        pf_cut.filter(pl.col("trade_date").is_in(signal_dates))
        .select(
            [
                "trade_date",
                "ts_code",
                pl.col("bar_state").cast(pl.String),
                pl.col("hfq_close").cast(pl.Float64),
            ]
        )
        .iter_rows()
    ):
        if bst == "ACTUAL":
            t0_pf_close[(td, str(sym))] = _finite_pos_float(hc)

    cs_match_cols = (
        "trade_date",
        "ts_code",
        "is_research_universe",
        "bar_state",
        "is_bj",
        "is_st",
        "sw_l1_code",
        "sw_l2_code",
        "circ_mv",
    )
    missing_mc = [c for c in cs_match_cols if c not in cs_cut.columns]
    if missing_mc:
        raise ValueError(f"daily_cross_section 缺少同态匹配对照必要列：{missing_mc}")

    day_rows_map: dict[date, dict[str, dict[str, Any]]] = {}
    for td, sym, is_ru, bst, is_bj, is_st, sw1, sw2, cmv in (
        cs_cut.filter(pl.col("trade_date").is_in(signal_dates))
        .select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("is_research_universe").cast(pl.Boolean),
                pl.col("bar_state").cast(pl.String),
                pl.col("is_bj").cast(pl.Boolean),
                pl.col("is_st").cast(pl.Boolean),
                pl.col("sw_l1_code").cast(pl.String),
                pl.col("sw_l2_code").cast(pl.String),
                pl.col("circ_mv").cast(pl.Float64),
            ]
        )
        .iter_rows()
    ):
        sym_s = str(sym)
        day_rows_map.setdefault(td, {})[sym_s] = {
            "is_research_universe": is_ru,
            "bar_state": str(bst) if bst is not None else None,
            "is_st": is_st,
            "board_group": resolve_board_group(
                sym_s,
                market=market_by_sym.get(sym_s),
                is_bj=bool(is_bj) if is_bj is not None else None,
            ),
            "sw_l1_code": (
                str(sw1).strip() if sw1 is not None and str(sw1).strip() else None
            ),
            "sw_l2_code": (
                str(sw2).strip() if sw2 is not None and str(sw2).strip() else None
            ),
            "circ_mv": _finite_pos_float(cmv),
            "t0_hfq_close": t0_pf_close.get((td, sym_s)),
        }

    match_by_event: dict[tuple[date, str], dict[str, Any]] = {}
    needed_symbols: set[str] = set()
    match_tier_counts = {
        MATCH_TIER_L2_EXACT: 0,
        MATCH_TIER_L1_FALLBACK: 0,
        MATCH_TIER_INSUFFICIENT: 0,
    }
    for td in signal_dates:
        guard.check("control_matching")
        s_codes = signals_by_date[td]
        day_matches = _select_matched_controls_for_date(
            signal_codes=s_codes,
            day_rows=day_rows_map.get(td, {}),
            match_log_mv_tol=match_log_mv_tol,
            min_controls=match_min_controls,
            max_controls=match_max_controls,
        )
        for sc in s_codes:
            m_info = day_matches[sc]
            match_by_event[(td, sc)] = m_info
            match_tier_counts[m_info["match_tier"]] += 1
            needed_symbols.add(sc)
            needed_symbols.update(m_info["control_codes"])

    # 仅抽取信号股 + 冻结对照股所需窗口的价量与限价数据
    min_sig_date = signal_dates[0]
    max_sig_idx = sess_idx[signal_dates[-1]]
    max_need_date = sessions[
        min(
            as_of_idx,
            max(
                max_sig_idx + max(eff_horizons),
                max_sig_idx + contract.entry_session_offset,
            ),
        )
    ]

    pf_by_sym: dict[str, dict[date, _BarTuple]] = {}
    for sym, td, bst, hc, hh, hl, ro, rc in (
        pf_cut.filter(
            pl.col("ts_code").is_in(sorted(needed_symbols))
            & (pl.col("trade_date") >= min_sig_date)
            & (pl.col("trade_date") <= max_need_date)
        )
        .select(
            [
                "ts_code",
                "trade_date",
                pl.col("bar_state").cast(pl.String),
                pl.col("hfq_close").cast(pl.Float64),
                pl.col("hfq_high").cast(pl.Float64),
                pl.col("hfq_low").cast(pl.Float64),
                pl.col("raw_open").cast(pl.Float64),
                pl.col("raw_close").cast(pl.Float64),
            ]
        )
        .iter_rows()
    ):
        pf_by_sym.setdefault(str(sym), {})[td] = (
            str(bst) if bst is not None else "DATA_MISSING",
            _finite_pos_float(hc),
            _finite_pos_float(hh),
            _finite_pos_float(hl),
            _finite_pos_float(ro),
            _finite_pos_float(rc),
        )

    entry_dates_needed: set[date] = set()
    signal_syms_all: set[str] = set()
    for td, sym in triggered_df.iter_rows():
        signal_syms_all.add(str(sym))
        ei = sess_idx[td] + contract.entry_session_offset
        if ei <= as_of_idx and ei < len(sessions):
            entry_dates_needed.add(sessions[ei])

    up_limit_map: dict[tuple[date, str], float | None] = {}
    limit_status_map: dict[tuple[date, str], tuple[str | None, bool | None]] = {}
    if entry_dates_needed:
        ed_list = sorted(entry_dates_needed)
        sig_sym_list = sorted(signal_syms_all)
        if "up_limit" in cs_cut.columns:
            for td, sym, ul in (
                cs_cut.filter(
                    pl.col("trade_date").is_in(ed_list)
                    & pl.col("ts_code").is_in(sig_sym_list)
                )
                .select(["trade_date", "ts_code", pl.col("up_limit").cast(pl.Float64)])
                .iter_rows()
            ):
                up_limit_map[(td, str(sym))] = _finite_pos_float(ul)
        if lds_cut is not None and not lds_cut.is_empty():
            for td, sym, reg, lu in (
                lds_cut.filter(
                    pl.col("trade_date").is_in(ed_list)
                    & pl.col("ts_code").is_in(sig_sym_list)
                )
                .select(
                    [
                        "trade_date",
                        "ts_code",
                        pl.col("limit_regime_status").cast(pl.String),
                        pl.col("is_limit_up").cast(pl.Boolean),
                    ]
                )
                .iter_rows()
            ):
                limit_status_map[(td, str(sym))] = (
                    str(reg) if reg is not None else None,
                    lu if isinstance(lu, bool) else None,
                )

    guard.check("price_and_limit_indexed")

    ctrl_ep_cache: dict[tuple[str, int, int], _EndpointOutcome] = {}

    def _get_ctrl_ep(c_sym: str, t0_i: int, h_val: int) -> _EndpointOutcome:
        key = (c_sym, t0_i, h_val)
        cached = ctrl_ep_cache.get(key)
        if cached is not None:
            return cached
        c_bars = pf_by_sym.get(c_sym, {})
        c_t0 = c_bars.get(sessions[t0_i])
        c_t0_cl = (
            c_t0[1]
            if (c_t0 is not None and c_t0[0] == "ACTUAL" and c_t0[1] is not None)
            else None
        )
        ep = _evaluate_stock_endpoint_ret(
            sessions=sessions,
            t0_idx=t0_i,
            due_idx=t0_i + h_val,
            as_of_idx=as_of_idx,
            sym_bars=c_bars,
            t0_close=c_t0_cl,
            max_suspension_age=max_suspension_estimate_age,
        )
        ctrl_ep_cache[key] = ep
        return ep

    itt_records: list[dict[str, Any]] = []
    tradable_records: list[dict[str, Any]] = []
    tradability_counts: dict[str, int] = {
        TRADABILITY_TRADABLE: 0,
        TRADABILITY_BLOCKED_OPEN_LIMIT_UP: 0,
        TRADABILITY_BLOCKED_CLOSE_LIMIT_UP: 0,
        TRADABILITY_BLOCKED_SUSPENDED: 0,
        TRADABILITY_UNKNOWN_LIMIT_STATUS: 0,
        TRADABILITY_UNKNOWN_MISSING_PRICE: 0,
        TRADABILITY_NOT_DUE: 0,
    }

    for idx_ev, (td, sym_raw) in enumerate(triggered_df.iter_rows()):
        if (idx_ev & 127) == 0:
            guard.check("evaluating_event_paths")
        sym = str(sym_raw)
        t0_i = sess_idx[td]
        s_bars = pf_by_sym.get(sym, {})
        path_res = _evaluate_stock_forward_path(
            sessions=sessions,
            t0_idx=t0_i,
            as_of_idx=as_of_idx,
            horizons=eff_horizons,
            sym_bars=s_bars,
            max_suspension_age=max_suspension_estimate_age,
        )
        trad_st = _evaluate_tradability(
            ts_code=sym,
            sessions=sessions,
            t0_idx=t0_i,
            as_of_idx=as_of_idx,
            entry_offset=contract.entry_session_offset,
            entry_point=contract.entry_price_point,
            sym_bars=s_bars,
            up_limit_map=up_limit_map,
            limit_status_map=limit_status_map,
        )
        tradability_counts[trad_st] += 1

        m_info = match_by_event[(td, sym)]
        ctrl_codes: tuple[str, ...] = m_info["control_codes"]
        has_match = len(ctrl_codes) >= match_min_controls

        h_payload: dict[int, dict[str, Any]] = {}
        for h in eff_horizons:
            ep = path_res.outcomes[h]
            bench_obs = bench_est = None
            bench_obs_complete = bench_est_complete = False
            bench_missing_cnt = 0

            if has_match and ep.state != HORIZON_STATE_NOT_DUE:
                c_obs_rets: list[float] = []
                c_est_rets: list[float] = []
                all_obs = all_est = True
                for c_sym in ctrl_codes:
                    cep = _get_ctrl_ep(c_sym, t0_i, h)
                    if cep.ret_obs is not None:
                        c_obs_rets.append(cep.ret_obs)
                    else:
                        all_obs = False
                    if cep.ret_incl_est is not None:
                        c_est_rets.append(cep.ret_incl_est)
                    else:
                        all_est = False
                        bench_missing_cnt += 1
                # ALG-36 严禁删成员重归一化
                if all_obs and len(c_obs_rets) == len(ctrl_codes):
                    bench_obs = float(sum(c_obs_rets) / len(c_obs_rets))
                    bench_obs_complete = True
                if all_est and len(c_est_rets) == len(ctrl_codes):
                    bench_est = float(sum(c_est_rets) / len(c_est_rets))
                    bench_est_complete = True

            h_payload[h] = {
                "state": ep.state,
                "ret_obs": ep.ret_obs,
                "ret_incl_est": ep.ret_incl_est,
                "quote_age": ep.quote_age,
                "mfe": path_res.mfe[h],
                "mae": path_res.mae[h],
                "mdd_close": path_res.mdd_close[h],
                "bench_ret_obs": bench_obs,
                "bench_ret_incl_est": bench_est,
                "bench_obs_complete": bench_obs_complete,
                "bench_est_complete": bench_est_complete,
                "bench_missing_member_count": bench_missing_cnt,
                "excess_ret_obs": (
                    float(ep.ret_obs - bench_obs)
                    if (ep.ret_obs is not None and bench_obs is not None)
                    else None
                ),
                "excess_ret_incl_est": (
                    float(ep.ret_incl_est - bench_est)
                    if (ep.ret_incl_est is not None and bench_est is not None)
                    else None
                ),
            }

        rec = {
            "trade_date": td,
            "ts_code": sym,
            "tradability_status": trad_st,
            "match_tier": m_info["match_tier"],
            "control_codes": list(ctrl_codes),
            "control_count": len(ctrl_codes),
            "fallback_reason": m_info["fallback_reason"],
            "has_benchmark_match": has_match,
            "horizons": h_payload,
        }
        itt_records.append(rec)
        if trad_st == TRADABILITY_TRADABLE:
            tradable_records.append(rec)

    guard.check("aggregating_cohorts")
    itt_agg = _aggregate_horizon_cohort(
        itt_records, eff_horizons, path_price_basis="INTRADAY_HL_AND_CLOSE"
    )
    tradable_agg = _aggregate_horizon_cohort(
        tradable_records, eff_horizons, path_price_basis="INTRADAY_HL_AND_CLOSE"
    )
    assert sum(tradability_counts.values()) == len(itt_records)
    assert sum(match_tier_counts.values()) == len(itt_records)

    events_out = (
        [
            {
                "trade_date": r["trade_date"].isoformat(),
                "ts_code": r["ts_code"],
                "tradability_status": r["tradability_status"],
                "match_tier": r["match_tier"],
                "control_codes": r["control_codes"],
                "control_count": r["control_count"],
                "fallback_reason": r["fallback_reason"],
                "horizons": {str(hk): hv for hk, hv in r["horizons"].items()},
            }
            for r in itt_records
        ]
        if include_event_details
        else None
    )

    return sanitize_json_value(
        {
            "mode": "SIGNAL_STATS",
            "event_type": SIGNAL_EVENT_TYPE_STOCK,
            "state": SIGNAL_STATE_READY,
            "source_mode": source_mode,
            "template": template_spec.to_metadata() if template_spec else None,
            "decision_contract": contract.to_metadata(),
            "window": window_meta,
            "signal_evaluation": _build_signal_evaluation_dict(
                candidate_count=cand_cnt,
                triggered_count=len(itt_records),
                rejected_count=rej_cnt,
                unknown_count=unk_cnt,
                unknown_reasons=unk_reasons,
                empty_reason=None,
            ),
            "matching_policy": {
                "log_circ_mv_tolerance": match_log_mv_tol,
                "min_controls": match_min_controls,
                "max_controls": match_max_controls,
                "frozen_at_t0": True,
                "no_missing_reweight": True,
                "match_dimensions": [
                    "board_group",
                    "is_st",
                    "sw_l2_code -> sw_l1_code",
                    "circ_mv_log_tol",
                ],
            },
            "denominators": {
                "raw_event_count": raw_event_count,
                "duplicate_event_count": duplicate_event_count,
                "filtered_late_events": filtered_late_events,
                "filtered_unverified_evidence_events": filtered_unverified_evidence_events,
                "filtered_non_research_events": filtered_non_research_events,
                "itt_total_events": len(itt_records),
                "tradable_events": tradability_counts[TRADABILITY_TRADABLE],
                "blocked_open_limit_up_events": tradability_counts[
                    TRADABILITY_BLOCKED_OPEN_LIMIT_UP
                ],
                "blocked_close_limit_up_events": tradability_counts[
                    TRADABILITY_BLOCKED_CLOSE_LIMIT_UP
                ],
                "blocked_suspended_events": tradability_counts[
                    TRADABILITY_BLOCKED_SUSPENDED
                ],
                "unknown_limit_status_events": tradability_counts[
                    TRADABILITY_UNKNOWN_LIMIT_STATUS
                ],
                "unknown_missing_price_events": tradability_counts[
                    TRADABILITY_UNKNOWN_MISSING_PRICE
                ],
                "not_due_entry_events": tradability_counts[TRADABILITY_NOT_DUE],
                "match_tier_counts": match_tier_counts,
            },
            "itt": itt_agg,
            "tradable_subset": tradable_agg,
            "events": events_out,
        }
    )


# =============================================================================
# 3. 行业净值事件统计器 compute_sector_signal_stats（承接 SECTOR_FOLLOWUP）
# =============================================================================


def _validate_sector_signal_contract(
    *,
    sector_level: str,
    from_quadrants: Sequence[str] | None,
    to_quadrants: Sequence[str] | None,
    filter_spec: Mapping[str, Any] | None,
    sector_events_df: pl.DataFrame | None,
    declared_fields: Sequence[str] | None,
    decision_at: str,
    entry_timing: str,
) -> tuple[str, str, tuple[str, ...], tuple[str, ...], DecisionContractValidation]:
    lvl = str(sector_level or "").strip().upper()
    if lvl not in SECTOR_RRG_ALLOWED_LEVELS:
        raise ValueError(
            f"行业净值事件仅支持 {SECTOR_RRG_ALLOWED_LEVELS}（L3 行业 RRG 与净值列恒置 NULL），收到 sector_level={sector_level!r}"
        )
    if filter_spec is not None and sector_events_df is not None:
        raise ValueError("filter_spec 与 sector_events_df 不可同时指定")

    eff_from_q: tuple[str, ...] = ()
    eff_to_q: tuple[str, ...] = ()
    if filter_spec is not None:
        sec_mode = "sector_filter_spec"
        fields = extract_filter_fields(filter_spec) | {
            "sector_level",
            "sector_code",
            "sector_index_val",
        }
    elif sector_events_df is not None:
        sec_mode = "sector_events_df"
        if not declared_fields:
            raise DecisionAtViolationError(
                "使用 sector_events_df 时必须显式声明上游消费字段 declared_fields",
                code="DECLARED_FIELDS_REQUIRED",
                decision_at=str(decision_at),
            )
        fields = set(declared_fields) | {"sector_index_val"}
    else:
        sec_mode = "rrg_quadrant_transition"
        eff_from_q = tuple(
            str(q).strip().upper()
            for q in (
                from_quadrants
                if from_quadrants is not None
                else SECTOR_RRG_DEFAULT_FROM_QUADRANTS
            )
        )
        eff_to_q = tuple(
            str(q).strip().upper()
            for q in (
                to_quadrants
                if to_quadrants is not None
                else SECTOR_RRG_DEFAULT_TO_QUADRANTS
            )
        )
        if not eff_from_q or not eff_to_q:
            raise ValueError("from_quadrants 与 to_quadrants 不可为空")
        for q in (*eff_from_q, *eff_to_q):
            if q not in VALID_RRG_QUADRANTS or q == RRG_QUADRANT_UNKNOWN:
                raise ValueError(
                    f"RRG 象限切换拒绝非法或 UNKNOWN 象限：{q!r}（排除第 74 日首亮与 UNKNOWN 恢复误报）"
                )
        fields = {
            "sector_level",
            "sector_code",
            "sector_index_val",
            "rrg_quadrant",
            "rrg_prev_quadrant",
        }

    contract = validate_decision_at_fields(
        decision_at, fields, entry_timing=entry_timing
    )
    if sec_mode != "sector_events_df":
        validate_entry_field_sources(
            SIGNAL_EVENT_TYPE_SECTOR_INDEX,
            contract.validated_fields,
            contract.decision_at,
        )
    return lvl, sec_mode, eff_from_q, eff_to_q, contract


def compute_sector_signal_stats(
    *,
    trade_cal_df: pl.DataFrame,
    sector_daily_metrics_df: pl.DataFrame,
    index_daily_df: pl.DataFrame | None = None,
    benchmark_index_code: str | None = None,
    sector_level: str = SECTOR_RRG_DEFAULT_LEVEL,
    from_quadrants: Sequence[str] | None = None,
    to_quadrants: Sequence[str] | None = None,
    filter_spec: Mapping[str, Any] | None = None,
    sector_events_df: pl.DataFrame | None = None,
    declared_fields: Sequence[str] | None = None,
    decision_at: str = DECISION_AT_EVENING_2110,
    entry_timing: str = ENTRY_TIMING_T1_OPEN,
    strict_pit: bool = False,
    horizons: Sequence[int] = SIGNAL_STATS_DEFAULT_HORIZONS,
    start_date: date | None = None,
    end_date: date | None = None,
    as_of_date: date | None = None,
    include_event_details: bool = True,
    timeout_sec: float | None = SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
) -> dict[str, Any]:
    """行业净值事件统计器（标的取 sector_daily_metrics.sector_index_val，仅 L1/L2，严守 CLOSE_ONLY 与 decision_at）。"""
    guard = _DeadlineGuard(timeout_sec)
    eff_horizons = _normalize_horizons(horizons)
    lvl, sec_mode, eff_from_q, eff_to_q, contract = _validate_sector_signal_contract(
        sector_level=sector_level,
        from_quadrants=from_quadrants,
        to_quadrants=to_quadrants,
        filter_spec=filter_spec,
        sector_events_df=sector_events_df,
        declared_fields=declared_fields,
        decision_at=decision_at,
        entry_timing=entry_timing,
    )

    sessions = _extract_sse_open_sessions(trade_cal_df)
    if not sessions:
        raise ValueError("trade_cal 中无有效 SSE 交易日")
    sess_idx = {d: i for i, d in enumerate(sessions)}

    cand_max: list[date] = []
    if (
        not sector_daily_metrics_df.is_empty()
        and "trade_date" in sector_daily_metrics_df.columns
    ):
        md = sector_daily_metrics_df["trade_date"].cast(pl.Date).max()
        if isinstance(md, date):
            cand_max.append(md)
    eff_as_of = _resolve_effective_as_of(sessions, as_of_date, cand_max)

    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError("start_date 不得晚于 end_date")
    if eff_as_of is None:
        empty_agg = _aggregate_horizon_cohort(
            [], eff_horizons, path_price_basis="CLOSE_ONLY"
        )
        return sanitize_json_value(
            {
                "mode": "SIGNAL_STATS",
                "event_type": SIGNAL_EVENT_TYPE_SECTOR_INDEX,
                "state": "LEGALLY_EMPTY",
                "source_mode": sec_mode,
                "sector_level": lvl,
                "transition_rule": (
                    {"from_quadrants": list(eff_from_q), "to_quadrants": list(eff_to_q)}
                    if sec_mode == "rrg_quadrant_transition"
                    else None
                ),
                "benchmark_index_code": (
                    str(benchmark_index_code).strip().upper()
                    if benchmark_index_code
                    else None
                ),
                "decision_contract": contract.to_metadata(),
                "window": {
                    "start_date": start_date.isoformat() if start_date else None,
                    "end_date": end_date.isoformat() if end_date else None,
                    "requested_as_of_date": None,
                    "effective_as_of_date": None,
                    "horizons": list(eff_horizons),
                },
                "signal_evaluation": _build_signal_evaluation_dict(
                    candidate_count=0,
                    triggered_count=0,
                    rejected_count=0,
                    unknown_count=0,
                    empty_reason="NO_CANDIDATES",
                ),
                "denominators": {
                    "raw_event_count": 0,
                    "duplicate_event_count": 0,
                    "filtered_late_events": 0,
                    "filtered_unverified_evidence_events": 0,
                    "itt_total_events": 0,
                    "tradable_subset_status": TRADABILITY_NOT_APPLICABLE,
                    "control_matching_status": MATCH_TIER_NOT_APPLICABLE,
                },
                "itt": empty_agg,
                "tradable_subset": None,
                "events": [] if include_event_details else None,
            }
        )
    if end_date is not None and end_date > eff_as_of:
        raise ValueError("end_date 不得晚于 as_of_date")

    as_of_idx = sess_idx[eff_as_of]
    eff_end = end_date if end_date is not None else eff_as_of

    sec_cut = sector_daily_metrics_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("sector_level").cast(pl.String).str.strip_chars().str.to_uppercase(),
            pl.col("sector_code").cast(pl.String),
        ]
    ).filter((pl.col("trade_date") <= eff_as_of) & (pl.col("sector_level") == lvl))
    _assert_unique_keys(
        sec_cut, ("trade_date", "sector_level", "sector_code"), "sector_daily_metrics"
    )

    duplicate_event_count = 0
    filtered_late_events = 0
    filtered_unverified_evidence_events = 0
    cand_cnt = 0
    rej_cnt = 0
    unk_cnt = 0
    unk_reasons: dict[str, int] = {}

    if sec_mode == "sector_events_df":
        assert sector_events_df is not None
        if not {"trade_date", "sector_code"}.issubset(sector_events_df.columns):
            raise ValueError("sector_events_df 必须包含 trade_date 与 sector_code 列")
        ev_w = sector_events_df.with_columns(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("sector_code").cast(pl.String),
            ]
        )
        if "sector_level" in ev_w.columns:
            ev_w = ev_w.filter(
                pl.col("sector_level")
                .cast(pl.String)
                .str.strip_chars()
                .str.to_uppercase()
                == lvl
            )
        ev_w = ev_w.filter(
            pl.col("trade_date").is_not_null() & pl.col("sector_code").is_not_null()
        )
        if start_date is not None:
            ev_w = ev_w.filter(pl.col("trade_date") >= start_date)
        ev_w = ev_w.filter(pl.col("trade_date") <= eff_end)
        bad_d = [d for d in ev_w["trade_date"].unique().to_list() if d not in sess_idx]
        if bad_d:
            raise ValueError(f"sector_events_df 含非 SSE 交易日：{bad_d[:5]}")
        raw_event_count = ev_w.height
        dedup_sec = ev_w.unique(
            subset=["trade_date", "sector_code"], keep="first"
        ).sort(["trade_date", "sector_code"])
        duplicate_event_count = raw_event_count - dedup_sec.height
        (
            triggered_sec,
            filtered_late_events,
            filtered_unverified_evidence_events,
            contract,
        ) = verify_external_events_pit(
            dedup_sec,
            key_col="sector_code",
            decision_at=contract.decision_at,
            sessions=sessions,
            contract=contract,
            strict_pit=strict_pit,
        )
        cand_cnt = dedup_sec.height
        unk_cnt = filtered_unverified_evidence_events
        rej_cnt = filtered_late_events
        if filtered_unverified_evidence_events > 0:
            unk_reasons["EXTERNAL_EVENT_EVIDENCE_MISSING"] = (
                filtered_unverified_evidence_events
            )
    else:
        win_sec = sec_cut.filter(
            pl.col("trade_date").is_in(sessions) & (pl.col("trade_date") <= eff_end)
        )
        if start_date is not None:
            win_sec = win_sec.filter(pl.col("trade_date") >= start_date)
        keep_cols = sorted(
            {"trade_date", "sector_level", "sector_code"}
            | set(contract.validated_fields)
        )
        missing_c = [c for c in keep_cols if c not in win_sec.columns]
        if missing_c:
            raise ValueError(f"sector_daily_metrics 缺少必要列：{missing_c}")
        pruned_sec = win_sec.select(keep_cols)
        cand_cnt = pruned_sec.height
        val_col = pl.col("sector_index_val").cast(pl.Float64)
        val_ok = val_col.is_not_null() & val_col.is_finite() & (val_col > 0.0)
        val_tri = (
            pl.when(val_ok).then(pl.lit(True)).otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        if cand_cnt == 0:
            triggered_sec = pl.DataFrame(
                schema={"trade_date": pl.Date, "sector_code": pl.String}
            )
        elif sec_mode == "sector_filter_spec":
            assert filter_spec is not None
            tri_expr = val_tri & compile_filter_kleene_expr(
                filter_spec, pruned_sec.schema
            )
            eval_sec = pruned_sec.with_columns(
                [tri_expr.alias("_tri"), (~val_ok).alias("_nav_missing")]
            )
            triggered_sec = (
                eval_sec.filter(pl.col("_tri").eq(True).fill_null(False))
                .select(["trade_date", "sector_code"])
                .unique()
                .sort(["trade_date", "sector_code"])
            )
            rej_cnt = eval_sec.filter(pl.col("_tri").eq(False).fill_null(False)).height
            unk_df = eval_sec.filter(pl.col("_tri").is_null())
            unk_cnt = unk_df.height
            if unk_cnt > 0:
                nav_m = int(unk_df["_nav_missing"].sum())
                if nav_m > 0:
                    unk_reasons["SECTOR_NAV_MISSING"] = nav_m
                if unk_cnt - nav_m > 0:
                    unk_reasons["INPUT_MISSING_OR_UNKNOWN"] = unk_cnt - nav_m
        else:
            prev_q = pl.col("rrg_prev_quadrant").cast(pl.String)
            cur_q = pl.col("rrg_quadrant").cast(pl.String)
            rrg_valid = (
                prev_q.is_not_null()
                & (prev_q != RRG_QUADRANT_UNKNOWN)
                & cur_q.is_not_null()
                & (cur_q != RRG_QUADRANT_UNKNOWN)
            )
            # 30-P2-01：严格要求前后象限确实发生切换（prev_q != cur_q）
            trans_match = (
                prev_q.is_in(list(eff_from_q))
                & cur_q.is_in(list(eff_to_q))
                & (prev_q != cur_q)
            )
            rrg_tri = (
                pl.when(rrg_valid)
                .then(trans_match)
                .otherwise(pl.lit(None, dtype=pl.Boolean))
            )
            tri_expr = val_tri & rrg_tri
            eval_sec = pruned_sec.with_columns(
                [
                    tri_expr.alias("_tri"),
                    (~rrg_valid).alias("_rrg_unwarm"),
                    (~val_ok).alias("_nav_missing"),
                ]
            )
            triggered_sec = (
                eval_sec.filter(pl.col("_tri").eq(True).fill_null(False))
                .select(["trade_date", "sector_code"])
                .unique()
                .sort(["trade_date", "sector_code"])
            )
            rej_cnt = eval_sec.filter(pl.col("_tri").eq(False).fill_null(False)).height
            unk_df = eval_sec.filter(pl.col("_tri").is_null())
            unk_cnt = unk_df.height
            if unk_cnt > 0:
                rrg_u = int(unk_df["_rrg_unwarm"].sum())
                if rrg_u > 0:
                    unk_reasons["RRG_WARMUP_NOT_READY"] = rrg_u
                nav_u = unk_cnt - rrg_u
                if nav_u > 0:
                    unk_reasons["SECTOR_NAV_MISSING"] = nav_u
        raw_event_count = triggered_sec.height

    guard.check("sector_events_extracted")

    eff_bench_code: str | None = None
    bench_close_by_date: dict[date, float] = {}
    if index_daily_df is not None and not index_daily_df.is_empty():
        eff_bench_code = (
            str(benchmark_index_code).strip().upper()
            if benchmark_index_code
            else get_primary_market_index_code()
        )
        idx_sub = index_daily_df.with_columns(
            [
                pl.col("ts_code").cast(pl.String).str.strip_chars().str.to_uppercase(),
                pl.col("trade_date").cast(pl.Date),
                pl.col("close").cast(pl.Float64),
            ]
        ).filter(
            (pl.col("ts_code") == eff_bench_code) & (pl.col("trade_date") <= eff_as_of)
        )
        _assert_unique_keys(idx_sub, ("ts_code", "trade_date"), "dims/index_daily")
        for td, cl in idx_sub.select(["trade_date", "close"]).iter_rows():
            v = _finite_pos_float(cl)
            if v is not None:
                bench_close_by_date[td] = v

    window_meta = {
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": eff_end.isoformat(),
        "requested_as_of_date": as_of_date.isoformat() if as_of_date else None,
        "effective_as_of_date": eff_as_of.isoformat(),
        "horizons": list(eff_horizons),
    }
    trans_meta = (
        {"from_quadrants": list(eff_from_q), "to_quadrants": list(eff_to_q)}
        if sec_mode == "rrg_quadrant_transition"
        else None
    )

    if triggered_sec.is_empty():
        empty_state, empty_reason = _resolve_empty_signal_state(
            cand_cnt, unk_cnt, unk_reasons
        )
        empty_agg = _aggregate_horizon_cohort(
            [], eff_horizons, path_price_basis="CLOSE_ONLY"
        )
        return sanitize_json_value(
            {
                "mode": "SIGNAL_STATS",
                "event_type": SIGNAL_EVENT_TYPE_SECTOR_INDEX,
                "state": empty_state,
                "source_mode": sec_mode,
                "sector_level": lvl,
                "transition_rule": trans_meta,
                "benchmark_index_code": eff_bench_code,
                "decision_contract": contract.to_metadata(),
                "window": window_meta,
                "signal_evaluation": _build_signal_evaluation_dict(
                    candidate_count=cand_cnt,
                    triggered_count=0,
                    rejected_count=rej_cnt,
                    unknown_count=unk_cnt,
                    unknown_reasons=unk_reasons,
                    empty_reason=empty_reason,
                ),
                "denominators": {
                    "raw_event_count": raw_event_count,
                    "duplicate_event_count": duplicate_event_count,
                    "filtered_late_events": filtered_late_events,
                    "filtered_unverified_evidence_events": filtered_unverified_evidence_events,
                    "itt_total_events": 0,
                    "tradable_subset_status": TRADABILITY_NOT_APPLICABLE,
                    "control_matching_status": MATCH_TIER_NOT_APPLICABLE,
                },
                "itt": empty_agg,
                "tradable_subset": None,
                "events": [] if include_event_details else None,
            }
        )

    trig_codes = triggered_sec["sector_code"].unique().to_list()
    min_d = triggered_sec["trade_date"].min()
    assert isinstance(min_d, date)
    sec_nav_by_code: dict[str, dict[date, float]] = {}
    sec_name_by_code: dict[str, str] = {}
    nav_cols = ["sector_code", "trade_date", "sector_index_val"]
    has_sec_name = "sector_name" in sec_cut.columns
    if has_sec_name:
        nav_cols.append("sector_name")
    for row in (
        sec_cut.filter(
            pl.col("sector_code").is_in(trig_codes) & (pl.col("trade_date") >= min_d)
        )
        .select(nav_cols)
        .iter_rows()
    ):
        scode = str(row[0])
        v = _finite_pos_float(row[2])
        if v is not None:
            sec_nav_by_code.setdefault(scode, {})[row[1]] = v
        if has_sec_name and row[3] is not None:
            sec_name_by_code[scode] = str(row[3])

    records: list[dict[str, Any]] = []
    max_h = max(eff_horizons)
    h_set = set(eff_horizons)

    for idx_ev, (td, scode_raw) in enumerate(triggered_sec.iter_rows()):
        if (idx_ev & 127) == 0:
            guard.check("evaluating_sector_paths")
        scode = str(scode_raw)
        t0_i = sess_idx[td]
        nav_map = sec_nav_by_code.get(scode, {})
        v0 = nav_map.get(td)
        b0 = bench_close_by_date.get(td) if eff_bench_code else None
        h_payload: dict[int, dict[str, Any]] = {}
        max_reach = min(max_h, max(0, as_of_idx - t0_i))

        for h in eff_horizons:
            if t0_i + h > as_of_idx or t0_i + h >= len(sessions):
                h_payload[h] = {
                    "state": HORIZON_STATE_NOT_DUE,
                    "ret_obs": None,
                    "ret_incl_est": None,
                    "quote_age": None,
                    "mfe": None,
                    "mae": None,
                    "mdd_close": None,
                    "bench_ret_obs": None,
                    "bench_ret_incl_est": None,
                    "excess_ret_obs": None,
                    "excess_ret_incl_est": None,
                }

        path_complete = v0 is not None
        mfe_cl = mae_cl = mdd_cl = 0.0
        peak_cl = v0 if v0 is not None else 0.0

        for age in range(1, max_reach + 1):
            obs_d = sessions[t0_i + age]
            vt = nav_map.get(obs_d)
            if v0 is not None and vt is not None:
                ret_t = float(vt / v0 - 1.0)
                if ret_t > mfe_cl:
                    mfe_cl = ret_t
                if ret_t < mae_cl:
                    mae_cl = ret_t
                if vt > peak_cl:
                    peak_cl = vt
                dd_t = float(vt / peak_cl - 1.0)
                if dd_t < mdd_cl:
                    mdd_cl = dd_t
            else:
                path_complete = False

            if age in h_set:
                r_val = (
                    float(vt / v0 - 1.0)
                    if (v0 is not None and vt is not None)
                    else None
                )
                st = (
                    HORIZON_STATE_ACTUAL
                    if r_val is not None
                    else HORIZON_STATE_DATA_MISSING
                )
                bt = bench_close_by_date.get(obs_d) if eff_bench_code else None
                b_ret = (
                    float(bt / b0 - 1.0)
                    if (b0 is not None and bt is not None)
                    else None
                )
                exc_val = (
                    float(r_val - b_ret)
                    if (r_val is not None and b_ret is not None)
                    else None
                )
                h_payload[age] = {
                    "state": st,
                    "ret_obs": r_val,
                    "ret_incl_est": r_val,
                    "quote_age": None,
                    "mfe": mfe_cl if path_complete else None,
                    "mae": mae_cl if path_complete else None,
                    "mdd_close": mdd_cl if path_complete else None,
                    "bench_ret_obs": b_ret,
                    "bench_ret_incl_est": b_ret,
                    "excess_ret_obs": exc_val,
                    "excess_ret_incl_est": exc_val,
                }

        records.append(
            {
                "trade_date": td,
                "sector_level": lvl,
                "sector_code": scode,
                "sector_name": sec_name_by_code.get(scode),
                "has_benchmark_match": b0 is not None,
                "horizons": h_payload,
            }
        )

    agg = _aggregate_horizon_cohort(
        records, eff_horizons, path_price_basis="CLOSE_ONLY"
    )
    events_out = (
        [
            {
                "trade_date": r["trade_date"].isoformat(),
                "sector_level": r["sector_level"],
                "sector_code": r["sector_code"],
                "sector_name": r["sector_name"],
                "horizons": {
                    str(hk): {
                        "state": hv["state"],
                        "ret_obs": hv["ret_obs"],
                        "mfe_close": hv["mfe"],
                        "mae_close": hv["mae"],
                        "mdd_close": hv["mdd_close"],
                        "bench_ret_obs": hv["bench_ret_obs"],
                        "excess_ret_obs": hv["excess_ret_obs"],
                    }
                    for hk, hv in r["horizons"].items()
                },
            }
            for r in records
        ]
        if include_event_details
        else None
    )

    return sanitize_json_value(
        {
            "mode": "SIGNAL_STATS",
            "event_type": SIGNAL_EVENT_TYPE_SECTOR_INDEX,
            "state": SIGNAL_STATE_READY,
            "source_mode": sec_mode,
            "sector_level": lvl,
            "transition_rule": trans_meta,
            "benchmark_index_code": eff_bench_code,
            "decision_contract": contract.to_metadata(),
            "window": window_meta,
            "signal_evaluation": _build_signal_evaluation_dict(
                candidate_count=cand_cnt,
                triggered_count=len(records),
                rejected_count=rej_cnt,
                unknown_count=unk_cnt,
                unknown_reasons=unk_reasons,
                empty_reason=None,
            ),
            "denominators": {
                "raw_event_count": raw_event_count,
                "duplicate_event_count": duplicate_event_count,
                "filtered_late_events": filtered_late_events,
                "filtered_unverified_evidence_events": filtered_unverified_evidence_events,
                "itt_total_events": len(records),
                "tradable_subset_status": TRADABILITY_NOT_APPLICABLE,
                "control_matching_status": MATCH_TIER_NOT_APPLICABLE,
            },
            "itt": agg,
            "tradable_subset": None,
            "events": events_out,
        }
    )


# =============================================================================
# 4. 正式只读数据湖快照闭环入口 run_signal_stats_from_snapshot（10s 熔断释资源）
# =============================================================================


def _build_projected_select_sql(
    source_sql: str,
    columns: Sequence[str],
    *,
    where_sql: str = "",
) -> str:
    """构造显式列投影 SQL（严禁 SELECT *，杜绝未批准列进入物化批次）。"""
    if not columns:
        raise ValueError("SQL 列投影列表不能为空")
    quoted = ", ".join('"' + c.replace('"', '""') + '"' for c in columns)
    sql = f"SELECT {quoted} FROM {source_sql}"
    if where_sql:
        sql = f"{sql} WHERE {where_sql}"
    return sql


def _execute_projected_query(
    executor: Any,
    source_sql: str,
    *,
    projected_columns: Sequence[str],
    optional_columns: Sequence[str] = (),
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> pl.DataFrame:
    """目录与租约共用的显式列投影执行器（可选列通过 DESCRIBE FROM 元数据探测，零 SELECT *）。"""
    cols = list(projected_columns)
    if optional_columns:
        avail = {
            str(r[0])
            for r in executor.execute(f"DESCRIBE FROM {source_sql}").fetchall()
        }
        for opt_c in optional_columns:
            if opt_c in avail and opt_c not in cols:
                cols.append(opt_c)
    sql = _build_projected_select_sql(source_sql, cols, where_sql=where_sql)
    return pl.from_arrow(executor.execute(sql, list(params)).to_arrow_table())


def _read_parquet_dir_table(
    con: duckdb.DuckDBPyConnection,
    snapshot_dir: Path,
    table_name: str,
    *,
    projected_columns: Sequence[str],
    optional_columns: Sequence[str] = (),
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> pl.DataFrame | None:
    base = snapshot_dir / table_name
    single_file = snapshot_dir / f"{table_name}.parquet"
    if single_file.is_file():
        glob_str = single_file.as_posix().replace("'", "''")
    elif base.is_dir():
        if not list(base.rglob("*.parquet")):
            return None
        glob_str = (base / "**" / "*.parquet").as_posix().replace("'", "''")
    else:
        return None

    source_sql = f"read_parquet('{glob_str}', hive_partitioning=true)"
    return _execute_projected_query(
        con,
        source_sql,
        projected_columns=projected_columns,
        optional_columns=optional_columns,
        where_sql=where_sql,
        params=params,
    )


def _read_leased_table(
    leased: Any,
    table_name: str,
    *,
    projected_columns: Sequence[str],
    optional_columns: Sequence[str] = (),
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> pl.DataFrame | None:
    if not leased.has_table(table_name):
        return None
    source_sql = leased.read_parquet_sql(table_name)
    return _execute_projected_query(
        leased.cursor,
        source_sql,
        projected_columns=projected_columns,
        optional_columns=optional_columns,
        where_sql=where_sql,
        params=params,
    )


def run_signal_stats_from_snapshot(
    *,
    reader: DuckDBReader | None = None,
    snapshot_dir: Path | str | None = None,
    event_type: str = SIGNAL_EVENT_TYPE_STOCK,
    template_id: str | None = None,
    template_params: Mapping[str, Any] | None = None,
    filter_spec: Mapping[str, Any] | None = None,
    custom_predicate: Callable[[pl.DataFrame], pl.Series | pl.Expr] | None = None,
    events_df: pl.DataFrame | None = None,
    declared_fields: Sequence[str] | None = None,
    sector_level: str = SECTOR_RRG_DEFAULT_LEVEL,
    from_quadrants: Sequence[str] | None = None,
    to_quadrants: Sequence[str] | None = None,
    benchmark_index_code: str | None = None,
    decision_at: str | None = None,
    entry_timing: str = ENTRY_TIMING_T1_OPEN,
    strict_pit: bool = False,
    horizons: Sequence[int] = SIGNAL_STATS_DEFAULT_HORIZONS,
    start_date: date | None = None,
    end_date: date | None = None,
    as_of_date: date | None = None,
    require_research_universe: bool = True,
    match_log_mv_tol: float = SIGNAL_STATS_MATCH_LOG_MV_TOL,
    match_min_controls: int = SIGNAL_STATS_MATCH_MIN_CONTROLS,
    match_max_controls: int = SIGNAL_STATS_MATCH_MAX_CONTROLS,
    max_suspension_estimate_age: int = SIGNAL_STATS_MAX_SUSPENSION_ESTIMATE_AGE,
    include_event_details: bool = True,
    timeout_sec: float | None = SIGNAL_STATS_DEFAULT_TIMEOUT_SEC,
) -> dict[str, Any]:
    """从正式派生快照（DuckDBReader 租约或只读快照目录）端到端执行 SIGNAL_STATS。"""
    if (reader is None) == (snapshot_dir is None):
        raise ValueError("必须且仅能指定 reader 或 snapshot_dir 之一")

    ev_type = str(event_type or "").strip().upper()
    if ev_type not in (SIGNAL_EVENT_TYPE_STOCK, SIGNAL_EVENT_TYPE_SECTOR_INDEX):
        raise ValueError(f"不支持的 event_type={event_type!r}")

    guard = _DeadlineGuard(timeout_sec)

    # 前置快速校验 decision_at 合同与入口来源表组合，越界立即失败不浪费磁盘扫描
    if ev_type == SIGNAL_EVENT_TYPE_STOCK:
        source_mode, _tpl, contract = _validate_stock_signal_contract(
            template_id=template_id,
            template_params=template_params,
            filter_spec=filter_spec,
            custom_predicate=custom_predicate,
            events_df=events_df,
            declared_fields=declared_fields,
            decision_at=decision_at,
            entry_timing=entry_timing,
            require_research_universe=require_research_universe,
            strict_pit=strict_pit,
        )
    else:
        _lvl, source_mode, _fq, _tq, contract = _validate_sector_signal_contract(
            sector_level=sector_level,
            from_quadrants=from_quadrants,
            to_quadrants=to_quadrants,
            filter_spec=filter_spec,
            sector_events_df=events_df,
            declared_fields=declared_fields,
            decision_at=decision_at or DECISION_AT_EVENING_2110,
            entry_timing=entry_timing,
        )

    projection_plan = build_snapshot_table_projections(
        ev_type,
        contract,
        source_mode=source_mode,
        needs_benchmark_index=(ev_type == SIGNAL_EVENT_TYPE_SECTOR_INDEX),
    )

    def _execute_with_loader(
        loader: Callable[..., pl.DataFrame | None],
        *,
        snapshot_seq: int | None,
        schema_contract_version: str | None,
    ) -> dict[str, Any]:
        guard.check("snapshot_load_start")

        def _load_planned(
            table_name: str, *, where_sql: str = "", params: Sequence[Any] = ()
        ) -> pl.DataFrame | None:
            spec = projection_plan[table_name]
            return loader(
                table_name,
                projected_columns=spec["projected_columns"],
                optional_columns=spec["optional_columns"],
                where_sql=where_sql,
                params=params,
            )

        trade_cal_df = _load_planned("dims/trade_cal")
        if trade_cal_df is None or trade_cal_df.is_empty():
            raise ValueError("快照缺少 dims/trade_cal，无法执行 SIGNAL_STATS")

        where_parts: list[str] = []
        where_params: list[Any] = []
        if start_date is not None:
            where_parts.append("CAST(trade_date AS DATE) >= ?")
            where_params.append(start_date)
        if as_of_date is not None:
            where_parts.append("CAST(trade_date AS DATE) <= ?")
            where_params.append(as_of_date)
        date_where = " AND ".join(where_parts)

        if ev_type == SIGNAL_EVENT_TYPE_SECTOR_INDEX:
            sec_df = _load_planned(
                "sector_daily_metrics", where_sql=date_where, params=where_params
            )
            if sec_df is None:
                raise ValueError("快照缺少 sector_daily_metrics 表")
            idx_df = _load_planned(
                "dims/index_daily", where_sql=date_where, params=where_params
            )
            guard.check("snapshot_sector_loaded")
            res = compute_sector_signal_stats(
                trade_cal_df=trade_cal_df,
                sector_daily_metrics_df=sec_df,
                index_daily_df=idx_df,
                benchmark_index_code=benchmark_index_code,
                sector_level=sector_level,
                from_quadrants=from_quadrants,
                to_quadrants=to_quadrants,
                filter_spec=filter_spec,
                sector_events_df=events_df,
                declared_fields=declared_fields,
                decision_at=decision_at or DECISION_AT_EVENING_2110,
                entry_timing=entry_timing,
                strict_pit=strict_pit,
                horizons=horizons,
                start_date=start_date,
                end_date=end_date,
                as_of_date=as_of_date,
                include_event_details=include_event_details,
                timeout_sec=guard.remaining(),
            )
        else:
            cs_df = _load_planned(
                "daily_cross_section", where_sql=date_where, params=where_params
            )
            pf_df = _load_planned(
                "price_features_by_sym", where_sql=date_where, params=where_params
            )
            if cs_df is None or pf_df is None:
                raise ValueError(
                    "快照缺少 daily_cross_section 或 price_features_by_sym 表"
                )
            sb_df = _load_planned("dims/stock_basic")
            lds_df = _load_planned(
                "limit_daily_status", where_sql=date_where, params=where_params
            )
            le_df = (
                _load_planned("limit_events", where_sql=date_where, params=where_params)
                if "limit_events" in projection_plan
                else None
            )
            guard.check("snapshot_stock_loaded")
            res = compute_stock_signal_stats(
                trade_cal_df=trade_cal_df,
                cross_section_df=cs_df,
                price_features_df=pf_df,
                stock_basic_df=sb_df,
                limit_daily_status_df=lds_df,
                limit_events_df=le_df,
                template_id=template_id,
                template_params=template_params,
                filter_spec=filter_spec,
                custom_predicate=custom_predicate,
                events_df=events_df,
                declared_fields=declared_fields,
                decision_at=decision_at,
                entry_timing=entry_timing,
                strict_pit=strict_pit,
                horizons=horizons,
                start_date=start_date,
                end_date=end_date,
                as_of_date=as_of_date,
                require_research_universe=require_research_universe,
                match_log_mv_tol=match_log_mv_tol,
                match_min_controls=match_min_controls,
                match_max_controls=match_max_controls,
                max_suspension_estimate_age=max_suspension_estimate_age,
                include_event_details=include_event_details,
                timeout_sec=guard.remaining(),
            )

        res["snapshot_seq"] = snapshot_seq
        res["schema_contract_version"] = schema_contract_version
        res["snapshot_projection"] = {
            tbl: {
                "signal_columns": list(spec["signal_columns"]),
                "settlement_columns": list(spec["settlement_columns"]),
                "projected_columns": list(spec["projected_columns"]),
            }
            for tbl, spec in projection_plan.items()
        }
        return sanitize_json_value(res)

    if reader is not None:
        with reader.leased_cursor() as leased:
            return _execute_with_loader(
                lambda tbl, projected_columns, optional_columns=(), where_sql="", params=(): (
                    _read_leased_table(
                        leased,
                        tbl,
                        projected_columns=projected_columns,
                        optional_columns=optional_columns,
                        where_sql=where_sql,
                        params=params,
                    )
                ),
                snapshot_seq=int(leased.snapshot_seq),
                schema_contract_version=leased.schema_contract_version,
            )

    assert snapshot_dir is not None
    snap_path = Path(snapshot_dir).resolve()
    if not snap_path.is_dir():
        raise FileNotFoundError(f"快照目录不存在：{snap_path}")

    snap_seq: int | None = None
    contract_ver: str = LEGACY_SCHEMA_CONTRACT_VERSION
    manifest_file = snap_path / "manifest.json"
    if manifest_file.is_file():
        m_data = json.loads(manifest_file.read_text(encoding="utf-8"))
        snap_seq = m_data.get("snapshot_seq")
        raw_ver = m_data.get("schema_contract_version")
        if raw_ver is not None and str(raw_ver).strip():
            contract_ver = str(raw_ver).strip()

    con = duckdb.connect(":memory:")
    try:
        return _execute_with_loader(
            lambda tbl, projected_columns, optional_columns=(), where_sql="", params=(): (
                _read_parquet_dir_table(
                    con,
                    snap_path,
                    tbl,
                    projected_columns=projected_columns,
                    optional_columns=optional_columns,
                    where_sql=where_sql,
                    params=params,
                )
            ),
            snapshot_seq=snap_seq,
            schema_contract_version=contract_ver,
        )
    finally:
        con.close()


__all__ = [
    "RESONANCE_TEMPLATES",
    "ResonanceTemplateSpec",
    "SignalStatsTimeoutError",
    "compile_filter_expr",
    "compute_sector_signal_stats",
    "compute_stock_signal_stats",
    "extract_filter_fields",
    "list_resonance_templates",
    "run_signal_stats_from_snapshot",
]
