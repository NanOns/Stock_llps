"""四种严格隔离的分位与排名算法（RPS 横截面中秩、前 60 严格前窗、5 年 1250 窗估值中秩、温度计 250 日中秩）。

合同依据（TDD §4.1 + 用户 A1/A3 拍板 + Batch 5 P2-06 性能升级）：
1. RPS 横截面排名：100 * (less + 0.5 * (equal - 1)) / (N - 1)，N < 2 置 NaN，全同返回 50.0；
   收益值按 1e-9 量化分桶，避免浮点复权尾差拆散涨停并列。
2. 前 60 严格前窗分位（turnover_pct60）：
   不含今日，严格取前 60 个已确认有效 ACTUAL 观察（遇 DATA_MISSING/UNKNOWN 阻断），
   公式 100 * (less + 0.5 * equal) / 60，取值 [0, 100]。
3. 5 年滚动估值分位（仅 pe_ttm / pb / dv_ttm）：
   仅取 ACTUAL 行，先截最近 1250 根 ACTUAL（含非正与空值占位）再过滤正有限值；
   正样本 < 250 或当前值 <= 0 置 NaN；中秩公式 (less + 0.5 * equal) / count（误差 <= 1e-12）。
   采用坐标压缩 + Fenwick Tree (BIT) O(T log W) + 20 核 prange 并行 + 增量稀疏 eval_mask 快路径，
   数学上保证未来极端值对历史排名严格零影响。
4. 市场温度计 250 日分位：
   含当日最近 250 个有效观察，中秩公式 100 * (less + 0.5 * equal) / N，取值 [0, 100]。
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import polars as pl

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _decorator(fn):
            return fn

        return _decorator

    prange = range  # type: ignore[assignment]


VALUATION_RANK_COLS: tuple[str, ...] = ("pe_ttm", "pb", "dv_ttm")
VALUATION_WINDOW_ACTUAL: int = 1250
VALUATION_MIN_POSITIVE: int = 250


@njit(cache=True)
def _rps_single_slice_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    out: np.ndarray,
    s: int,
    e: int,
    bucket_precision: float,
) -> None:
    """单日横截面中秩 RPS 计算（供单日与 20 核按日并行共用）。"""
    m = e - s
    if m < 2:
        return
    valid_idx = np.empty(m, dtype=np.int64)
    valid_vals = np.empty(m, dtype=np.float64)
    n_valid = 0
    max_abs = 0.0
    for loc in range(m):
        idx = s + loc
        if not eligible[idx]:
            continue
        v = values[idx]
        if math.isfinite(v):
            valid_idx[n_valid] = idx
            valid_vals[n_valid] = v
            av = abs(v)
            if av > max_abs:
                max_abs = av
            n_valid += 1
    if n_valid < 2:
        return

    q = np.empty(n_valid, dtype=np.float64)
    use_bucket = bucket_precision > 0.0 and max_abs < 1e6
    inv_bp = 1.0 / bucket_precision if use_bucket else 1.0
    for k in range(n_valid):
        q[k] = np.rint(valid_vals[k] * inv_bp) if use_bucket else valid_vals[k]

    order = np.argsort(q)
    denom = float(n_valid - 1)
    i = 0
    while i < n_valid:
        j = i + 1
        qi = q[order[i]]
        while j < n_valid and q[order[j]] == qi:
            j += 1
        less = i
        equal = j - i
        rank_val = 100.0 * (less + 0.5 * (equal - 1)) / denom
        for t in range(i, j):
            out[valid_idx[order[t]]] = rank_val
        i = j


@njit(parallel=True, cache=True)
def compute_rps_cross_section_batch_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    day_starts: np.ndarray,
    day_ends: np.ndarray,
    eval_day_mask: np.ndarray,
    bucket_precision: float = 1e-9,
) -> np.ndarray:
    """20 核按日并行计算横截面 RPS 中秩排名（仅计算 eval_day_mask=True 的日期）。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_days = day_starts.shape[0]
    for d in prange(n_days):
        if eval_day_mask[d]:
            _rps_single_slice_nb(
                values, eligible, out, day_starts[d], day_ends[d], bucket_precision
            )
    return out


def compute_rps_cross_section(
    values: np.ndarray,
    *,
    bucket_precision: float = 1e-9,
) -> np.ndarray:
    """计算单日横截面 RPS 中秩排名（0–100，N < 2 置 NaN，全同 50.0）。"""
    arr = np.ascontiguousarray(values, dtype=np.float64)
    n_total = arr.shape[0]
    out = np.full(n_total, np.nan, dtype=np.float64)
    if n_total < 2:
        return out
    elig = np.ones(n_total, dtype=np.bool_)
    _rps_single_slice_nb(arr, elig, out, 0, n_total, float(bucket_precision))
    return out


@njit(cache=True)
def _prior60_percentile_single_slice_nb(
    values: np.ndarray,
    state_codes: np.ndarray,
    out: np.ndarray,
    s: int,
    e: int,
    window: int,
    require_nonnegative: bool,
) -> None:
    """单股严格前 window 个 ACTUAL 观察（不含今日）的中秩分位 [0, 100]。"""
    m = e - s
    if m == 0 or window <= 0:
        return

    buf = np.empty(m, dtype=np.float64)
    buf_len = 0

    for loc in range(m):
        idx = s + loc
        st = state_codes[idx]
        if st == 2:
            continue
        if st != 1:
            buf_len = 0
            continue

        cur = values[idx]
        cur_ok = math.isfinite(cur) and (not require_nonnegative or cur >= 0.0)
        if cur_ok and buf_len >= window:
            start = buf_len - window
            less = 0
            equal = 0
            valid_win = True
            for k in range(start, buf_len):
                v = buf[k]
                if not math.isfinite(v) or (require_nonnegative and v < 0.0):
                    valid_win = False
                    break
                if v < cur:
                    less += 1
                elif v == cur:
                    equal += 1
            if valid_win:
                out[idx] = 100.0 * (less + 0.5 * equal) / float(window)

        buf[buf_len] = cur
        buf_len += 1


@njit(parallel=True, cache=True)
def compute_prior60_percentile_batch_nb(
    values: np.ndarray,
    state_codes: np.ndarray,
    starts: np.ndarray,
    ends: np.ndarray,
    window: int = 60,
    require_nonnegative: bool = False,
) -> np.ndarray:
    """20 核按股并行计算严格前 window 个 ACTUAL 观察分位（用于 turnover_pct60）。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_syms = starts.shape[0]
    for g in prange(n_syms):
        _prior60_percentile_single_slice_nb(
            values, state_codes, out, starts[g], ends[g], window, require_nonnegative
        )
    return out


def compute_prior60_percentile_series(
    values: np.ndarray,
    state_codes: np.ndarray,
    *,
    window: int = 60,
    require_nonnegative: bool = False,
) -> np.ndarray:
    """计算单股严格前 60 个 ACTUAL 观察分位（用于 turnover_pct60）。"""
    arr_v = np.ascontiguousarray(values, dtype=np.float64)
    arr_s = np.ascontiguousarray(state_codes, dtype=np.int8)
    out = np.full(arr_v.shape[0], np.nan, dtype=np.float64)
    _prior60_percentile_single_slice_nb(
        arr_v, arr_s, out, 0, arr_v.shape[0], int(window), bool(require_nonnegative)
    )
    return out


def classify_turnover_band(pct: float | None) -> str | None:
    """与 sources/baostock/turnover.py 完全一致的换手分位五档划分。"""
    if pct is None or not math.isfinite(pct):
        return None
    if pct < 20.0:
        return "LOW"
    if pct < 70.0:
        return "NORMAL"
    if pct < 90.0:
        return "ELEVATED"
    if pct < 97.0:
        return "HIGH"
    return "EXTREME"


@njit(cache=True)
def _bit_add(bit: np.ndarray, size: int, idx: int, delta: int) -> None:
    while idx <= size:
        bit[idx] += delta
        idx += idx & -idx


@njit(cache=True)
def _bit_sum(bit: np.ndarray, idx: int) -> int:
    s = 0
    while idx > 0:
        s += bit[idx]
        idx -= idx & -idx
    return s


@njit(cache=True)
def _bsearch_1based(uniq: np.ndarray, u_len: int, target: float) -> int:
    lo = 0
    hi = u_len - 1
    while lo <= hi:
        mid = (lo + hi) >> 1
        mv = uniq[mid]
        if mv < target:
            lo = mid + 1
        elif mv > target:
            hi = mid - 1
        else:
            return mid + 1
    return 0


@njit(cache=True)
def _valuation_pct5y_single_slice_nb(
    values: np.ndarray,
    is_actual: np.ndarray,
    eval_mask: np.ndarray,
    out: np.ndarray,
    s: int,
    e: int,
    window_actual: int,
    min_positive: int,
) -> None:
    """单股 5 年滚动估值中秩分位：稀疏目标日走 O(K*W) 局部扫，密集全量走坐标压缩 + BIT O(T log W)。

    两种路径与原定义 (less + 0.5 * equal) / pos_cnt 逐比特（0 ULP）等价，未来极端值对历史排名严格零影响。
    """
    m = e - s
    if m == 0 or window_actual <= 0:
        return

    eval_cnt = 0
    pos_total = 0
    for loc in range(m):
        idx = s + loc
        if is_actual[idx]:
            v = values[idx]
            if math.isfinite(v) and v > 0.0:
                pos_total += 1
                if eval_mask[idx]:
                    eval_cnt += 1
    if eval_cnt == 0 or pos_total < min_positive:
        return

    # 稀疏快路径（单日增量或少量断档补日）：仅对 eval_mask=True 倒扫最多 W 根 ACTUAL
    if eval_cnt <= 16:
        actual_vals = np.empty(m, dtype=np.float64)
        actual_cnt = 0
        for loc in range(m):
            idx = s + loc
            if not is_actual[idx]:
                continue
            cur = values[idx]
            actual_vals[actual_cnt] = cur
            actual_cnt += 1
            if not eval_mask[idx] or not math.isfinite(cur) or cur <= 0.0:
                continue
            start_k = actual_cnt - window_actual if actual_cnt > window_actual else 0
            pos_cnt = 0
            less = 0
            equal = 0
            for k in range(start_k, actual_cnt):
                v = actual_vals[k]
                if math.isfinite(v) and v > 0.0:
                    pos_cnt += 1
                    if v < cur:
                        less += 1
                    elif v == cur:
                        equal += 1
            if pos_cnt >= min_positive:
                out[idx] = (less + 0.5 * equal) / float(pos_cnt)
        return

    # 密集全量路径：坐标压缩 + Fenwick Tree O(T log W)
    pos_buf = np.empty(pos_total, dtype=np.float64)
    p_i = 0
    for loc in range(m):
        idx = s + loc
        if is_actual[idx]:
            v = values[idx]
            if math.isfinite(v) and v > 0.0:
                pos_buf[p_i] = v
                p_i += 1
    pos_buf.sort()

    uniq = np.empty(pos_total, dtype=np.float64)
    prev_v = pos_buf[0]
    uniq[0] = prev_v
    u_len = 1
    for k in range(1, pos_total):
        vk = pos_buf[k]
        if vk != prev_v:
            uniq[u_len] = vk
            u_len += 1
            prev_v = vk

    actual_ranks = np.zeros(m, dtype=np.int32)
    bit = np.zeros(u_len + 1, dtype=np.int32)
    cnt_eq = np.zeros(u_len + 1, dtype=np.int32)
    actual_cnt = 0
    pos_cnt = 0

    for loc in range(m):
        idx = s + loc
        if not is_actual[idx]:
            continue
        cur = values[idx]
        r = 0
        if math.isfinite(cur) and cur > 0.0:
            r = _bsearch_1based(uniq, u_len, cur)
            _bit_add(bit, u_len, r, 1)
            cnt_eq[r] += 1
            pos_cnt += 1
        actual_ranks[actual_cnt] = r
        actual_cnt += 1

        if actual_cnt > window_actual:
            old_r = actual_ranks[actual_cnt - window_actual - 1]
            if old_r > 0:
                _bit_add(bit, u_len, old_r, -1)
                cnt_eq[old_r] -= 1
                pos_cnt -= 1

        if r > 0 and pos_cnt >= min_positive and eval_mask[idx]:
            less = _bit_sum(bit, r - 1)
            equal = cnt_eq[r]
            out[idx] = (less + 0.5 * equal) / float(pos_cnt)


@njit(cache=True)
def _valuation_pct5y_numba(
    values: np.ndarray,
    is_actual: np.ndarray,
    window_actual: int,
    min_positive: int,
) -> np.ndarray:
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    eval_all = np.ones(n, dtype=np.bool_)
    _valuation_pct5y_single_slice_nb(
        values, is_actual, eval_all, out, 0, n, window_actual, min_positive
    )
    return out


@njit(parallel=True, cache=True)
def _valuation_pct5y_batch_numba(
    values: np.ndarray,
    is_actual: np.ndarray,
    eval_mask: np.ndarray,
    starts: np.ndarray,
    ends: np.ndarray,
    window_actual: int,
    min_positive: int,
) -> np.ndarray:
    """20 核按股并行 5 年滚动估值中秩分位批量核。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_syms = starts.shape[0]
    for g in prange(n_syms):
        _valuation_pct5y_single_slice_nb(
            values,
            is_actual,
            eval_mask,
            out,
            starts[g],
            ends[g],
            window_actual,
            min_positive,
        )
    return out


def compute_valuation_pct5y_series(
    values: np.ndarray,
    is_actual: np.ndarray,
    *,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
) -> np.ndarray:
    """单股全序列 5 年滚动估值分位（Numba BIT O(T log W) 加速，精度 <= 1e-12）。"""
    arr_v = np.ascontiguousarray(values, dtype=np.float64)
    arr_a = np.ascontiguousarray(is_actual, dtype=np.bool_)
    return _valuation_pct5y_numba(arr_v, arr_a, int(window_actual), int(min_positive))


def compute_valuation_pct5y_incremental(
    prior_actual_values: np.ndarray,
    current_value: float | None,
    *,
    current_is_actual: bool = True,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
) -> float | None:
    """单股单日增量 5 年滚动估值分位（与全量 compute_valuation_pct5y_series 末位 100% 等价）。"""
    if (
        not current_is_actual
        or current_value is None
        or not math.isfinite(current_value)
    ):
        return None
    if current_value <= 0.0:
        return None
    prior = np.asarray(prior_actual_values, dtype=np.float64)
    keep = max(0, int(window_actual) - 1)
    if prior.shape[0] > keep:
        prior = prior[-keep:]
    window_vals = np.empty(prior.shape[0] + 1, dtype=np.float64)
    if prior.shape[0] > 0:
        window_vals[:-1] = prior
    window_vals[-1] = float(current_value)
    pos = window_vals[np.isfinite(window_vals) & (window_vals > 0.0)]
    if pos.shape[0] < min_positive:
        return None
    less = int(np.sum(pos < current_value))
    equal = int(np.sum(pos == current_value))
    return (less + 0.5 * equal) / float(pos.shape[0])


@njit(cache=True)
def _thermometer_pct250_numba(
    values: np.ndarray,
    window: int,
    min_samples: int,
) -> np.ndarray:
    """市场温度计 250 官方会话窗分位（含当日、中秩 100 * (less + 0.5 * equal) / N，0–100）。

    R2-P1-16：严格限定于当前官方会话窗 [max(0, i - window + 1), i] 内统计有限值，
    严禁遇中间 NaN 缺口跨窗向前抓取超龄历史凑满 250 样本。
    """
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    if n == 0 or window <= 0:
        return out

    for i in range(n):
        cur = values[i]
        if not math.isfinite(cur):
            continue
        start = i - window + 1 if i >= window else 0
        cnt = 0
        less = 0
        equal = 0
        for k in range(start, i + 1):
            v = values[k]
            if not math.isfinite(v):
                continue
            cnt += 1
            if v < cur:
                less += 1
            elif v == cur:
                equal += 1
        if cnt < min_samples:
            continue
        out[i] = 100.0 * (less + 0.5 * equal) / float(cnt)
    return out


def compute_thermometer_pct250_series(
    values: np.ndarray,
    *,
    window: int = 250,
    min_samples: int = 250,
    strict_contiguous: bool = False,
) -> np.ndarray:
    """计算市场温度计 250 日中秩分位序列（0–100）。strict_contiguous=True 时遇 NaN 缺口清空缓冲。"""
    arr_v = np.ascontiguousarray(values, dtype=np.float64)
    if not strict_contiguous:
        return _thermometer_pct250_numba(arr_v, int(window), int(min_samples))
    n = arr_v.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    buf = np.empty(n, dtype=np.float64)
    buf_len = 0
    for i in range(n):
        cur = arr_v[i]
        if not math.isfinite(cur):
            buf_len = 0
            continue
        buf[buf_len] = cur
        buf_len += 1
        if buf_len < min_samples:
            continue
        start = buf_len - window if buf_len > window else 0
        cnt = buf_len - start
        less = 0
        equal = 0
        for k in range(start, buf_len):
            v = buf[k]
            if v < cur:
                less += 1
            elif v == cur:
                equal += 1
        out[i] = 100.0 * (less + 0.5 * equal) / float(cnt)
    return out


def compute_valuation_pct5y_df(
    df: pl.DataFrame,
    *,
    value_cols: tuple[str, ...] = VALUATION_RANK_COLS,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
    target_dates: list[date] | None = None,
) -> pl.DataFrame:
    """按 ts_code 分组为 Polars DataFrame 20 核并行计算 pe_ttm_pct5y / pb_pct5y / dv_ttm_pct5y。

    当提供 target_dates 时，仅计算目标日期分位（非目标日期置 None），单日真增量 < 10ms。
    """
    if df.is_empty():
        extra = [
            pl.lit(None).cast(pl.Float64).alias(f"{c}_pct5y")
            for c in value_cols
            if f"{c}_pct5y" not in df.columns
        ]
        return df.with_columns(extra) if extra else df

    sorted_df = df.sort(["ts_code", "trade_date"])
    ts_str = sorted_df["ts_code"].cast(pl.String)
    is_actual_all = np.ascontiguousarray(
        (sorted_df["bar_state"].cast(pl.String) == "ACTUAL").to_numpy(),
        dtype=np.bool_,
    )
    n = sorted_df.height
    if target_dates is not None:
        eval_mask = np.ascontiguousarray(
            sorted_df["trade_date"].is_in(list(target_dates)).to_numpy(),
            dtype=np.bool_,
        )
    else:
        eval_mask = np.ones(n, dtype=np.bool_)

    starts = np.flatnonzero(
        (ts_str != ts_str.shift(1)).fill_null(True).to_numpy()
    ).astype(np.int64, copy=False)
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:]
    ends[-1] = n

    new_cols: list[pl.Series] = []
    for col in value_cols:
        out_name = f"{col}_pct5y"
        if col not in sorted_df.columns:
            new_cols.append(pl.Series(out_name, [None] * n, dtype=pl.Float64))
            continue
        raw_vals = np.ascontiguousarray(
            sorted_df[col].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        res = _valuation_pct5y_batch_numba(
            raw_vals,
            is_actual_all,
            eval_mask,
            starts,
            ends,
            int(window_actual),
            int(min_positive),
        )
        series = pl.Series(out_name, res, dtype=pl.Float64)
        new_cols.append(series.fill_nan(None))

    return sorted_df.with_columns(new_cols)


__all__ = [
    "VALUATION_MIN_POSITIVE",
    "VALUATION_RANK_COLS",
    "VALUATION_WINDOW_ACTUAL",
    "classify_turnover_band",
    "compute_prior60_percentile_batch_nb",
    "compute_prior60_percentile_series",
    "compute_rps_cross_section",
    "compute_rps_cross_section_batch_nb",
    "compute_thermometer_pct250_series",
    "compute_valuation_pct5y_df",
    "compute_valuation_pct5y_incremental",
    "compute_valuation_pct5y_series",
]
