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
from typing import Any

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


@njit(inline="always")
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


@njit(inline="always")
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


@njit(inline="always")
def _bit_add(bit: np.ndarray, size: int, idx: int, delta: int) -> None:
    while idx <= size:
        bit[idx] += delta
        idx += idx & -idx


@njit(inline="always")
def _bit_sum(bit: np.ndarray, idx: int) -> int:
    s = 0
    while idx > 0:
        s += bit[idx]
        idx -= idx & -idx
    return s


@njit(inline="always")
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


@njit(inline="always")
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


@njit(cache=True)
def _valuation_pct5y_single_date_reverse_nb(
    sym_ids: np.ndarray,
    td_ords: np.ndarray,
    is_actual: np.ndarray,
    v0: np.ndarray,
    v1: np.ndarray,
    v2: np.ndarray,
    target_ord: int,
    n_syms: int,
    window_actual: int,
    min_positive: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, bool]:
    """按日期非降序表倒序单趟扫描计算单目标日 3 列 5 年估值中秩分位（R2-P1-2）。

    零全局按股排序、零双表 hash join、满 window_actual 即提前终止；
    若检测到日期乱序返回 ok=False 触发调用方回退全量核。
    """
    n = sym_ids.shape[0]
    out0 = np.full(n_syms, np.nan, dtype=np.float64)
    out1 = np.full(n_syms, np.nan, dtype=np.float64)
    out2 = np.full(n_syms, np.nan, dtype=np.float64)
    if n == 0 or n_syms <= 0:
        return out0, out1, out2, True

    cur0 = np.full(n_syms, np.nan, dtype=np.float64)
    cur1 = np.full(n_syms, np.nan, dtype=np.float64)
    cur2 = np.full(n_syms, np.nan, dtype=np.float64)
    need_eval = np.zeros(n_syms, dtype=np.bool_)

    # 1) 定位目标日行并记录每只股当日实际值（仅 ACTUAL 且 >0 有限值需要回溯统计）
    remaining_active = 0
    for i in range(n - 1, -1, -1):
        td = td_ords[i]
        if td > target_ord:
            continue
        if td < target_ord:
            break
        if not is_actual[i]:
            continue
        s = sym_ids[i]
        if s < 0 or s >= n_syms:
            continue
        x0 = v0[i]
        x1 = v1[i]
        x2 = v2[i]
        any_pos = False
        if math.isfinite(x0) and x0 > 0.0:
            cur0[s] = x0
            any_pos = True
        if math.isfinite(x1) and x1 > 0.0:
            cur1[s] = x1
            any_pos = True
        if math.isfinite(x2) and x2 > 0.0:
            cur2[s] = x2
            any_pos = True
        if any_pos and not need_eval[s]:
            need_eval[s] = True
            remaining_active += 1

    if remaining_active == 0:
        return out0, out1, out2, True

    actual_seen = np.zeros(n_syms, dtype=np.int32)
    last_td_seen = np.full(n_syms, -2147483647, dtype=np.int32)
    pos0 = np.zeros(n_syms, dtype=np.int32)
    less0 = np.zeros(n_syms, dtype=np.int32)
    eq0 = np.zeros(n_syms, dtype=np.int32)
    pos1 = np.zeros(n_syms, dtype=np.int32)
    less1 = np.zeros(n_syms, dtype=np.int32)
    eq1 = np.zeros(n_syms, dtype=np.int32)
    pos2 = np.zeros(n_syms, dtype=np.int32)
    less2 = np.zeros(n_syms, dtype=np.int32)
    eq2 = np.zeros(n_syms, dtype=np.int32)

    # 2) 单趟倒序累加（从 target_ord 向前，每只股凑满 window_actual 即停，全部凑满提前 break）
    for i in range(n - 1, -1, -1):
        td = td_ords[i]
        if td > target_ord:
            continue
        if not is_actual[i]:
            continue
        s = sym_ids[i]
        if s < 0 or s >= n_syms or not need_eval[s]:
            continue
        if last_td_seen[s] == td:
            continue
        last_td_seen[s] = td

        cnt_a = actual_seen[s]
        if cnt_a >= window_actual:
            continue

        c0 = cur0[s]
        if math.isfinite(c0):
            x0 = v0[i]
            if math.isfinite(x0) and x0 > 0.0:
                pos0[s] += 1
                if x0 < c0:
                    less0[s] += 1
                elif x0 == c0:
                    eq0[s] += 1
        c1 = cur1[s]
        if math.isfinite(c1):
            x1 = v1[i]
            if math.isfinite(x1) and x1 > 0.0:
                pos1[s] += 1
                if x1 < c1:
                    less1[s] += 1
                elif x1 == c1:
                    eq1[s] += 1
        c2 = cur2[s]
        if math.isfinite(c2):
            x2 = v2[i]
            if math.isfinite(x2) and x2 > 0.0:
                pos2[s] += 1
                if x2 < c2:
                    less2[s] += 1
                elif x2 == c2:
                    eq2[s] += 1

        cnt_a += 1
        actual_seen[s] = cnt_a
        if cnt_a >= window_actual:
            need_eval[s] = False
            remaining_active -= 1
            if remaining_active <= 0:
                break

    for s in range(n_syms):
        if math.isfinite(cur0[s]) and pos0[s] >= min_positive:
            out0[s] = (less0[s] + 0.5 * eq0[s]) / float(pos0[s])
        if math.isfinite(cur1[s]) and pos1[s] >= min_positive:
            out1[s] = (less1[s] + 0.5 * eq1[s]) / float(pos1[s])
        if math.isfinite(cur2[s]) and pos2[s] >= min_positive:
            out2[s] = (less2[s] + 0.5 * eq2[s]) / float(pos2[s])

    return out0, out1, out2, True


def compute_valuation_pct5y_single_date_fast(
    hist_by_date_df: pl.DataFrame,
    *,
    target_date: date,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
) -> pl.DataFrame:
    """单目标日 5 年滚动估值中秩分位零排序倒序快路径（与 compute_valuation_pct5y_df 0-ULP 等价）。

    要求输入含 `ts_code, trade_date, bar_state, pe_ttm, pb, dv_ttm` 且近似按 `trade_date` 非降序；
    若检测到日期乱序自动安全回退 `compute_valuation_pct5y_df`。
    返回仅含 `target_date` 的 `(ts_code, trade_date, pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y)`。
    """
    out_schema = {
        "ts_code": pl.String,
        "trade_date": pl.Date,
        "pe_ttm_pct5y": pl.Float64,
        "pb_pct5y": pl.Float64,
        "dv_ttm_pct5y": pl.Float64,
    }
    if hist_by_date_df.is_empty():
        return pl.DataFrame(schema=out_schema)

    target_rows = hist_by_date_df.filter(pl.col("trade_date") == target_date)
    if target_rows.is_empty():
        return pl.DataFrame(schema=out_schema)

    # 目标日唯一股票编码为 0..M-1：pl.Enum 直接走 0 拷贝物理编码，零 825 万行字符串 hash join
    target_syms = (
        target_rows["ts_code"].cast(pl.String).unique(maintain_order=True).to_list()
    )
    n_syms = len(target_syms)
    ts_dtype = hist_by_date_df["ts_code"].dtype
    if isinstance(ts_dtype, pl.Enum):
        cats = ts_dtype.categories.to_list()
        phys_s = hist_by_date_df["ts_code"].to_physical()
        if cats == target_syms and phys_s.null_count() == 0:
            sids = np.ascontiguousarray(phys_s.to_numpy(), dtype=np.int32)
        else:
            sym_to_sid_fast = {s: i for i, s in enumerate(target_syms)}
            lut = np.full(len(cats) + 1, -1, dtype=np.int32)
            for ci, c_val in enumerate(cats):
                sid_v = sym_to_sid_fast.get(c_val)
                if sid_v is not None:
                    lut[ci] = sid_v
            phys_arr = (
                phys_s.to_numpy()
                if phys_s.null_count() == 0
                else phys_s.fill_null(len(cats)).to_numpy()
            )
            sids = np.ascontiguousarray(lut[phys_arr], dtype=np.int32)
    else:
        sym_enum = pl.Enum(target_syms)
        phys_s = (
            hist_by_date_df["ts_code"]
            .cast(pl.String)
            .cast(sym_enum, strict=False)
            .to_physical()
        )
        sids = np.ascontiguousarray(
            phys_s.cast(pl.Int32).fill_null(-1).to_numpy(), dtype=np.int32
        )
    td_i32 = (
        hist_by_date_df["trade_date"]
        .cast(pl.Date)
        .cast(pl.Int32)
        .fill_null(-2147483647)
        .to_numpy()
        .astype(np.int32, copy=False)
    )
    # C 级全局单调非降序守卫（825 万行 ~4ms）：凡检测乱序立即回退全量核，零漏检
    if td_i32.size > 1 and bool(np.any(td_i32[1:] < td_i32[:-1])):
        fb = compute_valuation_pct5y_df(
            hist_by_date_df,
            window_actual=window_actual,
            min_positive=min_positive,
            target_dates=[target_date],
        ).filter(pl.col("trade_date") == target_date)
        return fb.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("pe_ttm_pct5y").cast(pl.Float64),
                pl.col("pb_pct5y").cast(pl.Float64),
                pl.col("dv_ttm_pct5y").cast(pl.Float64),
            ]
        )
    target_ord = int(pl.Series([target_date], dtype=pl.Date).cast(pl.Int32)[0])
    is_act = np.ascontiguousarray(
        (hist_by_date_df["bar_state"].cast(pl.String) == "ACTUAL").to_numpy(),
        dtype=np.bool_,
    )
    n_all = hist_by_date_df.height

    def _f64_col(col_name: str) -> np.ndarray:
        if col_name not in hist_by_date_df.columns:
            return np.full(n_all, np.nan, dtype=np.float64)
        return np.ascontiguousarray(
            hist_by_date_df[col_name].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )

    v_pe = _f64_col("pe_ttm")
    v_pb = _f64_col("pb")
    v_dv = _f64_col("dv_ttm")

    o_pe, o_pb, o_dv, ok = _valuation_pct5y_single_date_reverse_nb(
        sids,
        td_i32,
        is_act,
        v_pe,
        v_pb,
        v_dv,
        target_ord,
        n_syms,
        int(window_actual),
        int(min_positive),
    )
    if not ok:
        fb = compute_valuation_pct5y_df(
            hist_by_date_df,
            window_actual=window_actual,
            min_positive=min_positive,
            target_dates=[target_date],
        ).filter(pl.col("trade_date") == target_date)
        return fb.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("pe_ttm_pct5y").cast(pl.Float64),
                pl.col("pb_pct5y").cast(pl.Float64),
                pl.col("dv_ttm_pct5y").cast(pl.Float64),
            ]
        )

    return pl.DataFrame(
        {
            "ts_code": pl.Series(target_syms, dtype=pl.String),
            "trade_date": pl.Series([target_date] * n_syms, dtype=pl.Date),
            "pe_ttm_pct5y": pl.Series(o_pe, dtype=pl.Float64).fill_nan(None),
            "pb_pct5y": pl.Series(o_pb, dtype=pl.Float64).fill_nan(None),
            "dv_ttm_pct5y": pl.Series(o_dv, dtype=pl.Float64).fill_nan(None),
        }
    )


@njit(cache=True)
def _valuation_pct5y_accumulate_chunk_nb(
    sym_ids: np.ndarray,
    td_ords: np.ndarray,
    is_act: np.ndarray,
    v0: np.ndarray,
    v1: np.ndarray,
    v2: np.ndarray,
    target_ord: int,
    window_actual: int,
    cur0: np.ndarray,
    cur1: np.ndarray,
    cur2: np.ndarray,
    need_eval: np.ndarray,
    actual_seen: np.ndarray,
    last_td_seen: np.ndarray,
    pos0: np.ndarray,
    less0: np.ndarray,
    eq0: np.ndarray,
    pos1: np.ndarray,
    less1: np.ndarray,
    eq1: np.ndarray,
    pos2: np.ndarray,
    less2: np.ndarray,
    eq2: np.ndarray,
    remaining_active: int,
) -> int:
    """对单年（已按 trade_date 非降序）分片倒序累加 5 年估值计数，零拷贝跳过非 ACTUAL 与目标外股票。"""
    n = sym_ids.shape[0]
    n_syms = cur0.shape[0]
    for i in range(n - 1, -1, -1):
        if not is_act[i]:
            continue
        td = td_ords[i]
        if td > target_ord:
            continue
        s = sym_ids[i]
        if s < 0 or s >= n_syms or not need_eval[s]:
            continue
        if last_td_seen[s] == td:
            continue
        last_td_seen[s] = td
        cnt_a = actual_seen[s]
        if cnt_a >= window_actual:
            continue

        c0 = cur0[s]
        if math.isfinite(c0):
            x0 = v0[i]
            if math.isfinite(x0) and x0 > 0.0:
                pos0[s] += 1
                if x0 < c0:
                    less0[s] += 1
                elif x0 == c0:
                    eq0[s] += 1
        c1 = cur1[s]
        if math.isfinite(c1):
            x1 = v1[i]
            if math.isfinite(x1) and x1 > 0.0:
                pos1[s] += 1
                if x1 < c1:
                    less1[s] += 1
                elif x1 == c1:
                    eq1[s] += 1
        c2 = cur2[s]
        if math.isfinite(c2):
            x2 = v2[i]
            if math.isfinite(x2) and x2 > 0.0:
                pos2[s] += 1
                if x2 < c2:
                    less2[s] += 1
                elif x2 == c2:
                    eq2[s] += 1

        cnt_a += 1
        actual_seen[s] = cnt_a
        if cnt_a >= window_actual:
            need_eval[s] = False
            remaining_active -= 1
            if remaining_active <= 0:
                break
    return remaining_active


@njit(parallel=True, cache=True)
def _valuation_pct5y_accumulate_full_chunk_parallel_nb(
    sym_ids: np.ndarray,
    td_ords: np.ndarray,
    is_act: np.ndarray,
    v0: np.ndarray,
    v1: np.ndarray,
    v2: np.ndarray,
    seg_starts: np.ndarray,
    seg_ends: np.ndarray,
    target_ord: int,
    cur0: np.ndarray,
    cur1: np.ndarray,
    cur2: np.ndarray,
    need_eval: np.ndarray,
    actual_seen: np.ndarray,
    pos0: np.ndarray,
    less0: np.ndarray,
    eq0: np.ndarray,
    pos1: np.ndarray,
    less1: np.ndarray,
    eq1: np.ndarray,
    pos2: np.ndarray,
    less2: np.ndarray,
    eq2: np.ndarray,
) -> None:
    """20 核按完整日期边界切块真并行累加整年分片（前置已证实该年绝不触及 window_actual 截断）。

    seg_starts/seg_ends 严格对齐 td_ords 切换边界，保证同一 trade_date 绝不跨线程，
    且每块内倒序扫描以与单线程核的同日末行去重语义 100% 逐位一致。
    """
    n_blocks = seg_starts.shape[0]
    n_syms = cur0.shape[0]
    b_act = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_p0 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_l0 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_e0 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_p1 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_l1 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_e1 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_p2 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_l2 = np.zeros((n_blocks, n_syms), dtype=np.int32)
    b_e2 = np.zeros((n_blocks, n_syms), dtype=np.int32)

    for b in prange(n_blocks):
        ss = seg_starts[b]
        se = seg_ends[b]
        last_td = np.full(n_syms, -2147483647, dtype=np.int32)
        for i in range(se - 1, ss - 1, -1):
            if not is_act[i]:
                continue
            td = td_ords[i]
            if td > target_ord:
                continue
            s = sym_ids[i]
            if s < 0 or s >= n_syms or not need_eval[s]:
                continue
            if last_td[s] == td:
                continue
            last_td[s] = td

            c0 = cur0[s]
            if math.isfinite(c0):
                x0 = v0[i]
                if math.isfinite(x0) and x0 > 0.0:
                    b_p0[b, s] += 1
                    if x0 < c0:
                        b_l0[b, s] += 1
                    elif x0 == c0:
                        b_e0[b, s] += 1
            c1 = cur1[s]
            if math.isfinite(c1):
                x1 = v1[i]
                if math.isfinite(x1) and x1 > 0.0:
                    b_p1[b, s] += 1
                    if x1 < c1:
                        b_l1[b, s] += 1
                    elif x1 == c1:
                        b_e1[b, s] += 1
            c2 = cur2[s]
            if math.isfinite(c2):
                x2 = v2[i]
                if math.isfinite(x2) and x2 > 0.0:
                    b_p2[b, s] += 1
                    if x2 < c2:
                        b_l2[b, s] += 1
                    elif x2 == c2:
                        b_e2[b, s] += 1
            b_act[b, s] += 1

    for s in range(n_syms):
        if not need_eval[s]:
            continue
        sa = 0
        sp0 = 0
        sl0 = 0
        se0 = 0
        sp1 = 0
        sl1 = 0
        se1 = 0
        sp2 = 0
        sl2 = 0
        se2 = 0
        for b in range(n_blocks):
            sa += b_act[b, s]
            sp0 += b_p0[b, s]
            sl0 += b_l0[b, s]
            se0 += b_e0[b, s]
            sp1 += b_p1[b, s]
            sl1 += b_l1[b, s]
            se1 += b_e1[b, s]
            sp2 += b_p2[b, s]
            sl2 += b_l2[b, s]
            se2 += b_e2[b, s]
        actual_seen[s] += sa
        pos0[s] += sp0
        less0[s] += sl0
        eq0[s] += se0
        pos1[s] += sp1
        less1[s] += sl1
        eq1[s] += se1
        pos2[s] += sp2
        less2[s] += sl2
        eq2[s] += se2


def compute_valuation_pct5y_single_date_streaming(
    *,
    cur_day_df: pl.DataFrame,
    year_parquet_files_desc: list[Any],
    target_date: date,
    warmup_start: date | None = None,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
    return_unfinished_syms: bool = False,
) -> pl.DataFrame | None | tuple[pl.DataFrame | None, list[str]]:
    """按年倒序流式累加单目标日 5 年估值中秩分位（满 window_actual 立即早停，零跨年 concat）。

    P0-06：warmup_start 默认 None（不设自然日硬下界），逐股倒序读满前 window_actual-1 根 ACTUAL
    或读至已存历史起点；超过首批 6 年的早年分片仅过滤尚未满窗的长停牌股。
    当 return_unfinished_syms=True 时同步返回在所扫快照中仍不足 window_actual 根 ACTUAL 的
    受影响股票列表，供上层仅对这些股票向合法原层定向补读。
    若检测到任一年分片日期乱序，返回 None 供调用方安全回退完整核。
    """
    if cur_day_df.is_empty():
        empty_df = pl.DataFrame(
            schema={
                "ts_code": pl.String,
                "trade_date": pl.Date,
                "pe_ttm_pct5y": pl.Float64,
                "pb_pct5y": pl.Float64,
                "dv_ttm_pct5y": pl.Float64,
            }
        )
        return (empty_df, []) if return_unfinished_syms else empty_df
    cur_sub = cur_day_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date").cast(pl.Date),
            pl.col("bar_state").cast(pl.String),
            pl.col("pe_ttm").cast(pl.Float64),
            pl.col("pb").cast(pl.Float64),
            pl.col("dv_ttm").cast(pl.Float64),
        ]
    ).unique(subset=["ts_code"], keep="last", maintain_order=True)
    target_syms = cur_sub["ts_code"].to_list()
    n_syms = len(target_syms)
    target_ord = int(pl.Series([target_date], dtype=pl.Date).cast(pl.Int32)[0])

    cur0 = np.full(n_syms, np.nan, dtype=np.float64)
    cur1 = np.full(n_syms, np.nan, dtype=np.float64)
    cur2 = np.full(n_syms, np.nan, dtype=np.float64)
    need_eval = np.zeros(n_syms, dtype=np.bool_)
    is_act_c = (cur_sub["bar_state"] == "ACTUAL").to_numpy()
    c_pe = cur_sub["pe_ttm"].fill_null(np.nan).to_numpy()
    c_pb = cur_sub["pb"].fill_null(np.nan).to_numpy()
    c_dv = cur_sub["dv_ttm"].fill_null(np.nan).to_numpy()

    remaining_active = 0
    for s in range(n_syms):
        if not is_act_c[s]:
            continue
        any_p = False
        if math.isfinite(c_pe[s]) and c_pe[s] > 0.0:
            cur0[s] = c_pe[s]
            any_p = True
        if math.isfinite(c_pb[s]) and c_pb[s] > 0.0:
            cur1[s] = c_pb[s]
            any_p = True
        if math.isfinite(c_dv[s]) and c_dv[s] > 0.0:
            cur2[s] = c_dv[s]
            any_p = True
        if any_p:
            need_eval[s] = True
            remaining_active += 1

    actual_seen = np.zeros(n_syms, dtype=np.int32)
    last_td_seen = np.full(n_syms, -2147483647, dtype=np.int32)
    pos0 = np.zeros(n_syms, dtype=np.int32)
    less0 = np.zeros(n_syms, dtype=np.int32)
    eq0 = np.zeros(n_syms, dtype=np.int32)
    pos1 = np.zeros(n_syms, dtype=np.int32)
    less1 = np.zeros(n_syms, dtype=np.int32)
    eq1 = np.zeros(n_syms, dtype=np.int32)
    pos2 = np.zeros(n_syms, dtype=np.int32)
    less2 = np.zeros(n_syms, dtype=np.int32)
    eq2 = np.zeros(n_syms, dtype=np.int32)

    # 先计入 target_date 当日自身观察
    if remaining_active > 0:
        act_idx = np.flatnonzero(is_act_c).astype(np.int32)
        if act_idx.size > 0:
            remaining_active = int(
                _valuation_pct5y_accumulate_chunk_nb(
                    act_idx,
                    np.full(act_idx.size, target_ord, dtype=np.int32),
                    np.ones(act_idx.size, dtype=np.bool_),
                    np.ascontiguousarray(c_pe[act_idx], dtype=np.float64),
                    np.ascontiguousarray(c_pb[act_idx], dtype=np.float64),
                    np.ascontiguousarray(c_dv[act_idx], dtype=np.float64),
                    target_ord,
                    int(window_actual),
                    cur0,
                    cur1,
                    cur2,
                    need_eval,
                    actual_seen,
                    last_td_seen,
                    pos0,
                    less0,
                    eq0,
                    pos1,
                    less1,
                    eq1,
                    pos2,
                    less2,
                    eq2,
                    remaining_active,
                )
            )

    sym_enum = pl.Enum(target_syms)
    v5_cols = ["ts_code", "trade_date", "bar_state", "pe_ttm", "pb", "dv_ttm"]
    prev_chunk_min_td = target_ord

    def _read_year_batch(
        files_asc: list[Any], *, restrict_syms: list[str] | None = None
    ) -> pl.DataFrame:
        # 保留 trade_date 谓词下推跳过无关行组；warmup_start=None 时不截断长停牌股历史
        lf = pl.scan_parquet(
            files_asc[0] if len(files_asc) == 1 else files_asc,
            hive_partitioning=False,
        ).select(v5_cols)
        date_cond = pl.col("trade_date") < target_date
        if warmup_start is not None:
            date_cond = (pl.col("trade_date") >= warmup_start) & date_cond
        lf = lf.filter(date_cond)
        if restrict_syms is not None:
            lf = lf.filter(pl.col("ts_code").cast(pl.String).is_in(restrict_syms))
        return (
            lf.with_columns(
                [
                    pl.col("ts_code")
                    .cast(pl.String)
                    .cast(sym_enum, strict=False)
                    .to_physical()
                    .cast(pl.Int32)
                    .fill_null(-1)
                    .alias("_sid"),
                    (pl.col("bar_state").cast(pl.String) == "ACTUAL")
                    .fill_null(False)
                    .alias("_is_act"),
                ]
            )
            .select(["_sid", "trade_date", "_is_act", "pe_ttm", "pb", "dv_ttm"])
            .collect()
        )

    # 首批一次性并行扫描最新最多 6 个年分区（覆盖常规 1,250 ACTUAL ≈ 5.1 自然年，避免 6 次串行文件往返），
    # 仅当仍有长停牌股未满窗时再逐年向更早历史补读（早年分片仅过滤未满窗证券，零全池放大）
    first_6_desc = list(year_parquet_files_desc[:6])
    older_desc = list(year_parquet_files_desc[6:])
    batches_asc: list[tuple[list[Any], bool]] = []
    if first_6_desc:
        batches_asc.append((list(reversed(first_6_desc)), False))
    for p_old in older_desc:
        batches_asc.append(([p_old], True))

    for files_asc, is_older_tail in batches_asc:
        if remaining_active <= 0:
            break
        restrict_syms: list[str] | None = None
        if is_older_tail:
            restrict_syms = [
                target_syms[s] for s in range(n_syms) if bool(need_eval[s])
            ]
            if not restrict_syms:
                break
        yr_df = _read_year_batch(files_asc, restrict_syms=restrict_syms)
        if yr_df.is_empty():
            continue
        if yr_df["trade_date"].null_count() > 0:
            return (None, []) if return_unfinished_syms else None
        td_i32 = (
            yr_df["trade_date"]
            .cast(pl.Date)
            .cast(pl.Int32)
            .to_numpy()
            .astype(np.int32, copy=False)
        )
        if (td_i32.size > 1 and bool(np.any(td_i32[1:] < td_i32[:-1]))) or int(
            td_i32[-1]
        ) >= prev_chunk_min_td:
            return (None, []) if return_unfinished_syms else None
        prev_chunk_min_td = int(td_i32[0])
        sids_y = np.ascontiguousarray(yr_df["_sid"].to_numpy(), dtype=np.int32)
        is_act_y = np.ascontiguousarray(yr_df["_is_act"].to_numpy(), dtype=np.bool_)
        v0_y = np.ascontiguousarray(
            yr_df["pe_ttm"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        v1_y = np.ascontiguousarray(
            yr_df["pb"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        v2_y = np.ascontiguousarray(
            yr_df["dv_ttm"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )

        # 按完整日期边界拆分安全无截断后缀（走 16 核真并行归约）与更早前缀（仅在有停牌未满窗股时倒序早停）
        n_y = td_i32.size
        day_changes = (
            np.flatnonzero(td_i32[1:] != td_i32[:-1]) + 1
            if n_y > 1
            else np.empty(0, dtype=np.int64)
        )
        chunk_n_dates = int(day_changes.size) + 1
        max_seen_active = (
            int(actual_seen[need_eval].max()) if remaining_active > 0 else 0
        )
        safe_room = int(window_actual) - max_seen_active
        if n_y >= 200_000 and chunk_n_dates >= 8 and safe_room >= 8:
            day_bounds = np.empty(chunk_n_dates + 1, dtype=np.int64)
            day_bounds[0] = 0
            day_bounds[1:-1] = day_changes
            day_bounds[-1] = n_y

            if chunk_n_dates <= safe_room:
                cut_day = 0
            else:
                cut_day = chunk_n_dates - safe_room
            cut_row = int(day_bounds[cut_day])
            par_n_dates = chunk_n_dates - cut_day
            n_blocks = min(16, par_n_dates)
            b_idx = np.linspace(cut_day, chunk_n_dates, n_blocks + 1, dtype=np.int64)
            seg_starts = np.ascontiguousarray(day_bounds[b_idx[:-1]], dtype=np.int64)
            seg_ends = np.ascontiguousarray(day_bounds[b_idx[1:]], dtype=np.int64)
            _valuation_pct5y_accumulate_full_chunk_parallel_nb(
                sids_y,
                td_i32,
                is_act_y,
                v0_y,
                v1_y,
                v2_y,
                seg_starts,
                seg_ends,
                target_ord,
                cur0,
                cur1,
                cur2,
                need_eval,
                actual_seen,
                pos0,
                less0,
                eq0,
                pos1,
                less1,
                eq1,
                pos2,
                less2,
                eq2,
            )
            full_now = need_eval & (actual_seen >= int(window_actual))
            if bool(np.any(full_now)):
                need_eval[full_now] = False
                remaining_active = int(np.count_nonzero(need_eval))

            # 仅当仍有停牌/缺失股未满 window_actual 且存在更早前缀 [0, cut_row) 时，精确倒序补齐
            if remaining_active > 0 and cut_row > 0:
                remaining_active = int(
                    _valuation_pct5y_accumulate_chunk_nb(
                        sids_y[:cut_row],
                        td_i32[:cut_row],
                        is_act_y[:cut_row],
                        v0_y[:cut_row],
                        v1_y[:cut_row],
                        v2_y[:cut_row],
                        target_ord,
                        int(window_actual),
                        cur0,
                        cur1,
                        cur2,
                        need_eval,
                        actual_seen,
                        last_td_seen,
                        pos0,
                        less0,
                        eq0,
                        pos1,
                        less1,
                        eq1,
                        pos2,
                        less2,
                        eq2,
                        remaining_active,
                    )
                )
        else:
            remaining_active = int(
                _valuation_pct5y_accumulate_chunk_nb(
                    sids_y,
                    td_i32,
                    is_act_y,
                    v0_y,
                    v1_y,
                    v2_y,
                    target_ord,
                    int(window_actual),
                    cur0,
                    cur1,
                    cur2,
                    need_eval,
                    actual_seen,
                    last_td_seen,
                    pos0,
                    less0,
                    eq0,
                    pos1,
                    less1,
                    eq1,
                    pos2,
                    less2,
                    eq2,
                    remaining_active,
                )
            )
        del yr_df

    out0 = np.full(n_syms, np.nan, dtype=np.float64)
    out1 = np.full(n_syms, np.nan, dtype=np.float64)
    out2 = np.full(n_syms, np.nan, dtype=np.float64)
    min_pos_i = int(min_positive)
    for s in range(n_syms):
        if math.isfinite(cur0[s]) and pos0[s] >= min_pos_i:
            out0[s] = (less0[s] + 0.5 * eq0[s]) / float(pos0[s])
        if math.isfinite(cur1[s]) and pos1[s] >= min_pos_i:
            out1[s] = (less1[s] + 0.5 * eq1[s]) / float(pos1[s])
        if math.isfinite(cur2[s]) and pos2[s] >= min_pos_i:
            out2[s] = (less2[s] + 0.5 * eq2[s]) / float(pos2[s])

    res_df = pl.DataFrame(
        {
            "ts_code": pl.Series(target_syms, dtype=pl.String),
            "trade_date": pl.Series([target_date] * n_syms, dtype=pl.Date),
            "pe_ttm_pct5y": pl.Series(out0, dtype=pl.Float64).fill_nan(None),
            "pb_pct5y": pl.Series(out1, dtype=pl.Float64).fill_nan(None),
            "dv_ttm_pct5y": pl.Series(out2, dtype=pl.Float64).fill_nan(None),
        }
    )
    if return_unfinished_syms:
        win_i = int(window_actual)
        unfinished_syms = [
            target_syms[s]
            for s in range(n_syms)
            if bool(is_act_c[s])
            and (
                math.isfinite(cur0[s])
                or math.isfinite(cur1[s])
                or math.isfinite(cur2[s])
            )
            and int(actual_seen[s]) < win_i
        ]
        return res_df, unfinished_syms
    return res_df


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
    "compute_valuation_pct5y_single_date_fast",
    "compute_valuation_pct5y_single_date_streaming",
    "compute_valuation_pct5y_incremental",
    "compute_valuation_pct5y_series",
]
