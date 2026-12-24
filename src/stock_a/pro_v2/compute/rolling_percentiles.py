"""四种严格隔离的分位与排名算法（RPS 横截面中秩、前 60 严格前窗、5 年 1250 窗估值中秩、温度计 250 日中秩）。

合同依据（TDD §4.2 + 用户 A1/A3 拍板）：
1. RPS 横截面排名：100 * (less + 0.5 * (equal - 1)) / (N - 1)，N < 2 置 NaN，全同返回 50.0；
   收益值按 1e-9 量化分桶，避免浮点复权尾差拆散涨停并列。
2. 前 60 严格前窗分位（prior60_percentile / turnover_pct60）：
   不含今日，严格取前 60 个已确认有效 ACTUAL 观察（遇 DATA_MISSING/UNKNOWN 阻断），
   公式 100 * (less + 0.5 * equal) / 60，取值 [0, 100]。
3. 5 年滚动估值分位（仅 pe_ttm / pb / dv_ttm）：
   仅取 ACTUAL 行，先截最近 1250 根 ACTUAL 再过滤正有限值；正样本 < 250 或当前值 <= 0 置 NaN；
   中秩公式 (less + 0.5 * equal) / count（与 research/fundamental.py:66 100% 等价，误差 <= 1e-12）。
4. 市场温度计 250 日分位：
   含当日最近 250 个有效观察，中秩公式 100 * (less + 0.5 * equal) / N，取值 [0, 100]。
"""

from __future__ import annotations

import math

import numpy as np
import polars as pl

try:
    from numba import njit
except ImportError:  # pragma: no cover - 仅无 numba 环境回退

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _decorator(fn):
            return fn

        return _decorator


VALUATION_RANK_COLS: tuple[str, ...] = ("pe_ttm", "pb", "dv_ttm")
VALUATION_WINDOW_ACTUAL: int = 1250
VALUATION_MIN_POSITIVE: int = 250


def compute_rps_cross_section(
    values: np.ndarray,
    *,
    bucket_precision: float = 1e-9,
) -> np.ndarray:
    """计算单日横截面 RPS 中秩排名（0–100，N < 2 置 NaN，全同 50.0）。"""
    arr = np.asarray(values, dtype=np.float64)
    n_total = arr.shape[0]
    out = np.full(n_total, np.nan, dtype=np.float64)
    valid_mask = np.isfinite(arr)
    valid_idx = np.flatnonzero(valid_mask)
    n_valid = valid_idx.shape[0]
    if n_valid < 2:
        return out

    valid_vals = arr[valid_idx]
    max_abs = float(np.max(np.abs(valid_vals))) if n_valid > 0 else 0.0
    if bucket_precision > 0.0 and max_abs < 1e6:
        # 1e-9 量化分桶（防复权尾差拆散涨停并列；大数域 >=1e6 跳过防 float64 尾数精度溢出）
        quantized = np.rint(valid_vals / bucket_precision)
    else:
        quantized = valid_vals

    order = np.argsort(quantized, kind="mergesort")
    sorted_q = quantized[order]
    denom = float(n_valid - 1)
    i = 0
    while i < n_valid:
        j = i + 1
        while j < n_valid and sorted_q[j] == sorted_q[i]:
            j += 1
        less = i
        equal = j - i
        rank_val = 100.0 * (less + 0.5 * (equal - 1)) / denom
        out[valid_idx[order[i:j]]] = rank_val
        i = j
    return out


@njit(cache=True)
def _prior60_percentile_numba(
    values: np.ndarray,
    state_codes: np.ndarray,
    window: int,
    require_nonnegative: bool,
) -> np.ndarray:
    """严格前 window 个 ACTUAL 观察（不含今日）的中秩分位 [0, 100]。

    state_codes 约定：
    - 1: ACTUAL
    - 2: SUSPENDED（跳过，不阻断）
    - 3: PRE_LISTING / POST_DELISTING（历史边界，阻断向前追溯）
    - 0: DATA_MISSING / UNKNOWN（缺口，阻断向前追溯）
    """
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    if n == 0 or window <= 0:
        return out

    # 环形/顺序缓存：仅在连续无缺口 ACTUAL 段内累加，遇缺口或未上市清空
    buf = np.empty(n, dtype=np.float64)
    buf_len = 0

    for i in range(n):
        st = state_codes[i]
        if st == 2:
            # 确认停牌跳过，不破坏缓冲也不产生当日分位
            continue
        if st != 1:
            # DATA_MISSING / UNKNOWN / PRE_LISTING / POST_DELISTING 阻断窗口
            buf_len = 0
            continue

        cur = values[i]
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
                out[i] = 100.0 * (less + 0.5 * equal) / float(window)

        # 将当前 ACTUAL 行压入前序缓冲供后续交易日使用
        buf[buf_len] = cur
        buf_len += 1

    return out


def compute_prior60_percentile_series(
    values: np.ndarray,
    state_codes: np.ndarray,
    *,
    window: int = 60,
    require_nonnegative: bool = False,
) -> np.ndarray:
    """计算单股严格前 60 个 ACTUAL 观察分位（用于 prior60_percentile 与 turnover_pct60）。"""
    arr_v = np.ascontiguousarray(values, dtype=np.float64)
    arr_s = np.ascontiguousarray(state_codes, dtype=np.int8)
    return _prior60_percentile_numba(
        arr_v, arr_s, int(window), bool(require_nonnegative)
    )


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
def _valuation_pct5y_numba(
    values: np.ndarray,
    is_actual: np.ndarray,
    window_actual: int,
    min_positive: int,
) -> np.ndarray:
    """5 年滚动估值中秩分位（先截最近 window_actual 根 ACTUAL，再过滤正有限值）。

    等价于 research/fundamental.py:66：
    percentile = (less + 0.5 * equal) / count = (2 * less + equal) / (2 * count)
    全同 250 样本返回 0.5；正样本 < min_positive 或当前值 <= 0 置 NaN。
    """
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    if n == 0 or window_actual <= 0:
        return out

    actual_vals = np.empty(n, dtype=np.float64)
    actual_cnt = 0

    for i in range(n):
        if not is_actual[i]:
            continue
        cur = values[i]
        actual_vals[actual_cnt] = cur
        actual_cnt += 1

        if not math.isfinite(cur) or cur <= 0.0:
            continue

        start = actual_cnt - window_actual if actual_cnt > window_actual else 0
        pos_cnt = 0
        less = 0
        equal = 0
        for k in range(start, actual_cnt):
            v = actual_vals[k]
            if math.isfinite(v) and v > 0.0:
                pos_cnt += 1
                if v < cur:
                    less += 1
                elif v == cur:
                    equal += 1
        if pos_cnt >= min_positive:
            out[i] = (less + 0.5 * equal) / float(pos_cnt)

    return out


def compute_valuation_pct5y_series(
    values: np.ndarray,
    is_actual: np.ndarray,
    *,
    window_actual: int = VALUATION_WINDOW_ACTUAL,
    min_positive: int = VALUATION_MIN_POSITIVE,
) -> np.ndarray:
    """单股全序列 5 年滚动估值分位（Numba 加速，精度 <= 1e-12）。"""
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
    """市场温度计 250 日分位（含当日、中秩公式 100 * (less + 0.5 * equal) / N，0–100）。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    if n == 0 or window <= 0:
        return out

    valid_buf = np.empty(n, dtype=np.float64)
    valid_cnt = 0

    for i in range(n):
        cur = values[i]
        if not math.isfinite(cur):
            continue
        valid_buf[valid_cnt] = cur
        valid_cnt += 1
        if valid_cnt < min_samples:
            continue
        start = valid_cnt - window if valid_cnt > window else 0
        cnt = valid_cnt - start
        less = 0
        equal = 0
        for k in range(start, valid_cnt):
            v = valid_buf[k]
            if v < cur:
                less += 1
            elif v == cur:
                equal += 1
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
) -> pl.DataFrame:
    """按 ts_code 分组为 Polars DataFrame 计算 pe_ttm_pct5y / pb_pct5y / dv_ttm_pct5y。"""
    if df.is_empty():
        extra = [
            pl.lit(None).cast(pl.Float64).alias(f"{c}_pct5y")
            for c in value_cols
            if f"{c}_pct5y" not in df.columns
        ]
        return df.with_columns(extra) if extra else df

    sorted_df = df.sort(["ts_code", "trade_date"])
    codes = sorted_df["ts_code"].cast(pl.String).to_numpy()
    is_actual_all = (sorted_df["bar_state"].cast(pl.String) == "ACTUAL").to_numpy()
    n = sorted_df.height

    # 找到每个 ts_code 的起止边界
    change_idx = np.flatnonzero(codes[1:] != codes[:-1]) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [n]))

    new_cols: list[pl.Series] = []
    for col in value_cols:
        out_name = f"{col}_pct5y"
        if col not in sorted_df.columns:
            new_cols.append(pl.Series(out_name, [None] * n, dtype=pl.Float64))
            continue
        raw_vals = sorted_df[col].cast(pl.Float64).fill_null(np.nan).to_numpy()
        res = np.full(n, np.nan, dtype=np.float64)
        for s, e in zip(starts, ends, strict=True):
            res[s:e] = compute_valuation_pct5y_series(
                raw_vals[s:e],
                is_actual_all[s:e],
                window_actual=window_actual,
                min_positive=min_positive,
            )
        series = pl.Series(out_name, res, dtype=pl.Float64)
        new_cols.append(series.fill_nan(None))

    return sorted_df.with_columns(new_cols)


__all__ = [
    "VALUATION_MIN_POSITIVE",
    "VALUATION_RANK_COLS",
    "VALUATION_WINDOW_ACTUAL",
    "classify_turnover_band",
    "compute_prior60_percentile_series",
    "compute_rps_cross_section",
    "compute_thermometer_pct250_series",
    "compute_valuation_pct5y_df",
    "compute_valuation_pct5y_incremental",
    "compute_valuation_pct5y_series",
]
