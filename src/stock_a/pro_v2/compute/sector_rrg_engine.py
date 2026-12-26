"""【V3.2 核心引擎 1】申万 PIT 行业五分母、项目自定义 RRG 轮动与双轨主线分引擎。

严格遵循 TDD §4.2 与 PRD §3.1/§3.2 全部冻结规则：
1. 唯一规范 PIT 成员映射：复用 `_common.resolve_sw_pit_membership`（左闭右开 `in_date <= T < out_date`），
   冲突股隔离不入单行业收益分子，但强制计入全部涉事行业的 `conflict_count` 与 `member_count`。
2. 五分母互斥优先级：`conflict > active (ACTUAL 且 pct_chg 有限) > suspended (已证实停牌) > missing`，
   精确守恒 `member_count == active_count + suspended_count + missing_count + conflict_count`。
3. 覆盖门禁（整型交叉相乘防浮点尾差）：`member_count >= 5`、
   `5 * (active + suspended) >= 4 * member_count`（>=0.80）、`2 * active >= member_count`（>=0.50）。
4. 仅 L1/L2 计算项目自定义 RRG 与双轨主线分；L3 全部 11 列（`sector_index_val .. sector_score_coverage_mask`）恒置 NULL。
5. L1/L2 同日相对收益全历史直推（废除冷启动截窗）：
   - 停牌按 0% 持平计入每日再平衡等权组合分母 `active + suspended`；
   - 分段首日（仅需 `B(t_0) > 0`）初始化 `I_s = 1000.0, RS_s = 100.0`；
   - 后续合格日（需 `B(t) > 0 and B(t-1) > 0`）按 `RS(t) = RS(t_prev) * (1 + r_s(t)) / (1 + r_B(t))` 递推；
   - 缺 1..5 个官方会话不断段 0 漂移；连续 > 5 个官方会话不合格断段重置；基准缺失当日整层不推进且计入缺口计数；
   - 精确预热（前 m 期 SMA 播种 EMA）：第 60 合格观察首出 `rs_raw`、第 70 首出 `M_raw`、第 74 首出 `rs_momentum_raw`。
6. 当日同层级稳健横截面标准化（有效行业 >= 5）：
   - `s_MAD = 1.4826 * median(|x - med|)`；仅 `s_MAD > 1e-12` 时缩尾 `[med ± 3.5 * s_MAD]` 估 `mu_w, sigma_w (ddof=1)`；
   - `sigma_w <= 1e-12` 时当日同层 `rs_ratio / rs_momentum = NULL`、`rrg_quadrant = 'UNKNOWN'`；
   - 否则对原始值 `x` 算 `z = clip((x - mu_w) / sigma_w, -3, 3)`，输出 `100 + 10*z ∈ [70, 130]`。
7. 双轨主线分与防独狼惩罚（`top1_amount_concentration > 0.50` 扣 `min(20, 40*(top1-0.5))`）：
   - `sector_price_strength` 待基准指数齐备同步点亮（预热未满 74 日以 `rs20_pct` 代位标 bit1=1；满 74 日真 RRG 标 bit0=1）；
   - `sector_strength_score` 由 `finalize_sector_strength_with_m4` 在 W2 资金覆盖率 `>= 0.80` 时四块齐全结算（缺资金绝不重归一）。
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._common import (
    SwPitMembershipResult,
    resolve_sw_pit_membership,
)
from stock_a.pro_v2.compute.thresholds import (
    RRG_CENTER_LINE,
    RRG_EMA_LONG,
    RRG_EMA_SHORT,
    RRG_EPS,
    RRG_INIT_INDEX_VAL,
    RRG_INIT_RS_VAL,
    RRG_MAD_SCALE,
    RRG_MAX_GAP_SESSIONS,
    RRG_MIN_QUALIFIED_OBS_FULL,
    RRG_MIN_QUALIFIED_OBS_MOM_LAG,
    RRG_MIN_QUALIFIED_OBS_RAW,
    RRG_MIN_SECTOR_POOL,
    RRG_MOM_LAG,
    RRG_MOM_SMOOTH,
    RRG_SCALE_MULT,
    RRG_WINSOR_SIGMA,
    RRG_Z_CLIP,
    SECTOR_BREADTH_SUB_WEIGHTS,
    SECTOR_FULL_STRENGTH_WEIGHTS,
    SECTOR_MIN_ACTIVE_DEN,
    SECTOR_MIN_ACTIVE_NUM,
    SECTOR_MIN_COVERAGE_DEN,
    SECTOR_MIN_COVERAGE_NUM,
    SECTOR_MIN_MEMBER_COUNT,
    SECTOR_MONEYFLOW_MIN_COVERAGE,
    SECTOR_PRICE_STRENGTH_WEIGHTS,
    SECTOR_RRG_SUB_WEIGHTS,
    SECTOR_TOP1_CONC_PENALTY_CAP,
    SECTOR_TOP1_CONC_PENALTY_SLOPE,
    SECTOR_TOP1_CONC_PENALTY_START,
    SECTOR_ZERO_LIMIT_UP_NEUTRAL_PCT,
)
from stock_a.pro_v2.config import get_primary_market_index_code
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):
        def _dec(fn):
            return fn

        return _dec

    prange = range


# RRG 象限整数编码（Numba 内部使用）
_QUAD_UNKNOWN: int = 0
_QUAD_LEADING: int = 1
_QUAD_WEAKENING: int = 2
_QUAD_LAGGING: int = 3
_QUAD_IMPROVING: int = 4

_QUAD_CODE_TO_NAME: tuple[str, ...] = (
    "UNKNOWN",
    "LEADING",
    "WEAKENING",
    "LAGGING",
    "IMPROVING",
)

# sector_score_coverage_mask 位掩码（对齐 schemas.SECTOR_SCORE_COVERAGE_BIT_SPEC）
_BIT_RRG_READY: int = 1 << 0
_BIT_RRG_FALLBACK_RS20: int = 1 << 1
_BIT_BREADTH: int = 1 << 2
_BIT_LIMIT_UP: int = 1 << 3
_BIT_MONEYFLOW: int = 1 << 4

_LEVEL_TO_COL: dict[str, str] = {
    "L1": "sw_l1_code",
    "L2": "sw_l2_code",
    "L3": "sw_l3_code",
}


# =============================================================================
# 1. Numba 20 核并行数学核：中秩分位、RRG 全历史直推、MAD 稳健标准化
# =============================================================================


@njit(inline="always")
def _midrank_pct_slice_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    out: np.ndarray,
    s: int,
    e: int,
    min_pool: int,
    bucket_precision: float,
) -> None:
    """单切片横截面中秩分位 100*(less + 0.5*(eq - 1))/(N - 1)，有效数 < min_pool 置 NaN。"""
    m = e - s
    if m < min_pool:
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
    if n_valid < min_pool or n_valid < 2:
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
def _midrank_pct_grouped_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    group_starts: np.ndarray,
    group_ends: np.ndarray,
    min_pool: int,
    bucket_precision: float = 1e-9,
) -> np.ndarray:
    """按 (sector_level, trade_date) 分组 20 核并行计算中秩分位。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_groups = group_starts.shape[0]
    for g in prange(n_groups):
        _midrank_pct_slice_nb(
            values,
            eligible,
            out,
            group_starts[g],
            group_ends[g],
            min_pool,
            bucket_precision,
        )
    return out


@njit(parallel=True, cache=True)
def _compute_rrg_series_matrix_nb(
    cov_ok_mat: np.ndarray,
    ret_s_mat: np.ndarray,
    bench_close: np.ndarray,
    max_gap: int,
    ema_short: int,
    ema_long: int,
    mom_lag: int,
    mom_smooth: int,
    init_index_val: float,
    init_rs_val: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """20 核按行业并行计算 L1/L2 全历史项目自定义 RRG 原始递推序列。

    输入矩阵形状均为 `(n_sectors, n_days)`，列严格对应升序官方交易日 `0..n_days-1`。
    返回：
    - `index_val_mat`: 展示净值 I_s(t)
    - `rs_raw_mat`: R_raw(k) = E10/E60 - 1（第 60 合格观察首出）
    - `rs_mom_raw_mat`: M_sm(k) = EMA5(M_raw)（第 74 合格观察首出）
    - `qual_obs_mat`: 当日若合格则为当前分段 1-based 合格观察序号 k，否则 0
    - `bench_ready_day`: 长度 n_days 布尔数组，当日基准是否可用于推进（首日 B[0]>0，后续 B[t]>0 and B[t-1]>0）
    """
    n_sectors = cov_ok_mat.shape[0]
    n_days = cov_ok_mat.shape[1]

    index_val_mat = np.full((n_sectors, n_days), np.nan, dtype=np.float64)
    rs_raw_mat = np.full((n_sectors, n_days), np.nan, dtype=np.float64)
    rs_mom_raw_mat = np.full((n_sectors, n_days), np.nan, dtype=np.float64)
    qual_obs_mat = np.zeros((n_sectors, n_days), dtype=np.int32)

    bench_pos = np.zeros(n_days, dtype=np.bool_)
    bench_step_ok = np.zeros(n_days, dtype=np.bool_)
    bench_ret = np.full(n_days, np.nan, dtype=np.float64)
    bench_ready_day = np.zeros(n_days, dtype=np.bool_)

    for t in range(n_days):
        bt = bench_close[t]
        if math.isfinite(bt) and bt > 0.0:
            bench_pos[t] = True
            if t == 0:
                bench_ready_day[t] = True
            else:
                bp = bench_close[t - 1]
                if math.isfinite(bp) and bp > 0.0:
                    bench_step_ok[t] = True
                    bench_ret[t] = bt / bp - 1.0
                    bench_ready_day[t] = True

    alpha_s = 2.0 / float(ema_short + 1)
    alpha_l = 2.0 / float(ema_long + 1)
    alpha_m = 2.0 / float(mom_smooth + 1)
    min_obs_mom = ema_long + mom_lag  # 60 + 10 = 70
    min_obs_full = min_obs_mom + mom_smooth - 1  # 70 + 5 - 1 = 74

    for s in prange(n_sectors):
        seg_k = 0
        gap_cnt = 0
        cur_idx = init_index_val
        cur_rs = init_rs_val

        sum_short = 0.0
        sum_long = 0.0
        e_short = np.nan
        e_long = np.nan

        # 保存本分段最近 mom_lag+1 个 rs_raw（环形队列），用于精确求 M_raw(k)=R_raw(k)-R_raw(k-10)
        ring_len = mom_lag + 1
        r_ring = np.full(ring_len, np.nan, dtype=np.float64)
        mom_seed_sum = 0.0
        m_sm = np.nan

        for t in range(n_days):
            cov_ok = cov_ok_mat[s, t]
            rs_day = ret_s_mat[s, t]
            rs_finite = math.isfinite(rs_day) and (1.0 + rs_day > 0.0)

            # 检查是否需要因连续不合格超过 5 日而预先断段
            if seg_k > 0 and gap_cnt > max_gap:
                seg_k = 0
                gap_cnt = 0
                sum_short = 0.0
                sum_long = 0.0
                e_short = np.nan
                e_long = np.nan
                mom_seed_sum = 0.0
                m_sm = np.nan
                for ri in range(ring_len):
                    r_ring[ri] = np.nan

            # 分段首日仅需 B(t) > 0；后续日需 B(t) > 0 且 B(t-1) > 0 且 1+r_B(t) > 0
            if seg_k == 0:
                bench_ok = bench_pos[t]
            else:
                bench_ok = bench_step_ok[t] and (1.0 + bench_ret[t] > 0.0)

            if cov_ok and rs_finite and bench_ok:
                gap_cnt = 0
                seg_k += 1
                if seg_k == 1:
                    cur_idx = init_index_val
                    cur_rs = init_rs_val
                else:
                    cur_idx = cur_idx * (1.0 + rs_day)
                    cur_rs = cur_rs * (1.0 + rs_day) / (1.0 + bench_ret[t])

                index_val_mat[s, t] = cur_idx
                qual_obs_mat[s, t] = seg_k

                # EMA10（前 10 期 SMA 播种）
                if seg_k <= ema_short:
                    sum_short += cur_rs
                    if seg_k == ema_short:
                        e_short = sum_short / float(ema_short)
                else:
                    e_short = alpha_s * cur_rs + (1.0 - alpha_s) * e_short

                # EMA60（前 60 期 SMA 播种）
                if seg_k <= ema_long:
                    sum_long += cur_rs
                    if seg_k == ema_long:
                        e_long = sum_long / float(ema_long)
                else:
                    e_long = alpha_l * cur_rs + (1.0 - alpha_l) * e_long

                # 第 60 合格观察首出 rs_raw
                if seg_k >= ema_long and math.isfinite(e_long) and e_long > 0.0:
                    r_raw = e_short / e_long - 1.0
                    rs_raw_mat[s, t] = r_raw
                    r_ring[seg_k % ring_len] = r_raw

                    # 第 70 合格观察首出 M_raw = R_raw(k) - R_raw(k - 10)
                    if seg_k >= min_obs_mom:
                        prev_r = r_ring[(seg_k - mom_lag) % ring_len]
                        if math.isfinite(prev_r):
                            m_raw = r_raw - prev_r
                            # 第 70..74 共 5 期 SMA 播种 EMA5，第 74 合格观察首出
                            if seg_k < min_obs_full:
                                mom_seed_sum += m_raw
                            elif seg_k == min_obs_full:
                                mom_seed_sum += m_raw
                                m_sm = mom_seed_sum / float(mom_smooth)
                                rs_mom_raw_mat[s, t] = m_sm
                            else:
                                m_sm = alpha_m * m_raw + (1.0 - alpha_m) * m_sm
                                rs_mom_raw_mat[s, t] = m_sm
            else:
                if seg_k > 0:
                    gap_cnt += 1
                    if gap_cnt > max_gap:
                        # 连续 > 5 个官方交易日不合格，立即切断分段重置状态
                        seg_k = 0
                        gap_cnt = 0
                        sum_short = 0.0
                        sum_long = 0.0
                        e_short = np.nan
                        e_long = np.nan
                        mom_seed_sum = 0.0
                        m_sm = np.nan
                        for ri in range(ring_len):
                            r_ring[ri] = np.nan

    return index_val_mat, rs_raw_mat, rs_mom_raw_mat, qual_obs_mat, bench_ready_day


@njit(cache=True)
def _reconstruct_hist_ret_s_from_index_nb(
    cov_ok_mat: np.ndarray,
    idx_mat: np.ndarray,
    bench_close: np.ndarray,
    max_gap: int,
    hist_end_col: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """从父快照历史 sector_index_val 精确反推各行业历史组合日收益 ret_s，并检测历史缺基准事后补齐日。

    返回 `(hist_ret_s, missing_day_mask, seg_start_mask)`：
    - `seg_start_mask[s, t]` 标记父快照中被当成分段首日（`seg_k == 0 -> 1`，未乘 `1 + ret_s`）的观测；
    - 当更早某历史日 `t0` 补齐基准进入 `missing_day_mask` 时，紧随其后 `<= max_gap + 1` 会话内
      的 `seg_start_mask[s, t']` 日必须一并重算真实 `_ret_s`，杜绝首日 `0.0` 污染整段净值（域1 P1-01）。
    """
    n_sectors = cov_ok_mat.shape[0]
    n_days = cov_ok_mat.shape[1]
    hist_ret_s = np.full((n_sectors, n_days), np.nan, dtype=np.float64)
    missing_day_mask = np.zeros(n_days, dtype=np.bool_)
    seg_start_mask = np.zeros((n_sectors, n_days), dtype=np.bool_)

    bench_pos = np.zeros(n_days, dtype=np.bool_)
    bench_step_ok = np.zeros(n_days, dtype=np.bool_)
    for t in range(hist_end_col):
        bt = bench_close[t]
        if math.isfinite(bt) and bt > 0.0:
            bench_pos[t] = True
            if t > 0:
                bp = bench_close[t - 1]
                if math.isfinite(bp) and bp > 0.0:
                    bench_step_ok[t] = True

    for s in range(n_sectors):
        seg_k = 0
        gap_cnt = 0
        prev_idx = np.nan
        for t in range(hist_end_col):
            if seg_k > 0 and gap_cnt > max_gap:
                seg_k = 0
                gap_cnt = 0
                prev_idx = np.nan

            iv = idx_mat[s, t]
            if math.isfinite(iv) and iv > 0.0 and cov_ok_mat[s, t]:
                if seg_k == 0:
                    # 分段首日 RRG 核固定复位 cur_idx=init_index_val, cur_rs=init_rs_val，不乘 1+ret_s
                    hist_ret_s[s, t] = 0.0
                    seg_start_mask[s, t] = True
                    seg_k = 1
                else:
                    hist_ret_s[s, t] = iv / prev_idx - 1.0
                    seg_k += 1
                gap_cnt = 0
                prev_idx = iv
            else:
                if cov_ok_mat[s, t]:
                    bench_ok = bench_pos[t] if seg_k == 0 else bench_step_ok[t]
                    if bench_ok:
                        # 父快照该历史日满足覆盖且今日基准可用，但历史净值缺失（如旧日缺基准后补齐）
                        missing_day_mask[t] = True
                if seg_k > 0:
                    gap_cnt += 1
                    if gap_cnt > max_gap:
                        seg_k = 0
                        gap_cnt = 0
                        prev_idx = np.nan

    return hist_ret_s, missing_day_mask, seg_start_mask


@njit(inline="always")
def _median_sorted_nb(sorted_arr: np.ndarray, n: int) -> float:
    mid = n // 2
    if n % 2 == 1:
        return sorted_arr[mid]
    return 0.5 * (sorted_arr[mid - 1] + sorted_arr[mid])


@njit(inline="always")
def _robust_standardize_day_nb(
    raw_col: np.ndarray,
    valid_mask: np.ndarray,
    min_pool: int,
    mad_scale: float,
    winsor_sigma: float,
    z_clip: float,
    eps: float,
    center: float,
    scale_mult: float,
) -> tuple[np.ndarray, int, bool]:
    """对单日单层级原值执行 MAD 缩尾估计参数 + 原始值标准化（100 + 10*clip(z, -3, 3)）。

    返回 `(standardized_arr, n_valid, is_degenerate)`：
    - `n_valid < min_pool`：返回全 NaN，`is_degenerate = False`；
    - `n_valid >= min_pool` 且 `sigma_w <= eps`：返回全 NaN，`is_degenerate = True`。
    """
    n_sec = raw_col.shape[0]
    out = np.full(n_sec, np.nan, dtype=np.float64)
    vals = np.empty(n_sec, dtype=np.float64)
    idxs = np.empty(n_sec, dtype=np.int64)
    n_valid = 0
    for i in range(n_sec):
        if valid_mask[i]:
            v = raw_col[i]
            if math.isfinite(v):
                vals[n_valid] = v
                idxs[n_valid] = i
                n_valid += 1
    if n_valid < min_pool:
        return out, n_valid, False

    sorted_vals = np.sort(vals[:n_valid])
    med = _median_sorted_nb(sorted_vals, n_valid)

    abs_dev = np.empty(n_valid, dtype=np.float64)
    for k in range(n_valid):
        abs_dev[k] = abs(vals[k] - med)
    sorted_dev = np.sort(abs_dev)
    s_mad = mad_scale * _median_sorted_nb(sorted_dev, n_valid)

    # 仅 s_MAD > 1e-12 时缩尾估计 mu_w / sigma_w；否则直接以原始值估计
    w_vals = np.empty(n_valid, dtype=np.float64)
    if s_mad > eps:
        lo = med - winsor_sigma * s_mad
        hi = med + winsor_sigma * s_mad
        for k in range(n_valid):
            v = vals[k]
            if v < lo:
                w_vals[k] = lo
            elif v > hi:
                w_vals[k] = hi
            else:
                w_vals[k] = v
    else:
        for k in range(n_valid):
            w_vals[k] = vals[k]

    mu_w = 0.0
    for k in range(n_valid):
        mu_w += w_vals[k]
    mu_w /= float(n_valid)

    ss = 0.0
    for k in range(n_valid):
        d = w_vals[k] - mu_w
        ss += d * d
    sigma_w = math.sqrt(ss / float(n_valid - 1)) if n_valid > 1 else 0.0
    if not math.isfinite(sigma_w) or sigma_w <= eps:
        return out, n_valid, True

    # 严格对原始值 x 标准化并截尾 [-3, +3]
    for k in range(n_valid):
        z = (vals[k] - mu_w) / sigma_w
        if z < -z_clip:
            z = -z_clip
        elif z > z_clip:
            z = z_clip
        out[idxs[k]] = center + scale_mult * z

    return out, n_valid, False


@njit(parallel=True, cache=True)
def _standardize_rrg_layer_nb(
    rs_raw_mat: np.ndarray,
    rs_mom_raw_mat: np.ndarray,
    qual_obs_mat: np.ndarray,
    min_pool: int,
    mad_scale: float,
    winsor_sigma: float,
    z_clip: float,
    eps: float,
    center: float,
    scale_mult: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """对单层级 (L1 或 L2) 全历史每日执行稳健横截面标准化与四象限/连日状态计算。"""
    n_sec = rs_raw_mat.shape[0]
    n_days = rs_raw_mat.shape[1]

    rs_ratio_mat = np.full((n_sec, n_days), np.nan, dtype=np.float64)
    rs_mom_mat = np.full((n_sec, n_days), np.nan, dtype=np.float64)
    quad_mat = np.zeros((n_sec, n_days), dtype=np.int8)

    for t in prange(n_days):
        valid_r = np.zeros(n_sec, dtype=np.bool_)
        valid_m = np.zeros(n_sec, dtype=np.bool_)
        for s in range(n_sec):
            if qual_obs_mat[s, t] > 0:
                if math.isfinite(rs_raw_mat[s, t]):
                    valid_r[s] = True
                if math.isfinite(rs_mom_raw_mat[s, t]):
                    valid_m[s] = True

        std_r, n_r, degen_r = _robust_standardize_day_nb(
            rs_raw_mat[:, t],
            valid_r,
            min_pool,
            mad_scale,
            winsor_sigma,
            z_clip,
            eps,
            center,
            scale_mult,
        )
        std_m, n_m, degen_m = _robust_standardize_day_nb(
            rs_mom_raw_mat[:, t],
            valid_m,
            min_pool,
            mad_scale,
            winsor_sigma,
            z_clip,
            eps,
            center,
            scale_mult,
        )

        # 全等/近零方差退化处理：若任一轴满池后退化，当日同层 rs_ratio/rs_momentum 均置 NULL、象限 UNKNOWN
        if degen_r or degen_m:
            continue

        for s in range(n_sec):
            rv = std_r[s]
            mv = std_m[s]
            rs_ratio_mat[s, t] = rv
            rs_mom_mat[s, t] = mv
            if math.isfinite(rv) and math.isfinite(mv):
                if rv >= center and mv >= center:
                    quad_mat[s, t] = _QUAD_LEADING
                elif rv >= center and mv < center:
                    quad_mat[s, t] = _QUAD_WEAKENING
                elif rv < center and mv < center:
                    quad_mat[s, t] = _QUAD_LAGGING
                else:
                    quad_mat[s, t] = _QUAD_IMPROVING

    # 沿官方交易日顺序推进 prev_quadrant 与 streak
    prev_quad_mat = np.zeros((n_sec, n_days), dtype=np.int8)
    streak_mat = np.zeros((n_sec, n_days), dtype=np.int32)
    for s in prange(n_sec):
        cur_streak = 0
        prev_q = _QUAD_UNKNOWN
        for t in range(n_days):
            q = quad_mat[s, t]
            prev_quad_mat[s, t] = prev_q
            if q == _QUAD_UNKNOWN:
                cur_streak = 0
            elif t > 0 and q == prev_q:
                cur_streak += 1
            else:
                cur_streak = 1
            streak_mat[s, t] = cur_streak
            prev_q = q

    return rs_ratio_mat, rs_mom_mat, quad_mat, prev_quad_mat, streak_mat


# =============================================================================
# 2. 辅助函数：官方交易日历、行业名称字典、覆盖门禁与双轨分计算
# =============================================================================


def _extract_open_sessions(trade_cal_df: pl.DataFrame) -> list[date]:
    if trade_cal_df.is_empty():
        return []
    df = trade_cal_df
    if "is_open" in df.columns:
        df = df.filter(pl.col("is_open") == 1)
    if "exchange" in df.columns:
        sse = df.filter(pl.col("exchange").cast(pl.String) == "SSE")
        if not sse.is_empty():
            df = sse
    date_col = "cal_date" if "cal_date" in df.columns else "trade_date"
    if date_col not in df.columns:
        return []
    return sorted(
        d
        for d in df.select(pl.col(date_col).cast(pl.Date))
        .unique()
        .to_series()
        .to_list()
        if isinstance(d, date)
    )


def _build_sector_name_map(
    sw_classify_df: pl.DataFrame | None,
    sw_members_df: pl.DataFrame | None,
) -> dict[tuple[str, str], str]:
    """构造 (sector_level, sector_code) -> sector_name 映射（优先 sw_classify，次选 sw_members）。"""
    name_map: dict[tuple[str, str], str] = {}
    if sw_members_df is not None and not sw_members_df.is_empty():
        for lvl, c_col, n_col in (
            ("L1", "l1_code", "l1_name"),
            ("L2", "l2_code", "l2_name"),
            ("L3", "l3_code", "l3_name"),
        ):
            if c_col in sw_members_df.columns and n_col in sw_members_df.columns:
                sub = (
                    sw_members_df.select(
                        [
                            pl.col(c_col).cast(pl.String).alias("code"),
                            pl.col(n_col).cast(pl.String).alias("name"),
                        ]
                    )
                    .filter(pl.col("code").is_not_null() & pl.col("name").is_not_null())
                    .unique(subset=["code"], keep="last")
                )
                for code, name in sub.iter_rows():
                    if code and name:
                        name_map[(lvl, str(code))] = str(name)

    if sw_classify_df is not None and not sw_classify_df.is_empty():
        cols = set(sw_classify_df.columns)
        if {"index_code", "industry_name", "level"}.issubset(cols):
            sub = sw_classify_df.select(
                [
                    pl.col("level").cast(pl.String),
                    pl.col("index_code").cast(pl.String),
                    pl.col("industry_name").cast(pl.String),
                ]
            ).filter(
                pl.col("index_code").is_not_null()
                & pl.col("industry_name").is_not_null()
            )
            for lvl_raw, code, name in sub.iter_rows():
                lvl_s = str(lvl_raw or "").strip().upper()
                if lvl_s in ("L1", "L2", "L3") and code and name:
                    name_map[(lvl_s, str(code))] = str(name)
    return name_map


def _extract_benchmark_closes(
    index_daily_df: pl.DataFrame | None,
    open_dates: list[date],
    benchmark_code: str,
) -> np.ndarray:
    """按官方交易日对齐基准指数收盘价，缺失/非正置 NaN。"""
    n_days = len(open_dates)
    arr = np.full(n_days, np.nan, dtype=np.float64)
    if index_daily_df is None or index_daily_df.is_empty() or n_days == 0:
        return arr
    if "ts_code" not in index_daily_df.columns or "close" not in index_daily_df.columns:
        return arr

    date_idx_map = {d: i for i, d in enumerate(open_dates)}
    sub = (
        index_daily_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("close").cast(pl.Float64),
            ]
        )
        .filter(pl.col("ts_code") == benchmark_code)
        .unique(subset=["trade_date"], keep="last")
    )
    for _, td, c_val in sub.iter_rows():
        idx = date_idx_map.get(td)
        if idx is not None and c_val is not None:
            fv = float(c_val)
            if math.isfinite(fv) and fv > 0.0:
                arr[idx] = fv
    return arr


@njit(parallel=True, cache=True)
def _assemble_sector_dual_scores_nb(
    is_l12: np.ndarray,
    cov_ok: np.ndarray,
    p_rs_ratio: np.ndarray,
    p_rs_mom: np.ndarray,
    in_warmup_fb: np.ndarray,
    rs20_pct: np.ndarray,
    p_ma20_w: np.ndarray,
    p_breadth: np.ndarray,
    p_limit: np.ndarray,
    p_mf: np.ndarray,
    top1_conc: np.ndarray,
    existing_price_strength: np.ndarray,
    compute_price: bool,
    compute_full: bool,
    w_p_rrg: float,
    w_p_br: float,
    w_p_lu: float,
    w_f_rrg: float,
    w_f_br: float,
    w_f_mf: float,
    w_f_lu: float,
    w_rrg_r: float,
    w_rrg_m: float,
    w_br_ma: float,
    w_br_up: float,
    top1_start: float,
    top1_slope: float,
    top1_cap: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """20 核并行合成行业双轨主线分、Top1 防独狼惩罚与覆盖位图（mask=255 表示 L3 NULL）。"""
    n = is_l12.shape[0]
    p_out = np.full(n, np.nan, dtype=np.float64)
    f_out = np.full(n, np.nan, dtype=np.float64)
    m_out = np.full(n, 255, dtype=np.uint8)
    for i in prange(n):
        if not is_l12[i]:
            continue
        if not cov_ok[i]:
            if not compute_price:
                p_out[i] = existing_price_strength[i]
            m_out[i] = 0
            continue

        mask = 0
        rrg_sc = np.nan
        if math.isfinite(p_rs_ratio[i]) and math.isfinite(p_rs_mom[i]):
            rrg_sc = w_rrg_r * p_rs_ratio[i] + w_rrg_m * p_rs_mom[i]
            mask |= 1
        elif in_warmup_fb[i] and math.isfinite(rs20_pct[i]):
            rrg_sc = rs20_pct[i]
            mask |= 2

        br_sc = np.nan
        if math.isfinite(p_ma20_w[i]) and math.isfinite(p_breadth[i]):
            br_sc = w_br_ma * p_ma20_w[i] + w_br_up * p_breadth[i]
            mask |= 4

        lu_sc = p_limit[i]
        if math.isfinite(lu_sc):
            mask |= 8

        mf_sc = p_mf[i]
        if compute_full and math.isfinite(mf_sc):
            mask |= 16

        pen = 0.0
        t1 = top1_conc[i]
        if math.isfinite(t1) and t1 > top1_start:
            pen = top1_slope * (t1 - top1_start)
            if pen > top1_cap:
                pen = top1_cap

        if compute_price:
            if math.isfinite(rrg_sc) and math.isfinite(br_sc) and math.isfinite(lu_sc):
                val = w_p_rrg * rrg_sc + w_p_br * br_sc + w_p_lu * lu_sc - pen
                if val < 0.0:
                    val = 0.0
                elif val > 100.0:
                    val = 100.0
                p_out[i] = val
        else:
            p_out[i] = existing_price_strength[i]

        if compute_full:
            if (
                math.isfinite(rrg_sc)
                and math.isfinite(br_sc)
                and math.isfinite(mf_sc)
                and math.isfinite(lu_sc)
            ):
                val = (
                    w_f_rrg * rrg_sc
                    + w_f_br * br_sc
                    + w_f_mf * mf_sc
                    + w_f_lu * lu_sc
                    - pen
                )
                if val < 0.0:
                    val = 0.0
                elif val > 100.0:
                    val = 100.0
                f_out[i] = val

        m_out[i] = mask
    return p_out, f_out, m_out


def _compute_group_midrank_series(
    df: pl.DataFrame,
    *,
    value_col: str,
    eligible_col: str,
    min_pool: int = RRG_MIN_SECTOR_POOL,
) -> np.ndarray:
    """要求 df 已按 (sector_level, trade_date) 排序，返回等长 Float64 中秩数组。"""
    n = df.height
    if n == 0:
        return np.empty(0, dtype=np.float64)

    lvl_code = (
        df.select(
            pl.when(pl.col("sector_level").cast(pl.String) == "L1")
            .then(pl.lit(1, dtype=pl.Int8))
            .when(pl.col("sector_level").cast(pl.String) == "L2")
            .then(pl.lit(2, dtype=pl.Int8))
            .otherwise(pl.lit(3, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy()
    )
    dt_vals = df["trade_date"].cast(pl.Date).to_physical().to_numpy()
    changes = (
        np.flatnonzero((lvl_code[1:] != lvl_code[:-1]) | (dt_vals[1:] != dt_vals[:-1]))
        + 1
    )
    g_starts = np.empty(changes.shape[0] + 1, dtype=np.int64)
    g_starts[0] = 0
    g_starts[1:] = changes
    g_ends = np.empty_like(g_starts)
    g_ends[:-1] = changes
    g_ends[-1] = n

    vals = (
        df[value_col]
        .cast(pl.Float64)
        .fill_null(float("nan"))
        .to_numpy()
        .astype(np.float64, copy=False)
    )
    elig = (
        df[eligible_col]
        .cast(pl.Boolean)
        .fill_null(False)
        .to_numpy()
        .astype(np.bool_, copy=False)
    )
    return _midrank_pct_grouped_nb(
        np.ascontiguousarray(vals, dtype=np.float64),
        np.ascontiguousarray(elig, dtype=np.bool_),
        g_starts,
        g_ends,
        int(min_pool),
    )


def _apply_dual_track_sector_scores(
    df: pl.DataFrame,
    *,
    compute_price_strength: bool,
    compute_full_strength: bool,
    moneyflow_cov_ok_col: str | None = None,
) -> pl.DataFrame:
    """在已按 (sector_level, trade_date, sector_code) 排序的 L1/L2/L3 行业表上结算双轨主线分与掩码。

    注意：
    - 仅 L1/L2 计算；L3 全部 11 列（含 `sector_price_strength / sector_strength_score / sector_score_coverage_mask`）恒置 NULL。
    - `sector_price_strength` 与 `sector_strength_score` 均受「Top1 成交额集中度防独狼惩罚」约束。
    """
    if df.is_empty():
        return df

    work = df.sort(["sector_level", "trade_date", "sector_code"])
    n = work.height

    lvl_code = (
        work.select(
            pl.when(pl.col("sector_level").cast(pl.String) == "L1")
            .then(pl.lit(1, dtype=pl.Int8))
            .when(pl.col("sector_level").cast(pl.String) == "L2")
            .then(pl.lit(2, dtype=pl.Int8))
            .otherwise(pl.lit(3, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy()
    )
    is_l12 = np.ascontiguousarray(lvl_code <= 2, dtype=np.bool_)

    mem_arr = work["member_count"].fill_null(0).to_numpy().astype(np.int64)
    act_arr = work["active_count"].fill_null(0).to_numpy().astype(np.int64)
    susp_arr = work["suspended_count"].fill_null(0).to_numpy().astype(np.int64)
    cov_ok = (
        is_l12
        & (mem_arr >= SECTOR_MIN_MEMBER_COUNT)
        & (
            (act_arr + susp_arr) * SECTOR_MIN_COVERAGE_DEN
            >= mem_arr * SECTOR_MIN_COVERAGE_NUM
        )
        & (act_arr * SECTOR_MIN_ACTIVE_DEN >= mem_arr * SECTOR_MIN_ACTIVE_NUM)
    )

    rs_ratio_arr = work["rs_ratio"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    rs_mom_arr = work["rs_momentum"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    rs20_pct_arr = work["rs20_pct"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    ma20_w_arr = work["ma20_width"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    breadth_arr = work["breadth"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    excess_lu_arr = (
        work["excess_limit_up"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    )
    top1_arr = (
        work["top1_amount_concentration"]
        .cast(pl.Float64)
        .fill_null(float("nan"))
        .to_numpy()
    )

    # 已有掩码（用于 Step 4 重算时识别基准齐备且处于预热代位）
    existing_mask_arr = (
        work["sector_score_coverage_mask"].cast(pl.Int32).fill_null(0).to_numpy()
        if "sector_score_coverage_mask" in work.columns
        else np.zeros(n, dtype=np.int32)
    )
    in_warmup_fallback_arr = (
        work["_rrg_warmup_fallback"].cast(pl.Boolean).fill_null(False).to_numpy()
        if "_rrg_warmup_fallback" in work.columns
        else ((existing_mask_arr & _BIT_RRG_FALLBACK_RS20) != 0)
    )

    # 向量化计算 (sector_level, trade_date) 分组边界
    dt_phys = work["trade_date"].cast(pl.Date).to_physical().to_numpy()
    changes = (
        np.flatnonzero((lvl_code[1:] != lvl_code[:-1]) | (dt_phys[1:] != dt_phys[:-1]))
        + 1
    )
    g_starts = np.empty(changes.shape[0] + 1, dtype=np.int64)
    g_starts[0] = 0
    g_starts[1:] = changes
    g_ends = np.empty_like(g_starts)
    g_ends[:-1] = changes
    g_ends[-1] = n

    # 1) 同层级合格行业池中秩
    rrg_both_valid = cov_ok & np.isfinite(rs_ratio_arr) & np.isfinite(rs_mom_arr)
    p_rs_ratio = _midrank_pct_grouped_nb(
        np.ascontiguousarray(rs_ratio_arr, dtype=np.float64),
        np.ascontiguousarray(rrg_both_valid, dtype=np.bool_),
        g_starts,
        g_ends,
        RRG_MIN_SECTOR_POOL,
    )
    p_rs_mom = _midrank_pct_grouped_nb(
        np.ascontiguousarray(rs_mom_arr, dtype=np.float64),
        np.ascontiguousarray(rrg_both_valid, dtype=np.bool_),
        g_starts,
        g_ends,
        RRG_MIN_SECTOR_POOL,
    )
    p_ma20_w = _midrank_pct_grouped_nb(
        np.ascontiguousarray(ma20_w_arr, dtype=np.float64),
        np.ascontiguousarray(cov_ok, dtype=np.bool_),
        g_starts,
        g_ends,
        RRG_MIN_SECTOR_POOL,
    )
    p_breadth = _midrank_pct_grouped_nb(
        np.ascontiguousarray(breadth_arr, dtype=np.float64),
        np.ascontiguousarray(cov_ok, dtype=np.bool_),
        g_starts,
        g_ends,
        RRG_MIN_SECTOR_POOL,
    )
    p_limit = _midrank_pct_grouped_nb(
        np.ascontiguousarray(excess_lu_arr, dtype=np.float64),
        np.ascontiguousarray(cov_ok, dtype=np.bool_),
        g_starts,
        g_ends,
        RRG_MIN_SECTOR_POOL,
    )

    # 全市场当日合法零涨停特例（R2-P1-09）：
    # 须同时满足：(1) 当日全池（含非合格小行业）limit_up_count 均非空且总和为 0；
    # (2) 同层级全部合格行业 excess_limit_up 均有限且精确为 0.0。
    # 严禁将 excess_limit_up IS NULL 伪造成 50.0，严禁抹平非合格小行业涨停导致的互异负 excess_limit_up。
    lu_cnt_is_null = work["limit_up_count"].is_null().to_numpy()
    lu_cnt_vals = work["limit_up_count"].fill_null(0).to_numpy().astype(np.int64)
    ex_lu_zero = np.isfinite(excess_lu_arr) & (excess_lu_arr == 0.0)
    for g_idx in range(g_starts.shape[0]):
        s_i = int(g_starts[g_idx])
        e_i = int(g_ends[g_idx])
        if lvl_code[s_i] > 2:
            continue
        cov_sl = cov_ok[s_i:e_i]
        qual_cnt = int(np.count_nonzero(cov_sl))
        if qual_cnt >= RRG_MIN_SECTOR_POOL:
            all_lu_known_zero = (not np.any(lu_cnt_is_null[s_i:e_i])) and (
                int(np.sum(lu_cnt_vals[s_i:e_i])) == 0
            )
            qual_excess_all_zero = bool(np.all(ex_lu_zero[s_i:e_i][cov_sl]))
            if all_lu_known_zero and qual_excess_all_zero:
                p_limit[s_i:e_i] = np.where(
                    cov_sl, SECTOR_ZERO_LIMIT_UP_NEUTRAL_PCT, p_limit[s_i:e_i]
                )

    # 2) W2 资金共振分位（仅当需要结算完整主线分时）
    p_mf = np.full(n, np.nan, dtype=np.float64)
    if compute_full_strength:
        mf_net = (
            work["moneyflow_net_yuan"]
            .cast(pl.Float64)
            .fill_null(float("nan"))
            .to_numpy()
        )
        mf_amt = (
            work["moneyflow_covered_amount"]
            .cast(pl.Float64)
            .fill_null(float("nan"))
            .to_numpy()
        )
        mf_cov_ok = (
            work[moneyflow_cov_ok_col].cast(pl.Boolean).fill_null(False).to_numpy()
            if (
                moneyflow_cov_ok_col is not None
                and moneyflow_cov_ok_col in work.columns
            )
            else np.ones(n, dtype=np.bool_)
        )
        mf_valid = (
            cov_ok
            & mf_cov_ok
            & np.isfinite(mf_net)
            & np.isfinite(mf_amt)
            & (mf_amt > 0.0)
        )
        mf_ratio_calc = np.where(
            mf_valid, mf_net / np.where(mf_valid, mf_amt, 1.0), np.nan
        )
        p_mf = _midrank_pct_grouped_nb(
            np.ascontiguousarray(mf_ratio_calc, dtype=np.float64),
            np.ascontiguousarray(mf_valid, dtype=np.bool_),
            g_starts,
            g_ends,
            RRG_MIN_SECTOR_POOL,
        )

    # 3) 20 核 Numba 并行合成双轨主线分、独狼惩罚与覆盖位图
    w_p_rrg, w_p_br, w_p_lu = SECTOR_PRICE_STRENGTH_WEIGHTS
    w_f_rrg, w_f_br, w_f_mf, w_f_lu = SECTOR_FULL_STRENGTH_WEIGHTS
    w_rrg_r, w_rrg_m = SECTOR_RRG_SUB_WEIGHTS
    w_br_ma, w_br_up = SECTOR_BREADTH_SUB_WEIGHTS

    existing_p = (
        work["sector_price_strength"]
        .cast(pl.Float64)
        .fill_null(float("nan"))
        .to_numpy()
        if "sector_price_strength" in work.columns
        else np.full(n, np.nan, dtype=np.float64)
    )
    price_strength_out, full_strength_out, mask_u8 = _assemble_sector_dual_scores_nb(
        is_l12,
        np.ascontiguousarray(cov_ok, dtype=np.bool_),
        p_rs_ratio,
        p_rs_mom,
        np.ascontiguousarray(in_warmup_fallback_arr, dtype=np.bool_),
        np.ascontiguousarray(rs20_pct_arr, dtype=np.float64),
        p_ma20_w,
        p_breadth,
        p_limit,
        p_mf,
        np.ascontiguousarray(top1_arr, dtype=np.float64),
        np.ascontiguousarray(existing_p, dtype=np.float64),
        bool(compute_price_strength),
        bool(compute_full_strength),
        w_p_rrg,
        w_p_br,
        w_p_lu,
        w_f_rrg,
        w_f_br,
        w_f_mf,
        w_f_lu,
        w_rrg_r,
        w_rrg_m,
        w_br_ma,
        w_br_up,
        SECTOR_TOP1_CONC_PENALTY_START,
        SECTOR_TOP1_CONC_PENALTY_SLOPE,
        SECTOR_TOP1_CONC_PENALTY_CAP,
    )
    mask_s = pl.Series("sector_score_coverage_mask", mask_u8, dtype=pl.UInt8)
    mask_expr = pl.when(mask_s == 255).then(None).otherwise(mask_s)

    return work.with_columns(
        [
            pl.Series(
                "sector_price_strength", price_strength_out, dtype=pl.Float64
            ).fill_nan(None),
            pl.Series(
                "sector_strength_score", full_strength_out, dtype=pl.Float64
            ).fill_nan(None),
            mask_expr.alias("sector_score_coverage_mask"),
        ]
    )


# =============================================================================
# 3. 公开主入口：compute_sector_daily_metrics & finalize_sector_strength_with_m4
# =============================================================================


_SECTOR_BASE_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "sector_level": pl.String,
    "sector_code": pl.String,
    "member_count": pl.Int32,
    "active_count": pl.Int32,
    "suspended_count": pl.Int32,
    "missing_count": pl.Int32,
    "conflict_count": pl.Int32,
    "coverage_ratio": pl.Float64,
    "_cov_ok": pl.Boolean,
    "_ret_s": pl.Float64,
    "breadth": pl.Float64,
    "ma20_width": pl.Float64,
    "top1_amount_concentration": pl.Float64,
    "rs5_pct": pl.Float64,
    "rs20_pct": pl.Float64,
}


def aggregate_sector_daily_base(
    *,
    cross_section_df: pl.DataFrame,
    price_features_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    sw_pit_result: SwPitMembershipResult | None = None,
    sector_levels: Sequence[str] = ("L1", "L2", "L3"),
    open_end_date: date | None = None,
) -> pl.DataFrame:
    """将一批交易日（按年或单日增量）的个股截面聚合为行业级五分母、日收益 `_ret_s` 与 `rs5_pct/rs20_pct`。

    严格按当日截面独立计算，按年/按日分批聚合后垂直拼接与整表全量 0-ULP 完全一致。
    """
    if cross_section_df.is_empty():
        return pl.DataFrame(schema=_SECTOR_BASE_SCHEMA)

    # 1) 过滤在市正式研究总体截面行（R2-P0-03：对齐 Step 2/4 严格排除 .BJ、非研究股及 PRE_LISTING/POST_DELISTING）
    cs_cols = [
        c
        for c in (
            "trade_date",
            "ts_code",
            "bar_state",
            "is_research_universe",
            "is_delisting_period",
            "is_bj",
            "pct_chg",
            "raw_amount",
            "ret5",
            "ret20",
            "hfq_close",
            "hfq_ma20",
        )
        if c in cross_section_df.columns
    ]
    cs_base = cross_section_df.select(cs_cols).with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
            pl.col("bar_state").cast(pl.String)
            if "bar_state" in cs_cols
            else pl.lit("ACTUAL").alias("bar_state"),
        ]
    )
    cs_base = cs_base.filter(
        ~pl.col("bar_state").is_in(["PRE_LISTING", "POST_DELISTING"])
        & ~pl.col("ts_code").str.ends_with(".BJ")
    )
    if "is_bj" in cs_base.columns:
        cs_base = cs_base.filter(pl.col("is_bj").fill_null(False) == False)  # noqa: E712
    # R3-P1-01：与 limit_commonality_engine 统一口径——排除 .BJ、PRE/POST_DELISTING、已证退市整理期及 B 股等非研究证券，
    # 同时保留 is_delisting_period IS NULL 的正式 A 股进入行业五分母
    if "is_delisting_period" in cs_base.columns:
        cs_base = cs_base.filter(
            pl.col("is_delisting_period").fill_null(False) == False  # noqa: E712
        )
        if "is_research_universe" in cs_base.columns:
            cs_base = cs_base.filter(
                (pl.col("is_research_universe") == True)  # noqa: E712
                | (
                    pl.col("is_delisting_period").is_null()
                    & ~pl.col("ts_code").str.starts_with("900")
                    & ~pl.col("ts_code").str.starts_with("200")
                )
            )
    elif "is_research_universe" in cs_base.columns:
        cs_base = cs_base.filter(pl.col("is_research_universe") == True)  # noqa: E712
    if cs_base.is_empty():
        return pl.DataFrame(schema=_SECTOR_BASE_SCHEMA)

    if price_features_df is not None and not price_features_df.is_empty():
        need_pf = [
            c
            for c in ("hfq_close", "hfq_ma20", "ret5", "ret20")
            if c in price_features_df.columns and c not in cs_base.columns
        ]
        if need_pf:
            pf_sub = price_features_df.select(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                    *[pl.col(c).cast(pl.Float64) for c in need_pf],
                ]
            ).unique(subset=["trade_date", "ts_code"], keep="last")
            cs_base = cs_base.join(pf_sub, on=["trade_date", "ts_code"], how="left")

    for opt_col in ("pct_chg", "raw_amount", "hfq_close", "hfq_ma20", "ret5", "ret20"):
        if opt_col not in cs_base.columns:
            cs_base = cs_base.with_columns(
                pl.lit(None, dtype=pl.Float64).alias(opt_col)
            )
        else:
            cs_base = cs_base.with_columns(pl.col(opt_col).cast(pl.Float64))

    # 2) 获取唯一规范申万 PIT 成员映射
    pairs_df = cs_base.select(["trade_date", "ts_code"])
    if sw_pit_result is None:
        sw_pit_result = resolve_sw_pit_membership(
            pairs_df, sw_members_df, open_end_date=open_end_date
        )

    res_df = sw_pit_result.resolved_df
    conflicts_df = (
        sw_pit_result.conflicts_df.with_columns(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
            ]
        ).join(pairs_df, on=["trade_date", "ts_code"], how="semi")
        if not sw_pit_result.conflicts_df.is_empty()
        else sw_pit_result.conflicts_df
    )
    panel = cs_base.join(
        res_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("sw_l1_code").cast(pl.String),
                pl.col("sw_l2_code").cast(pl.String),
                pl.col("sw_l3_code").cast(pl.String),
            ]
        ).unique(subset=["trade_date", "ts_code"], keep="last"),
        on=["trade_date", "ts_code"],
        how="left",
    )

    # 3) 预计算每只非冲突股的互斥五分母归属标记
    pct_finite = pl.col("pct_chg").is_not_null() & pl.col("pct_chg").is_finite()
    is_active_expr = (pl.col("bar_state") == "ACTUAL") & pct_finite
    is_susp_expr = (~is_active_expr) & (pl.col("bar_state") == "SUSPENDED")
    is_miss_expr = (~is_active_expr) & (~is_susp_expr)

    amt_valid_expr = (
        is_active_expr
        & pl.col("raw_amount").is_not_null()
        & pl.col("raw_amount").is_finite()
        & (pl.col("raw_amount") >= 0.0)
    )
    ma20_valid_expr = (
        is_active_expr
        & pl.col("hfq_close").is_not_null()
        & pl.col("hfq_close").is_finite()
        & (pl.col("hfq_close") > 0.0)
        & pl.col("hfq_ma20").is_not_null()
        & pl.col("hfq_ma20").is_finite()
        & (pl.col("hfq_ma20") > 0.0)
    )
    ret5_valid_expr = (
        is_active_expr & pl.col("ret5").is_not_null() & pl.col("ret5").is_finite()
    )
    ret20_valid_expr = (
        is_active_expr & pl.col("ret20").is_not_null() & pl.col("ret20").is_finite()
    )

    panel = panel.with_columns(
        [
            is_active_expr.alias("_is_active"),
            is_susp_expr.alias("_is_susp"),
            is_miss_expr.alias("_is_miss"),
            pl.when(is_active_expr)
            .then(pl.col("pct_chg"))
            .otherwise(None)
            .alias("_act_pct"),
            (is_active_expr & (pl.col("pct_chg") > 0.0)).alias("_act_up"),
            pl.when(amt_valid_expr)
            .then(pl.col("raw_amount"))
            .otherwise(None)
            .alias("_act_amt"),
            ma20_valid_expr.alias("_ma20_valid"),
            (ma20_valid_expr & (pl.col("hfq_close") > pl.col("hfq_ma20"))).alias(
                "_ma20_above"
            ),
            pl.when(ret5_valid_expr)
            .then(pl.col("ret5"))
            .otherwise(None)
            .alias("_act_ret5"),
            pl.when(ret20_valid_expr)
            .then(pl.col("ret20"))
            .otherwise(None)
            .alias("_act_ret20"),
        ]
    )

    conf_agg = (
        conflicts_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("sector_level").cast(pl.String),
                pl.col("sector_code").cast(pl.String),
                pl.col("ts_code").cast(pl.String),
            ]
        )
        .unique()
        .group_by(["trade_date", "sector_level", "sector_code"])
        .agg(pl.len().cast(pl.Int32).alias("conflict_count"))
        if not conflicts_df.is_empty()
        else pl.DataFrame(
            schema={
                "trade_date": pl.Date,
                "sector_level": pl.String,
                "sector_code": pl.String,
                "conflict_count": pl.Int32,
            }
        )
    )

    level_frames: list[pl.DataFrame] = []
    for lvl in sector_levels:
        col_name = _LEVEL_TO_COL.get(lvl)
        if col_name is None:
            continue
        sub = panel.filter(pl.col(col_name).is_not_null())
        non_conf_agg = (
            sub.group_by(["trade_date", col_name])
            .agg(
                [
                    pl.lit(lvl).alias("sector_level"),
                    pl.col("_is_active").sum().cast(pl.Int32).alias("active_count"),
                    pl.col("_is_susp").sum().cast(pl.Int32).alias("suspended_count"),
                    pl.col("_is_miss").sum().cast(pl.Int32).alias("missing_count"),
                    pl.col("_act_pct").sum().alias("_sum_pct"),
                    pl.col("_act_up").sum().cast(pl.Int32).alias("_up_cnt"),
                    pl.col("_act_amt").sum().alias("_sum_amt"),
                    pl.col("_act_amt").max().alias("_max_amt"),
                    pl.col("_ma20_valid").sum().cast(pl.Int32).alias("_ma20_den"),
                    pl.col("_ma20_above").sum().cast(pl.Int32).alias("_ma20_num"),
                    pl.col("_act_ret5").mean().alias("_mean_ret5"),
                    pl.col("_act_ret5").count().cast(pl.Int32).alias("_ret5_cnt"),
                    pl.col("_act_ret20").mean().alias("_mean_ret20"),
                    pl.col("_act_ret20").count().cast(pl.Int32).alias("_ret20_cnt"),
                ]
            )
            .rename({col_name: "sector_code"})
        )

        lvl_conf = conf_agg.filter(pl.col("sector_level") == lvl)
        merged = non_conf_agg.join(
            lvl_conf,
            on=["trade_date", "sector_level", "sector_code"],
            how="full",
            coalesce=True,
        )
        if merged.is_empty():
            continue

        merged = merged.with_columns(
            [
                pl.col("active_count").fill_null(0).cast(pl.Int32),
                pl.col("suspended_count").fill_null(0).cast(pl.Int32),
                pl.col("missing_count").fill_null(0).cast(pl.Int32),
                pl.col("conflict_count").fill_null(0).cast(pl.Int32),
                pl.col("_up_cnt").fill_null(0).cast(pl.Int32),
                pl.col("_ma20_den").fill_null(0).cast(pl.Int32),
                pl.col("_ma20_num").fill_null(0).cast(pl.Int32),
                pl.col("_ret5_cnt").fill_null(0).cast(pl.Int32),
                pl.col("_ret20_cnt").fill_null(0).cast(pl.Int32),
            ]
        )
        level_frames.append(merged)

    if not level_frames:
        return pl.DataFrame(schema=_SECTOR_BASE_SCHEMA)

    sec_df = pl.concat(level_frames, how="vertical_relaxed")

    # 4) 严格计算五分母守恒、覆盖率、组合日收益 r_s(t) 与基础宽度/集中度
    sec_df = sec_df.with_columns(
        (
            pl.col("active_count")
            + pl.col("suspended_count")
            + pl.col("missing_count")
            + pl.col("conflict_count")
        )
        .cast(pl.Int32)
        .alias("member_count")
    )
    sec_df = sec_df.with_columns(
        [
            pl.when(pl.col("member_count") > 0)
            .then(
                (pl.col("active_count") + pl.col("suspended_count")).cast(pl.Float64)
                / pl.col("member_count").cast(pl.Float64)
            )
            .otherwise(None)
            .alias("coverage_ratio"),
            (
                (pl.col("member_count") >= SECTOR_MIN_MEMBER_COUNT)
                & (
                    (pl.col("active_count") + pl.col("suspended_count"))
                    * SECTOR_MIN_COVERAGE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_COVERAGE_NUM
                )
                & (
                    pl.col("active_count") * SECTOR_MIN_ACTIVE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_ACTIVE_NUM
                )
            ).alias("_cov_ok"),
            pl.when((pl.col("active_count") + pl.col("suspended_count")) > 0)
            .then(
                pl.col("_sum_pct").fill_null(0.0)
                / (pl.col("active_count") + pl.col("suspended_count")).cast(pl.Float64)
            )
            .otherwise(None)
            .alias("_ret_s"),
            pl.when(pl.col("active_count") > 0)
            .then(
                pl.col("_up_cnt").cast(pl.Float64)
                / pl.col("active_count").cast(pl.Float64)
            )
            .otherwise(None)
            .alias("breadth"),
            pl.when(pl.col("_ma20_den") > 0)
            .then(
                pl.col("_ma20_num").cast(pl.Float64)
                / pl.col("_ma20_den").cast(pl.Float64)
            )
            .otherwise(None)
            .alias("ma20_width"),
            pl.when(pl.col("_sum_amt").is_not_null() & (pl.col("_sum_amt") > 0.0))
            .then(pl.col("_max_amt") / pl.col("_sum_amt"))
            .otherwise(None)
            .alias("top1_amount_concentration"),
            (
                (pl.col("member_count") >= SECTOR_MIN_MEMBER_COUNT)
                & (
                    (pl.col("active_count") + pl.col("suspended_count"))
                    * SECTOR_MIN_COVERAGE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_COVERAGE_NUM
                )
                & (
                    pl.col("active_count") * SECTOR_MIN_ACTIVE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_ACTIVE_NUM
                )
                & (pl.col("_ret5_cnt") > 0)
            ).alias("_rs5_elig"),
            (
                (pl.col("member_count") >= SECTOR_MIN_MEMBER_COUNT)
                & (
                    (pl.col("active_count") + pl.col("suspended_count"))
                    * SECTOR_MIN_COVERAGE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_COVERAGE_NUM
                )
                & (
                    pl.col("active_count") * SECTOR_MIN_ACTIVE_DEN
                    >= pl.col("member_count") * SECTOR_MIN_ACTIVE_NUM
                )
                & (pl.col("_ret20_cnt") > 0)
            ).alias("_rs20_elig"),
        ]
    )

    # 5) 20 核并行计算同层级 rs5_pct / rs20_pct（纯当日 W1，零跨日依赖）
    sec_df = sec_df.sort(["sector_level", "trade_date", "sector_code"])
    rs5_pct_arr = _compute_group_midrank_series(
        sec_df,
        value_col="_mean_ret5",
        eligible_col="_rs5_elig",
        min_pool=RRG_MIN_SECTOR_POOL,
    )
    rs20_pct_arr = _compute_group_midrank_series(
        sec_df,
        value_col="_mean_ret20",
        eligible_col="_rs20_elig",
        min_pool=RRG_MIN_SECTOR_POOL,
    )
    return sec_df.with_columns(
        [
            pl.Series("rs5_pct", rs5_pct_arr, dtype=pl.Float64).fill_nan(None),
            pl.Series("rs20_pct", rs20_pct_arr, dtype=pl.Float64).fill_nan(None),
        ]
    ).select(list(_SECTOR_BASE_SCHEMA.keys()))


def compute_sector_rrg_from_base(
    *,
    sector_base_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    index_daily_df: pl.DataFrame | None = None,
    sw_classify_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    limit_commonality_df: pl.DataFrame | None = None,
    benchmark_index_code: str | None = None,
    target_dates: list[date] | None = None,
) -> pl.DataFrame:
    """消费行业级基础聚合表直推全历史 L1/L2 自定义 RRG、合并涨停共性并结算 W1 价格主线分。

    当指定 `target_dates` 时，RRG 仍基于全历史行业矩阵零误差直推，仅在出表前切片 `target_dates`
    以避免对历史日执行冗余 join 与重复评分。
    """
    if sector_base_df.is_empty():
        return create_empty_polars_df("sector_daily_metrics")

    open_dates = _extract_open_sessions(trade_cal_df)
    if not open_dates:
        open_dates = sorted(
            d
            for d in sector_base_df.select(pl.col("trade_date").cast(pl.Date))
            .unique()
            .to_series()
            .to_list()
            if isinstance(d, date)
        )
    if not open_dates:
        return create_empty_polars_df("sector_daily_metrics")

    sec_df = sector_base_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("sector_level").cast(pl.String),
            pl.col("sector_code").cast(pl.String),
        ]
    )

    # 6) 仅对 L1 / L2 执行全历史项目自定义 RRG 递推与稳健标准化（L3 全部 11 列恒 NULL）
    bench_code = benchmark_index_code or get_primary_market_index_code()
    bench_close = _extract_benchmark_closes(index_daily_df, open_dates, bench_code)
    n_days = len(open_dates)
    date_map_df = pl.DataFrame(
        {"trade_date": open_dates, "_ci": list(range(n_days))},
        schema={"trade_date": pl.Date, "_ci": pl.Int32},
    )

    t_filter_list = sorted(set(target_dates)) if target_dates is not None else None
    rrg_result_frames: list[pl.DataFrame] = []
    for rrg_lvl in ("L1", "L2"):
        sub_l = sec_df.filter(pl.col("sector_level") == rrg_lvl)
        if sub_l.is_empty():
            continue
        sec_codes = sorted(
            sub_l.select(pl.col("sector_code").cast(pl.String))
            .unique()
            .to_series()
            .to_list()
        )
        n_sec = len(sec_codes)
        code_map_df = pl.DataFrame(
            {"sector_code": sec_codes, "_ri": list(range(n_sec))},
            schema={"sector_code": pl.String, "_ri": pl.Int32},
        )
        sub_idx = (
            sub_l.select(
                [
                    "trade_date",
                    pl.col("sector_code").cast(pl.String),
                    "_cov_ok",
                    "_ret_s",
                ]
            )
            .join(code_map_df, on="sector_code", how="left")
            .join(date_map_df, on="trade_date", how="left")
        )
        ri_all = sub_idx["_ri"].fill_null(-1).to_numpy()
        ci_all = sub_idx["_ci"].fill_null(-1).to_numpy()
        valid_pos = (ri_all >= 0) & (ci_all >= 0)
        ri_v = ri_all[valid_pos]
        ci_v = ci_all[valid_pos]

        cov_ok_mat = np.zeros((n_sec, n_days), dtype=np.bool_)
        ret_s_mat = np.full((n_sec, n_days), np.nan, dtype=np.float64)
        cov_vals = sub_idx["_cov_ok"].fill_null(False).to_numpy()
        ret_vals = sub_idx["_ret_s"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
        cov_ok_mat[ri_v, ci_v] = cov_vals[valid_pos]
        ret_s_mat[ri_v, ci_v] = ret_vals[valid_pos]

        idx_mat, r_raw_mat, m_raw_mat, q_obs_mat, _bench_ready_day = (
            _compute_rrg_series_matrix_nb(
                cov_ok_mat,
                ret_s_mat,
                bench_close,
                RRG_MAX_GAP_SESSIONS,
                RRG_EMA_SHORT,
                RRG_EMA_LONG,
                RRG_MOM_LAG,
                RRG_MOM_SMOOTH,
                RRG_INIT_INDEX_VAL,
                RRG_INIT_RS_VAL,
            )
        )
        r_ratio_mat, r_mom_mat, quad_mat, prev_quad_mat, streak_mat = (
            _standardize_rrg_layer_nb(
                r_raw_mat,
                m_raw_mat,
                q_obs_mat,
                RRG_MIN_SECTOR_POOL,
                RRG_MAD_SCALE,
                RRG_WINSOR_SIGMA,
                RRG_Z_CLIP,
                RRG_EPS,
                RRG_CENTER_LINE,
                RRG_SCALE_MULT,
            )
        )

        # 若指定 target_dates，仅抽取目标日期对应的 RRG 行，零历史行物化开销
        if t_filter_list is not None:
            sub_idx = sub_idx.filter(pl.col("trade_date").is_in(t_filter_list))
            ri_all = sub_idx["_ri"].fill_null(-1).to_numpy()
            ci_all = sub_idx["_ci"].fill_null(-1).to_numpy()
            valid_pos = (ri_all >= 0) & (ci_all >= 0)
            ri_v = ri_all[valid_pos]
            ci_v = ci_all[valid_pos]

        m_rows = sub_idx.height
        out_idx = np.full(m_rows, np.nan, dtype=np.float64)
        out_r_raw = np.full(m_rows, np.nan, dtype=np.float64)
        out_m_raw = np.full(m_rows, np.nan, dtype=np.float64)
        out_r_ratio = np.full(m_rows, np.nan, dtype=np.float64)
        out_r_mom = np.full(m_rows, np.nan, dtype=np.float64)
        out_q_code = np.zeros(m_rows, dtype=np.int8)
        out_pq_code = np.zeros(m_rows, dtype=np.int8)
        out_streak = np.zeros(m_rows, dtype=np.int32)
        out_warmup_fb = np.zeros(m_rows, dtype=np.bool_)

        out_idx[valid_pos] = idx_mat[ri_v, ci_v]
        out_r_raw[valid_pos] = r_raw_mat[ri_v, ci_v]
        out_m_raw[valid_pos] = m_raw_mat[ri_v, ci_v]
        out_r_ratio[valid_pos] = r_ratio_mat[ri_v, ci_v]
        out_r_mom[valid_pos] = r_mom_mat[ri_v, ci_v]
        out_q_code[valid_pos] = quad_mat[ri_v, ci_v]
        out_pq_code[valid_pos] = prev_quad_mat[ri_v, ci_v]
        out_streak[valid_pos] = streak_mat[ri_v, ci_v]
        obs_v = q_obs_mat[ri_v, ci_v]
        out_warmup_fb[valid_pos] = (obs_v > 0) & (obs_v < RRG_MIN_QUALIFIED_OBS_FULL)

        def _quad_expr(arr_q: np.ndarray, name: str) -> pl.Expr:
            qs = pl.Series(f"_{name}", arr_q, dtype=pl.Int8)
            return (
                pl.when(qs == _QUAD_LEADING)
                .then(pl.lit("LEADING"))
                .when(qs == _QUAD_WEAKENING)
                .then(pl.lit("WEAKENING"))
                .when(qs == _QUAD_LAGGING)
                .then(pl.lit("LAGGING"))
                .when(qs == _QUAD_IMPROVING)
                .then(pl.lit("IMPROVING"))
                .otherwise(pl.lit("UNKNOWN"))
                .alias(name)
            )

        rrg_result_frames.append(
            sub_idx.select(["trade_date", "sector_code"]).with_columns(
                [
                    pl.lit(rrg_lvl).alias("sector_level"),
                    pl.Series("sector_index_val", out_idx, dtype=pl.Float64).fill_nan(
                        None
                    ),
                    pl.Series("rs_raw", out_r_raw, dtype=pl.Float64).fill_nan(None),
                    pl.Series("rs_momentum_raw", out_m_raw, dtype=pl.Float64).fill_nan(
                        None
                    ),
                    pl.Series("rs_ratio", out_r_ratio, dtype=pl.Float64).fill_nan(None),
                    pl.Series("rs_momentum", out_r_mom, dtype=pl.Float64).fill_nan(
                        None
                    ),
                    _quad_expr(out_q_code, "rrg_quadrant"),
                    _quad_expr(out_pq_code, "rrg_prev_quadrant"),
                    pl.Series("rrg_quadrant_streak", out_streak, dtype=pl.Int32),
                    pl.Series("_rrg_warmup_fallback", out_warmup_fb, dtype=pl.Boolean),
                ]
            )
        )

    if t_filter_list is not None:
        sec_df = sec_df.filter(pl.col("trade_date").is_in(t_filter_list))
    if sec_df.is_empty():
        return create_empty_polars_df("sector_daily_metrics")

    if rrg_result_frames:
        rrg_df = pl.concat(rrg_result_frames, how="vertical_relaxed")
        sec_df = sec_df.join(
            rrg_df, on=["trade_date", "sector_level", "sector_code"], how="left"
        )
    else:
        sec_df = sec_df.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("sector_index_val"),
                pl.lit(None, dtype=pl.Float64).alias("rs_raw"),
                pl.lit(None, dtype=pl.Float64).alias("rs_momentum_raw"),
                pl.lit(None, dtype=pl.Float64).alias("rs_ratio"),
                pl.lit(None, dtype=pl.Float64).alias("rs_momentum"),
                pl.when(pl.col("sector_level").is_in(["L1", "L2"]))
                .then(pl.lit("UNKNOWN"))
                .otherwise(pl.lit(None, dtype=pl.String))
                .alias("rrg_quadrant"),
                pl.when(pl.col("sector_level").is_in(["L1", "L2"]))
                .then(pl.lit("UNKNOWN"))
                .otherwise(pl.lit(None, dtype=pl.String))
                .alias("rrg_prev_quadrant"),
                pl.lit(None, dtype=pl.Int32).alias("rrg_quadrant_streak"),
                pl.lit(False, dtype=pl.Boolean).alias("_rrg_warmup_fallback"),
            ]
        )

    # 7) 左连接 Step 2 行业涨停共性与跨日演化列
    limit_cols_defaults: list[tuple[str, pl.DataType]] = [
        ("limit_up_count", pl.Int32),
        ("limit_up_count_ex_st", pl.Int32),
        ("expected_limit_up", pl.Float64),
        ("excess_limit_up", pl.Float64),
        ("expected_limit_up_ex_st", pl.Float64),
        ("excess_limit_up_ex_st", pl.Float64),
        ("commonality_lift", pl.Float64),
        ("commonality_lift_ex_st", pl.Float64),
        ("evolution_status", pl.String),
        ("evolution_continued", pl.Int32),
        ("evolution_added", pl.Int32),
        ("evolution_left", pl.Int32),
        ("evolution_migrated_in", pl.Int32),
        ("evolution_migrated_out", pl.Int32),
        ("evolution_streak_days", pl.Int32),
        ("evolution_continued_ex_st", pl.Int32),
        ("evolution_added_ex_st", pl.Int32),
        ("evolution_left_ex_st", pl.Int32),
        ("evolution_migrated_in_ex_st", pl.Int32),
        ("evolution_migrated_out_ex_st", pl.Int32),
        ("evolution_streak_days_ex_st", pl.Int32),
    ]
    if limit_commonality_df is not None and not limit_commonality_df.is_empty():
        lim_src = (
            limit_commonality_df.filter(
                pl.col("trade_date").cast(pl.Date).is_in(t_filter_list)
            )
            if t_filter_list is not None
            else limit_commonality_df
        )
        lim_sel = [
            pl.col("trade_date").cast(pl.Date),
            pl.col("sector_level").cast(pl.String),
            pl.col("sector_code").cast(pl.String),
        ]
        for cname, dtype in limit_cols_defaults:
            if cname in lim_src.columns:
                lim_sel.append(pl.col(cname).cast(dtype))
            else:
                lim_sel.append(pl.lit(None, dtype=dtype).alias(cname))
        lim_clean = lim_src.select(lim_sel).unique(
            subset=["trade_date", "sector_level", "sector_code"], keep="last"
        )
        sec_df = sec_df.join(
            lim_clean, on=["trade_date", "sector_level", "sector_code"], how="left"
        )
    else:
        sec_df = sec_df.with_columns(
            [
                pl.lit(None, dtype=dtype).alias(cname)
                for cname, dtype in limit_cols_defaults
            ]
        )

    # 8) 附加行业名称与 M4 占位列，结算 Step 3 价格基础主线分 sector_price_strength
    name_map = _build_sector_name_map(sw_classify_df, sw_members_df)
    if name_map:
        name_df = pl.DataFrame(
            [
                {"sector_level": k[0], "sector_code": k[1], "sector_name": v}
                for k, v in name_map.items()
            ],
            schema={
                "sector_level": pl.String,
                "sector_code": pl.String,
                "sector_name": pl.String,
            },
        )
        sec_df = sec_df.join(name_df, on=["sector_level", "sector_code"], how="left")
    else:
        sec_df = sec_df.with_columns(pl.lit(None, dtype=pl.String).alias("sector_name"))

    sec_df = sec_df.with_columns(
        [
            pl.lit(None, dtype=pl.Float64).alias("sector_price_strength"),
            pl.lit(None, dtype=pl.Float64).alias("sector_strength_score"),
            pl.lit(None, dtype=pl.UInt8).alias("sector_score_coverage_mask"),
            pl.lit(None, dtype=pl.Float64).alias("moneyflow_net_yuan"),
            pl.lit(None, dtype=pl.Float64).alias("moneyflow_covered_amount"),
            pl.lit(None, dtype=pl.Float64).alias("moneyflow_net_ratio"),
            pl.lit(None, dtype=pl.Float64).alias("median_pe_ttm_pct5y"),
        ]
    )

    sec_df = _apply_dual_track_sector_scores(
        sec_df,
        compute_price_strength=True,
        compute_full_strength=False,
    )

    # 9) 强制保证 L3 全部 11 列恒为 NULL，并按官方 Schema 精确输出
    l3_mask = pl.col("sector_level") == "L3"
    sec_df = sec_df.with_columns(
        [
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_index_val"))
            .alias("sector_index_val"),
            pl.when(l3_mask).then(None).otherwise(pl.col("rs_raw")).alias("rs_raw"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("rs_momentum_raw"))
            .alias("rs_momentum_raw"),
            pl.when(l3_mask).then(None).otherwise(pl.col("rs_ratio")).alias("rs_ratio"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("rs_momentum"))
            .alias("rs_momentum"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("rrg_quadrant"))
            .alias("rrg_quadrant"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("rrg_prev_quadrant"))
            .alias("rrg_prev_quadrant"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("rrg_quadrant_streak"))
            .alias("rrg_quadrant_streak"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_price_strength"))
            .alias("sector_price_strength"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_strength_score"))
            .alias("sector_strength_score"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_score_coverage_mask"))
            .alias("sector_score_coverage_mask"),
        ]
    )

    final_cols = [
        "trade_date",
        "sector_level",
        "sector_code",
        "sector_name",
        "member_count",
        "active_count",
        "suspended_count",
        "missing_count",
        "conflict_count",
        "coverage_ratio",
        "rs5_pct",
        "rs20_pct",
        "breadth",
        "ma20_width",
        "top1_amount_concentration",
        "sector_index_val",
        "rs_raw",
        "rs_momentum_raw",
        "rs_ratio",
        "rs_momentum",
        "rrg_quadrant",
        "rrg_prev_quadrant",
        "rrg_quadrant_streak",
        "sector_price_strength",
        "sector_strength_score",
        "sector_score_coverage_mask",
        "limit_up_count",
        "limit_up_count_ex_st",
        "expected_limit_up",
        "excess_limit_up",
        "expected_limit_up_ex_st",
        "excess_limit_up_ex_st",
        "commonality_lift",
        "commonality_lift_ex_st",
        "evolution_status",
        "evolution_continued",
        "evolution_added",
        "evolution_left",
        "evolution_migrated_in",
        "evolution_migrated_out",
        "evolution_streak_days",
        "evolution_continued_ex_st",
        "evolution_added_ex_st",
        "evolution_left_ex_st",
        "evolution_migrated_in_ex_st",
        "evolution_migrated_out_ex_st",
        "evolution_streak_days_ex_st",
        "moneyflow_net_yuan",
        "moneyflow_covered_amount",
        "moneyflow_net_ratio",
        "median_pe_ttm_pct5y",
    ]
    out_df = sec_df.select(final_cols).sort(
        ["trade_date", "sector_level", "sector_code"]
    )
    return sanitize_df(out_df, "sector_daily_metrics")


def compute_sector_daily_metrics(
    *,
    cross_section_df: pl.DataFrame,
    price_features_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    sw_classify_df: pl.DataFrame | None = None,
    trade_cal_df: pl.DataFrame,
    index_daily_df: pl.DataFrame | None = None,
    limit_commonality_df: pl.DataFrame | None = None,
    sw_pit_result: SwPitMembershipResult | None = None,
    benchmark_index_code: str | None = None,
    sector_levels: Sequence[str] = ("L1", "L2", "L3"),
    open_end_date: date | None = None,
) -> pl.DataFrame:
    """计算全历史（L1/L2/L3）申万 PIT 行业五分母、基础指标、L1/L2 自定义 RRG 与 W1 价格主线分。"""
    base_df = aggregate_sector_daily_base(
        cross_section_df=cross_section_df,
        price_features_df=price_features_df,
        sw_members_df=sw_members_df,
        sw_pit_result=sw_pit_result,
        sector_levels=sector_levels,
        open_end_date=open_end_date,
    )
    if base_df.is_empty():
        return create_empty_polars_df("sector_daily_metrics")
    return compute_sector_rrg_from_base(
        sector_base_df=base_df,
        trade_cal_df=trade_cal_df,
        index_daily_df=index_daily_df,
        sw_classify_df=sw_classify_df,
        sw_members_df=sw_members_df,
        limit_commonality_df=limit_commonality_df,
        benchmark_index_code=benchmark_index_code,
    )


def compute_sector_daily_metrics_incremental(
    *,
    parent_sector_metrics_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    price_features_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    sw_classify_df: pl.DataFrame | None = None,
    trade_cal_df: pl.DataFrame,
    index_daily_df: pl.DataFrame | None = None,
    limit_commonality_df: pl.DataFrame | None = None,
    sw_pit_result: SwPitMembershipResult | None = None,
    benchmark_index_code: str | None = None,
    sector_levels: Sequence[str] = ("L1", "L2", "L3"),
    open_end_date: date | None = None,
    target_dates: list[date] | None = None,
    missing_hist_cs_loader: Any = None,
) -> pl.DataFrame:
    """日更 Step 3 轻推入口（R2-P1-11）：复用父快照 ~24.7 万行行业历史直推 L1/L2 RRG，零 825 万行个股重载。

    工作机理：
    1) 仅对本轮新增/脏日个股（常规 1 日 = 5,500 行）聚合行业五分母与 `_ret_s`；
    2) 从父快照 `sector_daily_metrics`（`< min_new_date` 的 L1/L2 行业行）反推历史 `_ret_s`；
    3) 自动检测罕见的「历史日原缺基准、本轮补齐基准」场景，仅按缺日通过 `missing_hist_cs_loader(dates)`
       精准补算缺日行业 `_ret_s`，常规场景 0 次回读个股历史；
    4) 拼接历史 + 新日行业基数，全历史直推 L1/L2 RRG，并仅输出目标日期完整行业指标。
    """
    new_base = aggregate_sector_daily_base(
        cross_section_df=cross_section_df,
        price_features_df=price_features_df,
        sw_members_df=sw_members_df,
        sw_pit_result=sw_pit_result,
        sector_levels=sector_levels,
        open_end_date=open_end_date,
    )
    if new_base.is_empty():
        return create_empty_polars_df("sector_daily_metrics")

    min_new_date = new_base["trade_date"].min()
    if (
        parent_sector_metrics_df is None
        or parent_sector_metrics_df.is_empty()
        or not isinstance(min_new_date, date)
    ):
        return compute_sector_rrg_from_base(
            sector_base_df=new_base,
            trade_cal_df=trade_cal_df,
            index_daily_df=index_daily_df,
            sw_classify_df=sw_classify_df,
            sw_members_df=sw_members_df,
            limit_commonality_df=limit_commonality_df,
            benchmark_index_code=benchmark_index_code,
            target_dates=target_dates,
        )

    open_dates = _extract_open_sessions(trade_cal_df)
    if not open_dates:
        return compute_sector_rrg_from_base(
            sector_base_df=new_base,
            trade_cal_df=trade_cal_df,
            index_daily_df=index_daily_df,
            sw_classify_df=sw_classify_df,
            sw_members_df=sw_members_df,
            limit_commonality_df=limit_commonality_df,
            benchmark_index_code=benchmark_index_code,
            target_dates=target_dates,
        )

    hist_l12 = (
        parent_sector_metrics_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("sector_level").cast(pl.String),
                pl.col("sector_code").cast(pl.String),
                pl.col("member_count").cast(pl.Int32).fill_null(0),
                pl.col("active_count").cast(pl.Int32).fill_null(0),
                pl.col("suspended_count").cast(pl.Int32).fill_null(0),
                pl.col("missing_count").cast(pl.Int32).fill_null(0)
                if "missing_count" in parent_sector_metrics_df.columns
                else pl.lit(0, dtype=pl.Int32).alias("missing_count"),
                pl.col("conflict_count").cast(pl.Int32).fill_null(0)
                if "conflict_count" in parent_sector_metrics_df.columns
                else pl.lit(0, dtype=pl.Int32).alias("conflict_count"),
                pl.col("sector_index_val").cast(pl.Float64),
            ]
        )
        .filter(
            (pl.col("trade_date") < min_new_date)
            & pl.col("sector_level").is_in(["L1", "L2"])
        )
        .unique(subset=["trade_date", "sector_level", "sector_code"], keep="last")
    )
    if hist_l12.is_empty():
        return compute_sector_rrg_from_base(
            sector_base_df=new_base,
            trade_cal_df=trade_cal_df,
            index_daily_df=index_daily_df,
            sw_classify_df=sw_classify_df,
            sw_members_df=sw_members_df,
            limit_commonality_df=limit_commonality_df,
            benchmark_index_code=benchmark_index_code,
            target_dates=target_dates,
        )

    hist_l12 = hist_l12.with_columns(
        (
            (pl.col("member_count") >= SECTOR_MIN_MEMBER_COUNT)
            & (
                (pl.col("active_count") + pl.col("suspended_count"))
                * SECTOR_MIN_COVERAGE_DEN
                >= pl.col("member_count") * SECTOR_MIN_COVERAGE_NUM
            )
            & (
                pl.col("active_count") * SECTOR_MIN_ACTIVE_DEN
                >= pl.col("member_count") * SECTOR_MIN_ACTIVE_NUM
            )
        ).alias("_cov_ok")
    )

    bench_code = benchmark_index_code or get_primary_market_index_code()
    bench_close = _extract_benchmark_closes(index_daily_df, open_dates, bench_code)
    n_days = len(open_dates)
    hist_end_col = int(sum(1 for d in open_dates if d < min_new_date))
    date_map_df = pl.DataFrame(
        {"trade_date": open_dates, "_ci": list(range(n_days))},
        schema={"trade_date": pl.Date, "_ci": pl.Int32},
    )

    reconstructed_parts: list[pl.DataFrame] = []
    missing_hist_dates_set: set[date] = set()
    for rrg_lvl in ("L1", "L2"):
        sub_h = hist_l12.filter(pl.col("sector_level") == rrg_lvl)
        if sub_h.is_empty():
            continue
        sec_codes = sorted(sub_h["sector_code"].unique().to_list())
        n_sec = len(sec_codes)
        code_map_df = pl.DataFrame(
            {"sector_code": sec_codes, "_ri": list(range(n_sec))},
            schema={"sector_code": pl.String, "_ri": pl.Int32},
        )
        sub_idx = sub_h.join(code_map_df, on="sector_code", how="left").join(
            date_map_df, on="trade_date", how="left"
        )
        ri_all = sub_idx["_ri"].fill_null(-1).to_numpy()
        ci_all = sub_idx["_ci"].fill_null(-1).to_numpy()
        valid_pos = (ri_all >= 0) & (ci_all >= 0) & (ci_all < hist_end_col)
        ri_v = ri_all[valid_pos]
        ci_v = ci_all[valid_pos]

        cov_mat = np.zeros((n_sec, n_days), dtype=np.bool_)
        idx_mat = np.full((n_sec, n_days), np.nan, dtype=np.float64)
        cov_mat[ri_v, ci_v] = sub_idx["_cov_ok"].fill_null(False).to_numpy()[valid_pos]
        idx_mat[ri_v, ci_v] = (
            sub_idx["sector_index_val"]
            .cast(pl.Float64)
            .fill_null(float("nan"))
            .to_numpy()[valid_pos]
        )

        hist_ret_mat, miss_mask, seg_start_mask = _reconstruct_hist_ret_s_from_index_nb(
            cov_mat, idx_mat, bench_close, RRG_MAX_GAP_SESSIONS, hist_end_col
        )
        for t_i_raw in np.flatnonzero(miss_mask):
            t_i = int(t_i_raw)
            missing_hist_dates_set.add(open_dates[t_i])
            # 域1 P1-01：若某历史日 t_i 补齐后在 <= RRG_MAX_GAP_SESSIONS + 1 会话内桥接了
            # 父快照原分段首日 t'（seg_start_mask 为真，反推 ret_s=0.0），必须同步重算 t' 真实日收益
            win_hi = min(hist_end_col, t_i + RRG_MAX_GAP_SESSIONS + 2)
            for t_nxt in range(t_i + 1, win_hi):
                if bool(np.any(seg_start_mask[:, t_nxt])):
                    missing_hist_dates_set.add(open_dates[t_nxt])

        out_ret = np.full(sub_idx.height, np.nan, dtype=np.float64)
        out_ret[valid_pos] = hist_ret_mat[ri_v, ci_v]

        reconstructed_parts.append(
            sub_idx.select(
                [
                    "trade_date",
                    "sector_level",
                    "sector_code",
                    "member_count",
                    "active_count",
                    "suspended_count",
                    "missing_count",
                    "conflict_count",
                    "_cov_ok",
                ]
            )
            .with_columns(
                [
                    pl.lit(None, dtype=pl.Float64).alias("coverage_ratio"),
                    pl.Series("_ret_s", out_ret, dtype=pl.Float64).fill_nan(None),
                    pl.lit(None, dtype=pl.Float64).alias("breadth"),
                    pl.lit(None, dtype=pl.Float64).alias("ma20_width"),
                    pl.lit(None, dtype=pl.Float64).alias("top1_amount_concentration"),
                    pl.lit(None, dtype=pl.Float64).alias("rs5_pct"),
                    pl.lit(None, dtype=pl.Float64).alias("rs20_pct"),
                ]
            )
            .select(list(_SECTOR_BASE_SCHEMA.keys()))
        )

    hist_base = (
        pl.concat(reconstructed_parts, how="vertical")
        if reconstructed_parts
        else pl.DataFrame(schema=_SECTOR_BASE_SCHEMA)
    )

    # 极罕见历史基准补齐兜底：仅精准回读那极少数缺基准历史日及紧邻原分段首日的个股 4 列补算 `_ret_s`
    if missing_hist_dates_set:
        miss_dates_sorted = sorted(missing_hist_dates_set)
        if missing_hist_cs_loader is None:
            raise ValueError(
                f"MISSING_HIST_CS_LOADER_REQUIRED: 检测到 {len(miss_dates_sorted)} 个历史补基准/邻接首日"
                f"（样例 {miss_dates_sorted[:3]}）缺失父快照净值但未提供 missing_hist_cs_loader，"
                "拒绝静默使用残缺历史收益推算 RRG"
            )
        miss_cs_df = missing_hist_cs_loader(miss_dates_sorted)
        if miss_cs_df is not None and not miss_cs_df.is_empty():
            miss_base = aggregate_sector_daily_base(
                cross_section_df=miss_cs_df,
                price_features_df=None,
                sw_members_df=sw_members_df,
                sector_levels=("L1", "L2"),
                open_end_date=open_end_date,
            )
            if not miss_base.is_empty():
                hist_base = pl.concat(
                    [
                        hist_base.filter(
                            ~pl.col("trade_date").is_in(miss_dates_sorted)
                        ),
                        miss_base,
                    ],
                    how="vertical",
                )

    combined_base = (
        pl.concat([hist_base, new_base], how="vertical")
        if not hist_base.is_empty()
        else new_base
    )
    eff_targets = (
        sorted(set(target_dates))
        if target_dates is not None
        else sorted(new_base["trade_date"].unique().to_list())
    )
    return compute_sector_rrg_from_base(
        sector_base_df=combined_base,
        trade_cal_df=trade_cal_df,
        index_daily_df=index_daily_df,
        sw_classify_df=sw_classify_df,
        sw_members_df=sw_members_df,
        limit_commonality_df=limit_commonality_df,
        benchmark_index_code=benchmark_index_code,
        target_dates=eff_targets,
    )


def finalize_sector_strength_with_m4(
    sector_df: pl.DataFrame,
    *,
    moneyflow_covered_active_df: pl.DataFrame | None = None,
    moneyflow_min_coverage: float = SECTOR_MONEYFLOW_MIN_COVERAGE,
) -> pl.DataFrame:
    """Step 4 W2 资金流回填后，结算 L1/L2 完整 `sector_strength_score` 与更新 `sector_score_coverage_mask`。

    约束（TDD §4.2 / §5.1）：
    - 仅 L1/L2 结算；L3 11 列始终保持 NULL；
    - 严格要求 4 块齐全（RRG/预热代位 + 广度 + W2 行业资金[覆盖率 `moneyflow_covered_active / active_count >= 0.80`] + 涨停聚集），
      缺资金或覆盖率不足 0.80 时 `sector_strength_score = NULL` 且清除 bit4，绝不重归一；
    - 保留原 `sector_price_strength` 与 `bit0/bit1` 语义，无损幂等可重跑。
    """
    if sector_df.is_empty():
        return create_empty_polars_df("sector_daily_metrics")

    work = sector_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("sector_level").cast(pl.String),
            pl.col("sector_code").cast(pl.String),
        ]
    )

    if (
        moneyflow_covered_active_df is not None
        and not moneyflow_covered_active_df.is_empty()
    ):
        cov_sub = moneyflow_covered_active_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("sector_level").cast(pl.String),
                pl.col("sector_code").cast(pl.String),
                pl.col("moneyflow_covered_active").cast(pl.Int32),
            ]
        ).unique(subset=["trade_date", "sector_level", "sector_code"], keep="last")
        work = work.join(
            cov_sub, on=["trade_date", "sector_level", "sector_code"], how="left"
        )
        # 用精确比较检查 covered_active / active_count >= moneyflow_min_coverage
        if abs(moneyflow_min_coverage - 0.80) < 1e-12:
            mf_cov_expr = (
                (pl.col("active_count") > 0)
                & pl.col("moneyflow_covered_active").is_not_null()
                & (pl.col("moneyflow_covered_active") * 5 >= pl.col("active_count") * 4)
            )
        else:
            mf_cov_expr = (
                (pl.col("active_count") > 0)
                & pl.col("moneyflow_covered_active").is_not_null()
                & (
                    pl.col("moneyflow_covered_active").cast(pl.Float64)
                    >= pl.col("active_count").cast(pl.Float64)
                    * float(moneyflow_min_coverage)
                )
            )
        work = work.with_columns(mf_cov_expr.alias("_mf_cov_ok"))
    else:
        # 严格 fail-closed：未提供有效覆盖家数表时无法证明 moneyflow_covered_active / active_count >= 0.80，
        # 严禁静默旁路覆盖率门禁结算完整主线分！
        work = work.with_columns(pl.lit(False, dtype=pl.Boolean).alias("_mf_cov_ok"))

    out = _apply_dual_track_sector_scores(
        work,
        compute_price_strength=False,
        compute_full_strength=True,
        moneyflow_cov_ok_col="_mf_cov_ok",
    )

    drop_tmp = [
        c for c in ("_mf_cov_ok", "moneyflow_covered_active") if c in out.columns
    ]
    if drop_tmp:
        out = out.drop(drop_tmp)

    # 再次兜底 L3 11 列恒 NULL
    l3_mask = pl.col("sector_level") == "L3"
    out = out.with_columns(
        [
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_price_strength"))
            .alias("sector_price_strength"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_strength_score"))
            .alias("sector_strength_score"),
            pl.when(l3_mask)
            .then(None)
            .otherwise(pl.col("sector_score_coverage_mask"))
            .alias("sector_score_coverage_mask"),
        ]
    )
    return sanitize_df(
        out.sort(["trade_date", "sector_level", "sector_code"]),
        "sector_daily_metrics",
    )


__all__ = [
    "RRG_MIN_QUALIFIED_OBS_FULL",
    "RRG_MIN_QUALIFIED_OBS_MOM_LAG",
    "RRG_MIN_QUALIFIED_OBS_RAW",
    "aggregate_sector_daily_base",
    "compute_sector_daily_metrics",
    "compute_sector_daily_metrics_incremental",
    "compute_sector_rrg_from_base",
    "finalize_sector_strength_with_m4",
]
