"""Pro V2（V3.2 精简现代架构）Numba 20 核并行价格双管道、连续量价原语与相对市场加速核。

严格对齐 TDD FINAL V3.2 §4.1：
1. 彻底废除 D0_SESSION_R2 第三管道与 hfq_atr20_prev；
2. 管道 A（TECH_ACTUAL_R1，遇 SUSPENDED 跳过不清空，遇 DATA_MISSING/非在市/非法 OHLC 清空）：
   - hfq_ma5/10/20/60/120/250、hfq_atr20（21 根 ACTUAL 算 20 个相邻 TR）；
   - hfq_prior_high20 / hfq_prior_low20（严格不含今日前 20 根 ACTUAL）；
   - amount_ma20（严格不含今日前 20 根 ACTUAL 均成交额）、amount_ratio20；
   - clv（RAW 整数分精确计算并钳位 [0,1]，一字板按当日有效 pct_chg 裁决）；
   - bias20_atr、ma20_slope_atr（第 25 根 ACTUAL 起算）、pos60（60 根箱体位置 [0,1]）；
   - dist_to_high20（hfq_close/hfq_prior_high20 - 1）、volatility20（20 个对数收益样本标准差 ddof=1）；
   - range_ratio20（(HHV5-LLV5)/(HHV20-LLV20)）、ma_bull（三态 int8）；
3. 管道 B（CROSS_SESSION_R1，官方交易日历端点 T 与 T-k，端点全 ACTUAL 且中间无缺口障碍）：
   - ret1 / ret3 / ret5 / ret20 / ret60 / ret120。
"""

from __future__ import annotations

import math

import numpy as np

from stock_a.pro_v2.compute.thresholds import (
    CORE_REL_MARKET_MAX_MISSING_RATIO,
    PRICE_BIAS20_ATR_MIN_RATIO,
    PRICE_POS60_MIN_RANGE_RATIO,
)

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _decorator(fn):
            return fn

        return _decorator

    prange = range  # type: ignore[assignment]

STATE_MISSING_OR_UNKNOWN: int = 0
STATE_ACTUAL: int = 1
STATE_SUSPENDED: int = 2
STATE_OUTSIDE_LISTING: int = 3


@njit(inline="always")
def _is_valid_ohlc_nb(o: float, h: float, low: float, c: float) -> bool:
    if not (
        math.isfinite(o)
        and math.isfinite(h)
        and math.isfinite(low)
        and math.isfinite(c)
    ):
        return False
    if o <= 0.0 or h <= 0.0 or low <= 0.0 or c <= 0.0:
        return False
    if low > h or low > o or low > c or o > h or c > h:
        return False
    return True


@njit(inline="always")
def _compute_clv_raw_fen_nb(
    raw_h: float, raw_l: float, raw_c: float, pct_chg: float
) -> float:
    """利用同日 adj_factor>0 恒约分性质，以 RAW 整数分计算 clv ∈ [0, 1]，杜绝 HFQ 浮点临界翻转。"""
    if not (math.isfinite(raw_h) and math.isfinite(raw_l) and math.isfinite(raw_c)):
        return np.nan
    if raw_h <= 0.0 or raw_l <= 0.0 or raw_c <= 0.0:
        return np.nan
    if raw_c > raw_h or raw_c < raw_l or raw_l > raw_h:
        return np.nan
    h_fen = math.floor(raw_h * 100.0 + 0.5)
    l_fen = math.floor(raw_l * 100.0 + 0.5)
    c_fen = math.floor(raw_c * 100.0 + 0.5)
    if c_fen > h_fen or c_fen < l_fen or l_fen > h_fen:
        return np.nan
    span = h_fen - l_fen
    if span > 0.0:
        val = (c_fen - l_fen) / span
        if val < 0.0:
            return 0.0
        if val > 1.0:
            return 1.0
        return val
    # 一字板 H == L：按当日有效 pct_chg 裁决
    if not math.isfinite(pct_chg):
        return np.nan
    if pct_chg > 0.0:
        return 1.0
    if pct_chg < 0.0:
        return 0.0
    return 0.5


@njit
def _compute_symbol_dual_pipeline_slice_nb(
    states: np.ndarray,
    raw_high: np.ndarray,
    raw_low: np.ndarray,
    raw_close: np.ndarray,
    raw_pre_close: np.ndarray,
    raw_amount: np.ndarray,
    raw_pct_chg: np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    s: int,
    e: int,
    out_ma5: np.ndarray,
    out_ma10: np.ndarray,
    out_ma20: np.ndarray,
    out_ma60: np.ndarray,
    out_ma120: np.ndarray,
    out_ma250: np.ndarray,
    out_atr20: np.ndarray,
    out_prior_high20: np.ndarray,
    out_prior_low20: np.ndarray,
    out_ret1: np.ndarray,
    out_ret3: np.ndarray,
    out_ret5: np.ndarray,
    out_ret20: np.ndarray,
    out_ret60: np.ndarray,
    out_ret120: np.ndarray,
    out_amount_ma20: np.ndarray,
    out_amount_ratio20: np.ndarray,
    out_clv: np.ndarray,
    out_bias20_atr: np.ndarray,
    out_ma20_slope_atr: np.ndarray,
    out_pos60: np.ndarray,
    out_dist_to_high20: np.ndarray,
    out_volatility20: np.ndarray,
    out_range_ratio20: np.ndarray,
    out_ma_bull: np.ndarray,
    bias_min_ratio: float,
    pos60_min_ratio: float,
) -> None:
    """单只股票在切片 [s, e) 上同时完成管道 B（官方会话端点收益）与管道 A（ACTUAL 连续原语）。"""
    m = e - s
    if m == 0:
        return

    # --- 1) 管道 B（CROSS_SESSION_R1）：固定官方会话端点收益 ret1/3/5/20/60/120 ---
    barrier = np.empty(m + 1, dtype=np.int32)
    barrier[0] = 0
    valid_actual = np.zeros(m, dtype=np.bool_)
    for loc in range(m):
        idx = s + loc
        st = states[idx]
        if st == STATE_ACTUAL:
            ok = _is_valid_ohlc_nb(
                hfq_open[idx], hfq_high[idx], hfq_low[idx], hfq_close[idx]
            )
            valid_actual[loc] = ok
            is_bar = 0 if ok else 1
        elif st == STATE_SUSPENDED:
            is_bar = 0
        else:
            is_bar = 1
        barrier[loc + 1] = barrier[loc] + is_bar

    for loc in range(m):
        if not valid_actual[loc]:
            continue
        idx = s + loc
        c_cur = hfq_close[idx]
        if loc >= 1 and valid_actual[loc - 1] and barrier[loc + 1] == barrier[loc - 1]:
            out_ret1[idx] = c_cur / hfq_close[idx - 1] - 1.0
        if loc >= 3 and valid_actual[loc - 3] and barrier[loc + 1] == barrier[loc - 3]:
            out_ret3[idx] = c_cur / hfq_close[idx - 3] - 1.0
        if loc >= 5 and valid_actual[loc - 5] and barrier[loc + 1] == barrier[loc - 5]:
            out_ret5[idx] = c_cur / hfq_close[idx - 5] - 1.0
        if (
            loc >= 20
            and valid_actual[loc - 20]
            and barrier[loc + 1] == barrier[loc - 20]
        ):
            out_ret20[idx] = c_cur / hfq_close[idx - 20] - 1.0
        if (
            loc >= 60
            and valid_actual[loc - 60]
            and barrier[loc + 1] == barrier[loc - 60]
        ):
            out_ret60[idx] = c_cur / hfq_close[idx - 60] - 1.0
        if (
            loc >= 120
            and valid_actual[loc - 120]
            and barrier[loc + 1] == barrier[loc - 120]
        ):
            out_ret120[idx] = c_cur / hfq_close[idx - 120] - 1.0

    # --- 2) 管道 A（TECH_ACTUAL_R1）：沿无缺口 ACTUAL 序列推进 ---
    act_c = np.empty(m, dtype=np.float64)
    act_h = np.empty(m, dtype=np.float64)
    act_l = np.empty(m, dtype=np.float64)
    act_tr = np.empty(m, dtype=np.float64)
    act_logr = np.empty(m, dtype=np.float64)
    act_amt = np.empty(m, dtype=np.float64)
    act_ma20_hist = np.empty(m, dtype=np.float64)
    act_c_pref = np.empty(m + 1, dtype=np.float64)
    act_c_pref[0] = 0.0
    act_len = 0

    for loc in range(m):
        idx = s + loc
        st = states[idx]
        if st == STATE_SUSPENDED:
            continue
        if st != STATE_ACTUAL or not valid_actual[loc]:
            act_len = 0
            continue

        h_i = hfq_high[idx]
        l_i = hfq_low[idx]
        c_i = hfq_close[idx]
        a_i = raw_amount[idx]

        # TR 与相邻 ACTUAL 对数收益
        if act_len >= 1:
            prev_c = act_c[act_len - 1]
            d1 = h_i - l_i
            d2 = abs(h_i - prev_c)
            d3 = abs(l_i - prev_c)
            tr_i = d1 if d1 >= d2 else d2
            if d3 > tr_i:
                tr_i = d3
            logr_i = math.log(c_i / prev_c)
        else:
            tr_i = np.nan
            logr_i = np.nan

        act_c[act_len] = c_i
        act_h[act_len] = h_i
        act_l[act_len] = l_i
        act_tr[act_len] = tr_i
        act_logr[act_len] = logr_i
        act_amt[act_len] = a_i if (math.isfinite(a_i) and a_i >= 0.0) else np.nan
        act_c_pref[act_len + 1] = act_c_pref[act_len] + c_i
        act_len += 1

        # CLV（RAW 整数分，一字板按有效 pct_chg 裁决：ret1 优先，缺失回退 raw_close/raw_pre_close-1 或 daily.pct_chg）
        eff_pct = out_ret1[idx]
        if not math.isfinite(eff_pct):
            rc = raw_close[idx]
            rpc = raw_pre_close[idx]
            if math.isfinite(rc) and math.isfinite(rpc) and rc > 0.0 and rpc > 0.0:
                eff_pct = rc / rpc - 1.0
            elif math.isfinite(raw_pct_chg[idx]):
                eff_pct = raw_pct_chg[idx]
        out_clv[idx] = _compute_clv_raw_fen_nb(
            raw_high[idx], raw_low[idx], raw_close[idx], eff_pct
        )

        # MA5/10/20/60/120/250（利用高精度前缀和 O(1) 计算）
        ma5_v = np.nan
        ma10_v = np.nan
        ma20_v = np.nan
        if act_len >= 5:
            ma5_v = (act_c_pref[act_len] - act_c_pref[act_len - 5]) * 0.2
            out_ma5[idx] = ma5_v
        if act_len >= 10:
            ma10_v = (act_c_pref[act_len] - act_c_pref[act_len - 10]) * 0.1
            out_ma10[idx] = ma10_v
        if act_len >= 20:
            ma20_v = (act_c_pref[act_len] - act_c_pref[act_len - 20]) * 0.05
            out_ma20[idx] = ma20_v
        act_ma20_hist[act_len - 1] = ma20_v
        if act_len >= 60:
            out_ma60[idx] = (act_c_pref[act_len] - act_c_pref[act_len - 60]) / 60.0
        if act_len >= 120:
            out_ma120[idx] = (act_c_pref[act_len] - act_c_pref[act_len - 120]) / 120.0
        if act_len >= 250:
            out_ma250[idx] = (act_c_pref[act_len] - act_c_pref[act_len - 250]) / 250.0

        # ma_bull = (hfq_close > hfq_ma20) AND (hfq_ma5 > hfq_ma10) AND (hfq_ma10 > hfq_ma20)
        if math.isfinite(ma5_v) and math.isfinite(ma10_v) and math.isfinite(ma20_v):
            out_ma_bull[idx] = (
                1 if (c_i > ma20_v and ma5_v > ma10_v and ma10_v > ma20_v) else 0
            )

        # range_ratio20 = (HHV5 - LLV5) / (HHV20 - LLV20)（含今日 5/20 根 ACTUAL）
        if act_len >= 20:
            hh5 = act_h[act_len - 1]
            ll5 = act_l[act_len - 1]
            for k in range(act_len - 5, act_len - 1):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh5:
                    hh5 = hk
                if lk < ll5:
                    ll5 = lk
            hh20 = hh5
            ll20 = ll5
            for k in range(act_len - 20, act_len - 5):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh20:
                    hh20 = hk
                if lk < ll20:
                    ll20 = lk
            denom20 = hh20 - ll20
            if denom20 > 1e-12 * c_i:
                out_range_ratio20[idx] = (hh5 - ll5) / denom20

        # 严格前 20 根不含今日（act_len >= 21）：prior_high20 / prior_low20 / dist_to_high20 / amount_ma20 / amount_ratio20 / ATR20 / bias20_atr / volatility20
        if act_len >= 21:
            p_start = act_len - 21
            p_end = act_len - 1
            ph20 = act_h[p_start]
            pl20 = act_l[p_start]
            amt_sum = 0.0
            amt_ok = True
            for k in range(p_start, p_end):
                hk = act_h[k]
                lk = act_l[k]
                if hk > ph20:
                    ph20 = hk
                if lk < pl20:
                    pl20 = lk
                ak = act_amt[k]
                if not math.isfinite(ak):
                    amt_ok = False
                else:
                    amt_sum += ak

            out_prior_high20[idx] = ph20
            out_prior_low20[idx] = pl20
            if ph20 > 0.0:
                out_dist_to_high20[idx] = c_i / ph20 - 1.0

            if amt_ok:
                amt_mean = amt_sum * 0.05
                out_amount_ma20[idx] = amt_mean
                if amt_mean > 0.0 and math.isfinite(a_i) and a_i >= 0.0:
                    out_amount_ratio20[idx] = a_i / amt_mean

            # ATR20：最近 20 个相邻 TR 均值
            tr_sum = 0.0
            tr_ok = True
            for k in range(act_len - 20, act_len):
                tk = act_tr[k]
                if not math.isfinite(tk):
                    tr_ok = False
                    break
                tr_sum += tk
            atr20_v = tr_sum * 0.05 if tr_ok else np.nan
            out_atr20[idx] = atr20_v

            if math.isfinite(atr20_v) and atr20_v > bias_min_ratio * c_i:
                if math.isfinite(ma20_v):
                    out_bias20_atr[idx] = (c_i - ma20_v) / atr20_v
                # ma20_slope_atr：第 25 根 ACTUAL（act_len >= 25）起算
                if act_len >= 25:
                    prev_ma20 = act_ma20_hist[act_len - 6]
                    if math.isfinite(prev_ma20) and math.isfinite(ma20_v):
                        out_ma20_slope_atr[idx] = (ma20_v - prev_ma20) / atr20_v

            # volatility20：最近 20 个相邻 ACTUAL 对数收益样本标准差（ddof=1）
            lr_sum = 0.0
            lr_ok = True
            for k in range(act_len - 20, act_len):
                rk = act_logr[k]
                if not math.isfinite(rk):
                    lr_ok = False
                    break
                lr_sum += rk
            if lr_ok:
                lr_mean = lr_sum * 0.05
                sq_sum = 0.0
                for k in range(act_len - 20, act_len):
                    diff = act_logr[k] - lr_mean
                    sq_sum += diff * diff
                out_volatility20[idx] = math.sqrt(sq_sum / 19.0)

        # pos60：含今日最近 60 根 ACTUAL 箱体相对位置 [0, 1]
        if act_len >= 60:
            hh60 = act_h[act_len - 60]
            ll60 = act_l[act_len - 60]
            for k in range(act_len - 59, act_len):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh60:
                    hh60 = hk
                if lk < ll60:
                    ll60 = lk
            span60 = hh60 - ll60
            if span60 > pos60_min_ratio * c_i:
                p60 = (c_i - ll60) / span60
                if p60 < 0.0:
                    p60 = 0.0
                elif p60 > 1.0:
                    p60 = 1.0
                out_pos60[idx] = p60


@njit(parallel=True, cache=True)
def compute_dual_pipeline_batch_nb(
    states: np.ndarray,
    raw_high: np.ndarray,
    raw_low: np.ndarray,
    raw_close: np.ndarray,
    raw_pre_close: np.ndarray,
    raw_amount: np.ndarray,
    raw_pct_chg: np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    starts: np.ndarray,
    ends: np.ndarray,
    bias_min_ratio: float = PRICE_BIAS20_ATR_MIN_RATIO,
    pos60_min_ratio: float = PRICE_POS60_MIN_RANGE_RATIO,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
]:
    """20 核按股并行计算全市场价格双管道与原子特征。"""
    n = states.shape[0]
    out_ma5 = np.full(n, np.nan, dtype=np.float64)
    out_ma10 = np.full(n, np.nan, dtype=np.float64)
    out_ma20 = np.full(n, np.nan, dtype=np.float64)
    out_ma60 = np.full(n, np.nan, dtype=np.float64)
    out_ma120 = np.full(n, np.nan, dtype=np.float64)
    out_ma250 = np.full(n, np.nan, dtype=np.float64)
    out_atr20 = np.full(n, np.nan, dtype=np.float64)
    out_prior_high20 = np.full(n, np.nan, dtype=np.float64)
    out_prior_low20 = np.full(n, np.nan, dtype=np.float64)
    out_ret1 = np.full(n, np.nan, dtype=np.float64)
    out_ret3 = np.full(n, np.nan, dtype=np.float64)
    out_ret5 = np.full(n, np.nan, dtype=np.float64)
    out_ret20 = np.full(n, np.nan, dtype=np.float64)
    out_ret60 = np.full(n, np.nan, dtype=np.float64)
    out_ret120 = np.full(n, np.nan, dtype=np.float64)
    out_amount_ma20 = np.full(n, np.nan, dtype=np.float64)
    out_amount_ratio20 = np.full(n, np.nan, dtype=np.float64)
    out_clv = np.full(n, np.nan, dtype=np.float64)
    out_bias20_atr = np.full(n, np.nan, dtype=np.float64)
    out_ma20_slope_atr = np.full(n, np.nan, dtype=np.float64)
    out_pos60 = np.full(n, np.nan, dtype=np.float64)
    out_dist_to_high20 = np.full(n, np.nan, dtype=np.float64)
    out_volatility20 = np.full(n, np.nan, dtype=np.float64)
    out_range_ratio20 = np.full(n, np.nan, dtype=np.float64)
    out_ma_bull = np.full(n, -1, dtype=np.int8)

    n_syms = starts.shape[0]
    for g in prange(n_syms):
        _compute_symbol_dual_pipeline_slice_nb(
            states,
            raw_high,
            raw_low,
            raw_close,
            raw_pre_close,
            raw_amount,
            raw_pct_chg,
            hfq_open,
            hfq_high,
            hfq_low,
            hfq_close,
            starts[g],
            ends[g],
            out_ma5,
            out_ma10,
            out_ma20,
            out_ma60,
            out_ma120,
            out_ma250,
            out_atr20,
            out_prior_high20,
            out_prior_low20,
            out_ret1,
            out_ret3,
            out_ret5,
            out_ret20,
            out_ret60,
            out_ret120,
            out_amount_ma20,
            out_amount_ratio20,
            out_clv,
            out_bias20_atr,
            out_ma20_slope_atr,
            out_pos60,
            out_dist_to_high20,
            out_volatility20,
            out_range_ratio20,
            out_ma_bull,
            bias_min_ratio,
            pos60_min_ratio,
        )
    return (
        out_ma5,
        out_ma10,
        out_ma20,
        out_ma60,
        out_ma120,
        out_ma250,
        out_atr20,
        out_prior_high20,
        out_prior_low20,
        out_ret1,
        out_ret3,
        out_ret5,
        out_ret20,
        out_ret60,
        out_ret120,
        out_amount_ma20,
        out_amount_ratio20,
        out_clv,
        out_bias20_atr,
        out_ma20_slope_atr,
        out_pos60,
        out_dist_to_high20,
        out_volatility20,
        out_range_ratio20,
        out_ma_bull,
    )


@njit
def _compute_symbol_dual_pipeline_sparse_slice_nb(
    states: np.ndarray,
    raw_high: np.ndarray,
    raw_low: np.ndarray,
    raw_close: np.ndarray,
    raw_pre_close: np.ndarray,
    raw_amount: np.ndarray,
    raw_pct_chg: np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    out_pos: np.ndarray,
    s: int,
    e: int,
    out_ma5: np.ndarray,
    out_ma10: np.ndarray,
    out_ma20: np.ndarray,
    out_ma60: np.ndarray,
    out_ma120: np.ndarray,
    out_ma250: np.ndarray,
    out_atr20: np.ndarray,
    out_prior_high20: np.ndarray,
    out_prior_low20: np.ndarray,
    out_ret1: np.ndarray,
    out_ret3: np.ndarray,
    out_ret5: np.ndarray,
    out_ret20: np.ndarray,
    out_ret60: np.ndarray,
    out_ret120: np.ndarray,
    out_amount_ma20: np.ndarray,
    out_amount_ratio20: np.ndarray,
    out_clv: np.ndarray,
    out_bias20_atr: np.ndarray,
    out_ma20_slope_atr: np.ndarray,
    out_pos60: np.ndarray,
    out_dist_to_high20: np.ndarray,
    out_volatility20: np.ndarray,
    out_range_ratio20: np.ndarray,
    out_ma_bull: np.ndarray,
    bias_min_ratio: float,
    pos60_min_ratio: float,
) -> None:
    """单股稀疏尾段双管道核：预热行仅推进 O(1) 状态，仅对 out_pos[idx]>=0 执行全量指标输出（0-ULP 等价）。"""
    m = e - s
    if m <= 0:
        return
    # 若该股切片内无任何输出行，整股直接跳过
    has_any_out = False
    for loc in range(m):
        if out_pos[s + loc] >= 0:
            has_any_out = True
            break
    if not has_any_out:
        return

    barrier = np.empty(m + 1, dtype=np.int32)
    barrier[0] = 0
    valid_actual = np.zeros(m, dtype=np.bool_)
    for loc in range(m):
        idx = s + loc
        st = states[idx]
        if st == STATE_ACTUAL:
            ok = _is_valid_ohlc_nb(
                hfq_open[idx], hfq_high[idx], hfq_low[idx], hfq_close[idx]
            )
            valid_actual[loc] = ok
            is_bar = 0 if ok else 1
        elif st == STATE_SUSPENDED:
            is_bar = 0
        else:
            is_bar = 1
        barrier[loc + 1] = barrier[loc] + is_bar

    for loc in range(m):
        idx = s + loc
        p = out_pos[idx]
        if p < 0 or not valid_actual[loc]:
            continue
        c_cur = hfq_close[idx]
        if loc >= 1 and valid_actual[loc - 1] and barrier[loc + 1] == barrier[loc - 1]:
            out_ret1[p] = c_cur / hfq_close[idx - 1] - 1.0
        if loc >= 3 and valid_actual[loc - 3] and barrier[loc + 1] == barrier[loc - 3]:
            out_ret3[p] = c_cur / hfq_close[idx - 3] - 1.0
        if loc >= 5 and valid_actual[loc - 5] and barrier[loc + 1] == barrier[loc - 5]:
            out_ret5[p] = c_cur / hfq_close[idx - 5] - 1.0
        if (
            loc >= 20
            and valid_actual[loc - 20]
            and barrier[loc + 1] == barrier[loc - 20]
        ):
            out_ret20[p] = c_cur / hfq_close[idx - 20] - 1.0
        if (
            loc >= 60
            and valid_actual[loc - 60]
            and barrier[loc + 1] == barrier[loc - 60]
        ):
            out_ret60[p] = c_cur / hfq_close[idx - 60] - 1.0
        if (
            loc >= 120
            and valid_actual[loc - 120]
            and barrier[loc + 1] == barrier[loc - 120]
        ):
            out_ret120[p] = c_cur / hfq_close[idx - 120] - 1.0

    act_c = np.empty(m, dtype=np.float64)
    act_h = np.empty(m, dtype=np.float64)
    act_l = np.empty(m, dtype=np.float64)
    act_tr = np.empty(m, dtype=np.float64)
    act_logr = np.empty(m, dtype=np.float64)
    act_amt = np.empty(m, dtype=np.float64)
    act_ma20_hist = np.empty(m, dtype=np.float64)
    act_c_pref = np.empty(m + 1, dtype=np.float64)
    act_c_pref[0] = 0.0
    act_len = 0

    for loc in range(m):
        idx = s + loc
        st = states[idx]
        if st == STATE_SUSPENDED:
            continue
        if st != STATE_ACTUAL or not valid_actual[loc]:
            act_len = 0
            continue

        h_i = hfq_high[idx]
        l_i = hfq_low[idx]
        c_i = hfq_close[idx]
        a_i = raw_amount[idx]

        if act_len >= 1:
            prev_c = act_c[act_len - 1]
            d1 = h_i - l_i
            d2 = abs(h_i - prev_c)
            d3 = abs(l_i - prev_c)
            tr_i = d1 if d1 >= d2 else d2
            if d3 > tr_i:
                tr_i = d3
            logr_i = math.log(c_i / prev_c)
        else:
            tr_i = np.nan
            logr_i = np.nan

        act_c[act_len] = c_i
        act_h[act_len] = h_i
        act_l[act_len] = l_i
        act_tr[act_len] = tr_i
        act_logr[act_len] = logr_i
        act_amt[act_len] = a_i if (math.isfinite(a_i) and a_i >= 0.0) else np.nan
        act_c_pref[act_len + 1] = act_c_pref[act_len] + c_i
        act_len += 1

        ma20_v = (
            (act_c_pref[act_len] - act_c_pref[act_len - 20]) * 0.05
            if act_len >= 20
            else np.nan
        )
        act_ma20_hist[act_len - 1] = ma20_v

        p = out_pos[idx]
        if p < 0:
            continue

        eff_pct = out_ret1[p]
        if not math.isfinite(eff_pct):
            rc = raw_close[idx]
            rpc = raw_pre_close[idx]
            if math.isfinite(rc) and math.isfinite(rpc) and rc > 0.0 and rpc > 0.0:
                eff_pct = rc / rpc - 1.0
            elif math.isfinite(raw_pct_chg[idx]):
                eff_pct = raw_pct_chg[idx]
        out_clv[p] = _compute_clv_raw_fen_nb(
            raw_high[idx], raw_low[idx], raw_close[idx], eff_pct
        )

        ma5_v = np.nan
        ma10_v = np.nan
        if act_len >= 5:
            ma5_v = (act_c_pref[act_len] - act_c_pref[act_len - 5]) * 0.2
            out_ma5[p] = ma5_v
        if act_len >= 10:
            ma10_v = (act_c_pref[act_len] - act_c_pref[act_len - 10]) * 0.1
            out_ma10[p] = ma10_v
        if act_len >= 20:
            out_ma20[p] = ma20_v
        if act_len >= 60:
            out_ma60[p] = (act_c_pref[act_len] - act_c_pref[act_len - 60]) / 60.0
        if act_len >= 120:
            out_ma120[p] = (act_c_pref[act_len] - act_c_pref[act_len - 120]) / 120.0
        if act_len >= 250:
            out_ma250[p] = (act_c_pref[act_len] - act_c_pref[act_len - 250]) / 250.0

        if math.isfinite(ma5_v) and math.isfinite(ma10_v) and math.isfinite(ma20_v):
            out_ma_bull[p] = (
                1 if (c_i > ma20_v and ma5_v > ma10_v and ma10_v > ma20_v) else 0
            )

        if act_len >= 20:
            hh5 = act_h[act_len - 1]
            ll5 = act_l[act_len - 1]
            for k in range(act_len - 5, act_len - 1):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh5:
                    hh5 = hk
                if lk < ll5:
                    ll5 = lk
            hh20 = hh5
            ll20 = ll5
            for k in range(act_len - 20, act_len - 5):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh20:
                    hh20 = hk
                if lk < ll20:
                    ll20 = lk
            denom20 = hh20 - ll20
            if denom20 > 1e-12 * c_i:
                out_range_ratio20[p] = (hh5 - ll5) / denom20

        if act_len >= 21:
            p_start = act_len - 21
            p_end = act_len - 1
            ph20 = act_h[p_start]
            pl20 = act_l[p_start]
            amt_sum = 0.0
            amt_ok = True
            for k in range(p_start, p_end):
                hk = act_h[k]
                lk = act_l[k]
                if hk > ph20:
                    ph20 = hk
                if lk < pl20:
                    pl20 = lk
                ak = act_amt[k]
                if not math.isfinite(ak):
                    amt_ok = False
                else:
                    amt_sum += ak

            out_prior_high20[p] = ph20
            out_prior_low20[p] = pl20
            if ph20 > 0.0:
                out_dist_to_high20[p] = c_i / ph20 - 1.0

            if amt_ok:
                amt_mean = amt_sum * 0.05
                out_amount_ma20[p] = amt_mean
                if amt_mean > 0.0 and math.isfinite(a_i) and a_i >= 0.0:
                    out_amount_ratio20[p] = a_i / amt_mean

            tr_sum = 0.0
            tr_ok = True
            for k in range(act_len - 20, act_len):
                tk = act_tr[k]
                if not math.isfinite(tk):
                    tr_ok = False
                    break
                tr_sum += tk
            atr20_v = tr_sum * 0.05 if tr_ok else np.nan
            out_atr20[p] = atr20_v

            if math.isfinite(atr20_v) and atr20_v > bias_min_ratio * c_i:
                if math.isfinite(ma20_v):
                    out_bias20_atr[p] = (c_i - ma20_v) / atr20_v
                if act_len >= 25:
                    prev_ma20 = act_ma20_hist[act_len - 6]
                    if math.isfinite(prev_ma20) and math.isfinite(ma20_v):
                        out_ma20_slope_atr[p] = (ma20_v - prev_ma20) / atr20_v

            lr_sum = 0.0
            lr_ok = True
            for k in range(act_len - 20, act_len):
                rk = act_logr[k]
                if not math.isfinite(rk):
                    lr_ok = False
                    break
                lr_sum += rk
            if lr_ok:
                lr_mean = lr_sum * 0.05
                sq_sum = 0.0
                for k in range(act_len - 20, act_len):
                    diff = act_logr[k] - lr_mean
                    sq_sum += diff * diff
                out_volatility20[p] = math.sqrt(sq_sum / 19.0)

        if act_len >= 60:
            hh60 = act_h[act_len - 60]
            ll60 = act_l[act_len - 60]
            for k in range(act_len - 59, act_len):
                hk = act_h[k]
                lk = act_l[k]
                if hk > hh60:
                    hh60 = hk
                if lk < ll60:
                    ll60 = lk
            span60 = hh60 - ll60
            if span60 > pos60_min_ratio * c_i:
                p60 = (c_i - ll60) / span60
                if p60 < 0.0:
                    p60 = 0.0
                elif p60 > 1.0:
                    p60 = 1.0
                out_pos60[p] = p60


@njit(parallel=True, cache=True)
def compute_dual_pipeline_sparse_nb(
    states: np.ndarray,
    raw_high: np.ndarray,
    raw_low: np.ndarray,
    raw_close: np.ndarray,
    raw_pre_close: np.ndarray,
    raw_amount: np.ndarray,
    raw_pct_chg: np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    starts: np.ndarray,
    ends: np.ndarray,
    out_pos: np.ndarray,
    n_out: int,
    bias_min_ratio: float = PRICE_BIAS20_ATR_MIN_RATIO,
    pos60_min_ratio: float = PRICE_POS60_MIN_RANGE_RATIO,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
]:
    """20 核并行稀疏尾段双管道核：仅分配 n_out 长度输出缓冲（日更 1.1 MB 替代 312 MB）。"""
    out_ma5 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma10 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma20 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma60 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma120 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma250 = np.full(n_out, np.nan, dtype=np.float64)
    out_atr20 = np.full(n_out, np.nan, dtype=np.float64)
    out_prior_high20 = np.full(n_out, np.nan, dtype=np.float64)
    out_prior_low20 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret1 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret3 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret5 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret20 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret60 = np.full(n_out, np.nan, dtype=np.float64)
    out_ret120 = np.full(n_out, np.nan, dtype=np.float64)
    out_amount_ma20 = np.full(n_out, np.nan, dtype=np.float64)
    out_amount_ratio20 = np.full(n_out, np.nan, dtype=np.float64)
    out_clv = np.full(n_out, np.nan, dtype=np.float64)
    out_bias20_atr = np.full(n_out, np.nan, dtype=np.float64)
    out_ma20_slope_atr = np.full(n_out, np.nan, dtype=np.float64)
    out_pos60 = np.full(n_out, np.nan, dtype=np.float64)
    out_dist_to_high20 = np.full(n_out, np.nan, dtype=np.float64)
    out_volatility20 = np.full(n_out, np.nan, dtype=np.float64)
    out_range_ratio20 = np.full(n_out, np.nan, dtype=np.float64)
    out_ma_bull = np.full(n_out, -1, dtype=np.int8)

    n_syms = starts.shape[0]
    for g in prange(n_syms):
        _compute_symbol_dual_pipeline_sparse_slice_nb(
            states,
            raw_high,
            raw_low,
            raw_close,
            raw_pre_close,
            raw_amount,
            raw_pct_chg,
            hfq_open,
            hfq_high,
            hfq_low,
            hfq_close,
            out_pos,
            starts[g],
            ends[g],
            out_ma5,
            out_ma10,
            out_ma20,
            out_ma60,
            out_ma120,
            out_ma250,
            out_atr20,
            out_prior_high20,
            out_prior_low20,
            out_ret1,
            out_ret3,
            out_ret5,
            out_ret20,
            out_ret60,
            out_ret120,
            out_amount_ma20,
            out_amount_ratio20,
            out_clv,
            out_bias20_atr,
            out_ma20_slope_atr,
            out_pos60,
            out_dist_to_high20,
            out_volatility20,
            out_range_ratio20,
            out_ma_bull,
            bias_min_ratio,
            pos60_min_ratio,
        )
    return (
        out_ma5,
        out_ma10,
        out_ma20,
        out_ma60,
        out_ma120,
        out_ma250,
        out_atr20,
        out_prior_high20,
        out_prior_low20,
        out_ret1,
        out_ret3,
        out_ret5,
        out_ret20,
        out_ret60,
        out_ret120,
        out_amount_ma20,
        out_amount_ratio20,
        out_clv,
        out_bias20_atr,
        out_ma20_slope_atr,
        out_pos60,
        out_dist_to_high20,
        out_volatility20,
        out_range_ratio20,
        out_ma_bull,
    )


@njit(parallel=True, cache=True)
def compute_ret120_batch_nb(
    states: np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    starts: np.ndarray,
    ends: np.ndarray,
) -> np.ndarray:
    """20 核按股并行计算管道 B 120 官方会话端点收益 ret120（供 RPS120）。"""
    n = states.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_syms = starts.shape[0]
    for g in prange(n_syms):
        s = starts[g]
        e = ends[g]
        m = e - s
        if m <= 120:
            continue
        barrier = np.empty(m + 1, dtype=np.int32)
        barrier[0] = 0
        valid_actual = np.zeros(m, dtype=np.bool_)
        for loc in range(m):
            idx = s + loc
            st = states[idx]
            if st == STATE_ACTUAL:
                ok = _is_valid_ohlc_nb(
                    hfq_open[idx], hfq_high[idx], hfq_low[idx], hfq_close[idx]
                )
                valid_actual[loc] = ok
                is_bar = 0 if ok else 1
            elif st == STATE_SUSPENDED:
                is_bar = 0
            else:
                is_bar = 1
            barrier[loc + 1] = barrier[loc] + is_bar
        for loc in range(120, m):
            if (
                valid_actual[loc]
                and valid_actual[loc - 120]
                and barrier[loc + 1] == barrier[loc - 120]
            ):
                idx = s + loc
                out[idx] = hfq_close[idx] / hfq_close[idx - 120] - 1.0
    return out


@njit(parallel=True, cache=True)
def compute_relative_market_batch_nb(
    ret_vals: np.ndarray,
    eligible_mask: np.ndarray,
    day_starts: np.ndarray,
    day_ends: np.ndarray,
    eval_day_mask: np.ndarray,
    max_missing_ratio: float = CORE_REL_MARKET_MAX_MISSING_RATIO,
) -> np.ndarray:
    """20 核按日并行计算相对市场等权超额收益（缺失率 > 20% 整日置 NaN）。"""
    n = ret_vals.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_days = day_starts.shape[0]
    for d in prange(n_days):
        if not eval_day_mask[d]:
            continue
        s = day_starts[d]
        e = day_ends[d]
        n_elig = 0
        n_known = 0
        sum_r = 0.0
        for idx in range(s, e):
            if eligible_mask[idx]:
                n_elig += 1
                v = ret_vals[idx]
                if math.isfinite(v):
                    n_known += 1
                    sum_r += v
        if n_elig == 0 or n_known == 0:
            continue
        miss_ratio = float(n_elig - n_known) / float(n_elig)
        if miss_ratio > max_missing_ratio:
            continue
        mean_r = sum_r / float(n_known)
        for idx in range(s, e):
            if eligible_mask[idx]:
                v = ret_vals[idx]
                if math.isfinite(v):
                    out[idx] = v - mean_r
    return out


__all__ = [
    "STATE_ACTUAL",
    "STATE_MISSING_OR_UNKNOWN",
    "STATE_OUTSIDE_LISTING",
    "STATE_SUSPENDED",
    "compute_dual_pipeline_batch_nb",
    "compute_dual_pipeline_sparse_nb",
    "compute_relative_market_batch_nb",
    "compute_ret120_batch_nb",
]
