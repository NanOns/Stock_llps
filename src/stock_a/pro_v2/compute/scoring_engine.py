"""【V3.2 核心引擎 2】五维量价风控灯、四维连续评分与双榜分离引擎。

严格遵循 TDD §4.3 与 PRD §3.3 全部冻结规则：
1. 作用对象：仅当日 `is_research_universe == True` 且 `bar_state == 'ACTUAL'`；
   非研究总体与停牌股全部评分、排名、`score_tier` 与 `score_coverage_mask` 恒置 NULL，
   `tech_risk_flags = 0, tech_risk_valid_mask = 0`（零假安全）。
2. 五维量价风控灯（`tech_risk_flags / tech_risk_valid_mask`）：
   - bit 0 `overextended`：`bias20_atr >= 3.0`；
   - bit 1 `ma20_broken`：`hfq_close < hfq_ma20 * 0.97`；
   - bit 2 `severe_drop`：严格 Kleene 三态 OR（`pct_chg <= -0.08` OR `is_limit_down == True`，
     `limit_regime_status in ('NO_LIMIT_REGIME', 'NO_LIMIT')` 显式映射 `is_limit_down = False`）；
   - bit 3 `high_vol_stall`：严格 Kleene 三态 AND（`bias20_atr >= 2.0 & amount_ratio20 >= 2.0 & clv < 0.40`）；
   - bit 4 `low_liquidity`：`amount_ma20 < 20_000_000.0`（不含今日前 20 日均额）。
3. 四维子分与未知隔离：
   - 动量双轨：`score_momentum_w1`（17:20 纯 W1 锁死，`sw_l2_rs20_pct` 零指数依赖）；
     `score_momentum`（W2 未就绪置 NULL，W2 就绪后第 4 项换 `sw_l2_strength_score`）；
   - 安全低拥挤：10 灯统一先合成再截断 `[0, 100]`；金融股 `cashflow_anomaly` 不适用不计未知；
     L1 缺失/冲突标 `UNKNOWN` 保守按非金融 5 灯计未知；`ALL_UNKNOWN` 或基本面已核数 `== 0` 时 `score_safety = NULL` 且 `bit1 = 0`；
   - `score_flow`：次晨 W3 `margin_detail` 未就绪前全市场（含非两融）统一置 NULL；
     W3 就绪且 W2 主力资金有效后按 5 子项有效权重归一（两融池实排 / 非两融中性 50.0）；
   - `score_fundamental`：金融/非金融分权重（均需 >= 2 项有效），90 日业绩催化 `(T-90, T]` 快报优先于预告，
     估值性价比同负/空置 NULL；同适用组中秩 `score_fundamental_group_pct`（组有效 < 5 置 NULL）。
4. 双榜分离与 5 套预设：
   - `score_price_base = 0.65*score_momentum_w1 + 0.35*score_safety_tech` 17:20 一次锁死；
   - `composite_score / composite_rank` 严格要求 `score_coverage_mask == 0b1111`（`FULL_4D`），
     稳定并列键 `(composite_score DESC, score_price_base DESC, rps20 DESC, ts_code ASC)`；
   - `apply_score_preset` 支持 5 套预设及 `LOW_RISK` 硬门槛（`unknown_risk_count == 0` 且基本面适用灯命中为 0）。
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._common import SW_FINANCIAL_L1_CODES
from stock_a.pro_v2.compute.rolling_percentiles import (
    compute_rps_cross_section_batch_nb,
)
from stock_a.pro_v2.compute.thresholds import (
    SAFETY_BIAS20_EXCESS_CAP,
    SAFETY_BIAS20_EXCESS_SLOPE,
    SAFETY_BIAS20_EXCESS_START,
    SAFETY_FUND_PENALTIES,
    SAFETY_TECH_HIT_PENALTIES,
    SAFETY_TECH_UNKNOWN_PENALTIES,
    SAFETY_UNKNOWN_DISCOUNT,
    SCORE_FLOW_WEIGHTS,
    SCORE_FUNDAMENTAL_FIN_WEIGHTS,
    SCORE_FUNDAMENTAL_MIN_GROUP_SIZE,
    SCORE_FUNDAMENTAL_MIN_VALID_ITEMS,
    SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS,
    SCORE_MARGIN_NON_ELIGIBLE_NEUTRAL,
    SCORE_MOMENTUM_MIN_VALID_ITEMS,
    SCORE_MOMENTUM_WEIGHTS,
    SCORE_PERF_CATALYST_WINDOW_DAYS,
    SCORE_POSITIVE_HIT_SCORE,
    SCORE_POSITIVE_MISS_SCORE,
    SCORE_PRESET_WEIGHTS,
    SCORE_PRICE_BASE_WEIGHTS,
    TECH_LOW_LIQUIDITY_AMOUNT_MA20,
    TECH_MA20_BROKEN_RATIO,
    TECH_OVEREXTENDED_BIAS20_ATR,
    TECH_SEVERE_DROP_PCT,
    TECH_STALL_AMOUNT_RATIO20,
    TECH_STALL_BIAS20_ATR,
    TECH_STALL_CLV_MAX,
)
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):
        def _dec(fn):
            return fn

        return _dec

    prange = range


# 内部枚举编码（Numba 零字符串分配）
_LIMIT_REGIME_UNKNOWN: int = 0
_LIMIT_REGIME_ASSESSABLE: int = 1
_LIMIT_REGIME_NO_LIMIT: int = 2

_TRI_UNKNOWN: int = -1
_TRI_FALSE: int = 0
_TRI_TRUE: int = 1

_GRP_UNKNOWN: int = 0
_GRP_NON_FINANCIAL: int = 1
_GRP_FINANCIAL: int = 2
_GRP_NAMES: tuple[str, ...] = ("UNKNOWN", "NON_FINANCIAL", "FINANCIAL")

_SAFETY_NONE: int = 0
_SAFETY_ALL_VERIFIED: int = 1
_SAFETY_PARTIAL_UNKNOWN: int = 2
_SAFETY_ALL_UNKNOWN: int = 3
_SAFETY_STATUS_NAMES: tuple[str | None, ...] = (
    None,
    "ALL_VERIFIED",
    "PARTIAL_UNKNOWN",
    "ALL_UNKNOWN",
)

_TIER_NONE: int = 0
_TIER_BASE_ONLY: int = 1
_TIER_PARTIAL_COVERAGE: int = 2
_TIER_FULL_4D: int = 3
_TIER_NAMES: tuple[str | None, ...] = (
    None,
    "BASE_ONLY",
    "PARTIAL_COVERAGE",
    "FULL_4D",
)

# 预告/快报 basis_status 明确属于未证实/不确定/冲突的集合
_UNCERTAIN_BASIS_STATUSES: frozenset[str] = frozenset(
    {
        "SAME_DAY_CONFLICT",
        "UNCERTAIN_OR_WITHDRAWN",
        "UNKNOWN_BASE",
        "MISSING_GROWTH_LOWER_BOUND",
        "MISSING_PROFIT_OR_BASE",
        "UNKNOWN",
    }
)


# =============================================================================
# 1. Numba 20 核并行数学核：五灯、安全低拥挤、90 日业绩催化、组内中秩与四维合成
# =============================================================================


@njit(inline="always")
def _midrank_group_slice_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    out: np.ndarray,
    s: int,
    e: int,
    min_valid: int,
) -> None:
    m = e - s
    if m < min_valid:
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
    if n_valid < min_valid or n_valid < 2:
        return

    q = np.empty(n_valid, dtype=np.float64)
    use_bucket = max_abs < 1e6
    inv_bp = 1e9 if use_bucket else 1.0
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
def _compute_group_midrank_by_day_nb(
    values: np.ndarray,
    eligible: np.ndarray,
    group_codes: np.ndarray,
    target_group: int,
    day_starts: np.ndarray,
    day_ends: np.ndarray,
    eval_day_mask: np.ndarray,
    min_valid: int,
) -> np.ndarray:
    """按日 20 核并行计算特定适用组内中秩分位（组有效数 < min_valid 置 NaN）。"""
    n = values.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_days = day_starts.shape[0]
    for d in prange(n_days):
        if not eval_day_mask[d]:
            continue
        s = day_starts[d]
        e = day_ends[d]
        m = e - s
        if m < min_valid:
            continue
        valid_idx = np.empty(m, dtype=np.int64)
        valid_vals = np.empty(m, dtype=np.float64)
        n_valid = 0
        max_abs = 0.0
        for loc in range(m):
            idx = s + loc
            if not eligible[idx] or group_codes[idx] != target_group:
                continue
            v = values[idx]
            if math.isfinite(v):
                valid_idx[n_valid] = idx
                valid_vals[n_valid] = v
                av = abs(v)
                if av > max_abs:
                    max_abs = av
                n_valid += 1
        if n_valid < min_valid or n_valid < 2:
            continue

        q = np.empty(n_valid, dtype=np.float64)
        use_bucket = max_abs < 1e6
        inv_bp = 1e9 if use_bucket else 1.0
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
    return out


@njit(parallel=True, cache=True)
def _compute_catalyst_scores_nb(
    pair_sym_ids: np.ndarray,
    pair_date_ords: np.ndarray,
    pair_eligible: np.ndarray,
    fe_sym_starts: np.ndarray,
    fe_sym_ends: np.ndarray,
    fe_ann_ords: np.ndarray,
    fe_end_ords: np.ndarray,
    fe_is_express: np.ndarray,
    fe_score_vals: np.ndarray,
    window_days: int,
) -> np.ndarray:
    """20 核并行按 (T - window_days, T] 左开右闭窗口选择最新有效业绩公告催化分（快报优先）。

    对单股所有落在 `(T - 90, T]` 内的公告，按 `(end_date DESC, is_express DESC, ann_date DESC)` 择优：
    - 无窗口内公告 -> NaN；
    - 选中公告为高增长/扭亏 -> 100.0；已核未命中 -> 50.0；不确定/冲突 -> NaN。
    """
    n = pair_sym_ids.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    n_syms = fe_sym_starts.shape[0]
    for i in prange(n):
        if not pair_eligible[i]:
            continue
        sid = pair_sym_ids[i]
        if sid < 0 or sid >= n_syms:
            continue
        s = fe_sym_starts[sid]
        e = fe_sym_ends[sid]
        if s >= e:
            continue
        td = pair_date_ords[i]
        min_ann_excl = td - window_days  # 严格左开：ann_date > td - 90

        best_end = -1
        best_exp = -1
        best_ann = -1
        best_score = np.nan
        found = False
        for k in range(s, e):
            ann = fe_ann_ords[k]
            if ann <= min_ann_excl or ann > td:
                continue
            end_o = fe_end_ords[k]
            exp_v = fe_is_express[k]
            if (
                not found
                or end_o > best_end
                or (end_o == best_end and exp_v > best_exp)
                or (end_o == best_end and exp_v == best_exp and ann > best_ann)
            ):
                found = True
                best_end = end_o
                best_exp = exp_v
                best_ann = ann
                best_score = fe_score_vals[k]
        if found:
            out[i] = best_score
    return out


@njit(parallel=True, cache=True)
def _compute_tech_lights_and_safety_nb(
    active_ru: np.ndarray,
    bias20_atr: np.ndarray,
    hfq_close: np.ndarray,
    hfq_ma20: np.ndarray,
    pct_chg: np.ndarray,
    raw_close: np.ndarray,
    raw_pre_close: np.ndarray,
    limit_regime_code: np.ndarray,
    is_limit_down_tri: np.ndarray,
    amount_ratio20: np.ndarray,
    clv: np.ndarray,
    amount_ma20: np.ndarray,
    risk_flags: np.ndarray,
    risk_valid_mask: np.ndarray,
    fund_group_code: np.ndarray,
    # 阈值常量
    th_overext: float,
    th_ma20_ratio: float,
    th_severe_drop: float,
    th_stall_bias: float,
    th_stall_amr: float,
    th_stall_clv: float,
    th_low_liq: float,
    bias_excess_start: float,
    bias_excess_slope: float,
    bias_excess_cap: float,
    unk_discount: float,
    pen_t_overext_unk: float,
    pen_t_ma20: float,
    pen_t_drop: float,
    pen_t_stall: float,
    pen_t_liq: float,
    pen_f_pledge: float,
    pen_f_reduc: float,
    pen_f_st: float,
    pen_f_block: float,
    pen_f_cash: float,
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
]:
    """20 核单趟并行计算五维量价风控灯与全维安全低拥挤分（先合成后截断 [0, 100]）。"""
    n = active_ru.shape[0]
    tech_flags = np.zeros(n, dtype=np.uint8)
    tech_valid = np.zeros(n, dtype=np.uint8)
    score_safety_tech = np.full(n, np.nan, dtype=np.float64)
    score_safety_known = np.full(n, np.nan, dtype=np.float64)
    score_safety_min = np.full(n, np.nan, dtype=np.float64)
    score_safety_max = np.full(n, np.nan, dtype=np.float64)
    score_safety = np.full(n, np.nan, dtype=np.float64)
    unknown_risk_cnt = np.full(n, 255, dtype=np.uint8)  # 255 表示 NULL（非研究/停牌）
    safety_status_code = np.zeros(n, dtype=np.int8)

    for i in prange(n):
        if not active_ru[i]:
            continue

        tf = 0
        tv = 0
        d_tech = 0.0
        u_tech = 0.0
        t_known = 0
        t_unk = 0

        # bit 0: overextended (bias20_atr >= 3.0) + 连续拥挤扣分
        b_atr = bias20_atr[i]
        if math.isfinite(b_atr):
            tv |= 1
            t_known += 1
            if b_atr >= th_overext:
                tf |= 1
            if b_atr > bias_excess_start:
                pen = bias_excess_slope * (b_atr - bias_excess_start)
                if pen > bias_excess_cap:
                    pen = bias_excess_cap
                d_tech += pen
        else:
            t_unk += 1
            u_tech += pen_t_overext_unk

        # bit 1: ma20_broken (hfq_close < hfq_ma20 * 0.97)
        hc = hfq_close[i]
        hm20 = hfq_ma20[i]
        if math.isfinite(hc) and hc > 0.0 and math.isfinite(hm20) and hm20 > 0.0:
            tv |= 2
            t_known += 1
            if hc < hm20 * th_ma20_ratio:
                tf |= 2
                d_tech += pen_t_ma20
        else:
            t_unk += 1
            u_tech += pen_t_ma20

        # bit 2: severe_drop (严格 Kleene 三态 OR；P0-07 定点精确比较防 23.00/25.00-1.0 浮点误差漏亮)
        pc = pct_chg[i]
        if math.isfinite(pc):
            rc = raw_close[i]
            rpc = raw_pre_close[i]
            use_raw_cmp = False
            if math.isfinite(rc) and rc > 0.0 and math.isfinite(rpc) and rpc > 0.0:
                raw_ret = (rc - rpc) / rpc
                if abs(pc - raw_ret) <= 1e-9:
                    use_raw_cmp = True
            if use_raw_cmp:
                # 仅当价格与阈值本身均为精确 <=4 位十进制小数（A 股 2-3 位原价）时走四位定点整数比较；
                # >=5 位小数（如 23.00004 / 25.0）回退无除法相消精确浮点比较 (rc - rpc) <= rpc * th，防四舍五入误亮
                rc_s = rc * 10000.0
                rpc_s = rpc * 10000.0
                th_s = th_severe_drop * 10000.0
                c_milli = math.floor(rc_s + 0.5)
                p_milli = math.floor(rpc_s + 0.5)
                th_bp = math.floor(th_s + 0.5)
                if (
                    abs(rc_s - c_milli) <= 1e-6
                    and abs(rpc_s - p_milli) <= 1e-6
                    and abs(th_s - th_bp) <= 1e-6
                ):
                    is_drop_hit = (c_milli - p_milli) * 10000.0 <= p_milli * th_bp
                else:
                    is_drop_hit = (rc - rpc) <= rpc * th_severe_drop
            else:
                # 纯 pct_chg 入口严守合同边界，不额外放宽容差
                is_drop_hit = pc <= th_severe_drop
            cond_drop = _TRI_TRUE if is_drop_hit else _TRI_FALSE
        else:
            cond_drop = _TRI_UNKNOWN

        lreg = limit_regime_code[i]
        if lreg == _LIMIT_REGIME_NO_LIMIT:
            cond_ld = _TRI_FALSE
        elif lreg == _LIMIT_REGIME_ASSESSABLE:
            cond_ld = is_limit_down_tri[i]
        else:
            cond_ld = _TRI_UNKNOWN

        if cond_drop == _TRI_TRUE or cond_ld == _TRI_TRUE:
            tv |= 4
            tf |= 4
            t_known += 1
            d_tech += pen_t_drop
        elif cond_drop == _TRI_FALSE and cond_ld == _TRI_FALSE:
            tv |= 4
            t_known += 1
        else:
            t_unk += 1
            u_tech += pen_t_drop

        # bit 3: high_vol_stall (严格 Kleene 三态 AND)
        c1 = (
            (_TRI_TRUE if b_atr >= th_stall_bias else _TRI_FALSE)
            if math.isfinite(b_atr)
            else _TRI_UNKNOWN
        )
        amr = amount_ratio20[i]
        c2 = (
            (_TRI_TRUE if amr >= th_stall_amr else _TRI_FALSE)
            if math.isfinite(amr)
            else _TRI_UNKNOWN
        )
        clv_v = clv[i]
        c3 = (
            (_TRI_TRUE if clv_v < th_stall_clv else _TRI_FALSE)
            if math.isfinite(clv_v)
            else _TRI_UNKNOWN
        )
        if c1 == _TRI_FALSE or c2 == _TRI_FALSE or c3 == _TRI_FALSE:
            tv |= 8
            t_known += 1
        elif c1 == _TRI_TRUE and c2 == _TRI_TRUE and c3 == _TRI_TRUE:
            tv |= 8
            tf |= 8
            t_known += 1
            d_tech += pen_t_stall
        else:
            t_unk += 1
            u_tech += pen_t_stall

        # bit 4: low_liquidity (amount_ma20 < 20_000_000)
        ama20 = amount_ma20[i]
        if math.isfinite(ama20) and ama20 >= 0.0:
            tv |= 16
            t_known += 1
            if ama20 < th_low_liq:
                tf |= 16
                d_tech += pen_t_liq
        else:
            t_unk += 1
            u_tech += pen_t_liq

        tech_flags[i] = tf
        tech_valid[i] = tv

        # 纯 W1 score_safety_tech（5 项全未知置 NaN）
        if t_known > 0:
            st = 100.0 - d_tech - unk_discount * u_tech
            if st < 0.0:
                st = 0.0
            elif st > 100.0:
                st = 100.0
            score_safety_tech[i] = st

        # 基本面适用灯（按 RISK_BIT_SPEC: 0=pledge, 1=reduction, 2=st, 3=block, 4=cashflow）
        rv = int(risk_valid_mask[i])
        rf = int(risk_flags[i]) & rv
        grp = fund_group_code[i]
        # 金融股仅适用前 4 灯；非金融与 UNKNOWN 保守适用 5 灯
        n_fund_lights = 4 if grp == _GRP_FINANCIAL else 5

        d_fund = 0.0
        u_fund = 0.0
        f_known = 0
        f_w4_known = 0
        f_unk = 0

        # bit 0: high_pledge (W4)
        if (rv & 1) != 0:
            f_known += 1
            f_w4_known += 1
            if (rf & 1) != 0:
                d_fund += pen_f_pledge
        else:
            f_unk += 1
            u_fund += pen_f_pledge

        # bit 1: heavy_reduction (W4)
        if (rv & 2) != 0:
            f_known += 1
            f_w4_known += 1
            if (rf & 2) != 0:
                d_fund += pen_f_reduc
        else:
            f_unk += 1
            u_fund += pen_f_reduc

        # bit 2: st_warning (W1 身份 ST，不计入 W4 财报筹码排雷就绪门禁 R2-P1-12)
        if (rv & 4) != 0:
            f_known += 1
            if (rf & 4) != 0:
                d_fund += pen_f_st
        else:
            f_unk += 1
            u_fund += pen_f_st

        # bit 3: block_discount (W4)
        if (rv & 8) != 0:
            f_known += 1
            f_w4_known += 1
            if (rf & 8) != 0:
                d_fund += pen_f_block
        else:
            f_unk += 1
            u_fund += pen_f_block

        # bit 4: cashflow_anomaly (W4，非金融与 UNKNOWN 适用)
        if n_fund_lights == 5:
            if (rv & 16) != 0:
                f_known += 1
                f_w4_known += 1
                if (rf & 16) != 0:
                    d_fund += pen_f_cash
            else:
                f_unk += 1
                u_fund += pen_f_cash

        total_unk = t_unk + f_unk
        total_known = t_known + f_known
        unknown_risk_cnt[i] = total_unk

        if total_unk == 0:
            safety_status_code[i] = _SAFETY_ALL_VERIFIED
        elif total_known == 0:
            safety_status_code[i] = _SAFETY_ALL_UNKNOWN
        else:
            safety_status_code[i] = _SAFETY_PARTIAL_UNKNOWN

        # 一律先合成再统一截断 [0, 100]
        s_known = 100.0 - d_tech - d_fund
        if s_known < 0.0:
            s_known = 0.0
        elif s_known > 100.0:
            s_known = 100.0
        score_safety_known[i] = s_known
        score_safety_max[i] = s_known

        s_min = 100.0 - d_tech - d_fund - u_tech - u_fund
        if s_min < 0.0:
            s_min = 0.0
        elif s_min > 100.0:
            s_min = 100.0
        score_safety_min[i] = s_min

        # 退化红线（R2-P1-12）：ALL_UNKNOWN 或 W4 基本面排雷适用灯已核数 == 0（仅凭 W1 ST 灯绝不绕过门禁）时置 NaN
        if total_known > 0 and f_w4_known > 0:
            s_cons = 100.0 - d_tech - d_fund - unk_discount * (u_tech + u_fund)
            if s_cons < 0.0:
                s_cons = 0.0
            elif s_cons > 100.0:
                s_cons = 100.0
            score_safety[i] = s_cons

    return (
        tech_flags,
        tech_valid,
        score_safety_tech,
        score_safety_known,
        score_safety_min,
        score_safety_max,
        score_safety,
        unknown_risk_cnt,
        safety_status_code,
    )


@njit(parallel=True, cache=True)
def _compute_four_dim_and_composite_nb(
    active_ru: np.ndarray,
    w2_ready_row: np.ndarray,
    w3_ready_row: np.ndarray,
    rps20: np.ndarray,
    rps60: np.ndarray,
    p_slope: np.ndarray,
    sw_l2_rs20_pct: np.ndarray,
    sw_l2_strength: np.ndarray,
    score_safety_tech: np.ndarray,
    score_safety: np.ndarray,
    p_flow5: np.ndarray,
    p_flow20: np.ndarray,
    p_margin: np.ndarray,
    is_margin_elig_tri: np.ndarray,
    pos_flags: np.ndarray,
    pos_valid: np.ndarray,
    fund_group_code: np.ndarray,
    f_score_arr: np.ndarray,
    p_sue: np.ndarray,
    p_neg_sloan: np.ndarray,
    pe_ttm: np.ndarray,
    pb: np.ndarray,
    pe_pct5y: np.ndarray,
    pb_pct5y: np.ndarray,
    catalyst_score: np.ndarray,
    # 权重常量
    wm_rps20: float,
    wm_rps60: float,
    wm_slope: float,
    wm_sec: float,
    mom_min_items: int,
    wf_f5: float,
    wf_f20: float,
    wf_inst: float,
    wf_margin: float,
    wf_chips: float,
    margin_non_elig_neutral: float,
    pos_hit_score: float,
    pos_miss_score: float,
    wnf_f: float,
    wnf_sue: float,
    wnf_sloan: float,
    wnf_val: float,
    wnf_cat: float,
    wfi_sue: float,
    wfi_val: float,
    wfi_cat: float,
    fund_min_items: int,
    wb_mom: float,
    wb_saf: float,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
]:
    """20 核并行计算 `score_momentum_w1`, `score_momentum`, `score_flow`, `score_fundamental`, `score_price_base`。"""
    n = active_ru.shape[0]
    s_mom_w1 = np.full(n, np.nan, dtype=np.float64)
    s_mom = np.full(n, np.nan, dtype=np.float64)
    s_flow = np.full(n, np.nan, dtype=np.float64)
    s_fund = np.full(n, np.nan, dtype=np.float64)
    s_base = np.full(n, np.nan, dtype=np.float64)

    for i in prange(n):
        if not active_ru[i]:
            continue

        # 1) 动量双轨：score_momentum_w1（纯 W1 锁死）与 score_momentum（W2 就绪后启用）
        r20 = rps20[i]
        if math.isfinite(r20):
            r60 = rps60[i]
            psl = p_slope[i]

            # W1 轨（第 4 项用 sw_l2_rs20_pct）
            w1_sum = wm_rps20 * r20
            w1_wt = wm_rps20
            w1_cnt = 1
            if math.isfinite(r60):
                w1_sum += wm_rps60 * r60
                w1_wt += wm_rps60
                w1_cnt += 1
            if math.isfinite(psl):
                w1_sum += wm_slope * psl
                w1_wt += wm_slope
                w1_cnt += 1
            l2_r20 = sw_l2_rs20_pct[i]
            if math.isfinite(l2_r20):
                w1_sum += wm_sec * l2_r20
                w1_wt += wm_sec
                w1_cnt += 1
            if w1_cnt >= mom_min_items and w1_wt > 0.0:
                s_mom_w1[i] = w1_sum / w1_wt

            # 全维轨（W2 就绪后第 4 项换 sw_l2_strength_score）
            if w2_ready_row[i]:
                m_sum = wm_rps20 * r20
                m_wt = wm_rps20
                m_cnt = 1
                if math.isfinite(r60):
                    m_sum += wm_rps60 * r60
                    m_wt += wm_rps60
                    m_cnt += 1
                if math.isfinite(psl):
                    m_sum += wm_slope * psl
                    m_wt += wm_slope
                    m_cnt += 1
                l2_str = sw_l2_strength[i]
                if math.isfinite(l2_str):
                    m_sum += wm_sec * l2_str
                    m_wt += wm_sec
                    m_cnt += 1
                if m_cnt >= mom_min_items and m_wt > 0.0:
                    s_mom[i] = m_sum / m_wt

        # W1 固定基础榜 score_price_base（两者均非空方可出分）
        mw1 = s_mom_w1[i]
        st = score_safety_tech[i]
        if math.isfinite(mw1) and math.isfinite(st):
            s_base[i] = wb_mom * mw1 + wb_saf * st

        # 2) 资金与筹码 score_flow（严格 W3 闸门 + 当日 W2 主力资金覆盖）
        if w3_ready_row[i] and w2_ready_row[i]:
            pf5 = p_flow5[i]
            pf20 = p_flow20[i]
            has_f5 = math.isfinite(pf5)
            has_f20 = math.isfinite(pf20)
            if has_f5 or has_f20:
                fl_sum = 0.0
                fl_wt = 0.0
                if has_f5:
                    fl_sum += wf_f5 * pf5
                    fl_wt += wf_f5
                if has_f20:
                    fl_sum += wf_f20 * pf20
                    fl_wt += wf_f20

                pv = int(pos_valid[i])
                pf = int(pos_flags[i]) & pv
                # bit 1: inst_net_buy_5d
                if (pv & 2) != 0:
                    inst_sc = pos_hit_score if (pf & 2) != 0 else pos_miss_score
                    fl_sum += wf_inst * inst_sc
                    fl_wt += wf_inst

                # 两融：两融标的用两融池分位，非两融赋政策中性 50.0
                m_tri = is_margin_elig_tri[i]
                if m_tri == _TRI_TRUE:
                    pm = p_margin[i]
                    if math.isfinite(pm):
                        fl_sum += wf_margin * pm
                        fl_wt += wf_margin
                elif m_tri == _TRI_FALSE:
                    fl_sum += wf_margin * margin_non_elig_neutral
                    fl_wt += wf_margin

                # 回购 (bit 0) + 户数连降 (bit 2)
                c_sum = 0.0
                c_cnt = 0
                if (pv & 1) != 0:
                    c_sum += pos_hit_score if (pf & 1) != 0 else pos_miss_score
                    c_cnt += 1
                if (pv & 4) != 0:
                    c_sum += pos_hit_score if (pf & 4) != 0 else pos_miss_score
                    c_cnt += 1
                if c_cnt > 0:
                    fl_sum += wf_chips * (c_sum / float(c_cnt))
                    fl_wt += wf_chips

                if fl_wt > 0.0:
                    s_flow[i] = fl_sum / fl_wt

        # 3) 财务与估值 score_fundamental（UNKNOWN 行业置 NULL）
        grp = fund_group_code[i]
        if grp == _GRP_NON_FINANCIAL or grp == _GRP_FINANCIAL:
            # 估值性价比（PE/PB 负值或空不计入；单有效取单值）
            pe_v = pe_ttm[i]
            pb_v = pb[i]
            pe_p = pe_pct5y[i]
            pb_p = pb_pct5y[i]
            pe_ok = (
                math.isfinite(pe_p)
                and 0.0 <= pe_p <= 1.0
                and (not math.isfinite(pe_v) or pe_v > 0.0)
            )
            pb_ok = (
                math.isfinite(pb_p)
                and 0.0 <= pb_p <= 1.0
                and (not math.isfinite(pb_v) or pb_v > 0.0)
            )
            val_sc = np.nan
            if pe_ok and pb_ok:
                val_sc = 100.0 - 0.5 * (pe_p + pb_p) * 100.0
            elif pe_ok:
                val_sc = 100.0 - pe_p * 100.0
            elif pb_ok:
                val_sc = 100.0 - pb_p * 100.0

            psue = p_sue[i]
            cat_sc = catalyst_score[i]

            fd_sum = 0.0
            fd_wt = 0.0
            fd_cnt = 0
            if grp == _GRP_NON_FINANCIAL:
                fs = f_score_arr[i]
                if math.isfinite(fs) and 0.0 <= fs <= 9.0:
                    fd_sum += wnf_f * ((fs / 9.0) * 100.0)
                    fd_wt += wnf_f
                    fd_cnt += 1
                if math.isfinite(psue):
                    fd_sum += wnf_sue * psue
                    fd_wt += wnf_sue
                    fd_cnt += 1
                psl_n = p_neg_sloan[i]
                if math.isfinite(psl_n):
                    fd_sum += wnf_sloan * psl_n
                    fd_wt += wnf_sloan
                    fd_cnt += 1
                if math.isfinite(val_sc):
                    fd_sum += wnf_val * val_sc
                    fd_wt += wnf_val
                    fd_cnt += 1
                if math.isfinite(cat_sc):
                    fd_sum += wnf_cat * cat_sc
                    fd_wt += wnf_cat
                    fd_cnt += 1
            else:
                if math.isfinite(psue):
                    fd_sum += wfi_sue * psue
                    fd_wt += wfi_sue
                    fd_cnt += 1
                if math.isfinite(val_sc):
                    fd_sum += wfi_val * val_sc
                    fd_wt += wfi_val
                    fd_cnt += 1
                if math.isfinite(cat_sc):
                    fd_sum += wfi_cat * cat_sc
                    fd_wt += wfi_cat
                    fd_cnt += 1

            if fd_cnt >= fund_min_items and fd_wt > 0.0:
                s_fund[i] = fd_sum / fd_wt

    return s_mom_w1, s_mom, s_flow, s_fund, s_base


@njit(parallel=True, cache=True)
def _assemble_coverage_and_tiers_nb(
    active_ru: np.ndarray,
    s_mom: np.ndarray,
    s_saf: np.ndarray,
    s_flw: np.ndarray,
    s_fund_pct: np.ndarray,
    s_base: np.ndarray,
    w_m: float,
    w_s: float,
    w_f: float,
    w_fd: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """20 核并行组装 `score_coverage_mask`, `score_tier`, `composite_score`, `partial_composite_score`。"""
    n = active_ru.shape[0]
    cov_mask = np.full(n, 255, dtype=np.uint8)  # 255 表示 NULL（非研究/停牌）
    tier_code = np.zeros(n, dtype=np.int8)
    comp_score = np.full(n, np.nan, dtype=np.float64)
    part_score = np.full(n, np.nan, dtype=np.float64)

    for i in prange(n):
        if not active_ru[i]:
            continue
        m_v = s_mom[i]
        s_v = s_saf[i]
        f_v = s_flw[i]
        fd_v = s_fund_pct[i]

        mask = 0
        w_sum = 0.0
        val_sum = 0.0
        if math.isfinite(m_v):
            mask |= 1
            w_sum += w_m
            val_sum += w_m * m_v
        if math.isfinite(s_v):
            mask |= 2
            w_sum += w_s
            val_sum += w_s * s_v
        if math.isfinite(f_v):
            mask |= 4
            w_sum += w_f
            val_sum += w_f * f_v
        if math.isfinite(fd_v):
            mask |= 8
            w_sum += w_fd
            val_sum += w_fd * fd_v

        cov_mask[i] = mask
        if mask == 0x0F:
            tier_code[i] = _TIER_FULL_4D
            comp_score[i] = val_sum / w_sum
        elif mask > 0:
            tier_code[i] = _TIER_PARTIAL_COVERAGE
            part_score[i] = val_sum / w_sum
        elif math.isfinite(s_base[i]):
            tier_code[i] = _TIER_BASE_ONLY

    return cov_mask, tier_code, comp_score, part_score


# =============================================================================
# 2. 辅助准备函数：预告/快报催化预处理、日期切片与稳定并列排名
# =============================================================================


def _prepare_catalyst_scores(
    work: pl.DataFrame,
    active_ru: np.ndarray,
    forecast_express_df: pl.DataFrame | None,
) -> np.ndarray:
    """用 20 核 Numba 精确计算每行 `(T - 90自然日, T]` 业绩催化分（快报优先于预告）。"""
    n = work.height
    if (
        n == 0
        or forecast_express_df is None
        or forecast_express_df.is_empty()
        or "pit_ann_date" not in forecast_express_df.columns
    ):
        return np.full(n, np.nan, dtype=np.float64)

    fe = forecast_express_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("source_kind").cast(pl.String)
            if "source_kind" in forecast_express_df.columns
            else pl.lit("FORECAST").alias("source_kind"),
            pl.col("end_date").cast(pl.Date)
            if "end_date" in forecast_express_df.columns
            else pl.col("pit_ann_date").cast(pl.Date).alias("end_date"),
            pl.col("pit_ann_date").cast(pl.Date),
            pl.col("is_high_growth").cast(pl.Boolean)
            if "is_high_growth" in forecast_express_df.columns
            else pl.lit(False).alias("is_high_growth"),
            pl.col("is_turnaround").cast(pl.Boolean)
            if "is_turnaround" in forecast_express_df.columns
            else pl.lit(False).alias("is_turnaround"),
            pl.col("basis_status").cast(pl.String)
            if "basis_status" in forecast_express_df.columns
            else pl.lit("OK").alias("basis_status"),
        ]
    ).filter(pl.col("ts_code").is_not_null() & pl.col("pit_ann_date").is_not_null())
    if fe.is_empty():
        return np.full(n, np.nan, dtype=np.float64)

    fe = fe.sort(["ts_code", "pit_ann_date"])
    fe_syms = fe["ts_code"].to_list()
    sym_to_id: dict[str, int] = {}
    fe_starts_list: list[int] = []
    fe_ends_list: list[int] = []
    if fe_syms:
        cur_sym = fe_syms[0]
        cur_start = 0
        sym_to_id[cur_sym] = 0
        for idx in range(1, len(fe_syms)):
            s = fe_syms[idx]
            if s != cur_sym:
                fe_starts_list.append(cur_start)
                fe_ends_list.append(idx)
                cur_sym = s
                cur_start = idx
                sym_to_id[cur_sym] = len(fe_starts_list)
        fe_starts_list.append(cur_start)
        fe_ends_list.append(len(fe_syms))

    fe_ann_ords = (
        fe["pit_ann_date"].to_physical().cast(pl.Int64).to_numpy() + 719163
    ).astype(np.int32)
    fe_end_raw = fe["end_date"].to_physical().cast(pl.Int64).to_numpy()
    fe_end_null = fe["end_date"].is_null().to_numpy()
    fe_end_ords = np.where(fe_end_null, fe_ann_ords, fe_end_raw + 719163).astype(
        np.int32
    )

    fe_is_exp = (
        (fe["source_kind"].str.to_uppercase() == "EXPRESS").cast(pl.Int8).to_numpy()
    )

    is_hg = fe["is_high_growth"].fill_null(False).to_numpy()
    is_tr = fe["is_turnaround"].fill_null(False).to_numpy()
    # R2-P2-12：空 basis_status 保守按 UNKNOWN 处理，严禁默认判已核未命中赋 50 分
    basis_list = fe["basis_status"].fill_null("UNKNOWN").to_list()
    fe_scores = np.full(fe.height, np.nan, dtype=np.float64)
    for k in range(fe.height):
        if is_hg[k] or is_tr[k]:
            fe_scores[k] = SCORE_POSITIVE_HIT_SCORE
        elif str(basis_list[k]).upper() not in _UNCERTAIN_BASIS_STATUSES:
            fe_scores[k] = SCORE_POSITIVE_MISS_SCORE

    sym_map_df = pl.DataFrame(
        {"ts_code": list(sym_to_id.keys()), "_fe_sid": list(sym_to_id.values())},
        schema={"ts_code": pl.String, "_fe_sid": pl.Int32},
    )
    pair_sym_ids = (
        work.select(pl.col("ts_code").cast(pl.String))
        .join(sym_map_df, on="ts_code", how="left")["_fe_sid"]
        .fill_null(-1)
        .to_numpy()
        .astype(np.int32, copy=False)
    )
    pair_date_ords = (
        work["trade_date"].cast(pl.Date).to_physical().cast(pl.Int64).to_numpy()
        + 719163
    ).astype(np.int32)

    return _compute_catalyst_scores_nb(
        pair_sym_ids,
        pair_date_ords,
        np.ascontiguousarray(active_ru, dtype=np.bool_),
        np.asarray(fe_starts_list, dtype=np.int64),
        np.asarray(fe_ends_list, dtype=np.int64),
        np.ascontiguousarray(fe_ann_ords, dtype=np.int32),
        np.ascontiguousarray(fe_end_ords, dtype=np.int32),
        np.ascontiguousarray(fe_is_exp, dtype=np.int8),
        np.ascontiguousarray(fe_scores, dtype=np.float64),
        int(SCORE_PERF_CATALYST_WINDOW_DAYS),
    )


@njit(inline="always")
def _cmp_desc_nulls_last_nb(a: float, b: float) -> int:
    """降序比较（主排序键：仅有限值有效，NaN 与 +-inf 排末）。"""
    fa = math.isfinite(a)
    fb = math.isfinite(b)
    if fa and fb:
        if a > b:
            return -1
        if a < b:
            return 1
        return 0
    if fa:
        return -1
    if fb:
        return 1
    return 0


@njit(inline="always")
def _cmp_desc_nan_last_nb(a: float, b: float) -> int:
    """降序比较（tie-breaker 键：与 Polars descending/nulls_last=True 逐位对齐，仅 NaN 排末）。"""
    na = math.isnan(a)
    nb = math.isnan(b)
    if not na and not nb:
        if a > b:
            return -1
        if a < b:
            return 1
        return 0
    if not na:
        return -1
    if not nb:
        return 1
    return 0


@njit(inline="always")
def _before_2key_nb(a: int, b: int, k1: np.ndarray, k2: np.ndarray) -> bool:
    c1 = _cmp_desc_nulls_last_nb(k1[a], k1[b])
    if c1 != 0:
        return c1 < 0
    c2 = _cmp_desc_nan_last_nb(k2[a], k2[b])
    if c2 != 0:
        return c2 < 0
    return a < b


@njit(inline="always")
def _before_3key_nb(
    a: int, b: int, k1: np.ndarray, k2: np.ndarray, k3: np.ndarray
) -> bool:
    c1 = _cmp_desc_nulls_last_nb(k1[a], k1[b])
    if c1 != 0:
        return c1 < 0
    c2 = _cmp_desc_nan_last_nb(k2[a], k2[b])
    if c2 != 0:
        return c2 < 0
    c3 = _cmp_desc_nan_last_nb(k3[a], k3[b])
    if c3 != 0:
        return c3 < 0
    return a < b


@njit(parallel=True, cache=True)
def _rank_daily_2key_nb(
    day_starts: np.ndarray,
    day_ends: np.ndarray,
    k1: np.ndarray,
    k2: np.ndarray,
) -> np.ndarray:
    """20 核按日切片原地稳定排秩（k1 DESC, k2 DESC, 行序/ts_code ASC；k1 非有限值不参排置 0）。"""
    n = k1.shape[0]
    n_days = day_starts.shape[0]
    out = np.zeros(n, dtype=np.int32)
    for d in prange(n_days):
        s = day_starts[d]
        e = day_ends[d]
        m = e - s
        if m <= 0:
            continue
        src = np.empty(m, dtype=np.int64)
        cnt = 0
        for idx in range(s, e):
            if math.isfinite(k1[idx]):
                src[cnt] = idx
                cnt += 1
        if cnt == 0:
            continue
        if cnt == 1:
            out[src[0]] = 1
            continue
        dst = np.empty(cnt, dtype=np.int64)
        width = 1
        use_src = True
        while width < cnt:
            cur_in = src if use_src else dst
            cur_out = dst if use_src else src
            left = 0
            while left < cnt:
                mid = left + width
                if mid > cnt:
                    mid = cnt
                right = mid + width
                if right > cnt:
                    right = cnt
                i = left
                j = mid
                p = left
                while i < mid and j < right:
                    if _before_2key_nb(cur_in[i], cur_in[j], k1, k2):
                        cur_out[p] = cur_in[i]
                        i += 1
                    else:
                        cur_out[p] = cur_in[j]
                        j += 1
                    p += 1
                while i < mid:
                    cur_out[p] = cur_in[i]
                    i += 1
                    p += 1
                while j < right:
                    cur_out[p] = cur_in[j]
                    j += 1
                    p += 1
                left = right
            use_src = not use_src
            width *= 2
        final_arr = src if use_src else dst
        for r_i in range(cnt):
            out[final_arr[r_i]] = r_i + 1
    return out


@njit(parallel=True, cache=True)
def _rank_daily_3key_nb(
    day_starts: np.ndarray,
    day_ends: np.ndarray,
    elig: np.ndarray,
    k1: np.ndarray,
    k2: np.ndarray,
    k3: np.ndarray,
) -> np.ndarray:
    """20 核按日切片原地稳定排秩（elig & finite(k1)，按 k1 DESC, k2 DESC, k3 DESC, ts_code ASC）。"""
    n = k1.shape[0]
    n_days = day_starts.shape[0]
    out = np.zeros(n, dtype=np.int32)
    for d in prange(n_days):
        s = day_starts[d]
        e = day_ends[d]
        m = e - s
        if m <= 0:
            continue
        src = np.empty(m, dtype=np.int64)
        cnt = 0
        for idx in range(s, e):
            if elig[idx] and math.isfinite(k1[idx]):
                src[cnt] = idx
                cnt += 1
        if cnt == 0:
            continue
        if cnt == 1:
            out[src[0]] = 1
            continue
        dst = np.empty(cnt, dtype=np.int64)
        width = 1
        use_src = True
        while width < cnt:
            cur_in = src if use_src else dst
            cur_out = dst if use_src else src
            left = 0
            while left < cnt:
                mid = left + width
                if mid > cnt:
                    mid = cnt
                right = mid + width
                if right > cnt:
                    right = cnt
                i = left
                j = mid
                p = left
                while i < mid and j < right:
                    if _before_3key_nb(cur_in[i], cur_in[j], k1, k2, k3):
                        cur_out[p] = cur_in[i]
                        i += 1
                    else:
                        cur_out[p] = cur_in[j]
                        j += 1
                    p += 1
                while i < mid:
                    cur_out[p] = cur_in[i]
                    i += 1
                    p += 1
                while j < right:
                    cur_out[p] = cur_in[j]
                    j += 1
                    p += 1
                left = right
            use_src = not use_src
            width *= 2
        final_arr = src if use_src else dst
        for r_i in range(cnt):
            out[final_arr[r_i]] = r_i + 1
    return out


def _assign_stable_daily_ranks(
    df: pl.DataFrame,
    *,
    score_col: str,
    rank_col: str,
    tie_breakers: list[tuple[str, bool]],
    eligible_expr: pl.Expr | None = None,
) -> pl.DataFrame:
    """按日分配稳定 1-based 排名（无并列抖动；不可排行为 NULL，不占名次）。"""
    work = df.with_row_index("_orig_row_idx")
    elig = pl.col(score_col).is_not_null() & pl.col(score_col).is_finite()
    if eligible_expr is not None:
        elig = elig & eligible_expr

    rank_candidates = work.filter(elig)
    if rank_candidates.is_empty():
        return df.with_columns(pl.lit(None, dtype=pl.Int32).alias(rank_col))

    sort_by = ["trade_date", score_col] + [col for col, _ in tie_breakers]
    descending = [False, True] + [desc for _, desc in tie_breakers]
    ranked = (
        rank_candidates.sort(
            by=sort_by,
            descending=descending,
            nulls_last=True,
        )
        .with_columns(
            pl.int_range(1, pl.len() + 1, dtype=pl.Int32)
            .over("trade_date")
            .alias(rank_col)
        )
        .select(["_orig_row_idx", rank_col])
    )
    out = (
        work.drop(rank_col, strict=False)
        .join(ranked, on="_orig_row_idx", how="left")
        .sort("_orig_row_idx")
        .drop("_orig_row_idx")
    )
    return out


# =============================================================================
# 3. 公开主入口：compute_cross_section_scores & apply_score_preset
# =============================================================================


def compute_cross_section_scores(
    *,
    cross_section_df: pl.DataFrame,
    price_features_df: pl.DataFrame | None = None,
    limit_daily_status_df: pl.DataFrame | None = None,
    sector_metrics_df: pl.DataFrame | None = None,
    forecast_express_df: pl.DataFrame | None = None,
    w2_ready_dates: set[date] | None = None,
    w3_ready_dates: set[date] | None = None,
    target_dates: set[date] | None = None,
) -> pl.DataFrame:
    """计算完整五维量价风控灯、四维连续评分、W1 固定基础榜与四维全齐主榜。

    参数说明：
    - `w2_ready_dates`: 显式声明哪些日期已完成 W2 资金流/行业资金物化（生产调度必须从 `wave_source_status` 传入）；
      未传时按当日存在非空 `sw_l2_strength_score / flow_5d_ratio / flow_20d_ratio / moneyflow_net_yuan` 自动推断。
    - `w3_ready_dates`: 显式声明哪些日期已完成 W3 `margin_detail` 物化（防 21:00 非两融抢跑闸门）；
      未传时仅当日存在 `is_margin_eligible == True` 或非空 `margin_net_buy_ratio` 判为 W3 就绪。
    - `target_dates`: 增量重算日期集；非目标日期保留原始记录不变。
    """
    if cross_section_df.is_empty():
        return create_empty_polars_df("daily_cross_section")

    # 增量切分：非目标日期直接保留，仅对 target_dates 执行全量向量化计算
    preserved_df: pl.DataFrame | None = None
    work_in = cross_section_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
        ]
    )
    if target_dates is not None:
        if not target_dates:
            return sanitize_df(work_in, "daily_cross_section")
        td_list = sorted(target_dates)
        preserved_df = work_in.filter(~pl.col("trade_date").is_in(td_list))
        work = work_in.filter(pl.col("trade_date").is_in(td_list))
        if work.is_empty():
            return sanitize_df(work_in, "daily_cross_section")
    else:
        work = work_in

    # 1) 关联 price_features（补 hfq_close, hfq_ma20, amount_ma20 及可选 raw_close, raw_pre_close）
    if price_features_df is not None and not price_features_df.is_empty():
        pf_cols = [
            c
            for c in (
                "hfq_close",
                "hfq_ma20",
                "amount_ma20",
                "raw_close",
                "raw_pre_close",
            )
            if c in price_features_df.columns
        ]
        if pf_cols:
            pf_sub = price_features_df.select(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                    *[pl.col(c).cast(pl.Float64).alias(f"_pf_{c}") for c in pf_cols],
                ]
            ).unique(subset=["trade_date", "ts_code"], keep="last")
            work = work.join(pf_sub, on=["trade_date", "ts_code"], how="left")
            for c in pf_cols:
                if c in work.columns:
                    work = work.with_columns(
                        pl.coalesce(
                            [pl.col(f"_pf_{c}"), pl.col(c).cast(pl.Float64)]
                        ).alias(c)
                    ).drop(f"_pf_{c}")
                else:
                    work = work.rename({f"_pf_{c}": c})

    # 2) 关联 limit_daily_status（补 limit_regime_status, is_limit_down）
    if limit_daily_status_df is not None and not limit_daily_status_df.is_empty():
        lds_sub = limit_daily_status_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("limit_regime_status").cast(pl.String).alias("_lds_regime"),
                pl.col("is_limit_down").cast(pl.Boolean).alias("_lds_is_down"),
            ]
        ).unique(subset=["trade_date", "ts_code"], keep="last")
        work = work.join(lds_sub, on=["trade_date", "ts_code"], how="left")
    else:
        work = work.with_columns(
            [
                pl.col("limit_regime_status").cast(pl.String).alias("_lds_regime")
                if "limit_regime_status" in work.columns
                else pl.lit(None, dtype=pl.String).alias("_lds_regime"),
                pl.col("is_limit_down").cast(pl.Boolean).alias("_lds_is_down")
                if "is_limit_down" in work.columns
                else pl.lit(None, dtype=pl.Boolean).alias("_lds_is_down"),
            ]
        )

    # 3) 关联 L2 行业表回填 sw_l2_* 6 列
    l2_target_cols = (
        "sw_l2_rs20_pct",
        "sw_l2_price_strength",
        "sw_l2_rrg_quadrant",
        "sw_l2_rs_ratio",
        "sw_l2_rs_momentum",
        "sw_l2_strength_score",
    )
    if sector_metrics_df is not None and not sector_metrics_df.is_empty():
        l2_src = (
            sector_metrics_df.filter(pl.col("sector_level").cast(pl.String) == "L2")
            .select(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("sector_code").cast(pl.String).alias("sw_l2_code"),
                    pl.col("rs20_pct").cast(pl.Float64).alias("sw_l2_rs20_pct"),
                    pl.col("sector_price_strength")
                    .cast(pl.Float64)
                    .alias("sw_l2_price_strength"),
                    pl.col("rrg_quadrant").cast(pl.String).alias("sw_l2_rrg_quadrant"),
                    pl.col("rs_ratio").cast(pl.Float64).alias("sw_l2_rs_ratio"),
                    pl.col("rs_momentum").cast(pl.Float64).alias("sw_l2_rs_momentum"),
                    pl.col("sector_strength_score")
                    .cast(pl.Float64)
                    .alias("sw_l2_strength_score"),
                ]
            )
            .unique(subset=["trade_date", "sw_l2_code"], keep="last")
        )
        work = work.drop([c for c in l2_target_cols if c in work.columns])
        work = work.with_columns(pl.col("sw_l2_code").cast(pl.String)).join(
            l2_src, on=["trade_date", "sw_l2_code"], how="left"
        )
    else:
        for c in l2_target_cols:
            if c not in work.columns:
                dtype = pl.String if c == "sw_l2_rrg_quadrant" else pl.Float64
                work = work.with_columns(pl.lit(None, dtype=dtype).alias(c))

    # 4) 按 (trade_date, ts_code) 排序，准备按日切片边界
    work = work.sort(["trade_date", "ts_code"])
    n = work.height

    def _f64(col_name: str) -> np.ndarray:
        if col_name not in work.columns:
            return np.full(n, np.nan, dtype=np.float64)
        return (
            work[col_name]
            .cast(pl.Float64)
            .fill_null(float("nan"))
            .to_numpy()
            .astype(np.float64, copy=False)
        )

    def _u8(col_name: str) -> np.ndarray:
        if col_name not in work.columns:
            return np.zeros(n, dtype=np.uint8)
        return (
            work[col_name]
            .cast(pl.UInt8)
            .fill_null(0)
            .to_numpy()
            .astype(np.uint8, copy=False)
        )

    is_ru = (
        work["is_research_universe"].cast(pl.Boolean).fill_null(False).to_numpy()
        if "is_research_universe" in work.columns
        else np.ones(n, dtype=np.bool_)
    )
    bar_actual = (
        (work["bar_state"].cast(pl.String) == "ACTUAL").fill_null(False).to_numpy()
        if "bar_state" in work.columns
        else np.ones(n, dtype=np.bool_)
    )
    active_ru = np.ascontiguousarray(is_ru & bar_actual, dtype=np.bool_)

    # 构造按日边界（零 Python 825 万行循环，纯 NumPy 差分定位）
    dt_phys = work["trade_date"].cast(pl.Date).to_physical().to_numpy()
    change_pts = np.flatnonzero(dt_phys[1:] != dt_phys[:-1]) + 1
    day_starts = np.empty(change_pts.shape[0] + 1, dtype=np.int64)
    day_starts[0] = 0
    day_starts[1:] = change_pts
    day_ends = np.empty_like(day_starts)
    day_ends[:-1] = change_pts
    day_ends[-1] = n
    unique_dates: list[date] = work["trade_date"].gather(day_starts.tolist()).to_list()
    n_days = len(unique_dates)
    eval_all_days = np.ones(n_days, dtype=np.bool_)

    # 解析每个日期的 W2 与 W3 就绪标志
    sw_l2_str_arr = _f64("sw_l2_strength_score")
    flow5_arr = _f64("flow_5d_ratio")
    flow20_arr = _f64("flow_20d_ratio")
    mf_net_arr = _f64("moneyflow_net_yuan")
    margin_ratio_arr = _f64("margin_net_buy_ratio")

    is_margin_elig_tri = np.full(n, _TRI_UNKNOWN, dtype=np.int8)
    if "is_margin_eligible" in work.columns:
        m_null = work["is_margin_eligible"].is_null().to_numpy()
        m_val = work["is_margin_eligible"].fill_null(False).to_numpy()
        is_margin_elig_tri = np.where(
            m_null, _TRI_UNKNOWN, np.where(m_val, _TRI_TRUE, _TRI_FALSE)
        ).astype(np.int8)

    w2_ready_row = np.zeros(n, dtype=np.bool_)
    w3_ready_row = np.zeros(n, dtype=np.bool_)
    for d_i in range(n_days):
        s_i = int(day_starts[d_i])
        e_i = int(day_ends[d_i])
        td = unique_dates[d_i]
        if w2_ready_dates is not None:
            is_w2 = td in w2_ready_dates
        else:
            is_w2 = bool(
                np.any(np.isfinite(sw_l2_str_arr[s_i:e_i]))
                or np.any(np.isfinite(flow5_arr[s_i:e_i]))
                or np.any(np.isfinite(flow20_arr[s_i:e_i]))
                or np.any(np.isfinite(mf_net_arr[s_i:e_i]))
            )
        if w3_ready_dates is not None:
            is_w3 = td in w3_ready_dates
        else:
            is_w3 = bool(
                np.any(is_margin_elig_tri[s_i:e_i] == _TRI_TRUE)
                or np.any(np.isfinite(margin_ratio_arr[s_i:e_i]))
            )
        if is_w2:
            w2_ready_row[s_i:e_i] = True
        if is_w3:
            w3_ready_row[s_i:e_i] = True

    # 5) 向量化编码限价状态、是否跌停三态与基本面适用组（零 Python 循环）
    limit_regime_code = (
        work.select(
            pl.when(pl.col("_lds_regime") == "ASSESSABLE")
            .then(pl.lit(_LIMIT_REGIME_ASSESSABLE, dtype=pl.Int8))
            .when(pl.col("_lds_regime").is_in(["NO_LIMIT_REGIME", "NO_LIMIT"]))
            .then(pl.lit(_LIMIT_REGIME_NO_LIMIT, dtype=pl.Int8))
            .otherwise(pl.lit(_LIMIT_REGIME_UNKNOWN, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy()
        .astype(np.int8, copy=False)
    )

    ld_null = work["_lds_is_down"].is_null().to_numpy()
    ld_val = work["_lds_is_down"].fill_null(False).to_numpy()
    is_limit_down_tri = np.where(
        ld_null, _TRI_UNKNOWN, np.where(ld_val, _TRI_TRUE, _TRI_FALSE)
    ).astype(np.int8)

    if "sw_l1_code" in work.columns:
        fin_l1_list = sorted(SW_FINANCIAL_L1_CODES)
        l1_s = pl.col("sw_l1_code").cast(pl.String)
        fund_group_code = (
            work.select(
                pl.when(l1_s.is_null() | (l1_s == ""))
                .then(pl.lit(_GRP_UNKNOWN, dtype=pl.Int8))
                .when(l1_s.is_in(fin_l1_list))
                .then(pl.lit(_GRP_FINANCIAL, dtype=pl.Int8))
                .otherwise(pl.lit(_GRP_NON_FINANCIAL, dtype=pl.Int8))
            )
            .to_series()
            .to_numpy()
            .astype(np.int8, copy=False)
        )
    else:
        fund_group_code = np.zeros(n, dtype=np.int8)

    # 6) 20 核单趟计算五维量价灯与安全低拥挤
    (
        tech_flags,
        tech_valid,
        score_safety_tech,
        score_safety_known,
        score_safety_min,
        score_safety_max,
        score_safety,
        unknown_risk_cnt_u8,
        safety_status_code,
    ) = _compute_tech_lights_and_safety_nb(
        active_ru,
        np.ascontiguousarray(_f64("bias20_atr"), dtype=np.float64),
        np.ascontiguousarray(_f64("hfq_close"), dtype=np.float64),
        np.ascontiguousarray(_f64("hfq_ma20"), dtype=np.float64),
        np.ascontiguousarray(_f64("pct_chg"), dtype=np.float64),
        np.ascontiguousarray(_f64("raw_close"), dtype=np.float64),
        np.ascontiguousarray(_f64("raw_pre_close"), dtype=np.float64),
        limit_regime_code,
        is_limit_down_tri,
        np.ascontiguousarray(_f64("amount_ratio20"), dtype=np.float64),
        np.ascontiguousarray(_f64("clv"), dtype=np.float64),
        np.ascontiguousarray(_f64("amount_ma20"), dtype=np.float64),
        _u8("risk_flags"),
        _u8("risk_valid_mask"),
        fund_group_code,
        TECH_OVEREXTENDED_BIAS20_ATR,
        TECH_MA20_BROKEN_RATIO,
        TECH_SEVERE_DROP_PCT,
        TECH_STALL_BIAS20_ATR,
        TECH_STALL_AMOUNT_RATIO20,
        TECH_STALL_CLV_MAX,
        TECH_LOW_LIQUIDITY_AMOUNT_MA20,
        SAFETY_BIAS20_EXCESS_START,
        SAFETY_BIAS20_EXCESS_SLOPE,
        SAFETY_BIAS20_EXCESS_CAP,
        SAFETY_UNKNOWN_DISCOUNT,
        SAFETY_TECH_UNKNOWN_PENALTIES["overextended"],
        SAFETY_TECH_HIT_PENALTIES["ma20_broken"],
        SAFETY_TECH_HIT_PENALTIES["severe_drop"],
        SAFETY_TECH_HIT_PENALTIES["high_vol_stall"],
        SAFETY_TECH_HIT_PENALTIES["low_liquidity"],
        SAFETY_FUND_PENALTIES["high_pledge"],
        SAFETY_FUND_PENALTIES["heavy_reduction"],
        SAFETY_FUND_PENALTIES["st_warning"],
        SAFETY_FUND_PENALTIES["block_discount"],
        SAFETY_FUND_PENALTIES["cashflow_anomaly"],
    )

    # 7) 20 核按日并行计算四维子项所需的横截面中秩分位
    p_slope = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(_f64("ma20_slope_atr"), dtype=np.float64),
        active_ru,
        day_starts,
        day_ends,
        eval_all_days,
    )
    p_flow5 = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(flow5_arr, dtype=np.float64),
        np.ascontiguousarray(active_ru & w2_ready_row & w3_ready_row, dtype=np.bool_),
        day_starts,
        day_ends,
        eval_all_days,
    )
    p_flow20 = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(flow20_arr, dtype=np.float64),
        np.ascontiguousarray(active_ru & w2_ready_row & w3_ready_row, dtype=np.bool_),
        day_starts,
        day_ends,
        eval_all_days,
    )
    margin_pool_elig = np.ascontiguousarray(
        active_ru & w3_ready_row & (is_margin_elig_tri == _TRI_TRUE), dtype=np.bool_
    )
    p_margin = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(margin_ratio_arr, dtype=np.float64),
        margin_pool_elig,
        day_starts,
        day_ends,
        eval_all_days,
    )
    p_sue = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(_f64("sue"), dtype=np.float64),
        active_ru,
        day_starts,
        day_ends,
        eval_all_days,
    )
    sloan_arr = _f64("sloan_accrual")
    neg_sloan_arr = np.where(np.isfinite(sloan_arr), -sloan_arr, np.nan)
    non_fin_elig = np.ascontiguousarray(
        active_ru & (fund_group_code == _GRP_NON_FINANCIAL), dtype=np.bool_
    )
    p_neg_sloan = compute_rps_cross_section_batch_nb(
        np.ascontiguousarray(neg_sloan_arr, dtype=np.float64),
        non_fin_elig,
        day_starts,
        day_ends,
        eval_all_days,
    )

    catalyst_arr = _prepare_catalyst_scores(work, active_ru, forecast_express_df)

    # 8) 20 核并行合成四维子分与 W1 基础分
    s_mom_w1, s_mom, s_flow, s_fund, s_base = _compute_four_dim_and_composite_nb(
        active_ru,
        w2_ready_row,
        w3_ready_row,
        np.ascontiguousarray(_f64("rps20"), dtype=np.float64),
        np.ascontiguousarray(_f64("rps60"), dtype=np.float64),
        p_slope,
        np.ascontiguousarray(_f64("sw_l2_rs20_pct"), dtype=np.float64),
        np.ascontiguousarray(sw_l2_str_arr, dtype=np.float64),
        score_safety_tech,
        score_safety,
        p_flow5,
        p_flow20,
        p_margin,
        is_margin_elig_tri,
        _u8("positive_flags"),
        _u8("positive_valid_mask"),
        fund_group_code,
        np.ascontiguousarray(_f64("f_score"), dtype=np.float64),
        p_sue,
        p_neg_sloan,
        np.ascontiguousarray(_f64("pe_ttm"), dtype=np.float64),
        np.ascontiguousarray(_f64("pb"), dtype=np.float64),
        np.ascontiguousarray(_f64("pe_ttm_pct5y"), dtype=np.float64),
        np.ascontiguousarray(_f64("pb_pct5y"), dtype=np.float64),
        catalyst_arr,
        SCORE_MOMENTUM_WEIGHTS["rps20"],
        SCORE_MOMENTUM_WEIGHTS["rps60"],
        SCORE_MOMENTUM_WEIGHTS["ma20_slope_atr"],
        SCORE_MOMENTUM_WEIGHTS["sector"],
        SCORE_MOMENTUM_MIN_VALID_ITEMS,
        SCORE_FLOW_WEIGHTS["flow_5d_ratio"],
        SCORE_FLOW_WEIGHTS["flow_20d_ratio"],
        SCORE_FLOW_WEIGHTS["inst_net_buy_5d"],
        SCORE_FLOW_WEIGHTS["margin_net_buy_ratio"],
        SCORE_FLOW_WEIGHTS["chips_positive"],
        SCORE_MARGIN_NON_ELIGIBLE_NEUTRAL,
        SCORE_POSITIVE_HIT_SCORE,
        SCORE_POSITIVE_MISS_SCORE,
        SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS["f_score"],
        SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS["sue"],
        SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS["sloan"],
        SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS["valuation"],
        SCORE_FUNDAMENTAL_NON_FIN_WEIGHTS["catalyst"],
        SCORE_FUNDAMENTAL_FIN_WEIGHTS["sue"],
        SCORE_FUNDAMENTAL_FIN_WEIGHTS["valuation"],
        SCORE_FUNDAMENTAL_FIN_WEIGHTS["catalyst"],
        SCORE_FUNDAMENTAL_MIN_VALID_ITEMS,
        SCORE_PRICE_BASE_WEIGHTS[0],
        SCORE_PRICE_BASE_WEIGHTS[1],
    )

    # 9) 同适用组内横截面中秩分位 score_fundamental_group_pct（每组有效数 < 5 置 NaN）
    grp_pct_nf = _compute_group_midrank_by_day_nb(
        s_fund,
        active_ru,
        fund_group_code,
        _GRP_NON_FINANCIAL,
        day_starts,
        day_ends,
        eval_all_days,
        SCORE_FUNDAMENTAL_MIN_GROUP_SIZE,
    )
    grp_pct_fi = _compute_group_midrank_by_day_nb(
        s_fund,
        active_ru,
        fund_group_code,
        _GRP_FINANCIAL,
        day_starts,
        day_ends,
        eval_all_days,
        SCORE_FUNDAMENTAL_MIN_GROUP_SIZE,
    )
    s_fund_grp_pct = np.where(
        fund_group_code == _GRP_FINANCIAL,
        grp_pct_fi,
        np.where(fund_group_code == _GRP_NON_FINANCIAL, grp_pct_nf, np.nan),
    )

    # 10) 合成四维覆盖掩码、score_tier、BALANCED 默认综合分与部分覆盖分
    bal_w = SCORE_PRESET_WEIGHTS["BALANCED"]
    cov_mask_u8, tier_code, comp_score, part_score = _assemble_coverage_and_tiers_nb(
        active_ru,
        s_mom,
        score_safety,
        s_flow,
        s_fund_grp_pct,
        s_base,
        bal_w[0],
        bal_w[1],
        bal_w[2],
        bal_w[3],
    )

    # 向量化解码可选整型与分类列（零 Python 列表推导，255 -> NULL 保障非研究/停牌严格为 NULL）
    unk_cnt_series = pl.Series(
        "unknown_risk_count", unknown_risk_cnt_u8, dtype=pl.UInt8
    )
    unk_cnt_expr = pl.when(unk_cnt_series == 255).then(None).otherwise(unk_cnt_series)

    cov_mask_series = pl.Series("score_coverage_mask", cov_mask_u8, dtype=pl.UInt8)
    cov_mask_expr = (
        pl.when(cov_mask_series == 255).then(None).otherwise(cov_mask_series)
    )

    ss_s = pl.Series("_ss_code", safety_status_code, dtype=pl.Int8)
    safety_status_expr = (
        pl.when(ss_s == _SAFETY_ALL_VERIFIED)
        .then(pl.lit("ALL_VERIFIED"))
        .when(ss_s == _SAFETY_PARTIAL_UNKNOWN)
        .then(pl.lit("PARTIAL_UNKNOWN"))
        .when(ss_s == _SAFETY_ALL_UNKNOWN)
        .then(pl.lit("ALL_UNKNOWN"))
        .otherwise(None)
    )
    tc_s = pl.Series("_tier_code", tier_code, dtype=pl.Int8)
    tier_expr = (
        pl.when(tc_s == _TIER_FULL_4D)
        .then(pl.lit("FULL_4D"))
        .when(tc_s == _TIER_PARTIAL_COVERAGE)
        .then(pl.lit("PARTIAL_COVERAGE"))
        .when(tc_s == _TIER_BASE_ONLY)
        .then(pl.lit("BASE_ONLY"))
        .otherwise(None)
    )
    fg_masked = np.where(active_ru, fund_group_code, np.int8(-1))
    fg_s = pl.Series("_fg_code", fg_masked, dtype=pl.Int8)
    fund_group_expr = (
        pl.when(fg_s == _GRP_FINANCIAL)
        .then(pl.lit("FINANCIAL"))
        .when(fg_s == _GRP_NON_FINANCIAL)
        .then(pl.lit("NON_FINANCIAL"))
        .when(fg_s == _GRP_UNKNOWN)
        .then(pl.lit("UNKNOWN"))
        .otherwise(None)
    )

    work = work.with_columns(
        [
            pl.Series("tech_risk_flags", tech_flags, dtype=pl.UInt8),
            pl.Series("tech_risk_valid_mask", tech_valid, dtype=pl.UInt8),
            pl.Series("score_momentum_w1", s_mom_w1, dtype=pl.Float64).fill_nan(None),
            pl.Series("score_momentum", s_mom, dtype=pl.Float64).fill_nan(None),
            pl.Series(
                "score_safety_tech", score_safety_tech, dtype=pl.Float64
            ).fill_nan(None),
            pl.Series(
                "score_safety_known", score_safety_known, dtype=pl.Float64
            ).fill_nan(None),
            pl.Series("score_safety_min", score_safety_min, dtype=pl.Float64).fill_nan(
                None
            ),
            pl.Series("score_safety_max", score_safety_max, dtype=pl.Float64).fill_nan(
                None
            ),
            pl.Series("score_safety", score_safety, dtype=pl.Float64).fill_nan(None),
            unk_cnt_expr.alias("unknown_risk_count"),
            safety_status_expr.alias("safety_eval_status"),
            pl.Series("score_flow", s_flow, dtype=pl.Float64).fill_nan(None),
            pl.Series("score_fundamental", s_fund, dtype=pl.Float64).fill_nan(None),
            fund_group_expr.alias("fundamental_applicable_group"),
            pl.Series(
                "score_fundamental_group_pct", s_fund_grp_pct, dtype=pl.Float64
            ).fill_nan(None),
            pl.Series("score_price_base", s_base, dtype=pl.Float64).fill_nan(None),
            pl.Series("composite_score", comp_score, dtype=pl.Float64).fill_nan(None),
            pl.Series("partial_composite_score", part_score, dtype=pl.Float64).fill_nan(
                None
            ),
            tier_expr.alias("score_tier"),
            cov_mask_expr.alias("score_coverage_mask"),
        ]
    )

    # 11) 20 核按日切片 Numba 原地稳定双榜排秩（R2-P0-04：work 已按 (trade_date, ts_code) 严格升序，零全表 sort+join）
    rps20_for_rank = np.ascontiguousarray(_f64("rps20"), dtype=np.float64)
    base_rank_u = _rank_daily_2key_nb(
        day_starts,
        day_ends,
        np.ascontiguousarray(s_base, dtype=np.float64),
        rps20_for_rank,
    )
    comp_elig = np.ascontiguousarray(cov_mask_u8 == 0x0F, dtype=np.bool_)
    comp_rank_u = _rank_daily_3key_nb(
        day_starts,
        day_ends,
        comp_elig,
        np.ascontiguousarray(comp_score, dtype=np.float64),
        np.ascontiguousarray(s_base, dtype=np.float64),
        rps20_for_rank,
    )
    base_rank_s = pl.Series("_base_rk", base_rank_u, dtype=pl.Int32)
    comp_rank_s = pl.Series("_comp_rk", comp_rank_u, dtype=pl.Int32)
    work = work.with_columns(
        [
            pl.when(base_rank_s > 0)
            .then(base_rank_s)
            .otherwise(None)
            .alias("score_price_base_rank"),
            pl.when(comp_rank_s > 0)
            .then(comp_rank_s)
            .otherwise(None)
            .alias("composite_rank"),
        ]
    )

    drop_tmp = [
        c
        for c in ("_lds_regime", "_lds_is_down", "hfq_close", "hfq_ma20", "amount_ma20")
        if c in work.columns and c not in cross_section_df.columns
    ]
    if drop_tmp:
        work = work.drop(drop_tmp)

    if preserved_df is not None and not preserved_df.is_empty():
        work = pl.concat([preserved_df, work], how="diagonal_relaxed").sort(
            ["trade_date", "ts_code"]
        )

    # 按 daily_cross_section 契约补齐缺失列并清洗
    target_schema_cols = create_empty_polars_df("daily_cross_section").columns
    missing_cols = [c for c in target_schema_cols if c not in work.columns]
    if missing_cols:
        tmpl = create_empty_polars_df("daily_cross_section")
        work = work.with_columns(
            [pl.lit(None, dtype=tmpl.schema[c]).alias(c) for c in missing_cols]
        )
    work = work.select(target_schema_cols)
    return sanitize_df(work, "daily_cross_section")


def apply_score_preset(
    cs_df: pl.DataFrame,
    preset: str = "BALANCED",
) -> pl.DataFrame:
    """基于已落盘的四维子分按 5 套预设矩阵实时计算 `preset_composite_score / preset_composite_rank`。

    规则（TDD §4.3）：
    - 全部复用 `FULL_4D`（`score_coverage_mask == 0b1111`）可比性规则；
    - 稳定并列键 `(preset_composite_score DESC, score_price_base DESC, rps20 DESC, ts_code ASC)`；
    - `LOW_RISK` 附加硬门槛：`unknown_risk_count == 0` 且基本面适用灯命中数为 0，
      未达硬门槛者直接剔出 `LOW_RISK` 排名（`preset_composite_rank = NULL`，不占名次）。
    """
    key = str(preset or "").strip().upper()
    if key not in SCORE_PRESET_WEIGHTS:
        raise ValueError(
            f"未知评分预设 {preset!r}，允许值：{sorted(SCORE_PRESET_WEIGHTS)}"
        )
    if cs_df.is_empty():
        return cs_df.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("preset_composite_score"),
                pl.lit(None, dtype=pl.Int32).alias("preset_composite_rank"),
            ]
        )

    w_m, w_s, w_f, w_fd = SCORE_PRESET_WEIGHTS[key]
    is_full = (
        (pl.col("score_coverage_mask").cast(pl.UInt8) == 0x0F)
        & pl.col("score_momentum").is_not_null()
        & pl.col("score_safety").is_not_null()
        & pl.col("score_flow").is_not_null()
        & pl.col("score_fundamental_group_pct").is_not_null()
    )

    elig_expr: pl.Expr = is_full
    if key == "LOW_RISK":
        # 金融适用前 4 灯 (0x0F)，非金融适用全部 5 灯 (0x1F)；同步守住非 ST 与正式研究总体（R2-P1-20 / R2-P2-13）
        app_mask = (
            pl.when(
                pl.col("fundamental_applicable_group").cast(pl.String) == "FINANCIAL"
            )
            .then(pl.lit(0x0F, dtype=pl.UInt8))
            .otherwise(pl.lit(0x1F, dtype=pl.UInt8))
        )
        rf = pl.col("risk_flags").cast(pl.UInt8).fill_null(0)
        rv = pl.col("risk_valid_mask").cast(pl.UInt8).fill_null(0)
        fund_hits_zero = (rf & rv & app_mask) == 0
        unk_zero = pl.col("unknown_risk_count").cast(pl.UInt8) == 0
        elig_expr = is_full & unk_zero & fund_hits_zero
        if "is_research_universe" in cs_df.columns:
            elig_expr = elig_expr & pl.col("is_research_universe").cast(pl.Boolean).eq(
                True
            ).fill_null(False)
        if "is_st" in cs_df.columns:
            elig_expr = elig_expr & pl.col("is_st").cast(pl.Boolean).eq(
                False
            ).fill_null(False)

    # R2-P2-13：未达 LOW_RISK 硬门槛者同步将 preset_composite_score 与 preset_composite_rank 双置空
    work = cs_df.with_columns(
        pl.when(elig_expr)
        .then(
            w_m * pl.col("score_momentum").cast(pl.Float64)
            + w_s * pl.col("score_safety").cast(pl.Float64)
            + w_f * pl.col("score_flow").cast(pl.Float64)
            + w_fd * pl.col("score_fundamental_group_pct").cast(pl.Float64)
        )
        .otherwise(None)
        .alias("preset_composite_score")
    )

    return _assign_stable_daily_ranks(
        work,
        score_col="preset_composite_score",
        rank_col="preset_composite_rank",
        tie_breakers=[
            ("score_price_base", True),
            ("rps20", True),
            ("ts_code", False),
        ],
        eligible_expr=elig_expr,
    )


__all__ = [
    "apply_score_preset",
    "compute_cross_section_scores",
]
