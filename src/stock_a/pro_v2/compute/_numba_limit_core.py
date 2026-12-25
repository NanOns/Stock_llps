"""Pro V2（V3.2 精简现代架构）Numba 20 核并行权威四态涨跌停与连板梯队加速核。

严格对齐 TDD FINAL V3.2 §4.5 与 Batch 2 全部永久保留金融规则：
1. 纯整数分 ROUND_HALF_UP 精确推导与比价（彻底杜绝二进制浮点尾差）；
2. 按 `pro-v2-regime-calendar.json` 合同读取历史制度切换日（科创板、创业板、主板注册制与主板 ST 10% 生效日）；
3. 新股前 5 日无涨跌幅、核准制首日 44%/36%、上市 20 自然日内无精确会话序号左截尾保护；
4. 退市整理期 fail-closed 与哨兵限价（>=99,999 或 >3x）拦截；
5. OHLC 内部包络与越界异常物理分离（异常不进 ASSESSABLE）；
6. 按官方交易日历递推连板天数与状态（EXACT / LOWER_BOUND_ONLY / NA_RESET / UNKNOWN）；
7. 彻底剔除旧 R03/LOO 与 14 列远期收益跨年回写。
"""

from __future__ import annotations

import math

import numpy as np

from stock_a.pro_v2.compute.thresholds import (
    LIMIT_DELISTING_RATIO_DOWN_FLOOR,
    LIMIT_DELISTING_RATIO_UP_CAP,
    LIMIT_IPO_LEFT_CENSOR_CALENDAR_DAYS,
    LIMIT_IPO_NO_LIMIT_SESSIONS,
    LIMIT_SENTINEL_PRICE_FLOOR,
    LIMIT_SENTINEL_RATIO_CAP,
)

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _decorator(fn):
            return fn

        return _decorator

    prange = range  # type: ignore[assignment]

# 板别整型编码
BG_UNKNOWN: int = 0
BG_MAIN: int = 1
BG_GEM: int = 2
BG_STAR: int = 3
BG_BEIJING: int = 4

# limit_regime_status 整型编码
REGIME_UNKNOWN: int = 0
REGIME_ASSESSABLE: int = 1
REGIME_NO_LIMIT: int = 2
REGIME_SUSPENDED: int = 3

# streak_status 整型编码
STREAK_UNKNOWN: int = 0
STREAK_EXACT: int = 1
STREAK_LOWER_BOUND: int = 2
STREAK_NA_RESET: int = 3

# 规则/原因字符串字典（与原 evaluate_limit_state_row 100% 语义一致）
REASON_VOCAB: tuple[str, ...] = (
    "UNKNOWN",
    "CONFIRMED_SUSPENSION",
    "BAR_STATE_DATA_MISSING",
    "BAR_STATE_PRE_LISTING",
    "BAR_STATE_POST_DELISTING",
    "BAR_STATE_UNKNOWN",
    "OUTSIDE_TARGET_BOARDS",
    "IS_ST_UNKNOWN",
    "DELISTING_PERIOD_UNKNOWN",
    "DELISTING_PERIOD_AUTH_STK_LIMIT_MISSING",
    "DELISTING_PERIOD_SENTINEL_STK_LIMIT",
    "PRE_LISTING_DATE",
    "INVALID_LISTING_ORDINAL",
    "CN_STAR_IPO_FIRST_5D_NO_LIMIT",
    "CN_GEM_IPO_FIRST_5D_NO_LIMIT",
    "CN_MAIN_IPO_FIRST_5D_NO_LIMIT",
    "LEFT_CENSORED_IPO_ORDINAL_MISSING",
    "STAR_BEFORE_LAUNCH",
    "LEFT_CENSORED_NO_AUTH_STK_LIMIT",
    "LIMIT_PRICE_AND_PRECLOSE_MISSING",
    "AUTH_STK_LIMIT_SENTINEL_ANOMALY",
    "INVALID_LIMIT_BOUNDS_UP_LT_DOWN",
    "RAW_OHLC_INCOMPLETE",
    "RAW_OHLC_ENVELOPE_ANOMALY",
    "PRICE_OUT_OF_LIMIT_ANOMALY",
    "DELISTING_PERIOD_AUTH_STK_LIMIT:AUTH_STK_LIMIT",
    "CN_GEM_PRE_REG_IPO_DAY1_44PCT:AUTH_STK_LIMIT",
    "CN_GEM_PRE_REG_IPO_DAY1_44PCT:DERIVED_FROM_REGIME",
    "CN_MAIN_PRE_REG_IPO_DAY1_44PCT:AUTH_STK_LIMIT",
    "CN_MAIN_PRE_REG_IPO_DAY1_44PCT:DERIVED_FROM_REGIME",
    "CN_STAR_ST_20PCT:AUTH_STK_LIMIT",
    "CN_STAR_ST_20PCT:DERIVED_FROM_REGIME",
    "CN_STAR_NON_ST_20PCT:AUTH_STK_LIMIT",
    "CN_STAR_NON_ST_20PCT:DERIVED_FROM_REGIME",
    "CN_GEM_ST_20PCT:AUTH_STK_LIMIT",
    "CN_GEM_ST_20PCT:DERIVED_FROM_REGIME",
    "CN_GEM_NON_ST_20PCT:AUTH_STK_LIMIT",
    "CN_GEM_NON_ST_20PCT:DERIVED_FROM_REGIME",
    "CN_GEM_ST_5PCT_PRE_20200824:AUTH_STK_LIMIT",
    "CN_GEM_ST_5PCT_PRE_20200824:DERIVED_FROM_REGIME",
    "CN_GEM_NON_ST_10PCT_PRE_20200824:AUTH_STK_LIMIT",
    "CN_GEM_NON_ST_10PCT_PRE_20200824:DERIVED_FROM_REGIME",
    "CN_MAIN_ST_10PCT_20260706:AUTH_STK_LIMIT",
    "CN_MAIN_ST_10PCT_20260706:DERIVED_FROM_REGIME",
    "CN_MAIN_ST_5PCT_PRE_20260706:AUTH_STK_LIMIT",
    "CN_MAIN_ST_5PCT_PRE_20260706:DERIVED_FROM_REGIME",
    "CN_MAIN_NON_ST_10PCT:AUTH_STK_LIMIT",
    "CN_MAIN_NON_ST_10PCT:DERIVED_FROM_REGIME",
)


@njit(inline="always")
def _to_cents_nb(val: float) -> int:
    """正有限浮点数按 ROUND_HALF_UP 转整数分（非法/非正返回 -1）。"""
    if not math.isfinite(val) or val <= 0.0:
        return -1
    return int(math.floor(val * 100.0 + 0.5 + 1e-9))


@njit
def _eval_single_row_nb(
    td_ord: int,
    bg: int,
    bar_code: int,  # 0=MISSING, 1=ACTUAL, 2=SUSPENDED, 3=PRE_LISTING, 4=POST_DELISTING
    is_st_code: int,  # -1=None, 0=False, 1=True
    is_delist_code: int,  # -1=None, 0=False, 1=True
    list_ord: int,  # -1=None
    ordinal: int,  # -1=None
    raw_o: float,
    raw_h: float,
    raw_l: float,
    raw_c: float,
    raw_pre: float,
    auth_up: float,
    auth_dn: float,
    auth_pre: float,
    star_eff: int,
    gem_eff: int,
    main_eff: int,
    st10_eff: int,
) -> tuple[
    int,  # regime_status
    int,  # reason_id
    float,  # up_limit
    float,  # down_limit
    float,  # limit_pct
    int,  # is_limit_up (-1/0/1)
    int,  # is_limit_down (-1/0/1)
    int,  # touched_limit_up (-1/0/1)
    int,  # is_broken_limit_up (-1/0/1)
    int,  # is_one_word_up (-1/0/1)
    int,  # is_price_anomaly (0/1)
]:
    if bar_code == 2:
        return REGIME_SUSPENDED, 1, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
    if bar_code != 1:
        r_id = (
            3
            if bar_code == 3
            else (4 if bar_code == 4 else (2 if bar_code == 0 else 5))
        )
        return REGIME_UNKNOWN, r_id, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
    if bg != BG_MAIN and bg != BG_GEM and bg != BG_STAR:
        return REGIME_UNKNOWN, 6, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
    if is_st_code < 0:
        return REGIME_UNKNOWN, 7, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
    is_st = is_st_code == 1

    # 决定制度模式与理论百分数
    # mode: 0=UNKNOWN, 1=LIMIT, 2=NO_LIMIT_REGIME
    mode = 0
    up_pct_int = -1
    dn_pct_int = -1
    base_reason_auth = 0
    base_reason_deriv = 0
    non_limit_reason = 0

    if is_delist_code < 0:
        return REGIME_UNKNOWN, 8, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0

    has_auth_up = math.isfinite(auth_up) and auth_up > 0.0
    has_auth_dn = math.isfinite(auth_dn) and auth_dn > 0.0
    ref_pre = (
        auth_pre
        if (math.isfinite(auth_pre) and auth_pre > 0.0)
        else (raw_pre if (math.isfinite(raw_pre) and raw_pre > 0.0) else np.nan)
    )
    has_ref_pre = math.isfinite(ref_pre) and ref_pre > 0.0

    if is_delist_code == 1:
        if has_auth_up and has_auth_dn:
            delist_sentinel = auth_up >= LIMIT_SENTINEL_PRICE_FLOOR or (
                has_ref_pre
                and (
                    auth_up > ref_pre * LIMIT_DELISTING_RATIO_UP_CAP
                    or auth_dn < ref_pre * LIMIT_DELISTING_RATIO_DOWN_FLOOR
                )
            )
            if delist_sentinel:
                return REGIME_UNKNOWN, 10, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
            mode = 1
            base_reason_auth = 25
            base_reason_deriv = 25
            if has_ref_pre and auth_up > ref_pre:
                up_pct_int = int(math.floor(((auth_up / ref_pre) - 1.0) * 100.0 + 0.5))
                dn_pct_int = int(math.floor((1.0 - (auth_dn / ref_pre)) * 100.0 + 0.5))
        else:
            return REGIME_UNKNOWN, 9, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
    else:
        # 上市新股保护期判定
        decided = False
        if list_ord >= 0:
            if td_ord < list_ord:
                return REGIME_UNKNOWN, 11, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
            is_reg_5d = (
                (bg == BG_STAR and list_ord >= star_eff)
                or (bg == BG_GEM and list_ord >= gem_eff)
                or (bg == BG_MAIN and list_ord >= main_eff)
            )
            if ordinal >= 0:
                if ordinal < 1:
                    return (
                        REGIME_UNKNOWN,
                        12,
                        np.nan,
                        np.nan,
                        np.nan,
                        -1,
                        -1,
                        -1,
                        -1,
                        -1,
                        0,
                    )
                if bg == BG_STAR:
                    if list_ord >= star_eff and ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS:
                        mode = 2
                        non_limit_reason = 13
                        decided = True
                elif bg == BG_GEM:
                    if list_ord >= gem_eff and ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS:
                        mode = 2
                        non_limit_reason = 14
                        decided = True
                    elif list_ord < gem_eff and ordinal == 1:
                        mode = 1
                        up_pct_int = 44
                        dn_pct_int = 36
                        base_reason_auth = 26
                        base_reason_deriv = 27
                        decided = True
                elif bg == BG_MAIN:
                    if list_ord >= main_eff and ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS:
                        mode = 2
                        non_limit_reason = 15
                        decided = True
                    elif list_ord < main_eff and ordinal == 1:
                        mode = 1
                        up_pct_int = 44
                        dn_pct_int = 36
                        base_reason_auth = 28
                        base_reason_deriv = 29
                        decided = True
            else:
                cal_days = td_ord - list_ord
                if is_reg_5d and cal_days < LIMIT_IPO_NO_LIMIT_SESSIONS:
                    mode = 2
                    non_limit_reason = (
                        13 if bg == BG_STAR else (14 if bg == BG_GEM else 15)
                    )
                    decided = True
                elif cal_days < LIMIT_IPO_LEFT_CENSOR_CALENDAR_DAYS:
                    return (
                        REGIME_UNKNOWN,
                        16,
                        np.nan,
                        np.nan,
                        np.nan,
                        -1,
                        -1,
                        -1,
                        -1,
                        -1,
                        0,
                    )

        if not decided:
            if bg == BG_STAR:
                if td_ord < star_eff:
                    return (
                        REGIME_UNKNOWN,
                        17,
                        np.nan,
                        np.nan,
                        np.nan,
                        -1,
                        -1,
                        -1,
                        -1,
                        -1,
                        0,
                    )
                mode = 1
                up_pct_int = 20
                dn_pct_int = 20
                base_reason_auth = 30 if is_st else 32
                base_reason_deriv = 31 if is_st else 33
            elif bg == BG_GEM:
                if td_ord >= gem_eff:
                    mode = 1
                    up_pct_int = 20
                    dn_pct_int = 20
                    base_reason_auth = 34 if is_st else 36
                    base_reason_deriv = 35 if is_st else 37
                elif is_st:
                    mode = 1
                    up_pct_int = 5
                    dn_pct_int = 5
                    base_reason_auth = 38
                    base_reason_deriv = 39
                else:
                    mode = 1
                    up_pct_int = 10
                    dn_pct_int = 10
                    base_reason_auth = 40
                    base_reason_deriv = 41
            else:  # BG_MAIN
                if is_st:
                    if td_ord >= st10_eff:
                        mode = 1
                        up_pct_int = 10
                        dn_pct_int = 10
                        base_reason_auth = 42
                        base_reason_deriv = 43
                    else:
                        mode = 1
                        up_pct_int = 5
                        dn_pct_int = 5
                        base_reason_auth = 44
                        base_reason_deriv = 45
                else:
                    mode = 1
                    up_pct_int = 10
                    dn_pct_int = 10
                    base_reason_auth = 46
                    base_reason_deriv = 47

    if mode == 2:
        return (
            REGIME_NO_LIMIT,
            non_limit_reason,
            np.nan,
            np.nan,
            np.nan,
            -1,
            -1,
            -1,
            -1,
            -1,
            0,
        )
    if mode != 1:
        return (
            REGIME_UNKNOWN,
            non_limit_reason,
            np.nan,
            np.nan,
            np.nan,
            -1,
            -1,
            -1,
            -1,
            -1,
            0,
        )

    # 权威 stk_limit 优先 + 哨兵防护；缺失时纯整数分推导
    up_c = -1
    dn_c = -1
    reason_out = base_reason_auth
    if not (has_auth_up and has_auth_dn):
        if list_ord < 0 and ordinal < 0:
            return REGIME_UNKNOWN, 18, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
        if not has_ref_pre or up_pct_int < 0 or dn_pct_int < 0:
            return REGIME_UNKNOWN, 19, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
        pre_c = _to_cents_nb(ref_pre)
        if pre_c <= 0:
            return REGIME_UNKNOWN, 19, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 0
        up_c = (pre_c * (100 + up_pct_int) + 50) // 100
        dn_c = (pre_c * (100 - dn_pct_int) + 50) // 100
        reason_out = base_reason_deriv
    else:
        up_c = _to_cents_nb(auth_up)
        dn_c = _to_cents_nb(auth_dn)
        up_f_chk = up_c * 0.01
        is_sentinel = (
            up_f_chk >= LIMIT_SENTINEL_PRICE_FLOOR
            and (not has_ref_pre or up_f_chk > ref_pre * LIMIT_SENTINEL_RATIO_CAP)
        ) or (
            has_ref_pre
            and up_pct_int >= 0
            and up_pct_int <= 50
            and up_f_chk > ref_pre * LIMIT_SENTINEL_RATIO_CAP
        )
        if is_sentinel:
            return REGIME_UNKNOWN, 20, np.nan, np.nan, np.nan, -1, -1, -1, -1, -1, 1

    up_f = up_c * 0.01
    dn_f = dn_c * 0.01
    if up_c < dn_c:
        return REGIME_UNKNOWN, 21, up_f, dn_f, np.nan, -1, -1, -1, -1, -1, 1

    o_c = _to_cents_nb(raw_o)
    h_c = _to_cents_nb(raw_h)
    l_c = _to_cents_nb(raw_l)
    c_c = _to_cents_nb(raw_c)
    if o_c <= 0 or h_c <= 0 or l_c <= 0 or c_c <= 0:
        return REGIME_UNKNOWN, 22, up_f, dn_f, np.nan, -1, -1, -1, -1, -1, 0

    if l_c > h_c or o_c < l_c or o_c > h_c or c_c < l_c or c_c > h_c:
        return REGIME_UNKNOWN, 23, up_f, dn_f, np.nan, -1, -1, -1, -1, -1, 1

    if o_c > up_c or o_c < dn_c or h_c > up_c or l_c < dn_c or c_c > up_c or c_c < dn_c:
        return REGIME_UNKNOWN, 24, up_f, dn_f, np.nan, -1, -1, -1, -1, -1, 1

    is_lu = 1 if c_c == up_c else 0
    is_ld = 1 if c_c == dn_c else 0
    touched = 1 if h_c >= up_c else 0
    broken = 1 if (touched == 1 and is_lu == 0) else 0
    one_word = 1 if (o_c == up_c and h_c == up_c and l_c == up_c and c_c == up_c) else 0
    lpct = (up_pct_int * 0.01) if up_pct_int >= 0 else np.nan
    return (
        REGIME_ASSESSABLE,
        reason_out,
        up_f,
        dn_f,
        lpct,
        is_lu,
        is_ld,
        touched,
        broken,
        one_word,
        0,
    )


@njit(parallel=True, cache=True)
def evaluate_limit_and_streak_batch_nb(
    starts: np.ndarray,
    ends: np.ndarray,
    td_ords: np.ndarray,
    td_sess_idx: np.ndarray,
    sym_bg: np.ndarray,
    sym_list_ord: np.ndarray,
    sym_list_sess_idx: np.ndarray,
    bar_codes: np.ndarray,
    is_st_codes: np.ndarray,
    is_delist_codes: np.ndarray,
    raw_o: np.ndarray,
    raw_h: np.ndarray,
    raw_l: np.ndarray,
    raw_c: np.ndarray,
    raw_pre: np.ndarray,
    auth_up: np.ndarray,
    auth_dn: np.ndarray,
    auth_pre: np.ndarray,
    cal_first_ord: int,
    active_first_sess_idx: int,
    star_eff: int,
    gem_eff: int,
    main_eff: int,
    st10_eff: int,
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
]:
    """20 核按股并行完成全市场权威限价四态判定 + 官方会话连板梯队递推。"""
    n = td_ords.shape[0]
    out_regime = np.zeros(n, dtype=np.int8)
    out_reason = np.zeros(n, dtype=np.int16)
    out_up = np.full(n, np.nan, dtype=np.float64)
    out_dn = np.full(n, np.nan, dtype=np.float64)
    out_lpct = np.full(n, np.nan, dtype=np.float64)
    out_lu = np.full(n, -1, dtype=np.int8)
    out_ld = np.full(n, -1, dtype=np.int8)
    out_touched = np.full(n, -1, dtype=np.int8)
    out_broken = np.full(n, -1, dtype=np.int8)
    out_one_word = np.full(n, -1, dtype=np.int8)
    out_anom = np.zeros(n, dtype=np.int8)
    out_streak_days = np.full(n, -1, dtype=np.int32)
    out_streak_status = np.zeros(n, dtype=np.int8)

    n_syms = starts.shape[0]
    for g in prange(n_syms):
        s = starts[g]
        e = ends[g]
        bg = sym_bg[g]
        list_ord = sym_list_ord[g]
        list_sidx = sym_list_sess_idx[g]

        # 连板递推状态机：0=LEFT_CENSORED, 1=NA_RESET, 2=ZERO, 3=EXACT_STREAK, 4=LOWER_BOUND, 5=UNKNOWN
        prev_st = 0
        prev_exact = 0
        prev_lb = 0
        prev_sidx = active_first_sess_idx - 1

        for idx in range(s, e):
            td_o = td_ords[idx]
            sidx = td_sess_idx[idx]

            # 精确上市会话序号（仅当 list_date >= sessions[0] 且已上市时赋予正序号）
            ordinal = -1
            if (
                list_ord >= 0
                and list_ord >= cal_first_ord
                and list_sidx >= 0
                and td_o >= list_ord
                and sidx >= 0
            ):
                ordinal = sidx - list_sidx + 1

            (
                reg,
                rsn,
                up_f,
                dn_f,
                lpct,
                lu,
                ld,
                touched,
                broken,
                one_w,
                anom,
            ) = _eval_single_row_nb(
                td_o,
                bg,
                bar_codes[idx],
                is_st_codes[idx],
                is_delist_codes[idx],
                list_ord,
                ordinal,
                raw_o[idx],
                raw_h[idx],
                raw_l[idx],
                raw_c[idx],
                raw_pre[idx],
                auth_up[idx],
                auth_dn[idx],
                auth_pre[idx],
                star_eff,
                gem_eff,
                main_eff,
                st10_eff,
            )
            out_regime[idx] = reg
            out_reason[idx] = rsn
            out_up[idx] = up_f
            out_dn[idx] = dn_f
            out_lpct[idx] = lpct
            out_lu[idx] = lu
            out_ld[idx] = ld
            out_touched[idx] = touched
            out_broken[idx] = broken
            out_one_word[idx] = one_w
            out_anom[idx] = anom

            # 若相邻记录间跳过了官方交易日，处理缺席日对连板前态的影响
            if sidx >= 0 and prev_sidx >= 0 and sidx > prev_sidx + 1:
                if list_ord >= 0 and td_o < list_ord:
                    prev_st = 1  # NA_RESET
                elif list_sidx >= 0 and sidx == list_sidx:
                    prev_st = 1  # 上市首日前无连板
                elif list_sidx >= 0 and (sidx - 1) < list_sidx:
                    prev_st = 1
                else:
                    prev_st = 5  # UNKNOWN（缺席日中断连板精确链）
                    prev_exact = 0
                    prev_lb = 0

            # 连板递推（与原 evaluate_streak_series 100% 逐日一致）
            if list_ord >= 0 and td_o < list_ord:
                out_streak_days[idx] = -1
                out_streak_status[idx] = STREAK_NA_RESET
                prev_st = 1
                prev_exact = 0
                prev_lb = 0
                prev_sidx = sidx
                continue

            if list_ord >= 0 and td_o == list_ord and prev_st == 0:
                prev_st = 1  # 上市首日非左截尾

            if reg == REGIME_SUSPENDED or reg == REGIME_NO_LIMIT or rsn == 3:
                out_streak_days[idx] = -1
                out_streak_status[idx] = STREAK_NA_RESET
                prev_st = 1
                prev_exact = 0
                prev_lb = 0
            elif reg != REGIME_ASSESSABLE or lu < 0:
                out_streak_days[idx] = -1
                out_streak_status[idx] = STREAK_UNKNOWN
                prev_st = 5
                prev_exact = 0
                prev_lb = 0
            elif lu == 0:
                out_streak_days[idx] = 0
                out_streak_status[idx] = STREAK_EXACT
                prev_st = 2
                prev_exact = 0
                prev_lb = 0
            else:
                # lu == 1（涨停）
                if prev_st == 1 or prev_st == 2:
                    out_streak_days[idx] = 1
                    out_streak_status[idx] = STREAK_EXACT
                    prev_st = 3
                    prev_exact = 1
                    prev_lb = 1
                elif prev_st == 3:
                    prev_exact += 1
                    prev_lb = prev_exact
                    out_streak_days[idx] = prev_exact
                    out_streak_status[idx] = STREAK_EXACT
                elif prev_st == 4:
                    prev_lb += 1
                    out_streak_days[idx] = prev_lb
                    out_streak_status[idx] = STREAK_LOWER_BOUND
                else:
                    # LEFT_CENSORED (0) 或 UNKNOWN (5)：仅给下界 >= 1
                    prev_st = 4
                    prev_exact = 0
                    prev_lb = 1
                    out_streak_days[idx] = 1
                    out_streak_status[idx] = STREAK_LOWER_BOUND

            prev_sidx = sidx

    return (
        out_regime,
        out_reason,
        out_up,
        out_dn,
        out_lpct,
        out_lu,
        out_ld,
        out_touched,
        out_broken,
        out_one_word,
        out_anom,
        out_streak_days,
        out_streak_status,
    )


@njit(cache=True)
def _compute_sector_evolution_streak_nb(
    sec_starts: np.ndarray,
    sec_ends: np.ndarray,
    td_ords: np.ndarray,
    prev_off_ords: np.ndarray,
    k_tot: np.ndarray,
    k_ex: np.ndarray,
    comp_all: np.ndarray,
    comp_ex: np.ndarray,
    ext_prev_ord: np.ndarray,
    ext_st_all: np.ndarray,
    ext_st_ex: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """按行业切片线性递推涨停演化状态码、ex_st 可比标记与双口径连续涨停天数（零 Python 行循环）。

    返回：
    - evo_status_code: int8[n]（0=UNKNOWN, 1=COMPLETE, 2=PARTIAL）
    - evo_ex_valid: bool[n]（has_prev_row & comp_ex & prev_comp_ex）
    - streak_all: int32[n]（-1 表示 NULL）
    - streak_ex: int32[n]（-1 表示 NULL）
    """
    n = td_ords.shape[0]
    n_secs = sec_starts.shape[0]
    evo_status_code = np.zeros(n, dtype=np.int8)
    evo_ex_valid = np.zeros(n, dtype=np.bool_)
    streak_all = np.full(n, -1, dtype=np.int32)
    streak_ex = np.full(n, -1, dtype=np.int32)

    for g in range(n_secs):
        s = sec_starts[g]
        e = sec_ends[g]
        p_td = -1
        p_comp_all = False
        p_comp_ex = False
        p_st_all = -1
        p_st_ex = -1

        for i in range(s, e):
            td = td_ords[i]
            po = prev_off_ords[i]
            ca = comp_all[i]
            ce = comp_ex[i]
            kt = k_tot[i]
            ke = k_ex[i]

            st_a = 0 if (kt == 0 and ca) else -1
            st_e = 0 if (ke == 0 and ce) else -1

            if i == s:
                # 截窗首日无缝衔接 prior_streak_map（R2-P2-10）
                if po >= 0 and ext_prev_ord[g] == po:
                    if ca and kt > 0 and ext_st_all[g] >= 0:
                        st_a = ext_st_all[g] + 1
                    if ce and ke > 0 and ext_st_ex[g] >= 0:
                        st_e = ext_st_ex[g] + 1
            elif po >= 0 and p_td == po:
                if ca and p_comp_all:
                    evo_status_code[i] = 1
                    if kt == 0:
                        st_a = 0
                    elif p_st_all >= 0:
                        st_a = p_st_all + 1
                    else:
                        st_a = -1
                else:
                    evo_status_code[i] = 2
                    st_a = 0 if (kt == 0 and ca) else -1

                if ce and p_comp_ex:
                    evo_ex_valid[i] = True
                    if ke == 0:
                        st_e = 0
                    elif p_st_ex >= 0:
                        st_e = p_st_ex + 1
                    else:
                        st_e = -1
                else:
                    st_e = 0 if (ke == 0 and ce) else -1

            streak_all[i] = st_a
            streak_ex[i] = st_e
            p_td = td
            p_comp_all = ca
            p_comp_ex = ce
            p_st_all = st_a
            p_st_ex = st_e

    return evo_status_code, evo_ex_valid, streak_all, streak_ex


__all__ = [
    "BG_BEIJING",
    "BG_GEM",
    "BG_MAIN",
    "BG_STAR",
    "BG_UNKNOWN",
    "REASON_VOCAB",
    "REGIME_ASSESSABLE",
    "REGIME_NO_LIMIT",
    "REGIME_SUSPENDED",
    "REGIME_UNKNOWN",
    "STREAK_EXACT",
    "STREAK_LOWER_BOUND",
    "STREAK_NA_RESET",
    "STREAK_UNKNOWN",
    "_compute_sector_evolution_streak_nb",
    "evaluate_limit_and_streak_batch_nb",
]
