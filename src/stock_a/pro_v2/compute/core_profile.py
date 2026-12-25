"""完整 Core / Profile / RPS5 & 20（含 1/3 日变化）/ 相对市场 / Seed / 总流通换手分位与全池落选解释。

合同依据（TDD §4.1–§4.2、§7.2 + 工作项 08）：
- 全池合法证券均可读完整 Core/Profile 与落选原因（exclusion_reason），绝不只保留入围股；
- 正式研究选股范围为沪深主板、创业板与科创板（保留 ST），北交所（is_bj=True）不进正式研究选股，
  但仍保留基础画像、历史 K 线与搜索可读；
- RPS 横截面排名使用 100 * (less + 0.5 * (equal - 1)) / (N - 1)（1e-9 分桶），N < 2 置 NULL，全同 50；
- 相对市场收益在缺失成员比例 > 20% 时置 NULL；
- turnover_pct60 使用总流通换手率 turnover_rate 严格前 60 个 ACTUAL 观察（不含今日），
  与 sources/baostock/turnover.py 100% 等价。
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.price_features import (
    STATE_ACTUAL,
    STATE_MISSING_OR_UNKNOWN,
    STATE_OUTSIDE_LISTING,
    STATE_SUSPENDED,
    encode_bar_states,
)
from stock_a.pro_v2.compute.rolling_percentiles import (
    classify_turnover_band,
    compute_prior60_percentile_series,
    compute_rps_cross_section,
    compute_valuation_pct5y_df,
)
from stock_a.pro_v2.compute.thresholds import (
    CORE_PRICE_DAMAGE_ATR_MULT,
    CORE_REL_MARKET_MAX_MISSING_RATIO,
    CORE_SEED_MAX_BIAS20_ATR,
    CORE_SEED_MIN_LIQUIDITY_MEAN20_YUAN,
    CORE_SEED_MIN_RPS20,
)
from stock_a.pro_v2.lake.schemas import sanitize_df

# 正式研究 A 股代码正则（沪深主板/创业板/科创板 + 5/6 位退市整理码 T\d{5,6}，按后缀隔离防指数混入）
A_SHARE_CODE_REGEX: str = (
    r"^(?:(?:00|30)[0-9]{4}\.SZ|(?:60|68)[0-9]{4}\.SH|T[0-9]{5,6}\.(?:SH|SZ))$"
)


def _clean_float(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    return None if (math.isnan(f) or math.isinf(f)) else f


def _compute_log_vol_series(
    closes: np.ndarray, states: np.ndarray, periods: int
) -> np.ndarray:
    """管道 B 波动率（vol5/vol20）：要求窗口内全部 ACTUAL，总体标准差 ddof=0。"""
    n = closes.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    if n <= periods:
        return out
    non_actual_cs = np.zeros(n + 1, dtype=np.int32)
    for i in range(n):
        non_actual_cs[i + 1] = non_actual_cs[i] + (
            0 if states[i] == STATE_ACTUAL else 1
        )
    for i in range(periods, n):
        if non_actual_cs[i + 1] - non_actual_cs[i - periods] != 0:
            continue
        win = closes[i - periods : i + 1]
        if not np.all(np.isfinite(win) & (win > 0.0)):
            continue
        log_rets = np.log(win[1:] / win[:-1])
        out[i] = float(np.std(log_rets, ddof=0))
    return out


def compute_symbol_core_metrics(
    *,
    bar_states: list[str],
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    raw_vol: np.ndarray,
    raw_amount: np.ndarray,
    turnover_rate: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    """计算单股完整 Core + 辅助 Profile 指标序列（与 research/core.py 数值口径一致）。"""
    n = len(bar_states)
    states = encode_bar_states(bar_states)

    out: dict[str, np.ndarray] = {
        "ma5": np.full(n, np.nan, dtype=np.float64),
        "ma10": np.full(n, np.nan, dtype=np.float64),
        "ma20": np.full(n, np.nan, dtype=np.float64),
        "ma60": np.full(n, np.nan, dtype=np.float64),
        "hhv5": np.full(n, np.nan, dtype=np.float64),
        "llv5": np.full(n, np.nan, dtype=np.float64),
        "hhv20": np.full(n, np.nan, dtype=np.float64),
        "llv20": np.full(n, np.nan, dtype=np.float64),
        "hhv60": np.full(n, np.nan, dtype=np.float64),
        "llv60": np.full(n, np.nan, dtype=np.float64),
        "prior_high20": np.full(n, np.nan, dtype=np.float64),
        "prior_low20": np.full(n, np.nan, dtype=np.float64),
        "tr": np.full(n, np.nan, dtype=np.float64),
        "atr5": np.full(n, np.nan, dtype=np.float64),
        "atr20": np.full(n, np.nan, dtype=np.float64),
        "ma_slope20_atr": np.full(n, np.nan, dtype=np.float64),
        "ma_slope60_atr": np.full(n, np.nan, dtype=np.float64),
        "amount_ratio5": np.full(n, np.nan, dtype=np.float64),
        "amount_ratio20": np.full(n, np.nan, dtype=np.float64),
        "volume_ratio5": np.full(n, np.nan, dtype=np.float64),
        "volume_ratio20": np.full(n, np.nan, dtype=np.float64),
        "liquidity_mean20": np.full(n, np.nan, dtype=np.float64),
        "clv": np.full(n, np.nan, dtype=np.float64),
        "pos60": np.full(n, np.nan, dtype=np.float64),
        "bias20_atr": np.full(n, np.nan, dtype=np.float64),
        "dist_high20_atr": np.full(n, np.nan, dtype=np.float64),
        "range_ratio": np.full(n, np.nan, dtype=np.float64),
        "atr_ratio": np.full(n, np.nan, dtype=np.float64),
        "vol_ratio": np.full(n, np.nan, dtype=np.float64),
        "ret1": np.full(n, np.nan, dtype=np.float64),
        "ret3": np.full(n, np.nan, dtype=np.float64),
        "ret5": np.full(n, np.nan, dtype=np.float64),
        "ret20": np.full(n, np.nan, dtype=np.float64),
        "ret60": np.full(n, np.nan, dtype=np.float64),
        "ret120": np.full(n, np.nan, dtype=np.float64),
        "vol5": _compute_log_vol_series(hfq_close, states, 5),
        "vol20": _compute_log_vol_series(hfq_close, states, 20),
        "prior60_percentile": compute_prior60_percentile_series(
            hfq_close, states, window=60, require_nonnegative=False
        ),
        "turnover_pct60": (
            compute_prior60_percentile_series(
                turnover_rate, states, window=60, require_nonnegative=True
            )
            if turnover_rate is not None
            else np.full(n, np.nan, dtype=np.float64)
        ),
        # 三态编码：-1=UNKNOWN, 0=FALSE, 1=TRUE
        "hh_progress": np.full(n, -1, dtype=np.int8),
        "ll_progress": np.full(n, -1, dtype=np.int8),
        "price_damage": np.full(n, -1, dtype=np.int8),
        "ma_bull": np.full(n, -1, dtype=np.int8),
    }

    # 管道 B 固定会话端点收益 ret1/3/5/20/60/120（同步校验 OHLC 合法性）
    barrier_cs = np.zeros(n + 1, dtype=np.int32)
    valid_actual = np.zeros(n, dtype=np.bool_)
    for i in range(n):
        if states[i] == STATE_ACTUAL:
            o_i, h_i, l_i, c_i = hfq_open[i], hfq_high[i], hfq_low[i], hfq_close[i]
            ok_ohlc = (
                math.isfinite(o_i)
                and math.isfinite(h_i)
                and math.isfinite(l_i)
                and math.isfinite(c_i)
                and o_i > 0.0
                and h_i > 0.0
                and l_i > 0.0
                and c_i > 0.0
                and l_i <= h_i
                and l_i <= o_i
                and l_i <= c_i
                and o_i <= h_i
                and c_i <= h_i
            )
            valid_actual[i] = ok_ohlc
            barrier_cs[i + 1] = barrier_cs[i] + (0 if ok_ohlc else 1)
        elif states[i] == STATE_SUSPENDED:
            barrier_cs[i + 1] = barrier_cs[i]
        else:
            barrier_cs[i + 1] = barrier_cs[i] + 1
    for p in (1, 3, 5, 20, 60, 120):
        arr = out[f"ret{p}"]
        for i in range(p, n):
            if not valid_actual[i] or not valid_actual[i - p]:
                continue
            if barrier_cs[i + 1] - barrier_cs[i - p] != 0:
                continue
            arr[i] = hfq_close[i] / hfq_close[i - p] - 1.0

    # 管道 A（TECH_ACTUAL_R1）无缺口 ACTUAL 缓冲
    act_c = np.empty(n, dtype=np.float64)
    act_h = np.empty(n, dtype=np.float64)
    act_l = np.empty(n, dtype=np.float64)
    act_tr = np.empty(n, dtype=np.float64)
    act_amt = np.empty(n, dtype=np.float64)
    act_vol = np.empty(n, dtype=np.float64)
    act_len = 0

    for i in range(n):
        st = states[i]
        if st == STATE_SUSPENDED:
            continue
        if st != STATE_ACTUAL:
            act_len = 0
            continue
        o_i, h_i, l_i, c_i = hfq_open[i], hfq_high[i], hfq_low[i], hfq_close[i]
        if not (
            math.isfinite(o_i)
            and math.isfinite(h_i)
            and math.isfinite(l_i)
            and math.isfinite(c_i)
            and o_i > 0.0
            and h_i > 0.0
            and l_i > 0.0
            and c_i > 0.0
            and l_i <= h_i
            and l_i <= o_i
            and l_i <= c_i
            and o_i <= h_i
            and c_i <= h_i
        ):
            act_len = 0
            continue

        tr_i = (
            max(h_i - l_i, abs(h_i - act_c[act_len - 1]), abs(l_i - act_c[act_len - 1]))
            if act_len >= 1
            else np.nan
        )
        act_c[act_len] = c_i
        act_h[act_len] = h_i
        act_l[act_len] = l_i
        act_tr[act_len] = tr_i
        act_amt[act_len] = (
            raw_amount[i]
            if (math.isfinite(raw_amount[i]) and raw_amount[i] >= 0.0)
            else np.nan
        )
        act_vol[act_len] = (
            raw_vol[i] if (math.isfinite(raw_vol[i]) and raw_vol[i] >= 0.0) else np.nan
        )
        act_len += 1

        if h_i > l_i:
            out["clv"][i] = (c_i - l_i) / (h_i - l_i)
        if math.isfinite(tr_i):
            out["tr"][i] = tr_i

        for p in (5, 10, 20, 60):
            if act_len >= p:
                out[f"ma{p}"][i] = float(np.mean(act_c[act_len - p : act_len]))
        for p in (5, 20, 60):
            if act_len >= p:
                out[f"hhv{p}"][i] = float(np.max(act_h[act_len - p : act_len]))
                out[f"llv{p}"][i] = float(np.min(act_l[act_len - p : act_len]))
        if act_len >= 21:
            out["prior_high20"][i] = float(np.max(act_h[act_len - 21 : act_len - 1]))
            out["prior_low20"][i] = float(np.min(act_l[act_len - 21 : act_len - 1]))
            out["atr20"][i] = float(np.mean(act_tr[act_len - 20 : act_len]))
        if act_len >= 6:
            out["atr5"][i] = float(np.mean(act_tr[act_len - 5 : act_len]))

        atr20_i = out["atr20"][i]
        if math.isfinite(atr20_i) and atr20_i > 0.0:
            if act_len >= 25:
                ma20_cur = float(np.mean(act_c[act_len - 20 : act_len]))
                ma20_prev = float(np.mean(act_c[act_len - 25 : act_len - 5]))
                out["ma_slope20_atr"][i] = (ma20_cur - ma20_prev) / atr20_i
            if act_len >= 70:
                ma60_cur = float(np.mean(act_c[act_len - 60 : act_len]))
                ma60_prev = float(np.mean(act_c[act_len - 70 : act_len - 10]))
                out["ma_slope60_atr"][i] = (ma60_cur - ma60_prev) / atr20_i
            if math.isfinite(out["ma20"][i]):
                out["bias20_atr"][i] = (c_i - out["ma20"][i]) / atr20_i
            if math.isfinite(out["prior_high20"][i]):
                out["dist_high20_atr"][i] = (out["prior_high20"][i] - c_i) / atr20_i
            if math.isfinite(out["atr5"][i]):
                out["atr_ratio"][i] = out["atr5"][i] / atr20_i

        # 量额比（严格前 N 有效日均值）
        for p in (5, 20):
            if act_len >= p + 1:
                p_amt = act_amt[act_len - p - 1 : act_len - 1]
                cur_a = act_amt[act_len - 1]
                if np.all(np.isfinite(p_amt)) and math.isfinite(cur_a):
                    m_amt = float(np.mean(p_amt))
                    if p == 20:
                        out["liquidity_mean20"][i] = m_amt
                    if m_amt > 0.0:
                        out[f"amount_ratio{p}"][i] = cur_a / m_amt
                p_vol = act_vol[act_len - p - 1 : act_len - 1]
                cur_v = act_vol[act_len - 1]
                if np.all(np.isfinite(p_vol)) and math.isfinite(cur_v):
                    m_vol = float(np.mean(p_vol))
                    if m_vol > 0.0:
                        out[f"volume_ratio{p}"][i] = cur_v / m_vol

        # pos60
        if math.isfinite(out["hhv60"][i]) and math.isfinite(out["llv60"][i]):
            span60 = out["hhv60"][i] - out["llv60"][i]
            if span60 > 0.0:
                out["pos60"][i] = (c_i - out["llv60"][i]) / span60

        # range_ratio & vol_ratio
        if (
            math.isfinite(out["hhv5"][i])
            and math.isfinite(out["llv5"][i])
            and math.isfinite(out["hhv20"][i])
            and math.isfinite(out["llv20"][i])
        ):
            den = out["hhv20"][i] - out["llv20"][i]
            if den > 0.0:
                out["range_ratio"][i] = (out["hhv5"][i] - out["llv5"][i]) / den
        if (
            math.isfinite(out["vol5"][i])
            and math.isfinite(out["vol20"][i])
            and out["vol20"][i] > 0.0
        ):
            out["vol_ratio"][i] = out["vol5"][i] / out["vol20"][i]

        # hh_progress & ll_progress（10 根 ACTUAL 分前后两段各 5 根）
        if act_len >= 10:
            out["hh_progress"][i] = (
                1
                if np.max(act_h[act_len - 5 : act_len])
                > np.max(act_h[act_len - 10 : act_len - 5])
                else 0
            )
            out["ll_progress"][i] = (
                1
                if np.min(act_l[act_len - 5 : act_len])
                < np.min(act_l[act_len - 10 : act_len - 5])
                else 0
            )

        # price_damage（ALG-15：close < prior_low20 - 0.5 * atr20 and ret1 < 0）
        pl20 = out["prior_low20"][i]
        r1 = out["ret1"][i]
        if math.isfinite(pl20) and math.isfinite(atr20_i) and math.isfinite(r1):
            out["price_damage"][i] = (
                1
                if (c_i < pl20 - CORE_PRICE_DAMAGE_ATR_MULT * atr20_i and r1 < 0.0)
                else 0
            )

        # ma_bull（多头排列：close > ma20 且 ma5 > ma10 > ma20）
        m5, m10, m20 = out["ma5"][i], out["ma10"][i], out["ma20"][i]
        if math.isfinite(m5) and math.isfinite(m10) and math.isfinite(m20):
            out["ma_bull"][i] = 1 if (c_i > m20 and m5 > m10 and m10 > m20) else 0

    return out


def build_exclusion_reason(
    *,
    bar_state: str,
    is_bj: bool,
    is_research_universe: bool,
    ma_bull: bool | None,
    price_damage: bool | None,
    atr20: float | None,
    rps20: float | None,
    seed_passed: bool,
    is_st: bool | None = None,
    is_delisting_period: bool | None = None,
    liquidity_mean20: float | None = None,
    bias20_atr: float | None = None,
    min_rps20: float = CORE_SEED_MIN_RPS20,
    min_liquidity_mean20: float = CORE_SEED_MIN_LIQUIDITY_MEAN20_YUAN,
    max_bias20_atr: float = CORE_SEED_MAX_BIAS20_ATR,
) -> str:
    """为全池任意个股（含落选股与范围外股）生成可读、可溯源的中文落选/入围解释。"""
    prefix_notes: list[str] = []
    if is_st is True:
        prefix_notes.append("ST警示股（仍在研究总体内）")
    elif is_st is None:
        prefix_notes.append("ST状态未知（namechange缺失）")
    if is_delisting_period is None:
        prefix_notes.append("退市整理期状态未知（namechange缺失）")
    if bar_state == "PRE_LISTING":
        return "目标日尚未上市" + ("（北交所）" if is_bj else "")
    if bar_state == "POST_DELISTING":
        return "目标日已退市" + ("（北交所）" if is_bj else "")
    if is_delisting_period is True:
        return "退市整理期证券（不入正式选股池）"
    if is_bj:
        return (
            "北交所证券（非沪深正式研究范围，保留基础画像、K线与搜索，不入正式选股池）"
        )
    if not is_research_universe:
        if is_delisting_period is None:
            return "；".join(
                prefix_notes + ["暂不纳入正式研究总体（退市整理期状态未知或非沪深A股）"]
            )
        return "非沪深正式研究范围证券（如B股/基金/非A股，不入正式选股池）"
    if bar_state == "SUSPENDED":
        return "；".join(prefix_notes + ["目标日停牌无成交，不参与当日信号筛选"])
    if bar_state in ("DATA_MISSING", "UNKNOWN"):
        return "；".join(prefix_notes + ["目标日行情或复权因子缺失，窗口指标阻断"])
    reasons: list[str] = list(prefix_notes)
    if atr20 is None:
        reasons.append("上市或无缺口有效交易日不足21日（ATR20/前高未就绪）")
    if price_damage is True:
        reasons.append("触发20日价格损伤（跌破前低0.5×ATR20且当日收阴）")
    elif price_damage is None:
        reasons.append("20日价格损伤暂不可评估（复牌首日或前置窗口不足）")
    if ma_bull is False:
        reasons.append("未形成均线多头结构（收盘未站上MA20或MA5/10/20未多头排列）")
    elif ma_bull is None:
        reasons.append("均线窗口未满（MA20未就绪）")
    if rps20 is None:
        reasons.append("RPS20横截面排名未就绪（20日固定会话端点不足或被缺口阻断）")
    elif rps20 < min_rps20:
        reasons.append(f"RPS20={rps20:.1f} 未达强势门槛（<{min_rps20:.1f}）")
    if liquidity_mean20 is not None and liquidity_mean20 < min_liquidity_mean20:
        reasons.append(
            f"近20日成交额均值={liquidity_mean20 / 1e4:.0f}万 未达流动性门槛（<{min_liquidity_mean20 / 1e4:.0f}万）"
        )
    if bias20_atr is not None and bias20_atr >= max_bias20_atr:
        reasons.append(f"20日ATR乖离={bias20_atr:.2f} 偏高（>={max_bias20_atr:.1f}）")
    if seed_passed:
        note = "通过基础多头与强势初筛（待工作项15叠加完整D0压缩与动量Seed门控）"
        return "；".join(prefix_notes + [note])
    return "；".join(reasons) if reasons else "未满足基础初筛条件"


def compute_relative_market_returns(
    ret_series: np.ndarray,
    eligible_mask: np.ndarray,
    *,
    max_missing_ratio: float = CORE_REL_MARKET_MAX_MISSING_RATIO,
) -> np.ndarray:
    """计算单日横截面相对市场收益（缺失成员比例 > 20% 时全员置 NaN）。"""
    n = ret_series.shape[0]
    out = np.full(n, np.nan, dtype=np.float64)
    elig_idx = np.flatnonzero(eligible_mask)
    denom = elig_idx.shape[0]
    if denom == 0:
        return out
    elig_vals = ret_series[elig_idx]
    known_mask = np.isfinite(elig_vals)
    known_vals = elig_vals[known_mask]
    missing = denom - known_vals.shape[0]
    if known_vals.shape[0] == 0 or (missing > denom * max_missing_ratio + 1e-12):
        # 严格遵循 research/cross_section.py：missing / denominator > 1/5 时置 UNKNOWN
        return out
    mean_ret = float(np.mean(known_vals))
    out[elig_idx[known_mask]] = known_vals - mean_ret
    return out


def build_daily_cross_section(
    *,
    price_features_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None = None,
    namechange_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    trade_cal_df: pl.DataFrame | None = None,
    target_dates: list[date] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """构建全池日截面（daily_cross_section）与扩展画像诊断视图。

    返回 (cross_section_df, extended_profile_df)：
    - cross_section_df 严格符合 daily_cross_section 全湖 Schema，可直接发布快照；
    - extended_profile_df 附加完整 Core/Profile/Seed/相对市场字段，供个股详情与 Parity 对账使用。
    """
    if price_features_df.is_empty():
        empty_cs = sanitize_df(pl.DataFrame(), "daily_cross_section")
        return empty_cs, empty_cs

    df = price_features_df.sort(["ts_code", "trade_date"]).with_columns(
        pl.col("ts_code").cast(pl.String)
    )

    # 1) 关联 stock_basic 判断北交所与正式研究池范围
    if not stock_basic_df.is_empty():
        sb = stock_basic_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("is_bj").cast(pl.Boolean)
                if "is_bj" in stock_basic_df.columns
                else pl.col("ts_code")
                .cast(pl.String)
                .str.ends_with(".BJ")
                .alias("is_bj"),
            ]
        ).unique(subset=["ts_code"], keep="last")
        df = df.join(sb, on="ts_code", how="left")
    else:
        df = df.with_columns(pl.col("ts_code").str.ends_with(".BJ").alias("is_bj"))
    df = df.with_columns(
        [
            pl.col("is_bj").fill_null(False),
            (~pl.col("is_bj").fill_null(False)).alias("is_research_universe"),
        ]
    )

    # 2) 关联 daily_basic（估值、市值、换手）
    basic_cols = (
        "turnover_rate",
        "turnover_rate_f",
        "total_mv",
        "circ_mv",
        "pe_ttm",
        "pb",
        "ps_ttm",
        "dv_ttm",
    )
    if daily_basic_df is not None and not daily_basic_df.is_empty():
        sel = [pl.col("ts_code").cast(pl.String), pl.col("trade_date").cast(pl.Date)]
        for c in basic_cols:
            if c in daily_basic_df.columns:
                sel.append(pl.col(c).cast(pl.Float64))
            else:
                sel.append(pl.lit(None).cast(pl.Float64).alias(c))
        db_sub = daily_basic_df.select(sel).unique(
            subset=["ts_code", "trade_date"], keep="last"
        )
        df = df.join(db_sub, on=["ts_code", "trade_date"], how="left")
    else:
        df = df.with_columns(
            [pl.lit(None).cast(pl.Float64).alias(c) for c in basic_cols]
        )

    # 3) 5 年滚动估值中秩分位（仅 pe_ttm / pb / dv_ttm）
    df = compute_valuation_pct5y_df(df)

    # 4) 关联 namechange 执行严格 PIT（ann_date <= trade_date）判定当日 is_st 与 is_delisting_period
    if namechange_df is not None and not namechange_df.is_empty():
        has_ann = "ann_date" in namechange_df.columns
        has_delist = "is_delisting_period" in namechange_df.columns
        nc = namechange_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("start_date").cast(pl.Date),
                pl.col("end_date").cast(pl.Date),
                (
                    pl.col("ann_date").cast(pl.Date)
                    if has_ann
                    else pl.lit(None).cast(pl.Date)
                ).alias("ann_date"),
                pl.col("is_st").cast(pl.Boolean),
                (
                    pl.col("is_delisting_period").cast(pl.Boolean)
                    if has_delist
                    else pl.lit(None, dtype=pl.Boolean)
                ).alias("is_delisting_period"),
            ]
        )
        nc_matched = (
            df.select(["ts_code", "trade_date"])
            .join(nc, on="ts_code", how="inner")
            .filter(
                (pl.col("trade_date") >= pl.col("start_date"))
                & (
                    pl.col("end_date").is_null()
                    | (pl.col("trade_date") <= pl.col("end_date"))
                )
                & (
                    pl.col("ann_date").is_null()
                    | (pl.col("ann_date") <= pl.col("trade_date"))
                )
            )
            .sort(
                ["ts_code", "trade_date", "start_date", "ann_date"],
                descending=[False, False, True, True],
                nulls_last=True,
            )
            .unique(subset=["ts_code", "trade_date"], keep="first", maintain_order=True)
            .select(["ts_code", "trade_date", "is_st", "is_delisting_period"])
            .with_columns(pl.lit(True).alias("_nc_matched"))
        )
        # 仅对从未命中更名记录的正常股填 False；若命中更名记录但其自身 is_st/is_delisting_period 为 NULL 则诚实保留 None
        df = (
            df.join(nc_matched, on=["ts_code", "trade_date"], how="left")
            .with_columns(
                [
                    pl.when(pl.col("_nc_matched").is_null())
                    .then(pl.lit(False))
                    .otherwise(pl.col("is_st"))
                    .alias("is_st"),
                    (
                        pl.when(pl.col("_nc_matched").is_null())
                        .then(pl.lit(False))
                        .otherwise(pl.col("is_delisting_period"))
                        if has_delist
                        else pl.lit(None, dtype=pl.Boolean)
                    ).alias("is_delisting_period"),
                ]
            )
            .drop("_nc_matched")
        )
    else:
        # namechange_df 缺失或为空时，严禁静默把 is_st 或 is_delisting_period 填成 False
        df = df.with_columns(
            [
                pl.lit(None, dtype=pl.Boolean).alias("is_st"),
                pl.lit(None, dtype=pl.Boolean).alias("is_delisting_period"),
            ]
        )

    # 精确收紧正式研究总体：排除北交所、B股/ETF/指数非A股代码、退市整理期（含未知退市整理期状态 fail-closed）
    # 以及 PRE_LISTING/POST_DELISTING；兼容 5 位与 6 位退市码 T\d{5,6}，并保留 ST 股
    is_a_share_code = pl.col("ts_code").str.contains(A_SHARE_CODE_REGEX)
    is_listed_now = ~pl.col("bar_state").cast(pl.String).is_in(
        ["PRE_LISTING", "POST_DELISTING"]
    )
    # 金融域 P1（A09）：is_delisting_period=None（如 namechange 缺失）严禁 .fill_null(False) 静默放行，
    # 仅已证实非退市整理期（== False）方可纳入正式研究总体
    is_confirmed_not_delisting = (
        pl.col("is_delisting_period").eq(False).fill_null(False)
    )
    df = df.with_columns(
        (
            ~pl.col("is_bj")
            & is_a_share_code
            & is_confirmed_not_delisting
            & is_listed_now
        ).alias("is_research_universe")
    )

    # 5) 关联申万 PIT 行业区间（sw_l1/l2/l3_code）；严禁对同日双行业冲突静默 keep='last'
    if sw_members_df is not None and not sw_members_df.is_empty():
        sw = sw_members_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("in_date").cast(pl.Date),
                pl.col("out_date").cast(pl.Date),
                pl.col("l1_code").cast(pl.String).alias("sw_l1_code"),
                pl.col("l2_code").cast(pl.String).alias("sw_l2_code"),
                pl.col("l3_code").cast(pl.String).alias("sw_l3_code"),
            ]
        )
        sw_hits = (
            df.select(["ts_code", "trade_date"])
            .join(sw, on="ts_code", how="inner")
            .filter(
                (pl.col("trade_date") >= pl.col("in_date"))
                & (
                    pl.col("out_date").is_null()
                    | (pl.col("trade_date") <= pl.col("out_date"))
                )
            )
            .select(
                [
                    "ts_code",
                    "trade_date",
                    "in_date",
                    "sw_l1_code",
                    "sw_l2_code",
                    "sw_l3_code",
                ]
            )
        )
        sw_conflicts = (
            sw_hits.group_by(["ts_code", "trade_date"])
            .agg(
                [
                    pl.col("sw_l1_code").n_unique().alias("_n1"),
                    pl.col("sw_l2_code").n_unique().alias("_n2"),
                    pl.col("sw_l3_code").n_unique().alias("_n3"),
                ]
            )
            .filter((pl.col("_n1") > 1) | (pl.col("_n2") > 1) | (pl.col("_n3") > 1))
        )
        if not sw_conflicts.is_empty():
            sample = sw_conflicts.head(5).to_dicts()
            raise ValueError(
                f"build_daily_cross_section 检测到同股同日申万双行业冲突（禁止静默丢弃）：{sample}"
            )
        sw_matched = (
            sw_hits.sort(["ts_code", "trade_date", "in_date"])
            .unique(subset=["ts_code", "trade_date"], keep="last")
            .select(["ts_code", "trade_date", "sw_l1_code", "sw_l2_code", "sw_l3_code"])
        )
        df = df.join(sw_matched, on=["ts_code", "trade_date"], how="left")
    else:
        df = df.with_columns(
            [
                pl.lit(None).cast(pl.String).alias(c)
                for c in ("sw_l1_code", "sw_l2_code", "sw_l3_code")
            ]
        )

    # 6) 逐股计算完整 Core/Profile/turnover_pct60/ret60/ret120
    df = df.sort(["ts_code", "trade_date"])
    n = df.height
    codes = df["ts_code"].to_numpy()
    states_list = df["bar_state"].cast(pl.String).to_list()
    hfq_o = df["hfq_open"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_h = df["hfq_high"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_l = df["hfq_low"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_c = df["hfq_close"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    r_vol = df["raw_vol"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    r_amt = df["raw_amount"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    turn_r = df["turnover_rate"].cast(pl.Float64).fill_null(np.nan).to_numpy()

    change_idx = np.flatnonzero(codes[1:] != codes[:-1]) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [n]))

    float_core_cols = (
        "ret60",
        "ret120",
        "turnover_pct60",
        "pos60",
        "clv",
        "atr5",
        "ma_slope20_atr",
        "ma_slope60_atr",
        "prior_low20",
        "bias20_atr",
        "dist_high20_atr",
        "range_ratio",
        "atr_ratio",
        "vol5",
        "vol20",
        "vol_ratio",
        "amount_ratio5",
        "amount_ratio20",
        "volume_ratio5",
        "volume_ratio20",
        "liquidity_mean20",
        "prior60_percentile",
    )
    core_bufs = {c: np.full(n, np.nan, dtype=np.float64) for c in float_core_cols}
    ma_bull_buf = np.full(n, -1, dtype=np.int8)
    damage_buf = np.full(n, -1, dtype=np.int8)
    hh_prog_buf = np.full(n, -1, dtype=np.int8)
    ll_prog_buf = np.full(n, -1, dtype=np.int8)

    for s, e in zip(starts, ends, strict=True):
        m = compute_symbol_core_metrics(
            bar_states=states_list[s:e],
            hfq_open=hfq_o[s:e],
            hfq_high=hfq_h[s:e],
            hfq_low=hfq_l[s:e],
            hfq_close=hfq_c[s:e],
            raw_vol=r_vol[s:e],
            raw_amount=r_amt[s:e],
            turnover_rate=turn_r[s:e],
        )
        for c in float_core_cols:
            core_bufs[c][s:e] = m[c]
        ma_bull_buf[s:e] = m["ma_bull"]
        damage_buf[s:e] = m["price_damage"]
        hh_prog_buf[s:e] = m["hh_progress"]
        ll_prog_buf[s:e] = m["ll_progress"]

    def _tri_to_bool_series(name: str, arr: np.ndarray) -> pl.Series:
        return pl.Series(
            name,
            [None if v < 0 else bool(v) for v in arr],
            dtype=pl.Boolean,
        )

    # pct_chg 保留交易所当日真实涨跌幅：优先使用管道 B ret1，在窗口首日/停牌复牌首日/上市首日
    # 回退至 raw_close / raw_pre_close - 1.0（严格限 ACTUAL 且正有限），不污染管道 B 的 ret1 本身
    raw_pct_fallback = (
        pl.when(
            (pl.col("bar_state") == "ACTUAL")
            & pl.col("raw_close").is_finite()
            & pl.col("raw_pre_close").is_finite()
            & (pl.col("raw_close") > 0.0)
            & (pl.col("raw_pre_close") > 0.0)
            & ((pl.col("raw_close") / pl.col("raw_pre_close") - 1.0).is_finite())
        )
        .then(pl.col("raw_close") / pl.col("raw_pre_close") - 1.0)
        .otherwise(None)
    )
    pct_chg_expr = (
        pl.when(pl.col("bar_state") == "ACTUAL")
        .then(pl.coalesce([pl.col("ret1"), raw_pct_fallback]))
        .otherwise(None)
        .alias("pct_chg")
    )

    df = df.with_columns(
        [
            *[
                pl.Series(c, core_bufs[c], dtype=pl.Float64).fill_nan(None)
                for c in float_core_cols
            ],
            _tri_to_bool_series("ma_bull", ma_bull_buf),
            _tri_to_bool_series("price_damage", damage_buf),
            _tri_to_bool_series("hh_progress", hh_prog_buf),
            _tri_to_bool_series("ll_progress", ll_prog_buf),
            pct_chg_expr,
        ]
    )

    # 7) 官方交易日历滞后映射（供相对市场终点/起点对齐与 RPS5/20 1/3 日变化共用，杜绝缺行 shift 错位）
    if trade_cal_df is not None and not trade_cal_df.is_empty():
        cal_src = trade_cal_df
        if "exchange" in cal_src.columns:
            sse_cal = cal_src.filter(
                pl.col("exchange").cast(pl.String).str.to_uppercase() == "SSE"
            )
            if not sse_cal.is_empty():
                cal_src = sse_cal
        cal_dates = (
            cal_src.filter(pl.col("is_open") == 1)
            .select("trade_date")
            .unique()
            .sort("trade_date")["trade_date"]
            .to_list()
        )
    else:
        cal_dates = (
            df.select("trade_date").unique().sort("trade_date")["trade_date"].to_list()
        )

    lag_map_rows = [
        {
            "trade_date": d,
            "_prev1_date": cal_dates[i - 1] if i >= 1 else None,
            "_prev3_date": cal_dates[i - 3] if i >= 3 else None,
            "_prev5_date": cal_dates[i - 5] if i >= 5 else None,
            "_prev20_date": cal_dates[i - 20] if i >= 20 else None,
        }
        for i, d in enumerate(cal_dates)
    ]
    lag_map = pl.DataFrame(
        lag_map_rows,
        schema={
            "trade_date": pl.Date,
            "_prev1_date": pl.Date,
            "_prev3_date": pl.Date,
            "_prev5_date": pl.Date,
            "_prev20_date": pl.Date,
        },
    )

    # 相对市场 Universe 严格排除 PRE_LISTING/POST_DELISTING（且按官方交易日历精确校验起点 T-p 是否在市）
    df = df.sort(["ts_code", "trade_date"]).with_columns(
        (
            ~pl.col("bar_state")
            .cast(pl.String)
            .is_in(["PRE_LISTING", "POST_DELISTING"])
        ).alias("_is_listed_cur")
    )
    listed_lookup = df.select(["ts_code", "trade_date", "_is_listed_cur"])
    df = df.join(lag_map, on="trade_date", how="left")
    for p in (1, 3, 5, 20):
        prev_col = f"_prev{p}_date"
        flag_col = f"_listed_p{p}"
        df = (
            df.join(
                listed_lookup.rename(
                    {"trade_date": prev_col, "_is_listed_cur": flag_col}
                ),
                on=["ts_code", prev_col],
                how="left",
            )
            .with_columns(
                (
                    pl.col("is_research_universe")
                    & pl.col("_is_listed_cur")
                    & pl.col(flag_col).fill_null(False)
                ).alias(f"_rel_elig_{p}")
            )
            .drop(flag_col)
        )

    df = df.sort(["trade_date", "ts_code"])
    dates_arr = df["trade_date"].to_numpy()
    elig_arr = df["is_research_universe"].to_numpy() & df["_is_listed_cur"].to_numpy()
    rel_elig_arrays = {p: df[f"_rel_elig_{p}"].to_numpy() for p in (1, 3, 5, 20)}
    d_change = np.flatnonzero(dates_arr[1:] != dates_arr[:-1]) + 1
    d_starts = np.concatenate(([0], d_change))
    d_ends = np.concatenate((d_change, [n]))

    rps_cols = {p: np.full(n, np.nan, dtype=np.float64) for p in (5, 20, 60, 120)}
    rel_cols = {p: np.full(n, np.nan, dtype=np.float64) for p in (1, 3, 5, 20)}
    ret_arrays = {
        p: df[f"ret{p}"].cast(pl.Float64).fill_null(np.nan).to_numpy()
        for p in (1, 3, 5, 20, 60, 120)
    }

    for s, e in zip(d_starts, d_ends, strict=True):
        elig_slice = elig_arr[s:e]
        for p in (5, 20, 60, 120):
            r_slice = np.where(elig_slice, ret_arrays[p][s:e], np.nan)
            rps_cols[p][s:e] = compute_rps_cross_section(r_slice)
        for p in (1, 3, 5, 20):
            rel_cols[p][s:e] = compute_relative_market_returns(
                ret_arrays[p][s:e], rel_elig_arrays[p][s:e]
            )

    df = df.with_columns(
        [
            *[
                pl.Series(f"rps{p}", rps_cols[p], dtype=pl.Float64).fill_nan(None)
                for p in (5, 20, 60, 120)
            ],
            *[
                pl.Series(f"rel_market_{p}", rel_cols[p], dtype=pl.Float64).fill_nan(
                    None
                )
                for p in (1, 3, 5, 20)
            ],
        ]
    ).drop(
        [
            "_is_listed_cur",
            "_rel_elig_1",
            "_rel_elig_3",
            "_rel_elig_5",
            "_rel_elig_20",
            "_prev5_date",
            "_prev20_date",
        ]
    )

    # 8) 严格按官方交易日历精确匹配前 1 / 前 3 会话计算 RPS5/20 变化
    rps_lookup = df.select(["ts_code", "trade_date", "rps5", "rps20"])
    df = (
        df.sort(["ts_code", "trade_date"])
        .join(
            rps_lookup.rename(
                {"trade_date": "_prev1_date", "rps5": "_rps5_p1", "rps20": "_rps20_p1"}
            ),
            on=["ts_code", "_prev1_date"],
            how="left",
        )
        .join(
            rps_lookup.rename(
                {"trade_date": "_prev3_date", "rps5": "_rps5_p3", "rps20": "_rps20_p3"}
            ),
            on=["ts_code", "_prev3_date"],
            how="left",
        )
        .with_columns(
            [
                (pl.col("rps5") - pl.col("_rps5_p1")).alias("rps5_chg1"),
                (pl.col("rps5") - pl.col("_rps5_p3")).alias("rps5_chg3"),
                (pl.col("rps20") - pl.col("_rps20_p1")).alias("rps20_chg1"),
                (pl.col("rps20") - pl.col("_rps20_p3")).alias("rps20_chg3"),
            ]
        )
        .drop(
            [
                "_prev1_date",
                "_prev3_date",
                "_rps5_p1",
                "_rps20_p1",
                "_rps5_p3",
                "_rps20_p3",
            ]
        )
    )

    # 9) 计算基础多头初筛（叠流动性与乖离基本门控，完整 D0 Seed 待工作项 15）与全池落选/入围原因
    if target_dates is not None:
        df = df.filter(pl.col("trade_date").is_in(list(target_dates)))

    seed_flags: list[bool] = []
    reasons: list[str] = []
    turn_bands: list[str | None] = []
    for row in df.select(
        [
            "bar_state",
            "is_bj",
            "is_research_universe",
            "ma_bull",
            "price_damage",
            "hfq_atr20",
            "rps20",
            "turnover_pct60",
            "is_st",
            "is_delisting_period",
            "liquidity_mean20",
            "bias20_atr",
        ]
    ).iter_rows():
        (
            b_st,
            is_bj,
            is_univ,
            ma_b,
            dmg,
            atr20_v,
            rps20_v,
            t_pct,
            is_st_v,
            is_del_v,
            liq20_v,
            bias20_v,
        ) = row
        atr_c = _clean_float(atr20_v)
        rps_c = _clean_float(rps20_v)
        liq_c = _clean_float(liq20_v)
        bias_c = _clean_float(bias20_v)
        seed_ok = bool(
            is_univ
            and not is_bj
            and b_st == "ACTUAL"
            and ma_b is True
            and dmg is False
            and atr_c is not None
            and rps_c is not None
            and rps_c >= CORE_SEED_MIN_RPS20
            and (liq_c is not None and liq_c >= CORE_SEED_MIN_LIQUIDITY_MEAN20_YUAN)
            and (bias_c is not None and bias_c < CORE_SEED_MAX_BIAS20_ATR)
        )
        seed_flags.append(seed_ok)
        reasons.append(
            build_exclusion_reason(
                bar_state=str(b_st),
                is_bj=bool(is_bj),
                is_research_universe=bool(is_univ),
                ma_bull=ma_b,
                price_damage=dmg,
                atr20=atr_c,
                rps20=rps_c,
                seed_passed=seed_ok,
                is_st=None if is_st_v is None else bool(is_st_v),
                is_delisting_period=None if is_del_v is None else bool(is_del_v),
                liquidity_mean20=liq_c,
                bias20_atr=bias_c,
            )
        )
        turn_bands.append(classify_turnover_band(_clean_float(t_pct)))

    extended_df = df.with_columns(
        [
            pl.Series("is_seed", seed_flags, dtype=pl.Boolean),
            pl.Series("exclusion_reason", reasons, dtype=pl.String),
            pl.Series("turnover_band", turn_bands, dtype=pl.String),
        ]
    )

    # 映射对齐 daily_cross_section Schema（后续阶段字段补合法可空占位）
    cs_raw = extended_df.select(
        [
            "trade_date",
            "ts_code",
            "bar_state",
            "is_research_universe",
            "is_bj",
            "is_st",
            "sw_l1_code",
            "sw_l2_code",
            "sw_l3_code",
            "raw_close",
            "pct_chg",
            "raw_amount",
            "turnover_rate",
            "turnover_rate_f",
            "turnover_pct60",
            "total_mv",
            "circ_mv",
            "pe_ttm",
            "pb",
            "ps_ttm",
            "dv_ttm",
            "pe_ttm_pct5y",
            "pb_pct5y",
            "dv_ttm_pct5y",
            "rps5",
            "rps5_chg1",
            "rps5_chg3",
            "rps20",
            "rps20_chg1",
            "rps20_chg3",
            "rps60",
            "rps120",
            "ma_bull",
            "exclusion_reason",
        ]
    )
    cross_section_df = sanitize_df(cs_raw, "daily_cross_section")
    return cross_section_df, extended_df


__all__ = [
    "build_daily_cross_section",
    "build_exclusion_reason",
    "compute_relative_market_returns",
    "compute_symbol_core_metrics",
]
