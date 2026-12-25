"""静态 HFQ+RAW 价格底座、四态 bar_state、三类物理隔离窗口管道与跨年尾段续接引擎。

合同依据（TDD §4.1 + 工作项 07）：
- 静态后复权：H(t) = RAW(t) * adj_factor(t)，不覆盖 RAW；
- 四态（及上市前/退市后边界）bar_state：
  ACTUAL / SUSPENDED / DATA_MISSING / PRE_LISTING / POST_DELISTING / UNKNOWN；
  daily(vol > 0) 优先于 suspend_d 裁决盘中停复牌（记 is_intraday_suspend=True）；
- 三类物理隔离窗口管道：
  1. 管道 A（TECH_ACTUAL_R1）：跳过已知 SUSPENDED，遇 DATA_MISSING/UNKNOWN 阻断，
     计算 MA5/10/20/60/120/250、ATR20（严格 21 根有效 K 线产生 20 个 TR 且前缀无缺口）、
     hfq_atr20_prev、hfq_prior_high20 及完整 Core 辅助特征；
  2. 管道 B（CROSS_SESSION_R1）：固定官方市场会话端点 T 与 T-k（k=1,3,5,20,60,120），
     端点均须 ACTUAL，中间允许 SUSPENDED 但禁 DATA_MISSING/UNKNOWN/PRE_LISTING；
     vol5/vol20 要求窗口内全 ACTUAL（ddof=0 对数收益标准差）；
  3. 管道 C（D0_SESSION_R2）：20 会话 D0 连续窗特征（d0_ma5/10/20、d0_phc20、d0_phh20、
     d0_ols20_slope、d0_ols20_r2、d0_liq20_median、d0_amr20）；
- 跨年尾段续接：拼接历史尾段预热窗口计算后截断回目标区间，结果与全量计算一致（误差 <= 1e-12）。
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import polars as pl

from stock_a.pro_v2.lake.schemas import sanitize_df

# bar_state 数值编码（供 Numba/NumPy 内核使用）
STATE_MISSING_OR_UNKNOWN = 0
STATE_ACTUAL = 1
STATE_SUSPENDED = 2
STATE_OUTSIDE_LISTING = 3

# 跨年续接默认历史预热交易日数（覆盖 MA250 + 长停牌余量）
DEFAULT_INCREMENTAL_WARMUP_SESSIONS = 360


def encode_bar_states(states: list[str] | np.ndarray) -> np.ndarray:
    """将 bar_state 字符串编码为紧凑 int8 向量。"""
    n = len(states)
    out = np.zeros(n, dtype=np.int8)
    for i, s in enumerate(states):
        if s == "ACTUAL":
            out[i] = STATE_ACTUAL
        elif s == "SUSPENDED":
            out[i] = STATE_SUSPENDED
        elif s in ("PRE_LISTING", "POST_DELISTING"):
            out[i] = STATE_OUTSIDE_LISTING
        else:
            out[i] = STATE_MISSING_OR_UNKNOWN
    return out


def _is_valid_ohlc(o: float, h: float, low: float, c: float) -> bool:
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


def build_price_panel(
    *,
    trade_cal_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    adj_factor_df: pl.DataFrame,
    suspend_d_df: pl.DataFrame | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    ts_codes: list[str] | None = None,
) -> pl.DataFrame:
    """按官方开市日历与证券上市区间展开原始日线，裁决 bar_state 与静态 HFQ 价格。"""
    if trade_cal_df.is_empty() or stock_basic_df.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")

    cal_src = trade_cal_df
    if "exchange" in cal_src.columns:
        sse_cal = cal_src.filter(
            pl.col("exchange").cast(pl.String).str.to_uppercase() == "SSE"
        )
        if not sse_cal.is_empty():
            cal_src = sse_cal
    cal = (
        cal_src.filter(pl.col("is_open") == 1)
        .select("trade_date")
        .unique()
        .sort("trade_date")
    )
    if start_date is not None:
        cal = cal.filter(pl.col("trade_date") >= start_date)
    if end_date is not None:
        cal = cal.filter(pl.col("trade_date") <= end_date)
    if cal.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")
    first_open_date: date = cal["trade_date"][0]

    stocks = stock_basic_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("list_date").cast(pl.Date),
            pl.col("delist_date").cast(pl.Date)
            if "delist_date" in stock_basic_df.columns
            else pl.lit(None).cast(pl.Date).alias("delist_date"),
        ]
    ).unique(subset=["ts_code"], keep="last")
    if ts_codes is not None:
        stocks = stocks.filter(pl.col("ts_code").is_in(list(ts_codes)))
    if stocks.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")

    # 笛卡尔展开 (ts_code x 官方开市日)
    grid = stocks.join(cal, how="cross").sort(["ts_code", "trade_date"])

    # 合并 daily（原始未复权）
    if not daily_df.is_empty():
        d_sub = daily_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("open").cast(pl.Float64).alias("raw_open"),
                pl.col("high").cast(pl.Float64).alias("raw_high"),
                pl.col("low").cast(pl.Float64).alias("raw_low"),
                pl.col("close").cast(pl.Float64).alias("raw_close"),
                pl.col("pre_close").cast(pl.Float64).alias("raw_pre_close")
                if "pre_close" in daily_df.columns
                else pl.lit(None).cast(pl.Float64).alias("raw_pre_close"),
                pl.col("vol").cast(pl.Float64).alias("raw_vol"),
                pl.col("amount").cast(pl.Float64).alias("raw_amount"),
            ]
        ).unique(subset=["ts_code", "trade_date"], keep="last")
        grid = grid.join(d_sub, on=["ts_code", "trade_date"], how="left")
    else:
        grid = grid.with_columns(
            [
                pl.lit(None).cast(pl.Float64).alias(c)
                for c in (
                    "raw_open",
                    "raw_high",
                    "raw_low",
                    "raw_close",
                    "raw_pre_close",
                    "raw_vol",
                    "raw_amount",
                )
            ]
        )

    # 合并 adj_factor（允许停牌日保留合法除权因子）
    if not adj_factor_df.is_empty():
        a_sub = adj_factor_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("adj_factor").cast(pl.Float64),
            ]
        ).unique(subset=["ts_code", "trade_date"], keep="last")
        grid = grid.join(a_sub, on=["ts_code", "trade_date"], how="left")
    else:
        grid = grid.with_columns(pl.lit(None).cast(pl.Float64).alias("adj_factor"))

    # 合并 suspend_d（保留 S/R 区分，并提取窗口前最新停复牌态支持跨日续停继承）
    prior_susp_df: pl.DataFrame | None = None
    if suspend_d_df is not None and not suspend_d_df.is_empty():
        has_type = "suspend_type" in suspend_d_df.columns
        s_base = suspend_d_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                (
                    pl.col("suspend_type").cast(pl.String).str.to_uppercase()
                    if has_type
                    else pl.lit("S")
                ).alias("_s_type"),
            ]
        )
        s_agg = s_base.group_by(["ts_code", "trade_date"]).agg(
            [
                (pl.col("_s_type") == "S").any().alias("_has_suspend_s"),
                (pl.col("_s_type") == "R").any().alias("_has_suspend_r"),
                pl.len().gt(0).alias("_has_suspend_any"),
            ]
        )
        grid = grid.join(s_agg, on=["ts_code", "trade_date"], how="left")

        # 窗口前（< first_open_date）若最新 S 晚于最新 R 与最新正成交日，则继承初始在停态
        s_before = s_agg.filter(pl.col("trade_date") < first_open_date)
        if not s_before.is_empty():
            last_s = (
                s_before.filter(pl.col("_has_suspend_s") & ~pl.col("_has_suspend_r"))
                .group_by("ts_code")
                .agg(pl.col("trade_date").max().alias("_last_s_date"))
            )
            last_r = (
                s_before.filter(pl.col("_has_suspend_r"))
                .group_by("ts_code")
                .agg(pl.col("trade_date").max().alias("_last_r_date"))
            )
            prior_susp = last_s.join(last_r, on="ts_code", how="left")
            if not daily_df.is_empty():
                last_trade = (
                    daily_df.select(
                        [
                            pl.col("ts_code").cast(pl.String),
                            pl.col("trade_date").cast(pl.Date),
                            pl.col("vol").cast(pl.Float64).alias("_vol"),
                        ]
                    )
                    .filter(
                        (pl.col("trade_date") < first_open_date)
                        & pl.col("_vol").is_finite()
                        & (pl.col("_vol") > 0.0)
                    )
                    .group_by("ts_code")
                    .agg(pl.col("trade_date").max().alias("_last_trade_date"))
                )
                prior_susp = prior_susp.join(last_trade, on="ts_code", how="left")
            else:
                prior_susp = prior_susp.with_columns(
                    pl.lit(None).cast(pl.Date).alias("_last_trade_date")
                )
            prior_susp_df = prior_susp.select(
                [
                    pl.col("ts_code"),
                    (
                        (
                            pl.col("_last_r_date").is_null()
                            | (pl.col("_last_s_date") > pl.col("_last_r_date"))
                        )
                        & (
                            pl.col("_last_trade_date").is_null()
                            | (pl.col("_last_s_date") > pl.col("_last_trade_date"))
                        )
                    ).alias("_prior_suspended"),
                ]
            )
    else:
        grid = grid.with_columns(
            [
                pl.lit(False).alias("_has_suspend_s"),
                pl.lit(False).alias("_has_suspend_r"),
                pl.lit(False).alias("_has_suspend_any"),
            ]
        )

    if prior_susp_df is not None and not prior_susp_df.is_empty():
        grid = grid.join(prior_susp_df, on="ts_code", how="left")
    else:
        grid = grid.with_columns(pl.lit(False).alias("_prior_suspended"))

    grid = grid.with_columns(
        [
            pl.col("_has_suspend_s").fill_null(False),
            pl.col("_has_suspend_r").fill_null(False),
            pl.col("_has_suspend_any").fill_null(False),
            pl.col("_prior_suspended").fill_null(False),
        ]
    )

    # 有效 daily 交易裁决：vol > 0 且 OHLC 正有限且满足高低约束
    valid_ohlc = (
        pl.col("raw_open").is_finite()
        & pl.col("raw_high").is_finite()
        & pl.col("raw_low").is_finite()
        & pl.col("raw_close").is_finite()
        & (pl.col("raw_open") > 0.0)
        & (pl.col("raw_high") > 0.0)
        & (pl.col("raw_low") > 0.0)
        & (pl.col("raw_close") > 0.0)
        & (pl.col("raw_low") <= pl.col("raw_high"))
        & (pl.col("raw_low") <= pl.col("raw_open"))
        & (pl.col("raw_low") <= pl.col("raw_close"))
        & (pl.col("raw_open") <= pl.col("raw_high"))
        & (pl.col("raw_close") <= pl.col("raw_high"))
        & pl.col("raw_vol").is_finite()
        & (pl.col("raw_vol") > 0.0)
    )
    has_valid_adj = pl.col("adj_factor").is_finite() & (pl.col("adj_factor") > 0.0)
    hfq_finite = (
        (pl.col("raw_open") * pl.col("adj_factor")).is_finite()
        & (pl.col("raw_high") * pl.col("adj_factor")).is_finite()
        & (pl.col("raw_low") * pl.col("adj_factor")).is_finite()
        & (pl.col("raw_close") * pl.col("adj_factor")).is_finite()
    )
    # 区分真正脏成交（vol > 0 但 OHLC 非法，或 vol 负/NaN/Inf）与停牌零成交占位行（vol == 0 或 NULL）
    has_invalid_vol = pl.col("raw_vol").is_not_null() & (
        ~pl.col("raw_vol").is_finite() | (pl.col("raw_vol") < 0.0)
    )
    has_dirty_traded_daily = (
        pl.col("raw_vol").is_finite() & (pl.col("raw_vol") > 0.0) & ~valid_ohlc
    ) | has_invalid_vol
    is_pre = pl.col("list_date").is_not_null() & (
        pl.col("trade_date") < pl.col("list_date")
    )
    is_post = pl.col("delist_date").is_not_null() & (
        pl.col("trade_date") > pl.col("delist_date")
    )

    # 向量化跨日续停态：仅在市期内全天停牌（无成交/无脏成交且有 S 无 R）开启续停；
    # 一旦出现有效成交、脏成交、R 复牌或离市，立即终止续停态。
    susp_evt_expr = (
        pl.when(is_pre | is_post | valid_ohlc | has_dirty_traded_daily)
        .then(pl.lit(False))
        .when(pl.col("_has_suspend_r"))
        .then(pl.lit(False))
        .when(pl.col("_has_suspend_s"))
        .then(pl.lit(True))
        .otherwise(pl.lit(None, dtype=pl.Boolean))
        .alias("_susp_evt")
    )
    grid = grid.with_columns(susp_evt_expr).with_columns(
        pl.col("_susp_evt")
        .forward_fill()
        .over("ts_code")
        .fill_null(pl.col("_prior_suspended"))
        .alias("_is_effective_suspended")
    )

    # daily(vol > 0) 优先裁决盘中停复牌；真脏成交/缺复权因子一律判 DATA_MISSING；
    # vol == 0 或缺行时，有 suspend_d(S) 或跨日续停证据优先判 SUSPENDED，无证据则判 DATA_MISSING
    bar_state_expr = (
        pl.when(is_pre)
        .then(pl.lit("PRE_LISTING"))
        .when(is_post)
        .then(pl.lit("POST_DELISTING"))
        .when(valid_ohlc & has_valid_adj & hfq_finite)
        .then(pl.lit("ACTUAL"))
        .when((valid_ohlc & (~has_valid_adj | ~hfq_finite)) | has_dirty_traded_daily)
        .then(pl.lit("DATA_MISSING"))
        .when(pl.col("_is_effective_suspended"))
        .then(pl.lit("SUSPENDED"))
        .otherwise(pl.lit("DATA_MISSING"))
        .alias("bar_state")
    )

    is_intraday_suspend_expr = (
        valid_ohlc & has_valid_adj & hfq_finite & pl.col("_has_suspend_any")
    ).alias("is_intraday_suspend")

    grid = grid.with_columns([bar_state_expr, is_intraday_suspend_expr])

    # 计算静态 HFQ 与 missing_cumsum（仅上市期内 DATA_MISSING / UNKNOWN 累加）
    is_actual_e = pl.col("bar_state") == "ACTUAL"
    is_missing_e = pl.col("bar_state").is_in(["DATA_MISSING", "UNKNOWN"])

    grid = grid.with_columns(
        [
            is_missing_e.cast(pl.Int32)
            .cum_sum()
            .over("ts_code")
            .alias("missing_cumsum"),
            pl.when(is_actual_e)
            .then(pl.col("raw_open") * pl.col("adj_factor"))
            .otherwise(None)
            .alias("hfq_open"),
            pl.when(is_actual_e)
            .then(pl.col("raw_high") * pl.col("adj_factor"))
            .otherwise(None)
            .alias("hfq_high"),
            pl.when(is_actual_e)
            .then(pl.col("raw_low") * pl.col("adj_factor"))
            .otherwise(None)
            .alias("hfq_low"),
            pl.when(is_actual_e)
            .then(pl.col("raw_close") * pl.col("adj_factor"))
            .otherwise(None)
            .alias("hfq_close"),
        ]
    ).drop(
        [
            "list_date",
            "delist_date",
            "_has_suspend_s",
            "_has_suspend_r",
            "_has_suspend_any",
            "_prior_suspended",
            "_susp_evt",
            "_is_effective_suspended",
        ]
    )

    return grid


def compute_symbol_three_pipelines(
    *,
    bar_states: list[str],
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    raw_amount: np.ndarray,
) -> dict[str, np.ndarray]:
    """对单只股票（按官方开市日升序）计算三类物理隔离管道的核心特征。

    返回字段严格对齐 price_features_by_sym Schema。
    """
    n = len(bar_states)
    states = encode_bar_states(bar_states)

    # 输出数组初始化为 NaN
    ma_periods = (5, 10, 20, 60, 120, 250)
    ma_out = {p: np.full(n, np.nan, dtype=np.float64) for p in ma_periods}
    atr20 = np.full(n, np.nan, dtype=np.float64)
    atr20_prev = np.full(n, np.nan, dtype=np.float64)
    prior_high20 = np.full(n, np.nan, dtype=np.float64)

    # 管道 B：固定官方会话端点收益 ret1/3/5/20
    ret_periods = (1, 3, 5, 20)
    ret_out = {p: np.full(n, np.nan, dtype=np.float64) for p in ret_periods}

    # 管道 C：D0 连续 20 会话窗特征
    d0_ma5 = np.full(n, np.nan, dtype=np.float64)
    d0_ma10 = np.full(n, np.nan, dtype=np.float64)
    d0_ma20 = np.full(n, np.nan, dtype=np.float64)
    d0_phc20 = np.full(n, np.nan, dtype=np.float64)
    d0_phh20 = np.full(n, np.nan, dtype=np.float64)
    d0_ols20_slope = np.full(n, np.nan, dtype=np.float64)
    d0_ols20_r2 = np.full(n, np.nan, dtype=np.float64)
    d0_liq20_median = np.full(n, np.nan, dtype=np.float64)
    d0_amr20 = np.full(n, np.nan, dtype=np.float64)

    # --- 1) 管道 A（TECH_ACTUAL_R1）：连续无缺口 ACTUAL 缓冲 ---
    # 遇 DATA_MISSING/UNKNOWN 或 PRE_LISTING/POST_DELISTING 立即清空缓冲；SUSPENDED 跳过不清空
    act_c = np.empty(n, dtype=np.float64)
    act_h = np.empty(n, dtype=np.float64)
    act_l = np.empty(n, dtype=np.float64)
    act_tr = np.empty(n, dtype=np.float64)
    act_len = 0
    last_atr20_val = np.nan

    for i in range(n):
        st = states[i]
        if st == STATE_SUSPENDED:
            continue
        if st != STATE_ACTUAL:
            act_len = 0
            last_atr20_val = np.nan
            continue

        o_i = hfq_open[i]
        h_i = hfq_high[i]
        l_i = hfq_low[i]
        c_i = hfq_close[i]
        if not _is_valid_ohlc(o_i, h_i, l_i, c_i):
            act_len = 0
            last_atr20_val = np.nan
            continue

        # 计算 TR（需前一根无缺口 ACTUAL 收盘）
        if act_len >= 1:
            prev_c = act_c[act_len - 1]
            tr_i = max(h_i - l_i, abs(h_i - prev_c), abs(l_i - prev_c))
        else:
            tr_i = np.nan

        act_c[act_len] = c_i
        act_h[act_len] = h_i
        act_l[act_len] = l_i
        act_tr[act_len] = tr_i
        act_len += 1

        # MA5/10/20/60/120/250
        for p in ma_periods:
            if act_len >= p:
                ma_out[p][i] = float(np.mean(act_c[act_len - p : act_len]))

        # prior_high20（严格前 20 根 ACTUAL 最高价，不含今日）
        if act_len >= 21:
            prior_high20[i] = float(np.max(act_h[act_len - 21 : act_len - 1]))

        # ATR20：严格需要 21 根连续无缺口 ACTUAL（产生 20 个相邻 TR）
        atr20_prev[i] = last_atr20_val
        if act_len >= 21:
            cur_atr20 = float(np.mean(act_tr[act_len - 20 : act_len]))
            atr20[i] = cur_atr20
            last_atr20_val = cur_atr20
        else:
            last_atr20_val = np.nan

    # --- 2) 管道 B（CROSS_SESSION_R1）：固定官方会话端点收益 ---
    # 前缀不可越过障碍（DATA_MISSING / UNKNOWN / PRE_LISTING / POST_DELISTING / 非法 OHLC）计数
    barrier_cumsum = np.zeros(n + 1, dtype=np.int32)
    valid_actual = np.zeros(n, dtype=np.bool_)
    for i in range(n):
        if states[i] == STATE_ACTUAL:
            ok_ohlc = _is_valid_ohlc(hfq_open[i], hfq_high[i], hfq_low[i], hfq_close[i])
            valid_actual[i] = ok_ohlc
            is_barrier = 0 if ok_ohlc else 1
        elif states[i] == STATE_SUSPENDED:
            is_barrier = 0
        else:
            is_barrier = 1
        barrier_cumsum[i + 1] = barrier_cumsum[i] + is_barrier

    for p in ret_periods:
        arr_ret = ret_out[p]
        for i in range(p, n):
            if not valid_actual[i] or not valid_actual[i - p]:
                continue
            # 区间 [i-p, i] 内不允许任何缺口、非法 OHLC 或未上市边界（允许中间 SUSPENDED）
            if barrier_cumsum[i + 1] - barrier_cumsum[i - p] != 0:
                continue
            c_prev = hfq_close[i - p]
            c_cur = hfq_close[i]
            arr_ret[i] = c_cur / c_prev - 1.0

    # --- 3) 管道 C（D0_SESSION_R2）：严格连续市场会话窗 D0 特征 ---
    # 遵循算法合同:41 / ALG-27 / ALG-28：任何非 ACTUAL（含 SUSPENDED）一律清空缓冲物理隔离；
    # OLS20 严格取前窗 t-20..t-1（不含今日），SST<=1e-24 时 R²=NaN；d0_amr20 使用前 20 日均值分母。
    x20 = np.arange(20, dtype=np.float64)
    x20_mean = 9.5
    x20_centered = x20 - x20_mean
    x20_ss = float(np.sum(x20_centered * x20_centered))  # 665.0

    d0_c = np.empty(n, dtype=np.float64)
    d0_h = np.empty(n, dtype=np.float64)
    d0_amt = np.empty(n, dtype=np.float64)
    d0_len = 0

    for i in range(n):
        st = states[i]
        if st != STATE_ACTUAL:
            d0_len = 0
            continue
        o_i = hfq_open[i]
        h_i = hfq_high[i]
        l_i = hfq_low[i]
        c_i = hfq_close[i]
        a_i = raw_amount[i]
        if not _is_valid_ohlc(o_i, h_i, l_i, c_i):
            d0_len = 0
            continue

        d0_c[d0_len] = c_i
        d0_h[d0_len] = h_i
        d0_amt[d0_len] = a_i if (math.isfinite(a_i) and a_i >= 0.0) else np.nan
        d0_len += 1

        if d0_len >= 5:
            d0_ma5[i] = float(np.mean(d0_c[d0_len - 5 : d0_len]))
        if d0_len >= 10:
            d0_ma10[i] = float(np.mean(d0_c[d0_len - 10 : d0_len]))
        if d0_len >= 20:
            d0_ma20[i] = float(np.mean(d0_c[d0_len - 20 : d0_len]))

        # 严格前 20 连续会话（t-20..t-1，不含今日）
        if d0_len >= 21:
            prior_c = d0_c[d0_len - 21 : d0_len - 1]
            prior_h = d0_h[d0_len - 21 : d0_len - 1]
            d0_phc20[i] = float(np.max(prior_c))
            d0_phh20[i] = float(np.max(prior_h))

            # OLS20 对前 20 个 ln(close) 做线性回归，保持价格齐次性且零当日自举污染
            if np.all(prior_c == prior_c[0]):
                d0_ols20_slope[i] = 0.0
                d0_ols20_r2[i] = np.nan
            else:
                y = np.log(prior_c)
                y_mean = float(np.mean(y))
                y_centered = y - y_mean
                ss_tot = float(np.sum(y_centered * y_centered))
                if ss_tot <= 1e-24:
                    d0_ols20_slope[i] = 0.0
                    d0_ols20_r2[i] = np.nan
                else:
                    cov = float(np.sum(x20_centered * y_centered))
                    slope = cov / x20_ss
                    d0_ols20_slope[i] = slope
                    y_hat = y_mean + slope * x20_centered
                    ss_res = float(np.sum((y - y_hat) ** 2))
                    r2 = 1.0 - ss_res / ss_tot
                    d0_ols20_r2[i] = max(0.0, min(1.0, r2))

            prior_amt = d0_amt[d0_len - 21 : d0_len - 1]
            if np.all(np.isfinite(prior_amt)):
                med = float(np.median(prior_amt))
                mean_amt = float(np.mean(prior_amt))
                d0_liq20_median[i] = med
                if math.isfinite(a_i) and a_i >= 0.0 and mean_amt > 0.0:
                    d0_amr20[i] = a_i / mean_amt

    return {
        "hfq_ma5": ma_out[5],
        "hfq_ma10": ma_out[10],
        "hfq_ma20": ma_out[20],
        "hfq_ma60": ma_out[60],
        "hfq_ma120": ma_out[120],
        "hfq_ma250": ma_out[250],
        "hfq_atr20": atr20,
        "hfq_atr20_prev": atr20_prev,
        "hfq_prior_high20": prior_high20,
        "ret1": ret_out[1],
        "ret3": ret_out[3],
        "ret5": ret_out[5],
        "ret20": ret_out[20],
        "d0_ma5": d0_ma5,
        "d0_ma10": d0_ma10,
        "d0_ma20": d0_ma20,
        "d0_phc20": d0_phc20,
        "d0_phh20": d0_phh20,
        "d0_ols20_slope": d0_ols20_slope,
        "d0_ols20_r2": d0_ols20_r2,
        "d0_liq20_median": d0_liq20_median,
        "d0_amr20": d0_amr20,
    }


def compute_price_features_panel(base_panel: pl.DataFrame) -> pl.DataFrame:
    """对已展开并裁决 bar_state 的全市场面板批量计算 price_features_by_sym 全部特征列。"""
    if base_panel.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")

    sorted_df = base_panel.sort(["ts_code", "trade_date"])
    codes = sorted_df["ts_code"].cast(pl.String).to_numpy()
    states_list = sorted_df["bar_state"].cast(pl.String).to_list()
    hfq_o = sorted_df["hfq_open"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_h = sorted_df["hfq_high"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_l = sorted_df["hfq_low"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    hfq_c = sorted_df["hfq_close"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    raw_amt = sorted_df["raw_amount"].cast(pl.Float64).fill_null(np.nan).to_numpy()

    n = sorted_df.height
    change_idx = np.flatnonzero(codes[1:] != codes[:-1]) + 1
    starts = np.concatenate(([0], change_idx))
    ends = np.concatenate((change_idx, [n]))

    out_cols = (
        "hfq_ma5",
        "hfq_ma10",
        "hfq_ma20",
        "hfq_ma60",
        "hfq_ma120",
        "hfq_ma250",
        "hfq_atr20",
        "hfq_atr20_prev",
        "hfq_prior_high20",
        "ret1",
        "ret3",
        "ret5",
        "ret20",
        "d0_ma5",
        "d0_ma10",
        "d0_ma20",
        "d0_phc20",
        "d0_phh20",
        "d0_ols20_slope",
        "d0_ols20_r2",
        "d0_liq20_median",
        "d0_amr20",
    )
    buffers = {c: np.full(n, np.nan, dtype=np.float64) for c in out_cols}

    for s, e in zip(starts, ends, strict=True):
        sym_res = compute_symbol_three_pipelines(
            bar_states=states_list[s:e],
            hfq_open=hfq_o[s:e],
            hfq_high=hfq_h[s:e],
            hfq_low=hfq_l[s:e],
            hfq_close=hfq_c[s:e],
            raw_amount=raw_amt[s:e],
        )
        for c in out_cols:
            buffers[c][s:e] = sym_res[c]

    enriched = sorted_df.with_columns(
        [pl.Series(c, buffers[c], dtype=pl.Float64).fill_nan(None) for c in out_cols]
    )
    return sanitize_df(enriched, "price_features_by_sym")


def compute_price_features_incremental(
    *,
    prior_base_panel: pl.DataFrame,
    new_base_panel: pl.DataFrame,
    target_start_date: date,
    warmup_sessions: int = DEFAULT_INCREMENTAL_WARMUP_SESSIONS,
    trade_cal_df: pl.DataFrame | None = None,
    missing_cumsum_offsets: dict[str, int] | None = None,
) -> pl.DataFrame:
    """跨年/增量尾段续接计算：截取历史尾段预热窗口 + 新增日面板，计算后仅返回 >= target_start_date。

    传入 trade_cal_df 时严格校验每个股票窗口内无漏展开官方开市日；
    支持 missing_cumsum_offsets 传入截断窗口前的历史累计缺失偏移量。
    """
    if new_base_panel.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")

    base_cols = [
        "ts_code",
        "trade_date",
        "bar_state",
        "is_intraday_suspend",
        "missing_cumsum",
        "adj_factor",
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_close",
        "raw_pre_close",
        "raw_vol",
        "raw_amount",
        "hfq_open",
        "hfq_high",
        "hfq_low",
        "hfq_close",
    ]
    new_clean = new_base_panel.select(
        [c for c in base_cols if c in new_base_panel.columns]
    ).with_columns(pl.col("ts_code").cast(pl.String))

    if prior_base_panel.is_empty():
        combined = new_clean
        base_missing_offsets: dict[str, int] = {}
    else:
        prior_filtered = (
            prior_base_panel.select(
                [c for c in base_cols if c in prior_base_panel.columns]
            )
            .with_columns(pl.col("ts_code").cast(pl.String))
            .filter(pl.col("trade_date") < target_start_date)
            .sort(["ts_code", "trade_date"])
        )
        if not prior_filtered.is_empty():
            # 按每只股票动态保留至少 max(warmup_sessions, 260 根 ACTUAL) 的预热尾段，兼容超长停牌；
            # 同时精确继承每只股截断点之前的历史 missing_cumsum，保证增量与全量逐字段一致。
            min_actual_needed = max(260, int(warmup_sessions))
            parts: list[pl.DataFrame] = []
            base_missing_offsets = {}
            prior_has_mc = "missing_cumsum" in prior_filtered.columns
            for (sym,), grp in prior_filtered.group_by("ts_code", maintain_order=True):
                grp_s = grp.sort("trade_date")
                st_arr = grp_s["bar_state"].cast(pl.String).to_list()
                ext_off = (
                    int(missing_cumsum_offsets[str(sym)])
                    if (missing_cumsum_offsets and str(sym) in missing_cumsum_offsets)
                    else 0
                )
                # 从末尾倒数找到覆盖 min_actual_needed 根 ACTUAL 的起点
                act_seen = 0
                cut_idx = 0
                for idx in range(len(st_arr) - 1, -1, -1):
                    if st_arr[idx] == "ACTUAL":
                        act_seen += 1
                        if act_seen >= min_actual_needed:
                            cut_idx = idx
                            break
                if cut_idx > 0:
                    if (
                        prior_has_mc
                        and grp_s["missing_cumsum"][cut_idx - 1] is not None
                    ):
                        base_missing_offsets[str(sym)] = int(
                            grp_s["missing_cumsum"][cut_idx - 1]
                        )
                    else:
                        base_missing_offsets[str(sym)] = ext_off + sum(
                            1
                            for s in st_arr[:cut_idx]
                            if s in ("DATA_MISSING", "UNKNOWN")
                        )
                    parts.append(grp_s.slice(cut_idx))
                else:
                    # 取全部历史时，继承首行之前的历史偏移（prior 自带 missing_cumsum 优先，否则用外部传入偏移）
                    if prior_has_mc and grp_s["missing_cumsum"][0] is not None:
                        first_cs = int(grp_s["missing_cumsum"][0])
                        first_is_miss = (
                            1 if st_arr[0] in ("DATA_MISSING", "UNKNOWN") else 0
                        )
                        base_missing_offsets[str(sym)] = max(
                            0, first_cs - first_is_miss
                        )
                    else:
                        base_missing_offsets[str(sym)] = ext_off
                    parts.append(grp_s)
            prior_tail = pl.concat(parts, how="diagonal_relaxed")
            combined = pl.concat([prior_tail, new_clean], how="diagonal_relaxed")
        else:
            combined = new_clean
            base_missing_offsets = {}

    if missing_cumsum_offsets:
        for sym_k, off_v in missing_cumsum_offsets.items():
            if sym_k not in base_missing_offsets:
                base_missing_offsets[sym_k] = int(off_v)

    combined = combined.unique(subset=["ts_code", "trade_date"], keep="last").sort(
        ["ts_code", "trade_date"]
    )
    if trade_cal_df is not None and not trade_cal_df.is_empty():
        cal_src = trade_cal_df
        if "exchange" in cal_src.columns:
            sse_cal = cal_src.filter(
                pl.col("exchange").cast(pl.String).str.to_uppercase() == "SSE"
            )
            if not sse_cal.is_empty():
                cal_src = sse_cal
        cal_open = (
            cal_src.filter(pl.col("is_open") == 1)
            .select("trade_date")
            .unique()
            .sort("trade_date")["trade_date"]
            .to_list()
        )
        cal_pos = {d: i for i, d in enumerate(cal_open)}
        for (sym,), grp in combined.group_by("ts_code", maintain_order=True):
            ds = grp["trade_date"].to_list()
            if len(ds) < 2:
                continue
            d_min, d_max = ds[0], ds[-1]
            if d_min in cal_pos and d_max in cal_pos:
                expected_cnt = cal_pos[d_max] - cal_pos[d_min] + 1
                if len(ds) != expected_cnt:
                    missing_days = [
                        cal_open[idx].isoformat()
                        for idx in range(cal_pos[d_min], cal_pos[d_max] + 1)
                        if cal_open[idx] not in set(ds)
                    ]
                    raise ValueError(
                        f"增量输入股票 {sym} 与官方交易日历存在断档缺日（预期 {expected_cnt}，实际 {len(ds)}）："
                        f"{missing_days[:5]}"
                    )

    # 连续累加 missing_cumsum 并叠加上游截断点之前的历史偏移量
    offset_df = (
        pl.DataFrame(
            {
                "ts_code": list(base_missing_offsets.keys()),
                "_missing_offset": list(base_missing_offsets.values()),
            },
            schema={"ts_code": pl.String, "_missing_offset": pl.Int32},
        )
        if base_missing_offsets
        else pl.DataFrame(schema={"ts_code": pl.String, "_missing_offset": pl.Int32})
    )
    combined = (
        combined.join(offset_df, on="ts_code", how="left")
        .with_columns(
            (
                pl.col("_missing_offset").fill_null(0)
                + pl.col("bar_state")
                .cast(pl.String)
                .is_in(["DATA_MISSING", "UNKNOWN"])
                .cast(pl.Int32)
                .cum_sum()
                .over("ts_code")
            ).alias("missing_cumsum")
        )
        .drop("_missing_offset")
    )
    computed = compute_price_features_panel(combined)
    return computed.filter(pl.col("trade_date") >= target_start_date)


__all__ = [
    "DEFAULT_INCREMENTAL_WARMUP_SESSIONS",
    "STATE_ACTUAL",
    "STATE_MISSING_OR_UNKNOWN",
    "STATE_OUTSIDE_LISTING",
    "STATE_SUSPENDED",
    "build_price_panel",
    "compute_price_features_incremental",
    "compute_price_features_panel",
    "compute_symbol_three_pipelines",
    "encode_bar_states",
]
