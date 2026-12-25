"""静态 HFQ+RAW 价格底座、四态 bar_state、双管道（管道 A + 管道 B）原子特征与三类窗口真增量引擎（V3.2）。

合同依据（TDD FINAL V3.2 §4.1 & §5.2）：
- 静态后复权：H(t) = RAW(t) * adj_factor(t)，严禁覆盖 RAW；
- 四态 bar_state：ACTUAL / SUSPENDED / DATA_MISSING / PRE_LISTING / POST_DELISTING / UNKNOWN；
  daily(vol > 0) 优先于 suspend_d 裁决盘中停复牌；
- 彻底废除 D0_SESSION_R2 第三管道与 hfq_atr20_prev，统一双管道并行计算（40 列 price_features_by_sym）；
- 真增量尾段续接：按每只股票动态保留至少 max(warmup_sessions, 260 根 ACTUAL) 或回溯至最近合法断点，
  向量化无 Python 循环，兼容长停牌与跨年，与全量计算逐列等价（误差 <= 1e-12）。
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._numba_price_core import (
    STATE_ACTUAL,
    STATE_MISSING_OR_UNKNOWN,
    STATE_OUTSIDE_LISTING,
    STATE_SUSPENDED,
    compute_dual_pipeline_batch_nb,
)
from stock_a.pro_v2.lake.schemas import sanitize_df

# 增量续接默认历史预热 ACTUAL 根数（覆盖 MA250 + 前 20 窗余量）
DEFAULT_INCREMENTAL_WARMUP_SESSIONS = 260


def encode_bar_states(states: list[str] | np.ndarray | pl.Series) -> np.ndarray:
    """将 bar_state 字符串编码为紧凑 int8 向量（支持 Polars Series 零 Python 循环快速路径）。"""
    if isinstance(states, pl.Series):
        s = states.cast(pl.String)
        return np.ascontiguousarray(
            pl.DataFrame({"s": s})
            .select(
                pl.when(pl.col("s") == "ACTUAL")
                .then(pl.lit(STATE_ACTUAL, dtype=pl.Int8))
                .when(pl.col("s") == "SUSPENDED")
                .then(pl.lit(STATE_SUSPENDED, dtype=pl.Int8))
                .when(pl.col("s").is_in(["PRE_LISTING", "POST_DELISTING"]))
                .then(pl.lit(STATE_OUTSIDE_LISTING, dtype=pl.Int8))
                .otherwise(pl.lit(STATE_MISSING_OR_UNKNOWN, dtype=pl.Int8))
            )
            .to_series()
            .to_numpy(),
            dtype=np.int8,
        )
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

    # 合并 daily（原始未复权 + 保留原始 pct_chg 供一字板 CLV 辅助）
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
                pl.col("pct_chg").cast(pl.Float64).alias("_daily_pct_chg")
                if "pct_chg" in daily_df.columns
                else pl.lit(None).cast(pl.Float64).alias("_daily_pct_chg"),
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
                    "_daily_pct_chg",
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

    # 合并 suspend_d（保留 S/R 区分与窗口前续停态继承）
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


def compute_symbol_dual_pipelines(
    *,
    bar_states: list[str] | np.ndarray,
    hfq_open: np.ndarray,
    hfq_high: np.ndarray,
    hfq_low: np.ndarray,
    hfq_close: np.ndarray,
    raw_amount: np.ndarray,
    raw_high: np.ndarray | None = None,
    raw_low: np.ndarray | None = None,
    raw_close: np.ndarray | None = None,
    raw_pre_close: np.ndarray | None = None,
    raw_pct_chg: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    """对单只股票（按官方开市日升序）计算 V3.2 双管道核心特征（供单元测试与最小反例直调）。"""
    n = len(bar_states)
    st_arr = encode_bar_states(bar_states)
    ho = np.ascontiguousarray(hfq_open, dtype=np.float64)
    hh = np.ascontiguousarray(hfq_high, dtype=np.float64)
    hl = np.ascontiguousarray(hfq_low, dtype=np.float64)
    hc = np.ascontiguousarray(hfq_close, dtype=np.float64)
    ra = np.ascontiguousarray(raw_amount, dtype=np.float64)
    rh = np.ascontiguousarray(
        raw_high if raw_high is not None else hh, dtype=np.float64
    )
    rl = np.ascontiguousarray(raw_low if raw_low is not None else hl, dtype=np.float64)
    rc = np.ascontiguousarray(
        raw_close if raw_close is not None else hc, dtype=np.float64
    )
    rpc = (
        np.ascontiguousarray(raw_pre_close, dtype=np.float64)
        if raw_pre_close is not None
        else np.full(n, np.nan, dtype=np.float64)
    )
    rpct = (
        np.ascontiguousarray(raw_pct_chg, dtype=np.float64)
        if raw_pct_chg is not None
        else np.full(n, np.nan, dtype=np.float64)
    )
    starts = np.array([0], dtype=np.int64)
    ends = np.array([n], dtype=np.int64)
    res = compute_dual_pipeline_batch_nb(
        st_arr, rh, rl, rc, rpc, ra, rpct, ho, hh, hl, hc, starts, ends
    )
    names = (
        "hfq_ma5",
        "hfq_ma10",
        "hfq_ma20",
        "hfq_ma60",
        "hfq_ma120",
        "hfq_ma250",
        "hfq_atr20",
        "hfq_prior_high20",
        "hfq_prior_low20",
        "ret1",
        "ret3",
        "ret5",
        "ret20",
        "ret60",
        "ret120",
        "amount_ma20",
        "amount_ratio20",
        "clv",
        "bias20_atr",
        "ma20_slope_atr",
        "pos60",
        "dist_to_high20",
        "volatility20",
        "range_ratio20",
        "ma_bull",
    )
    return dict(zip(names, res, strict=True))


def compute_price_features_panel(base_panel: pl.DataFrame) -> pl.DataFrame:
    """对已展开并裁决 bar_state 的全市场面板 20 核并行计算 40 列 price_features_by_sym。"""
    if base_panel.is_empty():
        return sanitize_df(pl.DataFrame(), "price_features_by_sym")

    sorted_df = base_panel.sort(["ts_code", "trade_date"])
    n = sorted_df.height
    ts_str = sorted_df["ts_code"].cast(pl.String)
    starts = np.flatnonzero(
        (ts_str != ts_str.shift(1)).fill_null(True).to_numpy()
    ).astype(np.int64, copy=False)
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:]
    ends[-1] = n

    st_arr = encode_bar_states(sorted_df["bar_state"])
    rh = np.ascontiguousarray(
        sorted_df["raw_high"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    rl = np.ascontiguousarray(
        sorted_df["raw_low"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    rc = np.ascontiguousarray(
        sorted_df["raw_close"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    rpc = (
        np.ascontiguousarray(
            sorted_df["raw_pre_close"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        if "raw_pre_close" in sorted_df.columns
        else np.full(n, np.nan, dtype=np.float64)
    )
    ra = np.ascontiguousarray(
        sorted_df["raw_amount"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    rpct = (
        np.ascontiguousarray(
            sorted_df["_daily_pct_chg"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        if "_daily_pct_chg" in sorted_df.columns
        else np.full(n, np.nan, dtype=np.float64)
    )
    ho = np.ascontiguousarray(
        sorted_df["hfq_open"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    hh = np.ascontiguousarray(
        sorted_df["hfq_high"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    hl = np.ascontiguousarray(
        sorted_df["hfq_low"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )
    hc = np.ascontiguousarray(
        sorted_df["hfq_close"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )

    (
        ma5,
        ma10,
        ma20,
        ma60,
        ma120,
        ma250,
        atr20,
        ph20,
        pl20,
        ret1,
        ret3,
        ret5,
        ret20,
        ret60,
        _ret120,
        amt_ma20,
        amt_r20,
        clv,
        bias20,
        slope20,
        pos60,
        dist20,
        vol20,
        rr20,
        _ma_bull,
    ) = compute_dual_pipeline_batch_nb(
        st_arr, rh, rl, rc, rpc, ra, rpct, ho, hh, hl, hc, starts, ends
    )

    if "_daily_pct_chg" in sorted_df.columns:
        sorted_df = sorted_df.drop("_daily_pct_chg")

    float_pairs = (
        ("hfq_ma5", ma5),
        ("hfq_ma10", ma10),
        ("hfq_ma20", ma20),
        ("hfq_ma60", ma60),
        ("hfq_ma120", ma120),
        ("hfq_ma250", ma250),
        ("hfq_atr20", atr20),
        ("hfq_prior_high20", ph20),
        ("hfq_prior_low20", pl20),
        ("ret1", ret1),
        ("ret3", ret3),
        ("ret5", ret5),
        ("ret20", ret20),
        ("ret60", ret60),
        ("amount_ma20", amt_ma20),
        ("amount_ratio20", amt_r20),
        ("clv", clv),
        ("bias20_atr", bias20),
        ("ma20_slope_atr", slope20),
        ("pos60", pos60),
        ("dist_to_high20", dist20),
        ("volatility20", vol20),
        ("range_ratio20", rr20),
    )
    enriched = sorted_df.with_columns(
        [
            pl.Series(name, arr, dtype=pl.Float64).fill_nan(None)
            for name, arr in float_pairs
        ]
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
    """三类窗口真增量尾段续接（全向量化零 Python 按股循环，兼容超长停牌与跨年，与全量 100% 等价）。

    前态规则（TDD §5.2）：
    - 对每只股票从 target_start_date 之前反向截取足够的历史尾段：覆盖至少
      max(260, warmup_sessions) 根 ACTUAL（支撑 MA250 与停牌 30/80 日复牌）且覆盖至少 125 个官方会话
      （支撑管道 B ret60/ret120）；
    - 精确继承截断点之前的历史 missing_cumsum，保证增量与全量逐列一致。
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
        "_daily_pct_chg",
    ]
    new_clean = new_base_panel.select(
        [c for c in base_cols if c in new_base_panel.columns]
    ).with_columns(pl.col("ts_code").cast(pl.String))

    min_actual_needed = max(260, int(warmup_sessions))
    min_session_needed = max(125, int(warmup_sessions))
    offset_df = (
        pl.DataFrame(
            {
                "ts_code": list(missing_cumsum_offsets.keys()),
                "_ext_offset": [int(v) for v in missing_cumsum_offsets.values()],
            },
            schema={"ts_code": pl.String, "_ext_offset": pl.Int32},
        )
        if missing_cumsum_offsets
        else pl.DataFrame(schema={"ts_code": pl.String, "_ext_offset": pl.Int32})
    )

    if prior_base_panel.is_empty():
        combined = new_clean
        base_offset_df = offset_df.rename({"_ext_offset": "_missing_offset"})
    else:
        prior_filtered = (
            prior_base_panel.select(
                [c for c in base_cols if c in prior_base_panel.columns]
            )
            .with_columns(pl.col("ts_code").cast(pl.String))
            .filter(pl.col("trade_date") < target_start_date)
            .sort(["ts_code", "trade_date"])
        )
        if prior_filtered.is_empty():
            combined = new_clean
            base_offset_df = offset_df.rename({"_ext_offset": "_missing_offset"})
        else:
            prior_has_mc = "missing_cumsum" in prior_filtered.columns
            # 向量化反向累计 ACTUAL 根数与会话行号，每只股动态保留足够尾段（彻底替代 Python group_by 循环）
            pf_rev = (
                prior_filtered.with_columns(
                    [
                        (pl.col("bar_state").cast(pl.String) == "ACTUAL")
                        .cast(pl.Int32)
                        .alias("_is_act"),
                        pl.col("bar_state")
                        .cast(pl.String)
                        .is_in(["DATA_MISSING", "UNKNOWN"])
                        .cast(pl.Int32)
                        .alias("_is_miss"),
                    ]
                )
                .with_columns(
                    [
                        pl.col("_is_act")
                        .reverse()
                        .cum_sum()
                        .reverse()
                        .over("ts_code")
                        .alias("_rev_act_cnt"),
                        pl.int_range(pl.len(), 0, -1)
                        .over("ts_code")
                        .alias("_rev_sess_cnt"),
                    ]
                )
                .with_columns(
                    (
                        (pl.col("_rev_act_cnt") <= min_actual_needed)
                        | (pl.col("_rev_sess_cnt") <= min_session_needed)
                    ).alias("_keep_tail")
                )
            )
            # 精确多留 1 根边界以防恰好落在 _rev_act_cnt == min_actual_needed 之前有停牌
            pf_rev = pf_rev.with_columns(
                (
                    pl.col("_keep_tail")
                    | pl.col("_keep_tail").shift(-1).over("ts_code").fill_null(False)
                ).alias("_keep_tail")
            )

            # 计算每只股在截断起点之前应继承的 missing_cumsum 偏移
            if prior_has_mc:
                first_kept = (
                    pf_rev.filter(pl.col("_keep_tail"))
                    .group_by("ts_code")
                    .agg(
                        [
                            pl.col("missing_cumsum").first().alias("_first_mc"),
                            pl.col("_is_miss").first().alias("_first_is_miss"),
                        ]
                    )
                    .join(offset_df, on="ts_code", how="left")
                    .with_columns(
                        pl.when(pl.col("_first_mc").is_not_null())
                        .then(
                            (pl.col("_first_mc") - pl.col("_first_is_miss")).clip(
                                lower_bound=0
                            )
                        )
                        .otherwise(pl.col("_ext_offset").fill_null(0))
                        .cast(pl.Int32)
                        .alias("_missing_offset")
                    )
                    .select(["ts_code", "_missing_offset"])
                )
            else:
                first_kept = (
                    pf_rev.group_by("ts_code")
                    .agg(
                        pl.when(~pl.col("_keep_tail"))
                        .then(pl.col("_is_miss"))
                        .otherwise(0)
                        .sum()
                        .cast(pl.Int32)
                        .alias("_dropped_miss")
                    )
                    .join(offset_df, on="ts_code", how="left")
                    .with_columns(
                        (pl.col("_ext_offset").fill_null(0) + pl.col("_dropped_miss"))
                        .cast(pl.Int32)
                        .alias("_missing_offset")
                    )
                    .select(["ts_code", "_missing_offset"])
                )

            if not offset_df.is_empty():
                extra_off = offset_df.join(first_kept, on="ts_code", how="anti").rename(
                    {"_ext_offset": "_missing_offset"}
                )
                base_offset_df = pl.concat([first_kept, extra_off], how="vertical")
            else:
                base_offset_df = first_kept

            prior_tail = pf_rev.filter(pl.col("_keep_tail")).drop(
                ["_is_act", "_is_miss", "_rev_act_cnt", "_rev_sess_cnt", "_keep_tail"]
            )
            combined = pl.concat([prior_tail, new_clean], how="diagonal_relaxed")

    combined = combined.unique(subset=["ts_code", "trade_date"], keep="last").sort(
        ["ts_code", "trade_date"]
    )

    # 向量化官方交易日历连续性校验（零 Python 逐股循环）
    if trade_cal_df is not None and not trade_cal_df.is_empty():
        cal_src = trade_cal_df
        if "exchange" in cal_src.columns:
            sse_cal = cal_src.filter(
                pl.col("exchange").cast(pl.String).str.to_uppercase() == "SSE"
            )
            if not sse_cal.is_empty():
                cal_src = sse_cal
        cal_pos_df = (
            cal_src.filter(pl.col("is_open") == 1)
            .select(pl.col("trade_date").cast(pl.Date))
            .unique()
            .sort("trade_date")
            .with_row_index("_cal_idx")
        )
        span_check = (
            combined.select(["ts_code", "trade_date"])
            .join(cal_pos_df, on="trade_date", how="left")
            .group_by("ts_code")
            .agg(
                [
                    pl.len().alias("_cnt"),
                    pl.col("_cal_idx").min().alias("_min_idx"),
                    pl.col("_cal_idx").max().alias("_max_idx"),
                    pl.col("_cal_idx").is_null().sum().alias("_null_cal"),
                ]
            )
            .filter(
                (pl.col("_cnt") >= 2)
                & (pl.col("_null_cal") == 0)
                & ((pl.col("_max_idx") - pl.col("_min_idx") + 1) != pl.col("_cnt"))
            )
        )
        if not span_check.is_empty():
            bad = span_check.head(3).to_dicts()
            raise ValueError(f"增量输入股票与官方交易日历存在断档缺日：{bad}")

    combined = (
        combined.join(base_offset_df, on="ts_code", how="left")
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
    "compute_symbol_dual_pipelines",
    "encode_bar_states",
]
