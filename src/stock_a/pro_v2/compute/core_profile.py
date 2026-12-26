"""正式研究总体、RPS5/20/60/120、相对市场、总流通换手分位与全市场日截面骨架（V3.2 全向量化版）。

合同依据（TDD FINAL V3.2 §4.1 & §5.1 Step 1）：
- 复用 price_features_by_sym 已算好的 V3.2 连续量价原语，零重复遍历；
- 全链唯一左闭右开申万 PIT 映射（resolve_sw_pit_membership）：同日换行业仅归新行业，
  真实脏数据多行业冲突对应层级 sw_l*_code 置 NULL 绝不炸全池；
- namechange 严格 PIT（ann_date <= trade_date）判定 is_st 与 is_delisting_period（缺证据 fail-closed）；
- 20 核 Numba BIT 5 年估值中秩分位（先截 1250 根 ACTUAL 原始窗再滤正值，增量仅评估 target_dates）；
- 20 核按日并行 RPS5/20/60/120 与 1/3 日变化（增量仅评估 target_dates 及前 1/3 会话）；
- 全 Polars 向量化生成 exclusion_reason（零 825 万行 Python 循环）。
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._common import (
    SwPitMembershipResult,
    resolve_sw_pit_membership,
)
from stock_a.pro_v2.compute._numba_price_core import (
    compute_relative_market_batch_nb,
    compute_ret120_batch_nb,
)
from stock_a.pro_v2.compute.price_features import encode_bar_states
from stock_a.pro_v2.compute.rolling_percentiles import (
    compute_prior60_percentile_batch_nb,
    compute_rps_cross_section_batch_nb,
    compute_valuation_pct5y_df,
)
from stock_a.pro_v2.compute._common import A_SHARE_CODE_REGEX
from stock_a.pro_v2.compute.thresholds import CORE_REL_MARKET_MAX_MISSING_RATIO
from stock_a.pro_v2.lake.schemas import ELIGIBILITY_QUALIFIED, sanitize_df


def compute_relative_market_returns(
    ret_values: np.ndarray,
    eligible_mask: np.ndarray,
    *,
    max_missing_ratio: float = CORE_REL_MARKET_MAX_MISSING_RATIO,
) -> np.ndarray:
    """计算单日相对市场超额收益（缺失率 > 20% 整日置 NaN）。"""
    arr = np.ascontiguousarray(ret_values, dtype=np.float64)
    elig = np.ascontiguousarray(eligible_mask, dtype=np.bool_)
    starts = np.array([0], dtype=np.int64)
    ends = np.array([arr.shape[0]], dtype=np.int64)
    eval_mask = np.array([True], dtype=np.bool_)
    return compute_relative_market_batch_nb(
        arr, elig, starts, ends, eval_mask, float(max_missing_ratio)
    )


def _build_exclusion_reason_expr() -> pl.Expr:
    """纯 Polars 向量化构建落选/状态原因（零 Python 逐行循环，与 V3.2 研究总体口径 100% 对齐）。"""
    bs = pl.col("bar_state").cast(pl.String)
    return (
        pl.when(pl.col("is_bj") == True)  # noqa: E712
        .then(pl.lit("EXCLUDED_BJ_OUTSIDE_RESEARCH"))
        .when(pl.col("is_delisting_period") == True)  # noqa: E712
        .then(pl.lit("EXCLUDED_DELISTING_PERIOD"))
        .when(pl.col("is_delisting_period").is_null())
        .then(pl.lit("EXCLUDED_DELISTING_STATUS_UNKNOWN"))
        .when(~pl.col("is_research_universe"))
        .then(pl.lit("EXCLUDED_NON_RESEARCH_UNIVERSE"))
        .when(bs == "PRE_LISTING")
        .then(pl.lit("NOT_LISTED_YET"))
        .when(bs == "POST_DELISTING")
        .then(pl.lit("DELISTED"))
        .when(bs == "SUSPENDED")
        .then(pl.lit("SUSPENDED_NO_TRADING"))
        .when(bs != "ACTUAL")
        .then(pl.lit("DATA_MISSING_OR_UNKNOWN"))
        .when(pl.col("hfq_atr20").is_null())
        .then(pl.lit("INSUFFICIENT_HISTORY_WARMUP"))
        .when(pl.col("rps20").is_null())
        .then(pl.lit("RPS20_UNAVAILABLE"))
        .otherwise(pl.lit(ELIGIBILITY_QUALIFIED))
        .alias("exclusion_reason")
    )


def _attach_namechange_pit(
    df: pl.DataFrame, namechange_df: pl.DataFrame | None
) -> pl.DataFrame:
    """严格 PIT（ann_date <= trade_date）关联 namechange，判定 is_st 与 is_delisting_period。"""
    if namechange_df is None or namechange_df.is_empty():
        return df.with_columns(
            [
                pl.lit(None, dtype=pl.Boolean).alias("is_st"),
                pl.lit(None, dtype=pl.Boolean).alias("is_delisting_period"),
            ]
        )

    has_ann = "ann_date" in namechange_df.columns
    has_is_st = "is_st" in namechange_df.columns
    has_delist = "is_delisting_period" in namechange_df.columns
    has_name = "name" in namechange_df.columns

    if has_is_st:
        st_expr = pl.col("is_st").cast(pl.Boolean)
    elif has_name:
        name_norm = (
            pl.col("name")
            .cast(pl.String)
            .fill_null("")
            .str.replace_all(r"\s+", "")
            .str.to_uppercase()
        )
        st_expr = name_norm.str.contains(r"^(?:\*?ST|SST|S\*ST|G\*?ST|PT)")
    else:
        st_expr = pl.lit(None, dtype=pl.Boolean)

    if has_delist:
        delist_expr = pl.col("is_delisting_period").cast(pl.Boolean)
    elif has_name:
        delist_expr = (
            pl.col("name").cast(pl.String).fill_null("").str.contains(r"退市|退$")
        )
    else:
        delist_expr = pl.lit(None, dtype=pl.Boolean)

    has_delist_effective = has_delist or has_name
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
            st_expr.alias("is_st"),
            delist_expr.alias("is_delisting_period"),
        ]
    ).filter(pl.col("ts_code").is_not_null() & pl.col("start_date").is_not_null())
    if nc.is_empty():
        return df.with_columns(
            [
                pl.lit(None, dtype=pl.Boolean).alias("is_st"),
                pl.lit(None, dtype=pl.Boolean).alias("is_delisting_period"),
            ]
        )

    # 仅对存在更名记录的股票执行区间连接，极大降低 825 万行全池 join 体积
    nc_syms = nc.select("ts_code").unique()
    nc_matched = (
        df.select(["ts_code", "trade_date"])
        .join(nc_syms, on="ts_code", how="semi")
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

    return (
        df.join(nc_matched, on=["ts_code", "trade_date"], how="left")
        .with_columns(
            [
                # R3-P1-02：namechange 未匹配到有效 PIT 区间时 fail-closed 保持 None（UNKNOWN），严禁静默降级为 False
                pl.when(pl.col("_nc_matched").is_null())
                .then(pl.lit(None, dtype=pl.Boolean))
                .otherwise(pl.col("is_st"))
                .alias("is_st"),
                (
                    pl.when(pl.col("_nc_matched").is_null())
                    .then(pl.lit(None, dtype=pl.Boolean))
                    .otherwise(pl.col("is_delisting_period"))
                    if has_delist_effective
                    else pl.lit(None, dtype=pl.Boolean)
                ).alias("is_delisting_period"),
            ]
        )
        .drop("_nc_matched")
    )


def compute_symbol_longitudinal_cs_cols(
    *,
    price_features_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None = None,
    trade_cal_df: pl.DataFrame | None = None,
    include_valuation_pct5y: bool = True,
    target_dates: list[date] | None = None,
    daily_basic_deduped: bool = False,
) -> pl.DataFrame:
    """按股纵向全历史一次性预计算跨年依赖列（ret120 / turnover_pct60 / 5 年 BIT 估值分位）。

    专供 Stage 3 按股分批流式管线复用：与 build_daily_cross_section 共用同一套 Numba 内核，
    保证跨年 0-ULP 严格等价且消除按年切分导致的年初窗口断裂。
    """
    out_schema: dict[str, pl.DataType] = {
        "ts_code": pl.String,
        "trade_date": pl.Date,
        "ret120": pl.Float64,
        "turnover_pct60": pl.Float64,
        "pe_ttm_pct5y": pl.Float64,
        "pb_pct5y": pl.Float64,
        "dv_ttm_pct5y": pl.Float64,
    }
    if price_features_df.is_empty():
        return pl.DataFrame(schema=out_schema)

    df = price_features_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date").cast(pl.Date),
            pl.col("bar_state").cast(pl.String),
            pl.col("hfq_open").cast(pl.Float64),
            pl.col("hfq_high").cast(pl.Float64),
            pl.col("hfq_low").cast(pl.Float64),
            pl.col("hfq_close").cast(pl.Float64),
        ]
    ).sort(["ts_code", "trade_date"])

    if daily_basic_df is not None and not daily_basic_df.is_empty():
        need_db = ["turnover_rate", "pe_ttm", "pb", "dv_ttm"]
        db_sel = [pl.col("ts_code").cast(pl.String), pl.col("trade_date").cast(pl.Date)]
        for c in need_db:
            if c in daily_basic_df.columns:
                db_sel.append(pl.col(c).cast(pl.Float64))
            else:
                db_sel.append(pl.lit(None, dtype=pl.Float64).alias(c))
        db_sub = daily_basic_df.select(db_sel)
        if not daily_basic_deduped:
            db_sub = db_sub.unique(subset=["ts_code", "trade_date"], keep="last")
        df = df.join(
            db_sub, on=["ts_code", "trade_date"], how="left", maintain_order="left"
        )
    else:
        df = df.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias(c)
                for c in ("turnover_rate", "pe_ttm", "pb", "dv_ttm")
            ]
        )

    if include_valuation_pct5y:
        df = compute_valuation_pct5y_df(df, target_dates=target_dates)
    else:
        df = df.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("pe_ttm_pct5y"),
                pl.lit(None, dtype=pl.Float64).alias("pb_pct5y"),
                pl.lit(None, dtype=pl.Float64).alias("dv_ttm_pct5y"),
            ]
        )

    df = df.sort(["ts_code", "trade_date"])
    n = df.height
    ts_str = df["ts_code"].cast(pl.String)
    starts = np.flatnonzero(
        (ts_str != ts_str.shift(1)).fill_null(True).to_numpy()
    ).astype(np.int64, copy=False)
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:]
    ends[-1] = n

    if trade_cal_df is not None and not trade_cal_df.is_empty():
        cal_sse = trade_cal_df
        if "exchange" in cal_sse.columns:
            cal_sse = cal_sse.filter(
                pl.col("exchange").is_null()
                | (
                    pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                    == "SSE"
                )
            )
        open_cal_i32 = (
            cal_sse.filter(pl.col("is_open") == 1)
            .select(pl.col("trade_date").cast(pl.Date))
            .unique()
            .sort("trade_date")["trade_date"]
            .cast(pl.Int32)
            .to_numpy()
        )
        if open_cal_i32.size > 0:
            td_i32 = df["trade_date"].cast(pl.Int32).to_numpy()
            pos = np.searchsorted(open_cal_i32, td_i32)
            pos_safe = np.minimum(pos, open_cal_i32.size - 1)
            in_cal = (pos < open_cal_i32.size) & (open_cal_i32[pos_safe] == td_i32)
            # 向量化校验同股相邻官方开市日步长必须为 1（等价于原 Polars join+sort，耗时降 30x）
            same_sym = np.ones(n, dtype=np.bool_)
            same_sym[starts] = False
            if bool(np.all(in_cal)):
                bad_mask = same_sym & ((pos - np.roll(pos, 1)) != 1)
            else:
                # 含非官方日历行时：回退对 in_cal 子集检查相邻步长
                cal_idx = np.flatnonzero(in_cal)
                if cal_idx.size > 1:
                    sym_id = np.empty(n, dtype=np.int64)
                    for g in range(starts.size):
                        sym_id[starts[g] : ends[g]] = g
                    c_sym = sym_id[cal_idx]
                    c_pos = pos[cal_idx]
                    bad_sub = (c_sym[1:] == c_sym[:-1]) & (
                        (c_pos[1:] - c_pos[:-1]) != 1
                    )
                    bad_mask = np.zeros(n, dtype=np.bool_)
                    bad_mask[cal_idx[1:]] = bad_sub
                else:
                    bad_mask = np.zeros(n, dtype=np.bool_)
            if bool(np.any(bad_mask)):
                bad_idx = np.flatnonzero(bad_mask)[:3].tolist()
                bad_sample = (
                    df.select(["ts_code", "trade_date"]).gather(bad_idx).to_dicts()
                )
                raise ValueError(
                    f"compute_ret120_batch_nb 输入面板存在非连续官方交易日缺口（禁按数组下标跨缺日计算）：{bad_sample}"
                )

    st_arr = encode_bar_states(df["bar_state"])
    ho = np.ascontiguousarray(
        df["hfq_open"].cast(pl.Float64).fill_null(np.nan).to_numpy(), dtype=np.float64
    )
    hh = np.ascontiguousarray(
        df["hfq_high"].cast(pl.Float64).fill_null(np.nan).to_numpy(), dtype=np.float64
    )
    hl = np.ascontiguousarray(
        df["hfq_low"].cast(pl.Float64).fill_null(np.nan).to_numpy(), dtype=np.float64
    )
    hc = np.ascontiguousarray(
        df["hfq_close"].cast(pl.Float64).fill_null(np.nan).to_numpy(), dtype=np.float64
    )
    turn_r = np.ascontiguousarray(
        df["turnover_rate"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        dtype=np.float64,
    )

    ret120_arr = compute_ret120_batch_nb(st_arr, ho, hh, hl, hc, starts, ends)
    turn_pct60_arr = compute_prior60_percentile_batch_nb(
        turn_r, st_arr, starts, ends, 60, True
    )

    return df.select(
        [
            "ts_code",
            "trade_date",
            pl.Series("ret120", ret120_arr, dtype=pl.Float64).fill_nan(None),
            pl.Series("turnover_pct60", turn_pct60_arr, dtype=pl.Float64).fill_nan(
                None
            ),
            pl.col("pe_ttm_pct5y").cast(pl.Float64),
            pl.col("pb_pct5y").cast(pl.Float64),
            pl.col("dv_ttm_pct5y").cast(pl.Float64),
        ]
    )


def build_daily_cross_section(
    *,
    price_features_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None = None,
    namechange_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    trade_cal_df: pl.DataFrame | None = None,
    target_dates: list[date] | None = None,
    sw_pit_result: SwPitMembershipResult | None = None,
    skip_valuation_pct5y: bool = False,
    return_extended: bool = True,
    skip_ret120_and_turnover_pct60: bool = False,
    prior_rps_lookup: pl.DataFrame | None = None,
    prior_listed_lookup: pl.DataFrame | None = None,
    skip_namechange_pit: bool = False,
    skip_daily_basic_join: bool = False,
    skip_sw_pit_join: bool = False,
    check_unique_keys: bool = True,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """构建 Step 1 全池日截面骨架（daily_cross_section）与扩展内存视图（含 rel_market 与冲突表）。

    性能与增量等价保证：
    - 传入 target_dates 时，仅对 target_dates 执行 5 年 BIT 估值与申万 PIT，对 target_dates 及前 1/3 会话
      执行 RPS，保证与全量重算 100% 逐列一致；
    - 申万 PIT 统一走 _common.resolve_sw_pit_membership（左闭右开 in_date <= T < out_date，冲突置 NULL）。
    """
    if price_features_df.is_empty():
        empty_cs = sanitize_df(pl.DataFrame(), "daily_cross_section")
        return empty_cs, empty_cs

    # 若上游已完成全部按股纵向预计算（估值5年/更名PIT/ret120/turn60且列齐备），免掉按 (ts_code, trade_date) 的冗余宽表排序
    _has_precomputed_longitudinal = (
        skip_ret120_and_turnover_pct60
        and "ret120" in price_features_df.columns
        and "turnover_pct60" in price_features_df.columns
    )
    _pre_sorted_by_sym = not (
        skip_valuation_pct5y and skip_namechange_pit and _has_precomputed_longitudinal
    )
    if not _pre_sorted_by_sym:
        df = price_features_df.with_columns(pl.col("ts_code").cast(pl.String))
    else:
        df = price_features_df.with_columns(pl.col("ts_code").cast(pl.String))
        _syms_sorted = sorted(set(df["ts_code"].unique().drop_nulls().to_list()))
        if _syms_sorted:
            df = (
                df.with_columns(
                    pl.col("ts_code").cast(pl.Enum(_syms_sorted)).alias("_ts_ord")
                )
                .sort(["_ts_ord", "trade_date"])
                .drop("_ts_ord")
            )
        else:
            df = df.sort(["ts_code", "trade_date"])

    # 1) 关联 stock_basic 判定北交所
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
        df = df.join(sb, on="ts_code", how="left", maintain_order="left")
    else:
        df = df.with_columns(pl.col("ts_code").str.ends_with(".BJ").alias("is_bj"))
    df = df.with_columns(pl.col("is_bj").fill_null(False))

    # 2) 关联 daily_basic（估值、市值、换手；上游已挂载时允许直接跳过重复宽表 join）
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
    if skip_daily_basic_join:
        # 域1 P2-04：对已挂载列补零拷贝 Float64 契约对齐，缺失列显式补 NULL
        bc_exprs = [
            pl.col(c).cast(pl.Float64)
            if c in df.columns
            else pl.lit(None, dtype=pl.Float64).alias(c)
            for c in basic_cols
        ]
        df = df.with_columns(bc_exprs)
    elif daily_basic_df is not None and not daily_basic_df.is_empty():
        sel = [pl.col("ts_code").cast(pl.String), pl.col("trade_date").cast(pl.Date)]
        for c in basic_cols:
            if c in daily_basic_df.columns:
                sel.append(pl.col(c).cast(pl.Float64))
            else:
                sel.append(pl.lit(None).cast(pl.Float64).alias(c))
        db_sub = daily_basic_df.select(sel).unique(
            subset=["ts_code", "trade_date"], keep="last"
        )
        df = df.join(
            db_sub, on=["ts_code", "trade_date"], how="left", maintain_order="left"
        )
    else:
        df = df.with_columns(
            [pl.lit(None).cast(pl.Float64).alias(c) for c in basic_cols]
        )

    # 3) 5 年滚动估值中秩分位（仅 pe_ttm / pb / dv_ttm，增量仅算 target_dates；允许上游按股预计算后跳过）
    if skip_valuation_pct5y:
        add_val_cols = [
            pl.lit(None, dtype=pl.Float64).alias(c)
            for c in ("pe_ttm_pct5y", "pb_pct5y", "dv_ttm_pct5y")
            if c not in df.columns
        ]
        if add_val_cols:
            df = df.with_columns(add_val_cols)
    else:
        df = compute_valuation_pct5y_df(df, target_dates=target_dates)

    # 4) 20 核并行补算 ret120 与 turnover_pct60（上游已全历史按股预计算时可跳过），以及向量化 ma_bull / pct_chg
    use_precomputed_longitudinal = (
        skip_ret120_and_turnover_pct60
        and "ret120" in df.columns
        and "turnover_pct60" in df.columns
    )
    n = df.height
    if not use_precomputed_longitudinal:
        if not _pre_sorted_by_sym or not skip_valuation_pct5y:
            df = df.sort(["ts_code", "trade_date"])
        ts_str = df["ts_code"].cast(pl.String)
        starts = np.flatnonzero(
            (ts_str != ts_str.shift(1)).fill_null(True).to_numpy()
        ).astype(np.int64, copy=False)
        ends = np.empty_like(starts)
        ends[:-1] = starts[1:]
        ends[-1] = n

        st_arr = encode_bar_states(df["bar_state"])
        ho = np.ascontiguousarray(
            df["hfq_open"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        hh = np.ascontiguousarray(
            df["hfq_high"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        hl = np.ascontiguousarray(
            df["hfq_low"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        hc = np.ascontiguousarray(
            df["hfq_close"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        turn_r = np.ascontiguousarray(
            df["turnover_rate"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )

        # R2-P2-07：若提供官方交易日历，强校验输入面板每只股在 [sym_min, sym_max] 内未缺失官方开市日（np.searchsorted O(N) 4ms）
        if trade_cal_df is not None and not trade_cal_df.is_empty():
            cal_sse = trade_cal_df
            if "exchange" in cal_sse.columns:
                cal_sse = cal_sse.filter(
                    pl.col("exchange").is_null()
                    | (
                        pl.col("exchange")
                        .cast(pl.String, strict=False)
                        .str.to_uppercase()
                        == "SSE"
                    )
                )
            open_cal_i32 = (
                cal_sse.filter(pl.col("is_open") == 1)
                .select(pl.col("trade_date").cast(pl.Date))
                .unique()
                .sort("trade_date")["trade_date"]
                .cast(pl.Int32)
                .to_numpy()
            )
            if open_cal_i32.size > 0:
                td_i32 = df["trade_date"].cast(pl.Int32).to_numpy()
                pos = np.searchsorted(open_cal_i32, td_i32)
                pos_safe = np.minimum(pos, open_cal_i32.size - 1)
                in_cal = (pos < open_cal_i32.size) & (open_cal_i32[pos_safe] == td_i32)
                same_sym = np.ones(n, dtype=np.bool_)
                same_sym[starts] = False
                if bool(np.all(in_cal)):
                    bad_mask = same_sym & ((pos - np.roll(pos, 1)) != 1)
                else:
                    cal_idx = np.flatnonzero(in_cal)
                    if cal_idx.size > 1:
                        sym_id = np.empty(n, dtype=np.int64)
                        for g in range(starts.size):
                            sym_id[starts[g] : ends[g]] = g
                        c_sym = sym_id[cal_idx]
                        c_pos = pos[cal_idx]
                        bad_sub = (c_sym[1:] == c_sym[:-1]) & (
                            (c_pos[1:] - c_pos[:-1]) != 1
                        )
                        bad_mask = np.zeros(n, dtype=np.bool_)
                        bad_mask[cal_idx[1:]] = bad_sub
                    else:
                        bad_mask = np.zeros(n, dtype=np.bool_)
                if bool(np.any(bad_mask)):
                    bad_idx = np.flatnonzero(bad_mask)[:3].tolist()
                    bad_sample = (
                        df.select(["ts_code", "trade_date"]).gather(bad_idx).to_dicts()
                    )
                    raise ValueError(
                        f"compute_ret120_batch_nb 输入面板存在非连续官方交易日缺口（禁按数组下标跨缺日计算）：{bad_sample}"
                    )

        ret120_arr = compute_ret120_batch_nb(st_arr, ho, hh, hl, hc, starts, ends)
        turn_pct60_arr = compute_prior60_percentile_batch_nb(
            turn_r, st_arr, starts, ends, 60, True
        )

    # P0-07：以 (raw_close - raw_pre_close) / raw_pre_close 消除 x/y - 1.0 的浮点相消误差，
    # 同时严格保留 price_features_by_sym.ret1 的 HFQ 连续收益语义；仅在 ret1 与 raw 涨跌幅同源一致（误差<=1e-9）
    # 或 ret1 缺失时采用无相消误差的 raw_pct，杜绝 23.00/25.00-1.0=-0.07999999999999996 漏判恰好跌 8%。
    raw_pct_exact = (
        pl.when(
            (pl.col("bar_state") == "ACTUAL")
            & pl.col("raw_close").is_finite()
            & pl.col("raw_pre_close").is_finite()
            & (pl.col("raw_close") > 0.0)
            & (pl.col("raw_pre_close") > 0.0)
            & (
                (
                    (pl.col("raw_close") - pl.col("raw_pre_close"))
                    / pl.col("raw_pre_close")
                ).is_finite()
            )
        )
        .then((pl.col("raw_close") - pl.col("raw_pre_close")) / pl.col("raw_pre_close"))
        .otherwise(None)
    )
    pct_chg_expr = (
        pl.when(pl.col("bar_state") == "ACTUAL")
        .then(
            pl.when(
                pl.col("ret1").is_finite()
                & raw_pct_exact.is_finite()
                & ((pl.col("ret1") - raw_pct_exact).abs() <= 1e-9)
            )
            .then(raw_pct_exact)
            .otherwise(pl.coalesce([pl.col("ret1"), raw_pct_exact]))
        )
        .otherwise(None)
        .alias("pct_chg")
    )
    ma_bull_expr = (
        pl.when(
            pl.col("hfq_close").is_not_null()
            & pl.col("hfq_ma5").is_not_null()
            & pl.col("hfq_ma10").is_not_null()
            & pl.col("hfq_ma20").is_not_null()
        )
        .then(
            (pl.col("hfq_close") > pl.col("hfq_ma20"))
            & (pl.col("hfq_ma5") > pl.col("hfq_ma10"))
            & (pl.col("hfq_ma10") > pl.col("hfq_ma20"))
        )
        .otherwise(None)
        .alias("ma_bull")
    )

    if use_precomputed_longitudinal:
        df = df.with_columns(
            [
                pl.col("ret120").cast(pl.Float64),
                pl.col("turnover_pct60").cast(pl.Float64),
                pct_chg_expr,
                ma_bull_expr,
            ]
        )
    else:
        df = df.with_columns(
            [
                pl.Series("ret120", ret120_arr, dtype=pl.Float64).fill_nan(None),
                pl.Series("turnover_pct60", turn_pct60_arr, dtype=pl.Float64).fill_nan(
                    None
                ),
                pct_chg_expr,
                ma_bull_expr,
            ]
        )

    # 5) 官方交易日历滞后映射（供 RPS5/20 1/3 日变化与相对市场终点/起点对齐）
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

    cal_pos_map = {d: i for i, d in enumerate(cal_dates)}
    lag_map = pl.DataFrame(
        {
            "trade_date": cal_dates,
            "_prev1_date": [
                cal_dates[i - 1] if i >= 1 else None for i in range(len(cal_dates))
            ],
            "_prev3_date": [
                cal_dates[i - 3] if i >= 3 else None for i in range(len(cal_dates))
            ],
            "_prev5_date": [
                cal_dates[i - 5] if i >= 5 else None for i in range(len(cal_dates))
            ],
            "_prev20_date": [
                cal_dates[i - 20] if i >= 20 else None for i in range(len(cal_dates))
            ],
        },
        schema={
            "trade_date": pl.Date,
            "_prev1_date": pl.Date,
            "_prev3_date": pl.Date,
            "_prev5_date": pl.Date,
            "_prev20_date": pl.Date,
        },
    )

    # 增量模式仅评估 target_dates 及前 1/3 会话的 RPS（100% 保持 rps_chg1/chg3 等价）
    eval_rps_date_set: set[date] | None = None
    if target_dates is not None:
        eval_rps_date_set = set(target_dates)
        for td in target_dates:
            pos = cal_pos_map.get(td)
            if pos is not None:
                if pos >= 1:
                    eval_rps_date_set.add(cal_dates[pos - 1])
                if pos >= 3:
                    eval_rps_date_set.add(cal_dates[pos - 3])
        # return_extended=False 时无需前 20 日上市状态，提前裁剪至 eval_rps_date_set（如 4 天），
        # 将后续 namechange PIT 与按日排序从 93.5 万行直接缩小至 2.2 万行（快 40x）
        if not return_extended:
            df = df.filter(pl.col("trade_date").is_in(list(eval_rps_date_set)))

    # 6) 严格 PIT 关联 namechange -> is_st 与 is_delisting_period（缺证据 fail-closed；允许上游已预计算跳过）
    if (
        skip_namechange_pit
        and "is_st" in df.columns
        and "is_delisting_period" in df.columns
    ):
        df = df.with_columns(
            [
                pl.col("is_st").cast(pl.Boolean),
                pl.col("is_delisting_period").cast(pl.Boolean),
            ]
        )
    else:
        df = _attach_namechange_pit(df, namechange_df)

    is_a_share_code = pl.col("ts_code").str.contains(A_SHARE_CODE_REGEX)
    is_listed_now = ~pl.col("bar_state").cast(pl.String).is_in(
        ["PRE_LISTING", "POST_DELISTING"]
    )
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

    if df.is_empty():
        empty_cs = sanitize_df(pl.DataFrame(), "daily_cross_section")
        return empty_cs, empty_cs

    # 7) 20 核按日并行 RPS5/20/60/120（以及 return_extended=True 时的相对市场超额收益；窄表 join 彻底避免宽表多份拷贝）
    df = df.sort(["trade_date", "ts_code"])
    n = df.height
    td_col = df["trade_date"]
    d_starts = np.flatnonzero(
        (td_col != td_col.shift(1)).fill_null(True).to_numpy()
    ).astype(np.int64, copy=False)
    d_ends = np.empty_like(d_starts)
    d_ends[:-1] = d_starts[1:]
    d_ends[-1] = n

    day_vals = td_col.gather(d_starts.tolist()).to_list()
    if eval_rps_date_set is not None:
        eval_rps_mask = np.ascontiguousarray(
            [d in eval_rps_date_set for d in day_vals], dtype=np.bool_
        )
        t_set = set(target_dates or ())
        eval_rel_mask = np.ascontiguousarray(
            [d in t_set for d in day_vals], dtype=np.bool_
        )
    else:
        eval_rps_mask = np.ones(len(day_vals), dtype=np.bool_)
        eval_rel_mask = np.ones(len(day_vals), dtype=np.bool_)

    is_listed_cur_arr = np.ascontiguousarray(
        (
            ~df["bar_state"].cast(pl.String).is_in(["PRE_LISTING", "POST_DELISTING"])
        ).to_numpy(),
        dtype=np.bool_,
    )
    is_ru_arr = np.ascontiguousarray(
        df["is_research_universe"].fill_null(False).to_numpy(), dtype=np.bool_
    )
    elig_arr = np.ascontiguousarray(is_ru_arr & is_listed_cur_arr, dtype=np.bool_)

    new_cs_cols: list[pl.Series] = []
    for p in (5, 20, 60, 120):
        r_arr = np.ascontiguousarray(
            df[f"ret{p}"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
            dtype=np.float64,
        )
        rps_arr = compute_rps_cross_section_batch_nb(
            r_arr, elig_arr, d_starts, d_ends, eval_rps_mask
        )
        new_cs_cols.append(
            pl.Series(f"rps{p}", rps_arr, dtype=pl.Float64).fill_nan(None)
        )

    if return_extended:
        # 仅对 3 列窄表计算 _rel_elig_{1,3,5,20}，避免把 75 列宽表连续拷贝 4 次
        narrow_listed = df.select(["ts_code", "trade_date"]).with_columns(
            [
                pl.Series("_is_listed_cur", is_listed_cur_arr, dtype=pl.Boolean),
                pl.Series("_is_ru_cur", is_ru_arr, dtype=pl.Boolean),
            ]
        )
        listed_lookup = narrow_listed.select(
            ["ts_code", "trade_date", "_is_listed_cur"]
        )
        if prior_listed_lookup is not None and not prior_listed_lookup.is_empty():
            pl_norm = prior_listed_lookup.select(
                [
                    pl.col("ts_code").cast(pl.String),
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("_is_listed_cur").cast(pl.Boolean),
                ]
            )
            listed_lookup = pl.concat([pl_norm, listed_lookup], how="vertical").unique(
                subset=["ts_code", "trade_date"], keep="last"
            )
        narrow_rel = narrow_listed.join(lag_map, on="trade_date", how="left")
        for p in (1, 3, 5, 20):
            prev_col = f"_prev{p}_date"
            flag_col = f"_listed_p{p}"
            rel_flag_s = (
                narrow_rel.select(["ts_code", prev_col, "_is_ru_cur", "_is_listed_cur"])
                .join(
                    listed_lookup.rename(
                        {"trade_date": prev_col, "_is_listed_cur": flag_col}
                    ),
                    on=["ts_code", prev_col],
                    how="left",
                )
                .select(
                    (
                        pl.col("_is_ru_cur")
                        & pl.col("_is_listed_cur")
                        & pl.col(flag_col).fill_null(False)
                    ).alias("_e")
                )["_e"]
            )
            r_arr = np.ascontiguousarray(
                df[f"ret{p}"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
                dtype=np.float64,
            )
            rel_elig = np.ascontiguousarray(rel_flag_s.to_numpy(), dtype=np.bool_)
            rel_arr = compute_relative_market_batch_nb(
                r_arr, rel_elig, d_starts, d_ends, eval_rel_mask
            )
            new_cs_cols.append(
                pl.Series(f"rel_market_{p}", rel_arr, dtype=pl.Float64).fill_nan(None)
            )
        del narrow_listed, listed_lookup, narrow_rel

    df = df.with_columns(new_cs_cols)

    # 8) 严格按官方交易日历精确匹配前 1 / 前 3 会话计算 RPS5/20 变化（在 4 列窄表上完成，零宽表重排拷贝）
    rps_lookup = df.select(["ts_code", "trade_date", "rps5", "rps20"])
    if prior_rps_lookup is not None and not prior_rps_lookup.is_empty():
        pr_norm = prior_rps_lookup.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("rps5").cast(pl.Float64),
                pl.col("rps20").cast(pl.Float64),
            ]
        )
        rps_lookup = pl.concat([pr_norm, rps_lookup], how="vertical").unique(
            subset=["ts_code", "trade_date"], keep="last"
        )

    if target_dates is not None:
        df = df.filter(pl.col("trade_date").is_in(list(target_dates)))

    rps_chg_narrow = (
        df.select(["ts_code", "trade_date", "rps5", "rps20"])
        .join(
            lag_map.select(["trade_date", "_prev1_date", "_prev3_date"]),
            on="trade_date",
            how="left",
        )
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
        .select(
            [
                (pl.col("rps5") - pl.col("_rps5_p1")).alias("rps5_chg1"),
                (pl.col("rps5") - pl.col("_rps5_p3")).alias("rps5_chg3"),
                (pl.col("rps20") - pl.col("_rps20_p1")).alias("rps20_chg1"),
                (pl.col("rps20") - pl.col("_rps20_p3")).alias("rps20_chg3"),
            ]
        )
    )
    df = df.with_columns(
        [
            rps_chg_narrow["rps5_chg1"],
            rps_chg_narrow["rps5_chg3"],
            rps_chg_narrow["rps20_chg1"],
            rps_chg_narrow["rps20_chg3"],
        ]
    )
    del rps_lookup, rps_chg_narrow

    # 9) 全链唯一左闭右开申万 PIT 映射（冲突层级置 NULL 绝不炸全池；上游已挂载时跳过二次宽表 join）
    if skip_sw_pit_join and {"sw_l1_code", "sw_l2_code", "sw_l3_code"}.issubset(
        set(df.columns)
    ):
        df = df.with_columns(
            [
                pl.col("sw_l1_code").cast(pl.String),
                pl.col("sw_l2_code").cast(pl.String),
                pl.col("sw_l3_code").cast(pl.String),
            ]
        )
    elif sw_pit_result is not None and not sw_pit_result.resolved_df.is_empty():
        sw_res_df = sw_pit_result.resolved_df.select(
            ["trade_date", "ts_code", "sw_l1_code", "sw_l2_code", "sw_l3_code"]
        )
        df = df.join(sw_res_df, on=["trade_date", "ts_code"], how="left")
    else:
        pit_res = resolve_sw_pit_membership(
            df.select(["trade_date", "ts_code"]), sw_members_df
        )
        df = df.with_columns(
            [
                pit_res.resolved_df["sw_l1_code"],
                pit_res.resolved_df["sw_l2_code"],
                pit_res.resolved_df["sw_l3_code"],
            ]
        )

    # 10) 纯 Polars 向量化落选原因与落盘 Schema 对齐（return_extended=False 消除 75 列巨宽表双驻内存）
    cs_cols = [
        "trade_date",
        "ts_code",
        "bar_state",
        "is_research_universe",
        "is_bj",
        "is_st",
        "is_delisting_period",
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
        "bias20_atr",
        "ma20_slope_atr",
        "amount_ratio20",
        "clv",
        "pos60",
        "dist_to_high20",
        "volatility20",
        "exclusion_reason",
    ]
    for opt_lim in ("up_limit", "down_limit"):
        if opt_lim in df.columns:
            cs_cols.append(opt_lim)
    if not return_extended:
        cs_raw = df.with_columns(_build_exclusion_reason_expr()).select(cs_cols)
        del df
        cross_section_df = sanitize_df(
            cs_raw, "daily_cross_section", check_unique_keys=check_unique_keys
        )
        return cross_section_df, cross_section_df

    extended_df = df.with_columns(_build_exclusion_reason_expr())
    cs_raw = extended_df.select(cs_cols)
    cross_section_df = sanitize_df(
        cs_raw, "daily_cross_section", check_unique_keys=check_unique_keys
    )
    return cross_section_df, extended_df


__all__ = [
    "A_SHARE_CODE_REGEX",
    "build_daily_cross_section",
    "compute_relative_market_returns",
    "compute_symbol_longitudinal_cs_cols",
]
