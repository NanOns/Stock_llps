"""工作项 24：MKT-02 宽度、四轴环境、风格剪刀差、双轨市场温度计（6 维冻结）与日级输入摘要引擎。

严格遵守：
1. 沪深三板口径（物理排除 .BJ）。
2. 双轨温度计 6 维冻结 + 严格等权禁重权：
   - 制度切换前（北向停披前）：thermometer_eod 为 5 维等权、thermometer_full 为 6 维等权；
   - 制度切换后（北向停披起）：thermometer_eod 为 4 维等权、thermometer_full 为 5 维等权；
   - 同一制度期内任一必要维度缺数，总分置 None (UNKNOWN)，绝不对剩余可用维做任意重权平均。
3. 250 日分位统一复用 rolling_percentiles.compute_thermometer_pct250_series（含当日、中秩 0..100）。
4. 成交额先算沪深三板 20 日均额再取 250 日分位；北向仅展示净流入不展示占比；
   两融为 SSE+SZSE 汇总后差分 Δrzye，仅入 thermometer_full。
5. 四轴环境与 2 日滞后显示直接复用 stock_a.domain.market_presentation 纯数学核。
"""

from __future__ import annotations

import math
from datetime import date
from fractions import Fraction
from typing import Any

import numpy as np
import polars as pl

from stock_a.domain.market_presentation import (
    classify_market_breadth,
    classify_market_participation,
    exact_median,
    market_environment_label,
    reduce_market_environment_display_series,
)
from stock_a.pro_v2.compute._common import safe_float as _safe_float
from stock_a.pro_v2.compute.thresholds import (
    THERMOMETER_HEAVY_DROP_PCT,
    THERMOMETER_PRESSURE_ELEVATED,
    THERMOMETER_PRESSURE_HIGH,
    THERMOMETER_TREND_STRONG,
    THERMOMETER_TREND_WEAK,
)
from stock_a.pro_v2.compute.fund_flow_engine import (
    compute_market_margin_delta,
    evaluate_hsgt_series,
    get_hsgt_disclosure_cutoff,
)
from stock_a.pro_v2.compute.rolling_percentiles import (
    compute_thermometer_pct250_series,
)
from stock_a.pro_v2.config import get_style_scissor_index_codes
from stock_a.pro_v2.lake.schemas import create_empty_polars_df


def _resolve_style_index_codes() -> tuple[str, str]:
    """从正式指数目录合同 market-reference-indices.json 读取大盘/小盘风格基准代码（零硬编码代码）。"""
    return get_style_scissor_index_codes()


def _to_nan_array(values: list[float | None]) -> np.ndarray:
    return np.array(
        [np.nan if v is None else float(v) for v in values], dtype=np.float64
    )


def _arr_val(arr: np.ndarray, idx: int) -> float | None:
    v = float(arr[idx])
    return None if (math.isnan(v) or math.isinf(v)) else v


def _classify_trend_axis(hs300_trend: float | None) -> str:
    if hs300_trend is None:
        return "UNKNOWN"
    if hs300_trend >= THERMOMETER_TREND_STRONG:
        return "STRONG"
    if hs300_trend <= THERMOMETER_TREND_WEAK:
        return "WEAK"
    return "NEUTRAL"


def _classify_pressure_axis(pressure_ratio: float | None) -> str:
    if pressure_ratio is None:
        return "UNKNOWN"
    if pressure_ratio >= THERMOMETER_PRESSURE_HIGH:
        return "HIGH"
    if pressure_ratio >= THERMOMETER_PRESSURE_ELEVATED:
        return "ELEVATED"
    return "LOW"


def _compute_index_trend_and_scissor(
    index_daily_df: pl.DataFrame | None,
    open_trade_dates: list[date],
    *,
    large_index_code: str,
    small_index_code: str,
) -> tuple[list[float | None], list[float | None]]:
    """按官方交易日历计算大盘趋势(HS300/MA60 - 1)与风格剪刀差(大盘20日收益 - 小盘20日收益)。

    缺任一指数绝不拿另一条替代；断档则对应窗口置 None。
    """
    n = len(open_trade_dates)
    idx_close: dict[tuple[str, date], float] = {}
    if index_daily_df is not None and not index_daily_df.is_empty():
        for row in index_daily_df.to_dicts():
            code = str(row.get("ts_code") or "")
            td = row.get("trade_date")
            c = _safe_float(row.get("close"))
            if (
                code in (large_index_code, small_index_code)
                and isinstance(td, date)
                and c is not None
                and c > 0
            ):
                idx_close[(code, td)] = c

    hs300_series = [idx_close.get((large_index_code, d)) for d in open_trade_dates]
    csi1000_series = [idx_close.get((small_index_code, d)) for d in open_trade_dates]

    hs300_trend: list[float | None] = [None] * n
    style_scissor: list[float | None] = [None] * n

    for i in range(n):
        # HS300 / MA60 - 1（需连续 60 根有效收盘）
        if i >= 59:
            win60 = hs300_series[i - 59 : i + 1]
            if all(v is not None for v in win60):
                ma60 = sum(float(v) for v in win60) / 60.0  # type: ignore[arg-type]
                if ma60 > 0:
                    hs300_trend[i] = float(hs300_series[i]) / ma60 - 1.0  # type: ignore[arg-type]

        # 风格剪刀差 = HS300_ret20 - CSI1000_ret20（各自 20 个交易日收益差）
        if i >= 20:
            h_cur, h_prev = hs300_series[i], hs300_series[i - 20]
            c_cur, c_prev = csi1000_series[i], csi1000_series[i - 20]
            if (
                h_cur is not None
                and h_prev is not None
                and c_cur is not None
                and c_prev is not None
                and h_prev > 0
                and c_prev > 0
            ):
                ret_h = h_cur / h_prev - 1.0
                ret_c = c_cur / c_prev - 1.0
                style_scissor[i] = ret_h - ret_c

    return hs300_trend, style_scissor


def _compute_daily_market_aggregates(
    *,
    daily_cross_section_df: pl.DataFrame | None,
    limit_events_df: pl.DataFrame | None,
    price_features_df: pl.DataFrame | None,
    open_trade_dates: list[date],
) -> dict[date, dict[str, Any]]:
    """聚合每日沪深三板市场级原始指标：成交额、涨跌家数、封板率、连板高度、MKT-02 共同池与参与/压力轴。"""
    # P0-11 & P1-05：纯 Polars 列式聚合每日沪深三板指标（彻底消除 825 万行 Python 宽字典 OOM）
    day_basic_agg: dict[date, dict[str, Any]] = {}
    mkt02_delta3_by_day: dict[date, float | None] = {}
    amr_med_by_day: dict[date, Fraction | None] = {}
    eligible_pairs_df: pl.DataFrame | None = None

    if daily_cross_section_df is not None and not daily_cross_section_df.is_empty():
        has_ru_col = "is_research_universe" in daily_cross_section_df.columns
        has_delist_col = "is_delisting_period" in daily_cross_section_df.columns
        sel_cols = [
            c
            for c in (
                "trade_date",
                "ts_code",
                "is_bj",
                "bar_state",
                "pct_chg",
                "raw_amount",
                "is_research_universe",
                "is_delisting_period",
            )
            if c in daily_cross_section_df.columns
        ]
        cs_f = daily_cross_section_df.select(sel_cols).with_columns(
            pl.col("ts_code").cast(pl.String)
        )
        if has_ru_col:
            cs_f = cs_f.filter(pl.col("is_research_universe") == True)  # noqa: E712
        else:
            cs_f = cs_f.filter(
                ~pl.col("ts_code").str.ends_with(".BJ")
                & (
                    (pl.col("is_bj") == False)  # noqa: E712
                    if "is_bj" in cs_f.columns
                    else pl.lit(True)
                )
            )
            if has_delist_col:
                cs_f = cs_f.filter(
                    pl.col("is_delisting_period").is_null()
                    | (pl.col("is_delisting_period") == False)  # noqa: E712
                )
        if "bar_state" in cs_f.columns:
            cs_f = cs_f.filter(
                pl.col("bar_state").is_null()
                | (pl.col("bar_state").cast(pl.String) == "")
                | (pl.col("bar_state").cast(pl.String) == "ACTUAL")
            )

        eligible_pairs_df = cs_f.select(["trade_date", "ts_code"]).unique()

        # 1) 单次 Polars group_by 聚合每日上涨/下跌/重挫家数与三板成交额
        agg_df = cs_f.group_by("trade_date").agg(
            [
                pl.len().alias("active_count"),
                (pl.col("pct_chg").is_not_null() & (pl.col("pct_chg") > 0))
                .sum()
                .alias("up_cnt"),
                (pl.col("pct_chg").is_not_null() & (pl.col("pct_chg") < 0))
                .sum()
                .alias("down_cnt"),
                pl.col("pct_chg").is_not_null().sum().alias("pct_valid_cnt"),
                (
                    pl.col("pct_chg").is_not_null()
                    & (pl.col("pct_chg") <= THERMOMETER_HEAVY_DROP_PCT)
                )
                .sum()
                .alias("heavy_drop_cnt"),
                pl.when(
                    pl.col("raw_amount").is_not_null() & (pl.col("raw_amount") >= 0)
                )
                .then(pl.col("raw_amount"))
                .otherwise(None)
                .sum()
                .alias("amt_sum"),
                (pl.col("raw_amount").is_not_null() & (pl.col("raw_amount") >= 0))
                .sum()
                .alias("amt_valid_cnt"),
            ]
        )
        for rec in agg_df.iter_rows(named=True):
            td = rec["trade_date"]
            if isinstance(td, date):
                day_basic_agg[td] = rec

        # 2) MKT-02 共同池正收益 3 日状态差：使用 Polars 映射官方日序号 t vs t-3 直接内连接聚合，零大字典
        if len(open_trade_dates) >= 4:
            cal_map_df = pl.DataFrame(
                {
                    "trade_date": open_trade_dates,
                    "sess_idx": list(range(len(open_trade_dates))),
                }
            )
            cs_pos = (
                cs_f.select(["trade_date", "ts_code", "pct_chg"])
                .filter(pl.col("pct_chg").is_not_null())
                .join(cal_map_df, on="trade_date", how="inner")
                .with_columns(
                    (pl.col("pct_chg") > 0.0).cast(pl.Int8).alias("is_pos"),
                    (pl.col("sess_idx") - 3).alias("prev3_idx"),
                )
            )
            prev_view = cs_pos.select(
                [
                    pl.col("ts_code"),
                    pl.col("sess_idx").alias("prev3_idx"),
                    pl.col("is_pos").alias("prev_pos"),
                ]
            )
            m2_df = (
                cs_pos.join(prev_view, on=["ts_code", "prev3_idx"], how="inner")
                .group_by("trade_date")
                .agg(
                    [
                        pl.len().alias("common_n"),
                        (pl.col("is_pos") - pl.col("prev_pos")).sum().alias("pos_diff"),
                    ]
                )
            )
            for rec in m2_df.iter_rows(named=True):
                td = rec["trade_date"]
                cn = int(rec["common_n"] or 0)
                if isinstance(td, date) and cn > 0:
                    mkt02_delta3_by_day[td] = float(rec["pos_diff"]) / cn

    # 3) 成交参与中位数（d0_amr20）：纯 Polars 过滤 + group_by median，彻底消除 825 万个 Fraction 对象
    if (
        price_features_df is not None
        and not price_features_df.is_empty()
        and "d0_amr20" in price_features_df.columns
    ):
        pf_sel = [
            c
            for c in ("trade_date", "ts_code", "bar_state", "d0_amr20")
            if c in price_features_df.columns
        ]
        pf_f = price_features_df.select(pf_sel).with_columns(
            pl.col("ts_code").cast(pl.String)
        )
        pf_f = pf_f.filter(
            ~pl.col("ts_code").str.ends_with(".BJ")
            & pl.col("d0_amr20").is_not_null()
            & (pl.col("d0_amr20") >= 0)
        )
        if "bar_state" in pf_f.columns:
            pf_f = pf_f.filter(
                pl.col("bar_state").is_null()
                | (pl.col("bar_state").cast(pl.String) == "")
                | (pl.col("bar_state").cast(pl.String) == "ACTUAL")
            )
        if eligible_pairs_df is not None:
            pf_f = pf_f.join(
                eligible_pairs_df, on=["trade_date", "ts_code"], how="semi"
            )
        amr_df = pf_f.group_by("trade_date").agg(
            pl.col("d0_amr20").median().alias("med_amr")
        )
        for rec in amr_df.iter_rows(named=True):
            td = rec["trade_date"]
            mv = _safe_float(rec["med_amr"])
            if isinstance(td, date) and mv is not None:
                amr_med_by_day[td] = Fraction(str(round(mv, 8)))

    # 聚合涨跌停与封板率/连板高度（排除 .BJ，仅可限价触板为分母）
    limit_by_day: dict[date, dict[str, Any]] = {}
    if limit_events_df is not None and not limit_events_df.is_empty():
        for row in limit_events_df.to_dicts():
            td = row.get("trade_date")
            code = str(row.get("ts_code") or "")
            if not isinstance(td, date) or not code or code.endswith(".BJ"):
                continue
            regime = str(row.get("limit_regime_status") or "")
            st = limit_by_day.setdefault(
                td,
                {
                    "limit_up_count": 0,
                    "broken_up_count": 0,
                    "limit_down_count": 0,
                    "max_streak": 0,
                    "max_streak_is_lower_bound": False,
                    "valid_regime_count": 0,
                },
            )
            if regime == "ASSESSABLE":
                st["valid_regime_count"] += 1
                is_up = bool(row.get("is_limit_up"))
                is_brk = bool(row.get("is_broken_limit_up"))
                is_dn = bool(row.get("is_limit_down"))
                if is_up:
                    st["limit_up_count"] += 1
                    sd = int(row.get("streak_days") or 1)
                    is_lb = str(row.get("streak_status") or "") == "LOWER_BOUND"
                    if sd > st["max_streak"]:
                        st["max_streak"] = sd
                        st["max_streak_is_lower_bound"] = is_lb
                    elif sd == st["max_streak"] and is_lb:
                        st["max_streak_is_lower_bound"] = True
                if is_brk:
                    st["broken_up_count"] += 1
                if is_dn:
                    st["limit_down_count"] += 1

    # 按官方交易日组装聚合结果
    result: dict[date, dict[str, Any]] = {}
    for td in open_trade_dates:
        rec = day_basic_agg.get(td)
        active_count = int(rec["active_count"]) if rec is not None else 0
        up_cnt = int(rec["up_cnt"]) if rec is not None else 0
        down_cnt = int(rec["down_cnt"]) if rec is not None else 0
        pct_valid_cnt = int(rec["pct_valid_cnt"]) if rec is not None else 0
        flat_cnt = max(0, pct_valid_cnt - up_cnt - down_cnt)
        heavy_drop_cnt = int(rec["heavy_drop_cnt"]) if rec is not None else 0
        amt_valid_cnt = int(rec["amt_valid_cnt"]) if rec is not None else 0
        amt_sum = (
            float(rec["amt_sum"])
            if (rec is not None and rec["amt_sum"] is not None)
            else 0.0
        )

        adv_ratio = (up_cnt / (up_cnt + down_cnt)) if (up_cnt + down_cnt) > 0 else None
        total_amount = amt_sum if amt_valid_cnt > 0 else None
        mkt02_delta3 = mkt02_delta3_by_day.get(td)
        part_med = amr_med_by_day.get(td)

        # 封板率与最高连板
        lim = limit_by_day.get(td)
        if lim is not None and lim["valid_regime_count"] > 0:
            touched = lim["limit_up_count"] + lim["broken_up_count"]
            seal_rate = (lim["limit_up_count"] / touched) if touched > 0 else None
            max_streak = float(lim["max_streak"])
            max_streak_lb = bool(lim["max_streak_is_lower_bound"])
            limit_down_cnt = lim["limit_down_count"]
        else:
            seal_rate = None
            max_streak = None
            max_streak_lb = False
            limit_down_cnt = 0

        # 压力轴：跌停或单日大跌 (>=7%) 占比；若涨跌幅与涨跌停数据均缺失则诚实置 None（UNKNOWN）
        has_limit_valid = lim is not None and lim["valid_regime_count"] > 0
        if active_count <= 0 or (pct_valid_cnt == 0 and not has_limit_valid):
            pressure_ratio: float | None = None
        else:
            candidates: list[float] = []
            if has_limit_valid:
                candidates.append(limit_down_cnt / active_count)
            if pct_valid_cnt > 0:
                candidates.append(heavy_drop_cnt / pct_valid_cnt)
            pressure_ratio = max(candidates) if candidates else None

        result[td] = {
            "active_count": active_count,
            "up_count": up_cnt,
            "down_count": down_cnt,
            "flat_count": flat_cnt,
            "advance_ratio": adv_ratio,
            "total_amount_yuan": total_amount,
            "seal_rate": seal_rate,
            "max_streak": max_streak,
            "max_streak_is_lower_bound": max_streak_lb,
            "mkt02_breadth_delta3": mkt02_delta3,
            "participation_median": part_med,
            "pressure_ratio": pressure_ratio,
        }
    return result


def compute_market_thermometer_series(
    *,
    open_trade_dates: list[date],
    index_daily_df: pl.DataFrame | None,
    daily_cross_section_df: pl.DataFrame | None,
    limit_events_df: pl.DataFrame | None,
    price_features_df: pl.DataFrame | None = None,
    hsgt_df: pl.DataFrame | None = None,
    margin_df: pl.DataFrame | None = None,
    hk_closed_dates: set[date] | None = None,
    hsgt_cutoff: date | None = None,
    large_index_code: str | None = None,
    small_index_code: str | None = None,
    window: int = 250,
    min_periods: int = 20,
) -> pl.DataFrame:
    """计算全量双轨市场温度计、6 维原值/分位、四轴环境与昨日变化原因摘要。"""
    ordered_dates = sorted(open_trade_dates)
    n = len(ordered_dates)
    if n == 0:
        return create_empty_polars_df("market_thermometer")

    cutoff = hsgt_cutoff or get_hsgt_disclosure_cutoff()
    if large_index_code and small_index_code:
        lg_code, sm_code = large_index_code, small_index_code
    else:
        default_lg, default_sm = _resolve_style_index_codes()
        lg_code = large_index_code or default_lg
        sm_code = small_index_code or default_sm

    hs300_trend, style_scissor = _compute_index_trend_and_scissor(
        index_daily_df,
        ordered_dates,
        large_index_code=lg_code,
        small_index_code=sm_code,
    )
    mkt_agg = _compute_daily_market_aggregates(
        daily_cross_section_df=daily_cross_section_df,
        limit_events_df=limit_events_df,
        price_features_df=price_features_df,
        open_trade_dates=ordered_dates,
    )
    hsgt_list = evaluate_hsgt_series(
        hsgt_df,
        open_trade_dates=ordered_dates,
        hk_closed_dates=hk_closed_dates,
        hsgt_cutoff=cutoff,
    )
    margin_list = compute_market_margin_delta(margin_df, open_trade_dates=ordered_dates)

    # 先算三板 20 日均额，再取 250 日分位（用户拍板口径）
    daily_amts = [mkt_agg[d]["total_amount_yuan"] for d in ordered_dates]
    amt_ma20: list[float | None] = [None] * n
    for i in range(n):
        if i >= 19:
            win20 = daily_amts[i - 19 : i + 1]
            if all(v is not None for v in win20):
                amt_ma20[i] = sum(float(v) for v in win20) / 20.0  # type: ignore[arg-type]

    adv_raw = [mkt_agg[d]["advance_ratio"] for d in ordered_dates]
    seal_raw = [mkt_agg[d]["seal_rate"] for d in ordered_dates]
    streak_raw = [mkt_agg[d]["max_streak"] for d in ordered_dates]
    hsgt_raw = [h["north_money_m"] for h in hsgt_list]
    margin_raw = [m["delta_rzye"] for m in margin_list]

    # 统一使用 rolling_percentiles.compute_thermometer_pct250_series（含当日中秩 0..100）
    pct_trend = compute_thermometer_pct250_series(
        _to_nan_array(hs300_trend), window=window, min_samples=min_periods
    )
    pct_scissor = compute_thermometer_pct250_series(
        _to_nan_array(style_scissor), window=window, min_samples=min_periods
    )
    pct_amt = compute_thermometer_pct250_series(
        _to_nan_array(amt_ma20), window=window, min_samples=min_periods
    )
    pct_adv = compute_thermometer_pct250_series(
        _to_nan_array(adv_raw), window=window, min_samples=min_periods
    )
    pct_seal = compute_thermometer_pct250_series(
        _to_nan_array(seal_raw), window=window, min_samples=min_periods
    )
    pct_streak = compute_thermometer_pct250_series(
        _to_nan_array(streak_raw), window=window, min_samples=min_periods
    )
    pct_hsgt = compute_thermometer_pct250_series(
        _to_nan_array(hsgt_raw), window=window, min_samples=min_periods
    )
    pct_margin = compute_thermometer_pct250_series(
        _to_nan_array(margin_raw), window=window, min_samples=min_periods
    )

    # 先算四轴 raw 标签，再统一经 reduce_market_environment_display_series 跑 2 日滞后显示序列
    env_observations: list[dict[str, Any]] = []
    axes_records: list[dict[str, str]] = []
    for i, td in enumerate(ordered_dates):
        ag = mkt_agg[td]
        t_axis = _classify_trend_axis(hs300_trend[i])
        b_val = ag["mkt02_breadth_delta3"]
        b_axis = classify_market_breadth(
            Fraction(str(round(b_val, 8))) if b_val is not None else None
        )
        p_axis = classify_market_participation(ag["participation_median"])
        pr_axis = _classify_pressure_axis(ag["pressure_ratio"])
        raw_env = market_environment_label(t_axis, b_axis, p_axis, pr_axis)
        axes_records.append(
            {
                "trend_axis": t_axis,
                "breadth_axis": b_axis,
                "participation_axis": p_axis,
                "pressure_axis": pr_axis,
                "raw_env_label": raw_env["label"] or "UNKNOWN",
            }
        )
        env_observations.append(
            {
                "session": td,
                "raw_status": raw_env["status"],
                "raw_label": raw_env["label"],
                "rule_version": "MARKET_PRESENTATION_R1",
            }
        )

    display_series = reduce_market_environment_display_series(
        env_observations, official_sessions=ordered_dates
    )

    out_rows: list[dict[str, Any]] = []
    prev_row: dict[str, Any] | None = None
    for i, td in enumerate(ordered_dates):
        ag = mkt_agg[td]
        hsgt_info = hsgt_list[i]
        is_post = td >= cutoff
        regime_period = "POST_HSGT_CUTOFF" if is_post else "PRE_HSGT_CUTOFF"

        p_tr = _arr_val(pct_trend, i)
        p_sc = _arr_val(pct_scissor, i)
        dim_trend_scissor = (
            0.5 * (p_tr + p_sc) if (p_tr is not None and p_sc is not None) else None
        )
        dim_amount = _arr_val(pct_amt, i)
        dim_advance = _arr_val(pct_adv, i)
        p_se = _arr_val(pct_seal, i)
        p_st = _arr_val(pct_streak, i)
        dim_limit = (
            0.5 * (p_se + p_st) if (p_se is not None and p_st is not None) else None
        )
        dim_hsgt = None if is_post else _arr_val(pct_hsgt, i)
        dim_margin = _arr_val(pct_margin, i)

        # 严格等权平均：同制度期内任一必要维缺失 -> 总分置 None（绝不任意重权）
        if is_post:
            eod_dims = [dim_trend_scissor, dim_amount, dim_advance, dim_limit]
            full_dims = eod_dims + [dim_margin]
        else:
            eod_dims = [dim_trend_scissor, dim_amount, dim_advance, dim_limit, dim_hsgt]
            full_dims = eod_dims + [dim_margin]

        eod_expected = len(eod_dims)
        eod_present = sum(1 for v in eod_dims if v is not None)
        full_expected = len(full_dims)
        full_present = sum(1 for v in full_dims if v is not None)

        thermometer_eod = (
            sum(float(v) for v in eod_dims) / eod_expected  # type: ignore[arg-type]
            if eod_present == eod_expected
            else None
        )
        thermometer_full = (
            sum(float(v) for v in full_dims) / full_expected  # type: ignore[arg-type]
            if full_present == full_expected
            else None
        )

        ax = axes_records[i]
        disp = display_series[i]
        displayed_env = disp.get("displayed_label") or "UNKNOWN"
        disp_status = str(disp.get("display_status") or "UNKNOWN")

        # P1-04：按 250 日窗口内实际非空样本数（以关键序列 adv_raw 与 amt_ma20 实有非空数较小值为准）判定，
        # 绝不用日期下标 min(i + 1, window) 冒充有效样本数，且 amt_ma20 全空时严禁回退成 FULL_WINDOW！
        win_start_i = max(0, i - window + 1)
        adv_valid_n = sum(1 for v in adv_raw[win_start_i : i + 1] if v is not None)
        amt_valid_n = sum(1 for v in amt_ma20[win_start_i : i + 1] if v is not None)
        sample_n = min(adv_valid_n, amt_valid_n)
        warmup_st = (
            "FULL_WINDOW"
            if sample_n >= window
            else ("PARTIAL_WARMUP" if sample_n >= min_periods else "NOT_READY")
        )
        cur_row: dict[str, Any] = {
            "trade_date": td,
            "regime_period": regime_period,
            "thermometer_eod": thermometer_eod,
            "thermometer_full": thermometer_full,
            "eod_dim_coverage": f"{eod_present}/{eod_expected}",
            "full_dim_coverage": f"{full_present}/{full_expected}",
            "mkt02_breadth_delta3": ag["mkt02_breadth_delta3"],
            "market_env_label": displayed_env,
            "raw_env_label": ax["raw_env_label"],
            "env_display_status": disp_status,
            "trend_axis": ax["trend_axis"],
            "breadth_axis": ax["breadth_axis"],
            "participation_axis": ax["participation_axis"],
            "pressure_axis": ax["pressure_axis"],
            "hsgt_channel_closed": bool(hsgt_info["hsgt_channel_closed"]),
            "hsgt_status": hsgt_info["status"],
            "eod_ready": thermometer_eod is not None,
            "full_ready": thermometer_full is not None,
            "pct_sample_count": sample_n,
            "warmup_status": warmup_st,
            # 6 项原值与子项原值
            "raw_hs300_trend": hs300_trend[i],
            "raw_style_scissor": style_scissor[i],
            "raw_amount_ma20_yuan": amt_ma20[i],
            "raw_advance_ratio": adv_raw[i],
            "raw_seal_rate": seal_raw[i],
            "raw_max_streak": streak_raw[i],
            "max_streak_is_lower_bound": bool(ag["max_streak_is_lower_bound"]),
            "raw_hsgt_net_m": hsgt_raw[i],
            "raw_margin_delta_rzye": margin_raw[i],
            # 6 项 250 日分位
            "pct_trend_scissor": dim_trend_scissor,
            "pct_amount_ma20": dim_amount,
            "pct_advance_ratio": dim_advance,
            "pct_limit_heat": dim_limit,
            "pct_hsgt_net": dim_hsgt,
            "pct_margin_delta": dim_margin,
            "change_summary": _build_change_summary(
                prev_row,
                thermometer_eod=thermometer_eod,
                thermometer_full=thermometer_full,
                displayed_env=displayed_env,
                dims={
                    "趋势与剪刀差": dim_trend_scissor,
                    "三板20日均额": dim_amount,
                    "涨跌家数比": dim_advance,
                    "封板与高度": dim_limit,
                    "北向净流入": dim_hsgt,
                    "两融变动": dim_margin,
                },
            ),
        }
        out_rows.append(cur_row)
        prev_row = cur_row

    return pl.DataFrame(out_rows, infer_schema_length=None)


def _build_change_summary(
    prev_row: dict[str, Any] | None,
    *,
    thermometer_eod: float | None,
    thermometer_full: float | None,
    displayed_env: str,
    dims: dict[str, float | None],
) -> str:
    """生成相对昨日变化原因摘要（支撑首页解释昨日变化）。"""
    if prev_row is None:
        return f"首日基线：环境 {displayed_env}"

    parts: list[str] = []
    prev_eod = prev_row.get("thermometer_eod")
    if thermometer_eod is not None and prev_eod is not None:
        diff = thermometer_eod - float(prev_eod)
        sign = "+" if diff >= 0 else ""
        parts.append(f"EOD温度计 {sign}{diff:.1f}分")
    elif thermometer_eod is None:
        parts.append("EOD温度计缺维置UNKNOWN")

    prev_full = prev_row.get("thermometer_full")
    if thermometer_full is not None and prev_full is not None:
        diff_f = thermometer_full - float(prev_full)
        sign_f = "+" if diff_f >= 0 else ""
        parts.append(f"FULL {sign_f}{diff_f:.1f}分")

    prev_env = prev_row.get("market_env_label")
    if prev_env and prev_env != displayed_env:
        parts.append(f"环境由{prev_env}切至{displayed_env}")

    dim_col_map = {
        "趋势与剪刀差": "pct_trend_scissor",
        "三板20日均额": "pct_amount_ma20",
        "涨跌家数比": "pct_advance_ratio",
        "封板与高度": "pct_limit_heat",
        "北向净流入": "pct_hsgt_net",
        "两融变动": "pct_margin_delta",
    }
    deltas: list[tuple[float, str]] = []
    for label, cur_v in dims.items():
        p_v = prev_row.get(dim_col_map[label])
        if cur_v is not None and p_v is not None:
            d = cur_v - float(p_v)
            deltas.append((abs(d), f"{label}{'+' if d >= 0 else ''}{d:.1f}"))
    deltas.sort(key=lambda x: x[0], reverse=True)
    if deltas:
        top_str = "、".join(x[1] for x in deltas[:2])
        parts.append(f"主要变动：{top_str}")

    return "；".join(parts) if parts else "较昨日无显著变动"
