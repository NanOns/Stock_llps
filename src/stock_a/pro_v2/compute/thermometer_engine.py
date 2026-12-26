"""工作项 24：MKT-02 宽度、ALG-26 四轴环境、风格剪刀差、双轨市场温度计（6 维冻结）与日级输入摘要引擎。

严格遵守：
1. 沪深三板正式研究总体口径（严格过滤 is_research_universe，物理排除 .BJ/退市整理期/非研究股）。
2. 双轨温度计 6 维冻结 + 严格等权禁重权：
   - 制度切换前（北向停披前）：thermometer_eod 为 5 维等权、thermometer_full 为 6 维等权；
   - 制度切换后（北向停披起）：thermometer_eod 为 4 维等权、thermometer_full 为 5 维等权；
   - 同一制度期内任一必要维度缺数，总分置 None (UNKNOWN)，绝不对剩余可用维做任意重权平均。
3. 250 日分位统一复用 rolling_percentiles.compute_thermometer_pct250_series（含当日、中秩 0..100），
   预热状态计入 hs300_trend（60 日均线滞后）与 style_scissor（20 日收益滞后）。
4. 成交额先算沪深三板 20 日均额再取 250 日分位；北向仅展示净流入不展示占比；
   两融为 SSE+SZSE 汇总后差分 Δrzye，仅入 thermometer_full。
5. 四轴环境严格恢复 ALG-26 冻结公式（与现役旧核 100% Parity）：
   - 趋势轴：读取配置合同定义的 PRIMARY_MARKET 主市场基准指数，精确 Fraction 计算 C > MA20 AND MA20 > MA20[t-5]
     （与温度计子维 HS300/MA60 - 1 物理分离）；
   - 压力轴：严格使用正式研究池 跌停数 / 可判定数（ASSESSABLE），覆盖率 assessable / active_non_suspended >= 4/5 (0.8)，
     精确 Fraction 阈值 >= 5/100 (HIGH) / >= 1/100 (ELEVATED) / 其余 LOW；
   - 宽度/参与/2 日滞后显示直接复用 `stock_a.pro_v2.compute._common` 纯数学核；
   - 参与轴正式升级为管道 A（`ACTUAL` 序列）沪深三板研究总体（非退市整理期）`amount_ratio20` 中位数（M 类升级）。
"""

from __future__ import annotations

import math
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._common import (
    classify_market_breadth,
    classify_market_participation,
    market_environment_label,
    reduce_market_environment_display_series,
    safe_float as _safe_float,
)
from stock_a.pro_v2.compute.fund_flow_engine import (
    compute_market_margin_delta,
    evaluate_hsgt_series,
    get_hsgt_disclosure_cutoff,
)
from stock_a.pro_v2.compute.rolling_percentiles import (
    compute_thermometer_pct250_series,
)
from stock_a.pro_v2.compute.thresholds import (
    THERMOMETER_PRESSURE_ELEVATED_DEN,
    THERMOMETER_PRESSURE_ELEVATED_NUM,
    THERMOMETER_PRESSURE_HIGH_DEN,
    THERMOMETER_PRESSURE_HIGH_NUM,
    THERMOMETER_PRESSURE_MIN_COVERAGE_DEN,
    THERMOMETER_PRESSURE_MIN_COVERAGE_NUM,
)
from stock_a.pro_v2.config import (
    get_primary_market_index_code,
    get_style_scissor_index_codes,
)
from stock_a.pro_v2.lake.schemas import (
    STREAK_STATUS_LOWER_BOUND,
    WARMUP_STATUS_FULL_WINDOW,
    WARMUP_STATUS_NOT_READY,
    WARMUP_STATUS_PARTIAL_WARMUP,
    create_empty_polars_df,
)

_PRESSURE_HIGH_FRAC = Fraction(
    THERMOMETER_PRESSURE_HIGH_NUM, THERMOMETER_PRESSURE_HIGH_DEN
)
_PRESSURE_ELEVATED_FRAC = Fraction(
    THERMOMETER_PRESSURE_ELEVATED_NUM, THERMOMETER_PRESSURE_ELEVATED_DEN
)
_PRESSURE_MIN_COVERAGE_FRAC = Fraction(
    THERMOMETER_PRESSURE_MIN_COVERAGE_NUM, THERMOMETER_PRESSURE_MIN_COVERAGE_DEN
)


def _resolve_style_index_codes() -> tuple[str, str]:
    """从正式指数目录合同 market-reference-indices.json 读取大盘/小盘风格基准代码（零硬编码代码）。"""
    return get_style_scissor_index_codes()


def _resolve_primary_index_code() -> str:
    """从正式指数目录合同 market-reference-indices.json 读取 PRIMARY_MARKET 趋势主轴代码（零硬编码代码）。"""
    return get_primary_market_index_code()


def _to_nan_array(values: list[float | None]) -> np.ndarray:
    return np.array(
        [np.nan if v is None else float(v) for v in values], dtype=np.float64
    )


def _arr_val(arr: np.ndarray, idx: int) -> float | None:
    v = float(arr[idx])
    return None if (math.isnan(v) or math.isinf(v)) else v


def _to_pos_fraction(val: float | None) -> Fraction | None:
    if val is None or not math.isfinite(val) or val <= 0.0:
        return None
    return Fraction(Decimal(str(val)))


def _compute_alg26_trend_axis_series(
    index_daily_df: pl.DataFrame | None,
    open_trade_dates: list[date],
    *,
    primary_index_code: str,
) -> list[str]:
    """按 ALG-26 冻结公式与现役旧核 market_indices.py 计算主参考指数趋势轴序列（25 会话精确 Fraction）。

    - C > MA20 且 MA20 > MA20[t-5] -> STRONG
    - C < MA20 且 MA20 < MA20[t-5] -> WEAK
    - 其余已齐 25 会话 -> NEUTRAL
    - 任一收盘点位缺失或历史不足 25 会话 -> UNKNOWN（严禁拿其他指数替代）
    """
    n = len(open_trade_dates)
    if n == 0:
        return []

    close_by_date: dict[date, Fraction] = {}
    if index_daily_df is not None and not index_daily_df.is_empty():
        sub = index_daily_df.filter(
            pl.col("ts_code").cast(pl.String) == primary_index_code
        )
        for row in sub.select(["trade_date", "close"]).iter_rows():
            td, c_raw = row[0], _safe_float(row[1])
            if isinstance(td, date):
                c_frac = _to_pos_fraction(c_raw)
                if c_frac is not None:
                    close_by_date[td] = c_frac

    closes: list[Fraction | None] = [close_by_date.get(d) for d in open_trade_dates]
    ma20: list[Fraction | None] = [None] * n
    for i in range(19, n):
        win20 = closes[i - 19 : i + 1]
        if all(v is not None for v in win20):
            ma20[i] = sum((v for v in win20 if v is not None), Fraction(0)) / Fraction(
                20
            )

    out: list[str] = ["UNKNOWN"] * n
    for i in range(n):
        c_t = closes[i]
        m_t = ma20[i]
        m_t5 = ma20[i - 5] if i >= 5 else None
        if c_t is None or m_t is None or m_t5 is None:
            out[i] = "UNKNOWN"
        elif c_t > m_t and m_t > m_t5:
            out[i] = "STRONG"
        elif c_t < m_t and m_t < m_t5:
            out[i] = "WEAK"
        else:
            out[i] = "NEUTRAL"
    return out


def _classify_alg26_pressure_axis(
    *,
    limit_down_count: int,
    assessable_count: int,
    active_non_suspended_count: int,
) -> str:
    """按 ALG-26 冻结公式与旧核 storage/postgres/price_limits.py 计算压力轴（精确 Fraction + 0.8 覆盖门）。"""
    if active_non_suspended_count <= 0 or assessable_count <= 0:
        return "UNKNOWN"
    coverage = Fraction(assessable_count, active_non_suspended_count)
    if coverage < _PRESSURE_MIN_COVERAGE_FRAC:
        return "UNKNOWN"
    ratio = Fraction(limit_down_count, assessable_count)
    if ratio >= _PRESSURE_HIGH_FRAC:
        return "HIGH"
    if ratio >= _PRESSURE_ELEVATED_FRAC:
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
    daily_limit_states_df: pl.DataFrame | None = None,
    limit_board_coverage_df: pl.DataFrame | None = None,
    price_features_df: pl.DataFrame | None,
    open_trade_dates: list[date],
) -> dict[date, dict[str, Any]]:
    """聚合每日沪深三板正式研究总体市场级原始指标：成交额、涨跌家数、封板率、连板高度、MKT-02 与 ALG-26 参与/压力轴。"""
    day_basic_agg: dict[date, dict[str, Any]] = {}
    day_active_non_susp: dict[date, int] = {}
    mkt02_delta3_by_day: dict[date, float | None] = {}
    mkt02_frac_by_day: dict[date, Fraction] = {}
    amr_med_by_day: dict[date, Fraction | None] = {}
    eligible_pairs_df: pl.DataFrame | None = None
    research_pairs_df: pl.DataFrame | None = None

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
        cs_ru = daily_cross_section_df.select(sel_cols).with_columns(
            pl.col("ts_code").cast(pl.String)
        )
        if has_ru_col:
            cs_ru = cs_ru.filter(pl.col("is_research_universe") == True)  # noqa: E712
        else:
            cs_ru = cs_ru.filter(
                ~pl.col("ts_code").str.ends_with(".BJ")
                & (
                    (pl.col("is_bj") == False)  # noqa: E712
                    if "is_bj" in cs_ru.columns
                    else pl.lit(True)
                )
            )
            if has_delist_col:
                cs_ru = cs_ru.filter(
                    pl.col("is_delisting_period").is_null()
                    | (pl.col("is_delisting_period") == False)  # noqa: E712
                )

        # 正式研究总体（全状态，用于过滤 limit_events 与 daily_limit_states；semi join 天然对右表去重，省去 825 万行全表 unique 拷贝）
        research_pairs_df = cs_ru.select(["trade_date", "ts_code"])

        # ALG-26 压力轴覆盖率分母：正式研究池非停牌在市总数（含 ACTUAL + DATA_MISSING + UNKNOWN，仅扣除 SUSPENDED/PRE_LISTING/POST_DELISTING）
        if "bar_state" in cs_ru.columns:
            non_susp_df = cs_ru.filter(
                pl.col("bar_state").is_null()
                | ~pl.col("bar_state")
                .cast(pl.String)
                .is_in(["SUSPENDED", "PRE_LISTING", "POST_DELISTING"])
            )
        else:
            non_susp_df = cs_ru
        for rec in (
            non_susp_df.group_by("trade_date")
            .agg(pl.len().alias("non_susp_n"))
            .iter_rows(named=True)
        ):
            td = rec["trade_date"]
            if isinstance(td, date):
                day_active_non_susp[td] = int(rec["non_susp_n"] or 0)
        del non_susp_df

        # ACTUAL 交易日截面用于涨跌家数、三板成交额与 MKT-02
        if "bar_state" in cs_ru.columns:
            cs_f = cs_ru.filter(
                pl.col("bar_state").is_null()
                | (pl.col("bar_state").cast(pl.String) == "")
                | (pl.col("bar_state").cast(pl.String) == "ACTUAL")
            )
        else:
            cs_f = cs_ru

        eligible_pairs_df = cs_f.select(["trade_date", "ts_code"])

        # 1) 单次 Polars group_by 聚合每日上涨/下跌家数与三板成交额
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
                    pos_diff = int(rec["pos_diff"])
                    mkt02_delta3_by_day[td] = pos_diff / cn
                    mkt02_frac_by_day[td] = Fraction(pos_diff, cn)
            del cs_pos, prev_view, m2_df
        del cs_f, cs_ru

    # 3) 成交参与中位数（V3.2 M 类升级：管道 A `amount_ratio20`，优先 price_features_df，回退 daily_cross_section_df）
    part_src_df: pl.DataFrame | None = None
    if (
        price_features_df is not None
        and not price_features_df.is_empty()
        and "amount_ratio20" in price_features_df.columns
    ):
        part_src_df = price_features_df
    elif (
        daily_cross_section_df is not None
        and not daily_cross_section_df.is_empty()
        and "amount_ratio20" in daily_cross_section_df.columns
    ):
        part_src_df = daily_cross_section_df

    if part_src_df is not None:
        pf_sel = [
            c
            for c in ("trade_date", "ts_code", "bar_state", "amount_ratio20")
            if c in part_src_df.columns
        ]
        pf_f = part_src_df.select(pf_sel).with_columns(
            pl.col("ts_code").cast(pl.String)
        )
        pf_f = pf_f.filter(
            ~pl.col("ts_code").str.ends_with(".BJ")
            & pl.col("amount_ratio20").is_not_null()
            & pl.col("amount_ratio20").is_finite()
            & (pl.col("amount_ratio20") >= 0)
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
            pl.col("amount_ratio20").median().alias("med_amr")
        )
        for rec in amr_df.iter_rows(named=True):
            td = rec["trade_date"]
            mv = _safe_float(rec["med_amr"])
            if isinstance(td, date) and mv is not None:
                # R2-P2-16：保留原始精度转 Fraction，消除 round(mv, 8) 破坏 0.80/0.05 临界等号
                amr_med_by_day[td] = Fraction(Decimal(str(mv)))
        del pf_f, amr_df
    eligible_pairs_df = None

    # 4) 聚合涨跌停与封板率/连板高度（P1-31：严格按当日正式研究总体过滤，纯 Polars 聚合消除 Python 字典开销）
    limit_by_day: dict[date, dict[str, Any]] = {}
    if limit_events_df is not None and not limit_events_df.is_empty():
        le_cols = [
            c
            for c in (
                "trade_date",
                "ts_code",
                "limit_regime_status",
                "is_limit_up",
                "is_broken_limit_up",
                "is_limit_down",
                "streak_days",
                "streak_status",
            )
            if c in limit_events_df.columns
        ]
        le_df = (
            limit_events_df.select(le_cols)
            .with_columns(pl.col("ts_code").cast(pl.String))
            .filter(~pl.col("ts_code").str.ends_with(".BJ"))
        )
        if research_pairs_df is not None:
            le_df = le_df.join(
                research_pairs_df, on=["trade_date", "ts_code"], how="semi"
            )
        if not le_df.is_empty():
            sd_raw = (
                pl.col("streak_days").cast(pl.Int32, strict=False)
                if "streak_days" in le_df.columns
                else pl.lit(1, dtype=pl.Int32)
            )
            sd_norm = (
                pl.when(sd_raw.is_null() | (sd_raw <= 0))
                .then(pl.lit(1, dtype=pl.Int32))
                .otherwise(sd_raw)
            )
            is_assess = (
                pl.col("limit_regime_status").cast(pl.String).fill_null("")
                == "ASSESSABLE"
                if "limit_regime_status" in le_df.columns
                else pl.lit(False)
            )
            is_up = (
                pl.col("is_limit_up").fill_null(False) == True  # noqa: E712
                if "is_limit_up" in le_df.columns
                else pl.lit(False)
            )
            is_brk = (
                pl.col("is_broken_limit_up").fill_null(False) == True  # noqa: E712
                if "is_broken_limit_up" in le_df.columns
                else pl.lit(False)
            )
            is_dn = (
                pl.col("is_limit_down").fill_null(False) == True  # noqa: E712
                if "is_limit_down" in le_df.columns
                else pl.lit(False)
            )
            is_lb = (
                pl.col("streak_status").cast(pl.String).fill_null("")
                == STREAK_STATUS_LOWER_BOUND
                if "streak_status" in le_df.columns
                else pl.lit(False)
            )
            le_pre = le_df.with_columns(
                [
                    is_assess.alias("_assess"),
                    is_up.alias("_up"),
                    is_brk.alias("_brk"),
                    is_dn.alias("_dn"),
                    is_lb.alias("_lb"),
                    pl.when(is_assess & is_up)
                    .then(sd_norm)
                    .otherwise(pl.lit(0, dtype=pl.Int32))
                    .alias("_eff_sd"),
                ]
            ).with_columns(
                pl.col("_eff_sd").max().over("trade_date").alias("_day_max_sd")
            )
            le_agg = le_pre.group_by("trade_date").agg(
                [
                    pl.col("_assess").sum().alias("valid_regime_count"),
                    (pl.col("_assess") & pl.col("_up")).sum().alias("limit_up_count"),
                    (pl.col("_assess") & pl.col("_brk")).sum().alias("broken_up_count"),
                    (pl.col("_assess") & pl.col("_dn")).sum().alias("limit_down_count"),
                    pl.col("_eff_sd").max().alias("max_streak"),
                    (
                        pl.col("_assess")
                        & pl.col("_up")
                        & (pl.col("_day_max_sd") > 0)
                        & (pl.col("_eff_sd") == pl.col("_day_max_sd"))
                        & pl.col("_lb")
                    )
                    .any()
                    .alias("max_streak_is_lower_bound"),
                ]
            )
            for rec in le_agg.iter_rows(named=True):
                td = rec["trade_date"]
                if not isinstance(td, date):
                    continue
                limit_by_day[td] = {
                    "limit_up_count": int(rec["limit_up_count"] or 0),
                    "broken_up_count": int(rec["broken_up_count"] or 0),
                    "limit_down_count": int(rec["limit_down_count"] or 0),
                    "max_streak": int(rec["max_streak"] or 0),
                    "max_streak_is_lower_bound": bool(rec["max_streak_is_lower_bound"]),
                    "valid_regime_count": int(rec["valid_regime_count"] or 0),
                }
            del le_pre, le_agg
        del le_df

    # 5) ALG-26 压力轴权威分母 assessable_count 与 limit_down_count（优先全量 daily_limit_states_df -> limit_board_coverage_df -> limit_events_df）
    pressure_counts_by_day: dict[date, tuple[int, int]] = {}
    if daily_limit_states_df is not None and not daily_limit_states_df.is_empty():
        dls = daily_limit_states_df.with_columns(
            pl.col("ts_code").cast(pl.String)
        ).filter(~pl.col("ts_code").str.ends_with(".BJ"))
        if research_pairs_df is not None:
            dls = dls.join(research_pairs_df, on=["trade_date", "ts_code"], how="semi")
        dls_agg = dls.group_by("trade_date").agg(
            [
                (pl.col("limit_regime_status").cast(pl.String) == "ASSESSABLE")
                .sum()
                .alias("assessable_n"),
                (
                    (pl.col("limit_regime_status").cast(pl.String) == "ASSESSABLE")
                    & (pl.col("is_limit_down") == True)  # noqa: E712
                )
                .sum()
                .alias("limit_down_n"),
            ]
        )
        for rec in dls_agg.iter_rows(named=True):
            td = rec["trade_date"]
            if isinstance(td, date):
                pressure_counts_by_day[td] = (
                    int(rec["limit_down_n"] or 0),
                    int(rec["assessable_n"] or 0),
                )
    elif limit_board_coverage_df is not None and not limit_board_coverage_df.is_empty():
        cov_df = limit_board_coverage_df
        if "board_group" in cov_df.columns:
            cov_df = cov_df.filter(
                pl.col("board_group")
                .cast(pl.String, strict=False)
                .is_in(["MAIN_BOARD", "GEM", "STAR_BOARD"])
            )
        cov_agg = cov_df.group_by("trade_date").agg(
            pl.col("n_total").fill_null(0).sum().alias("assessable_n")
        )
        for rec in cov_agg.iter_rows(named=True):
            td = rec["trade_date"]
            if isinstance(td, date):
                lim_rec = limit_by_day.get(td)
                dn_n = int(lim_rec["limit_down_count"]) if lim_rec is not None else 0
                pressure_counts_by_day[td] = (dn_n, int(rec["assessable_n"] or 0))

    # 按官方交易日组装聚合结果
    result: dict[date, dict[str, Any]] = {}
    for td in open_trade_dates:
        rec = day_basic_agg.get(td)
        active_count = int(rec["active_count"]) if rec is not None else 0
        active_non_susp = day_active_non_susp.get(td, active_count)
        up_cnt = int(rec["up_cnt"]) if rec is not None else 0
        down_cnt = int(rec["down_cnt"]) if rec is not None else 0
        pct_valid_cnt = int(rec["pct_valid_cnt"]) if rec is not None else 0
        flat_cnt = max(0, pct_valid_cnt - up_cnt - down_cnt)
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
        else:
            seal_rate = None
            max_streak = None
            max_streak_lb = False

        # ALG-26 压力轴：跌停数 / 可判定数（ASSESSABLE），覆盖率 assessable / active_non_suspended >= 0.8
        if td in pressure_counts_by_day:
            p_down_cnt, p_assess_cnt = pressure_counts_by_day[td]
        elif lim is not None:
            p_down_cnt = int(lim["limit_down_count"])
            p_assess_cnt = int(lim["valid_regime_count"])
        else:
            p_down_cnt, p_assess_cnt = 0, 0

        pressure_axis = _classify_alg26_pressure_axis(
            limit_down_count=p_down_cnt,
            assessable_count=p_assess_cnt,
            active_non_suspended_count=active_non_susp,
        )

        result[td] = {
            "active_count": active_count,
            "active_non_suspended_count": active_non_susp,
            "up_count": up_cnt,
            "down_count": down_cnt,
            "flat_count": flat_cnt,
            "advance_ratio": adv_ratio,
            "total_amount_yuan": total_amount,
            "seal_rate": seal_rate,
            "max_streak": max_streak,
            "max_streak_is_lower_bound": max_streak_lb,
            "mkt02_breadth_delta3": mkt02_delta3,
            "mkt02_breadth_delta3_frac": mkt02_frac_by_day.get(td),
            "participation_median": part_med,
            "pressure_axis": pressure_axis,
            "assessable_count": p_assess_cnt,
            "limit_down_count": p_down_cnt,
        }
    return result


def compute_market_thermometer_series(
    *,
    open_trade_dates: list[date],
    index_daily_df: pl.DataFrame | None,
    daily_cross_section_df: pl.DataFrame | None,
    limit_events_df: pl.DataFrame | None,
    daily_limit_states_df: pl.DataFrame | None = None,
    limit_board_coverage_df: pl.DataFrame | None = None,
    price_features_df: pl.DataFrame | None = None,
    hsgt_df: pl.DataFrame | None = None,
    margin_df: pl.DataFrame | None = None,
    hk_closed_dates: set[date] | None = None,
    hsgt_cutoff: date | None = None,
    primary_index_code: str | None = None,
    large_index_code: str | None = None,
    small_index_code: str | None = None,
    window: int = 250,
    min_periods: int = 20,
    precomputed_daily_aggregates: dict[date, dict[str, Any]] | None = None,
    parent_thermometer_df: pl.DataFrame | None = None,
    recompute_from_date: date | None = None,
) -> pl.DataFrame:
    """计算全量双轨市场温度计、6 维原值/分位、ALG-26 四轴环境与昨日变化原因摘要。

    性能优化支持（0-ULP 严格等价）：
    - `precomputed_daily_aggregates`：Stage 3 按年流式收集完各年每日聚合后直接传入，免除二次扫 825 万行；
    - `parent_thermometer_df + recompute_from_date`：常规日更复用父快照 1,500 行历史原值与轴标签，
      仅对 `>= recompute_from_date` 及前 19 会话衔接窗计算个股聚合，全 1,500 日分位与滞后状态机仍完整直推。
    """
    ordered_dates = sorted(open_trade_dates)
    n = len(ordered_dates)
    if n == 0:
        return create_empty_polars_df("market_thermometer")

    cutoff = hsgt_cutoff or get_hsgt_disclosure_cutoff()
    prim_code = primary_index_code or _resolve_primary_index_code()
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
    alg26_trend_axes = _compute_alg26_trend_axis_series(
        index_daily_df,
        ordered_dates,
        primary_index_code=prim_code,
    )

    parent_by_date: dict[date, dict[str, Any]] = {}
    if (
        precomputed_daily_aggregates is None
        and parent_thermometer_df is not None
        and not parent_thermometer_df.is_empty()
        and recompute_from_date is not None
    ):
        p_cols = [
            c
            for c in (
                "trade_date",
                "raw_amount_ma20_yuan",
                "raw_advance_ratio",
                "raw_seal_rate",
                "raw_max_streak",
                "max_streak_is_lower_bound",
                "mkt02_breadth_delta3",
                "breadth_axis",
                "participation_axis",
                "pressure_axis",
            )
            if c in parent_thermometer_df.columns
        ]
        for rec in (
            parent_thermometer_df.select(p_cols)
            .filter(pl.col("trade_date").cast(pl.Date) < recompute_from_date)
            .iter_rows(named=True)
        ):
            td_p = rec.get("trade_date")
            if isinstance(td_p, date):
                parent_by_date[td_p] = rec

    use_parent_fast_path = False
    win_start_idx = 0
    if parent_by_date and recompute_from_date is not None:
        rec_idx = next(
            (i for i, d in enumerate(ordered_dates) if d >= recompute_from_date), n
        )
        win_start_idx = max(0, rec_idx - 19)
        early_dates = ordered_dates[:win_start_idx]
        # 域1 P2-05：仅当早于衔接窗的全体历史日均在父快照有记录（或外部未提供个股全量输入可回退）时走快路径
        has_missing_early = any(d not in parent_by_date for d in early_dates)
        if not has_missing_early:
            use_parent_fast_path = True
        elif daily_cross_section_df is None or daily_cross_section_df.is_empty():
            use_parent_fast_path = True

    if precomputed_daily_aggregates is not None:
        mkt_agg: dict[date, dict[str, Any]] = {}
        for td in ordered_dates:
            mkt_agg[td] = precomputed_daily_aggregates.get(
                td,
                {
                    "active_count": 0,
                    "active_non_suspended_count": 0,
                    "up_count": 0,
                    "down_count": 0,
                    "flat_count": 0,
                    "advance_ratio": None,
                    "total_amount_yuan": None,
                    "seal_rate": None,
                    "max_streak": None,
                    "max_streak_is_lower_bound": False,
                    "mkt02_breadth_delta3": None,
                    "mkt02_breadth_delta3_frac": None,
                    "participation_median": None,
                    "pressure_axis": "UNKNOWN",
                    "assessable_count": 0,
                    "limit_down_count": 0,
                },
            )
    elif use_parent_fast_path:
        # 仅计算 recompute_from_date 及其前 19 会话衔接窗的每日个股聚合，其余历史直接复用父快照
        sub_dates = ordered_dates[win_start_idx:]
        sub_agg = _compute_daily_market_aggregates(
            daily_cross_section_df=daily_cross_section_df,
            limit_events_df=limit_events_df,
            daily_limit_states_df=daily_limit_states_df,
            limit_board_coverage_df=limit_board_coverage_df,
            price_features_df=price_features_df,
            open_trade_dates=sub_dates,
        )
        mkt_agg = {}
        for td in ordered_dates:
            if td in parent_by_date:
                pr = parent_by_date[td]
                base_rec = sub_agg.get(td)
                mkt_agg[td] = {
                    "active_count": 0,
                    "active_non_suspended_count": 0,
                    "up_count": 0,
                    "down_count": 0,
                    "flat_count": 0,
                    "advance_ratio": pr.get("raw_advance_ratio"),
                    "total_amount_yuan": (
                        base_rec["total_amount_yuan"] if base_rec is not None else None
                    ),
                    "seal_rate": pr.get("raw_seal_rate"),
                    "max_streak": pr.get("raw_max_streak"),
                    "max_streak_is_lower_bound": bool(
                        pr.get("max_streak_is_lower_bound") or False
                    ),
                    "mkt02_breadth_delta3": pr.get("mkt02_breadth_delta3"),
                    "mkt02_breadth_delta3_frac": None,
                    "participation_median": None,
                    "pressure_axis": str(pr.get("pressure_axis") or "UNKNOWN"),
                    "_parent_amt_ma20": pr.get("raw_amount_ma20_yuan"),
                    "_parent_breadth_axis": str(pr.get("breadth_axis") or "UNKNOWN"),
                    "_parent_participation_axis": str(
                        pr.get("participation_axis") or "UNKNOWN"
                    ),
                    "_from_parent": True,
                }
            else:
                mkt_agg[td] = sub_agg.get(
                    td,
                    {
                        "active_count": 0,
                        "active_non_suspended_count": 0,
                        "up_count": 0,
                        "down_count": 0,
                        "flat_count": 0,
                        "advance_ratio": None,
                        "total_amount_yuan": None,
                        "seal_rate": None,
                        "max_streak": None,
                        "max_streak_is_lower_bound": False,
                        "mkt02_breadth_delta3": None,
                        "mkt02_breadth_delta3_frac": None,
                        "participation_median": None,
                        "pressure_axis": "UNKNOWN",
                        "assessable_count": 0,
                        "limit_down_count": 0,
                    },
                )
    else:
        mkt_agg = _compute_daily_market_aggregates(
            daily_cross_section_df=daily_cross_section_df,
            limit_events_df=limit_events_df,
            daily_limit_states_df=daily_limit_states_df,
            limit_board_coverage_df=limit_board_coverage_df,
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
        ag_i = mkt_agg[ordered_dates[i]]
        if ag_i.get("_from_parent"):
            p_ma = ag_i.get("_parent_amt_ma20")
            amt_ma20[i] = float(p_ma) if p_ma is not None else None
        elif i >= 19:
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

    # 先算 ALG-26 四轴 raw 标签，再统一经 reduce_market_environment_display_series 跑 2 日滞后显示序列
    env_observations: list[dict[str, Any]] = []
    axes_records: list[dict[str, str]] = []
    for i, td in enumerate(ordered_dates):
        ag = mkt_agg[td]
        t_axis = alg26_trend_axes[i]
        if ag.get("_from_parent"):
            b_axis = str(ag.get("_parent_breadth_axis") or "UNKNOWN")
            p_axis = str(ag.get("_parent_participation_axis") or "UNKNOWN")
        else:
            b_frac = ag.get("mkt02_breadth_delta3_frac")
            b_val = ag["mkt02_breadth_delta3"]
            # R2-P2-16：优先使用零误差精确 Fraction(pos_diff, common_n)，消除 round(val, 8) 扭曲边界
            b_axis = classify_market_breadth(
                b_frac
                if b_frac is not None
                else (Fraction(Decimal(str(b_val))) if b_val is not None else None)
            )
            p_axis = classify_market_participation(ag["participation_median"])
        pr_axis = ag["pressure_axis"]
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

        # P1-31：250 日滚动窗内有效样本数计入连续核心序列的最小有效数（含 hs300_trend 60 日均线滞后与 style_scissor 20 日滞后），
        # 绝不忽略 60 日均线滞后而提前虚报 FULL_WINDOW！
        win_start_i = max(0, i - window + 1)
        adv_valid_n = sum(1 for v in adv_raw[win_start_i : i + 1] if v is not None)
        amt_valid_n = sum(1 for v in amt_ma20[win_start_i : i + 1] if v is not None)
        trend_valid_n = sum(
            1 for v in hs300_trend[win_start_i : i + 1] if v is not None
        )
        scissor_valid_n = sum(
            1 for v in style_scissor[win_start_i : i + 1] if v is not None
        )
        sample_n = min(adv_valid_n, amt_valid_n, trend_valid_n, scissor_valid_n)
        warmup_st = (
            WARMUP_STATUS_FULL_WINDOW
            if sample_n >= window
            else (
                WARMUP_STATUS_PARTIAL_WARMUP
                if sample_n >= min_periods
                else WARMUP_STATUS_NOT_READY
            )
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


compute_daily_market_aggregates = _compute_daily_market_aggregates
