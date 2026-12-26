"""量价动量、短期反转、趋势结构、低波动与换手拥挤度原生因子包（8 项，全纯 W1 EOD_1720）。"""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

from stock_a.pro_v2.factors.plugins._helpers import (
    MIN_SECTION_PARAM,
    PRICE,
    SECTION,
    actual_windows,
    align_panel,
    clean_finite,
    make_builtin_plugin,
    over_segment,
    weighted_midrank_combine,
)
from stock_a.pro_v2.factors.protocol import PANEL_KEYS, FactorContext


def _mom_ret20_skip5(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    actual = actual_windows(base)
    c_t5 = over_segment(clean_finite("hfq_close", positive=True).shift(5))
    c_t20 = over_segment(clean_finite("hfq_close", positive=True).shift(20))
    val = pl.when(c_t5.is_not_null() & c_t20.is_not_null()).then(c_t5 / c_t20 - 1.0)
    return align_panel(base, actual.select(*PANEL_KEYS, val.alias("factor_value")))


def _mom_rps20_accel(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    sec = ctx.inputs[SECTION]
    return weighted_midrank_combine(
        base,
        sec,
        [
            (sec, "rps20", 1, 0.6),
            (sec, "rps20_chg3", 1, 0.4),
        ],
        min_section_size=params[MIN_SECTION_PARAM.name],
    )


def _rev_ret5_neg(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(-clean_finite("ret5"))
    return base.select(*PANEL_KEYS, val.alias("factor_value"))


def _trend_dist_high20(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("dist_to_high20"))
    return base.select(*PANEL_KEYS, val.alias("factor_value"))


def _trend_ma20_slope_atr(
    ctx: FactorContext, params: Mapping[str, int]
) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("ma20_slope_atr"))
    return base.select(*PANEL_KEYS, val.alias("factor_value"))


def _vol_idiosyncratic_20(
    ctx: FactorContext, params: Mapping[str, int]
) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(
        -clean_finite("volatility20", positive=True)
    )
    return base.select(*PANEL_KEYS, val.alias("factor_value"))


def _liq_turnover_ratio_60(
    ctx: FactorContext, params: Mapping[str, int]
) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    joined = base.join(ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1")
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(-clean_finite("turnover_pct60"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _bar_clv_ma5(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    actual = actual_windows(base)
    val = over_segment(clean_finite("clv").rolling_mean(5))
    return align_panel(base, actual.select(*PANEL_KEYS, val.alias("factor_value")))


MOMENTUM_PRICE_FACTORS = (
    make_builtin_plugin(
        "mom_ret20_skip5",
        "20 日剥离反转稳健动量",
        group_cn="动量趋势",
        description_cn="取过去 20 日至 5 日前的后复权涨幅，剥离 A 股近 5 日短期过度拥挤反转噪音。",
        formula_display="hfq_close[t-5] / hfq_close[t-20] - 1",
        compute=_mom_ret20_skip5,
        price=("hfq_close",),
        window="TECH_ACTUAL_R1",
        sessions=21,
        pit_price_mode="HFQ",
    ),
    make_builtin_plugin(
        "mom_rps20_accel",
        "20 日 RPS 强度与加速度",
        group_cn="动量趋势",
        description_cn="截面复合 20 日相对强弱 RPS20（60%）与 3 日 RPS 边际加速度（40%），捕捉主升加速段。",
        formula_display="0.6 * midrank(rps20) + 0.4 * midrank(rps20_chg3)",
        compute=_mom_rps20_accel,
        section=("is_research_universe", "rps20", "rps20_chg3"),
        window="CROSS_SECTION",
        sessions=0,
        needs_min_section=True,
    ),
    make_builtin_plugin(
        "rev_ret5_neg",
        "5 日短期超跌反转",
        group_cn="动量趋势",
        description_cn="过去 5 日收益率取负，捕捉 A 股短期错杀与超跌均值回归弹性。",
        formula_display="-ret5",
        compute=_rev_ret5_neg,
        price=("ret5",),
        window="TECH_ACTUAL_R1",
        sessions=0,
        pit_price_mode="HFQ",
    ),
    make_builtin_plugin(
        "trend_dist_high20",
        "20 日新高紧贴度",
        group_cn="动量趋势",
        description_cn="收盘价相对过去 20 日高点的距离，越靠近或突破前高得分越高。",
        formula_display="dist_to_high20",
        compute=_trend_dist_high20,
        price=("dist_to_high20",),
        window="TECH_ACTUAL_R1",
        sessions=0,
        pit_price_mode="HFQ",
    ),
    make_builtin_plugin(
        "trend_ma20_slope_atr",
        "ATR 标准化 20 日均线斜率",
        group_cn="动量趋势",
        description_cn="以 20 日 ATR 归一化的 20 日均线斜率，度量稳健趋势推升效率。",
        formula_display="ma20_slope_atr",
        compute=_trend_ma20_slope_atr,
        price=("ma20_slope_atr",),
        window="TECH_ACTUAL_R1",
        sessions=0,
        pit_price_mode="HFQ",
    ),
    make_builtin_plugin(
        "vol_idiosyncratic_20",
        "20 日低波动稳健因子",
        group_cn="波动流动",
        description_cn="过去 20 日收益率波动率取负，偏好走势平滑、回撤可控的稳健标的。",
        formula_display="-volatility20",
        compute=_vol_idiosyncratic_20,
        price=("volatility20",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "liq_turnover_ratio_60",
        "60 日低换手拥挤度",
        group_cn="波动流动",
        description_cn="当前换手率在近 60 日历史分位取负，规避高位天量换手过热标的。",
        formula_display="-turnover_pct60",
        compute=_liq_turnover_ratio_60,
        section=("turnover_pct60",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "bar_clv_ma5",
        "5 日尾盘承接强度",
        group_cn="波动流动",
        description_cn="连续 5 个有效交易日收盘位置 CLV 均值，刻画资金日内逢低承接意愿。",
        formula_display="mean_5(clv)",
        compute=_bar_clv_ma5,
        price=("clv",),
        window="TECH_ACTUAL_R1",
        sessions=5,
    ),
)
