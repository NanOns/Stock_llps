"""实战多维综合预设因子包（4 项，声明式组合上游原子因子）。"""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

from stock_a.pro_v2.factors.plugins._helpers import (
    MIN_SECTION_PARAM,
    PRICE,
    SECTION,
    make_builtin_plugin,
    weighted_midrank_combine,
)
from stock_a.pro_v2.factors.protocol import FactorContext


def _make_equal_composite(deps: tuple[str, ...]):
    def _compute(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
        return weighted_midrank_combine(
            ctx.inputs[PRICE],
            ctx.inputs[SECTION],
            [(ctx.dependencies[key], "factor_value", 1, 1.0) for key in deps],
            min_section_size=params[MIN_SECTION_PARAM.name],
        )

    return _compute


COMPOSITE_PRESET_FACTORS = (
    make_builtin_plugin(
        "preset_w1_trend_quality",
        "盘后趋势 × 低拥挤 × 价值复合",
        group_cn="实战复合",
        description_cn="纯 W1 盘后 17:20 即可运行的均衡攻守复合：兼顾 20 日新高紧贴、均线斜率、低换手与盈利估值。",
        formula_display="equal_midrank(trend_dist_high20, trend_ma20_slope_atr, liq_turnover_ratio_60, val_ep_ttm)",
        compute=_make_equal_composite(
            (
                "trend_dist_high20",
                "trend_ma20_slope_atr",
                "liq_turnover_ratio_60",
                "val_ep_ttm",
            )
        ),
        section=("is_research_universe",),
        window="CROSS_SECTION",
        sessions=0,
        dependencies=(
            "trend_dist_high20",
            "trend_ma20_slope_atr",
            "liq_turnover_ratio_60",
            "val_ep_ttm",
        ),
        needs_min_section=True,
    ),
    make_builtin_plugin(
        "preset_evening_alpha_3d",
        "晚间动量 × 主力资金 × RRG × 财报复合",
        group_cn="实战复合",
        description_cn="晚间 21:10 四维精选实战因子：RPS 加速、5 日主力资金、申万 L2 RRG 景气与 PIT F-Score 共振。",
        formula_display="equal_midrank(mom_rps20_accel, flow_net_5d, sector_sw_l2_rrg_power, qual_fscore_pit)",
        compute=_make_equal_composite(
            (
                "mom_rps20_accel",
                "flow_net_5d",
                "sector_sw_l2_rrg_power",
                "qual_fscore_pit",
            )
        ),
        section=("is_research_universe",),
        window="CROSS_SECTION",
        sessions=0,
        dependencies=(
            "mom_rps20_accel",
            "flow_net_5d",
            "sector_sw_l2_rrg_power",
            "qual_fscore_pit",
        ),
        needs_min_section=True,
    ),
    make_builtin_plugin(
        "preset_value_dividend_lowvol",
        "红利低波价值防守复合",
        group_cn="实战复合",
        description_cn="纯 W1 防守型红利低波组合：高股息率 + 高 EP + 高 BP + 20 日低波动等权中秩合成。",
        formula_display="equal_midrank(val_dv_ttm, val_ep_ttm, val_bp_inv_pb, vol_idiosyncratic_20)",
        compute=_make_equal_composite(
            (
                "val_dv_ttm",
                "val_ep_ttm",
                "val_bp_inv_pb",
                "vol_idiosyncratic_20",
            )
        ),
        section=("is_research_universe",),
        window="CROSS_SECTION",
        sessions=0,
        dependencies=(
            "val_dv_ttm",
            "val_ep_ttm",
            "val_bp_inv_pb",
            "vol_idiosyncratic_20",
        ),
        needs_min_section=True,
    ),
    make_builtin_plugin(
        "preset_smallcap_liquidity_rev",
        "低拥挤反转 × 非流动性弹性复合",
        group_cn="实战复合",
        description_cn="纯 W1 弹性均值回归复合：5 日超跌反转 + Amihud 非流动性 + 成交额均匀度 + 5 日尾盘承接。",
        formula_display="equal_midrank(rev_ret5_neg, core5_lt_amihud_20, core5_ai_amt_uniformity, bar_clv_ma5)",
        compute=_make_equal_composite(
            (
                "rev_ret5_neg",
                "core5_lt_amihud_20",
                "core5_ai_amt_uniformity",
                "bar_clv_ma5",
            )
        ),
        section=("is_research_universe",),
        window="CROSS_SECTION",
        sessions=20,
        dependencies=(
            "rev_ret5_neg",
            "core5_lt_amihud_20",
            "core5_ai_amt_uniformity",
            "bar_clv_ma5",
        ),
        needs_min_section=True,
    ),
)
