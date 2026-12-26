"""主力资金流、两融情绪、筹码催化与申万行业景气原生因子包（6 项）。"""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

from stock_a.pro_v2.factors.plugins._helpers import (
    MIN_SECTION_PARAM,
    PRICE,
    SECTION,
    clean_finite,
    make_builtin_plugin,
    weighted_midrank_combine,
)
from stock_a.pro_v2.factors.protocol import PANEL_KEYS, FactorContext


def _flow_net_5d(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("flow_5d_ratio"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _flow_net_20d(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("flow_20d_ratio"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _flow_margin_net_buy(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    val = pl.when(
        (pl.col("bar_state") == "ACTUAL") & (pl.col("is_margin_eligible").eq(True))
    ).then(clean_finite("margin_net_buy_ratio"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _sector_sw_l2_rs20(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("sw_l2_rs20_pct"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _sector_sw_l2_rrg_power(
    ctx: FactorContext, params: Mapping[str, int]
) -> pl.DataFrame:
    return weighted_midrank_combine(
        ctx.inputs[PRICE],
        ctx.inputs[SECTION],
        [
            (ctx.inputs[SECTION], "sw_l2_rs_ratio", 1, 0.6),
            (ctx.inputs[SECTION], "sw_l2_rs_momentum", 1, 0.4),
        ],
        min_section_size=params[MIN_SECTION_PARAM.name],
    )


def _bit_count_3(expr: pl.Expr) -> pl.Expr:
    u = expr.cast(pl.UInt8)
    return (
        ((u & 1) > 0).cast(pl.Float64)
        + ((u & 2) > 0).cast(pl.Float64)
        + ((u & 4) > 0).cast(pl.Float64)
    )


def _chip_positive_resonance(
    ctx: FactorContext, params: Mapping[str, int]
) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    valid_mask = pl.col("positive_valid_mask")
    pos_flags = pl.col("positive_flags")
    valid_cnt = _bit_count_3(valid_mask)
    hit_cnt = _bit_count_3(pos_flags & valid_mask)
    val = pl.when(
        (pl.col("bar_state") == "ACTUAL")
        & valid_mask.is_not_null()
        & pos_flags.is_not_null()
        & (valid_cnt > 0)
    ).then(hit_cnt / valid_cnt)
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


FLOW_SENTIMENT_FACTORS = (
    make_builtin_plugin(
        "flow_net_5d",
        "5 日主力资金净流入占比",
        group_cn="资金筹码",
        description_cn="过去 5 日主力大单资金净流入占成交额比例（W2 晚间波段）。",
        formula_display="flow_5d_ratio",
        compute=_flow_net_5d,
        section=("flow_5d_ratio",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "flow_net_20d",
        "20 日主力持续吸筹占比",
        group_cn="资金筹码",
        description_cn="过去 20 日主力大单累计净流入占成交额比例（W2 晚间波段）。",
        formula_display="flow_20d_ratio",
        compute=_flow_net_20d,
        section=("flow_20d_ratio",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "flow_margin_net_buy",
        "融资净买入占比（两融标的）",
        group_cn="资金筹码",
        description_cn="仅对有效两融标的度量融资净买入占比，非两融标的诚实置空（W3 次晨波段）。",
        formula_display="margin_net_buy_ratio (if is_margin_eligible)",
        compute=_flow_margin_net_buy,
        section=("margin_net_buy_ratio", "is_margin_eligible"),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "sector_sw_l2_rs20",
        "所属申万 L2 行业 20 日强弱",
        group_cn="行业轮动",
        description_cn="个股所属 PIT 申万二级行业 20 日相对强弱分位（纯 W1 17:20 可用）。",
        formula_display="sw_l2_rs20_pct",
        compute=_sector_sw_l2_rs20,
        section=("sw_l2_rs20_pct",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "sector_sw_l2_rrg_power",
        "所属申万 L2 行业 RRG 动量合力",
        group_cn="行业轮动",
        description_cn="申万二级行业 RRG 相对强度（60%）与相对动量（40%）截面复合，顺大势选主线。",
        formula_display="0.6 * midrank(sw_l2_rs_ratio) + 0.4 * midrank(sw_l2_rs_momentum)",
        compute=_sector_sw_l2_rrg_power,
        section=("is_research_universe", "sw_l2_rs_ratio", "sw_l2_rs_momentum"),
        window="CROSS_SECTION",
        sessions=0,
        needs_min_section=True,
    ),
    make_builtin_plugin(
        "chip_positive_resonance",
        "筹码三正向有效命中率",
        group_cn="资金筹码",
        description_cn="股东户数连降、有效回购、机构席位净买三正向在可核验维度上的命中比例（全未知置空）。",
        formula_display="popcount(positive_flags & valid_mask) / popcount(valid_mask)",
        compute=_chip_positive_resonance,
        section=("positive_flags", "positive_valid_mask"),
        window="EVENT_WINDOW",
        sessions=0,
    ),
)
