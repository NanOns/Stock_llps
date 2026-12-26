"""估值红利（纯 W1）与 PIT 财报质量（W4）原生因子包（6 项）。"""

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


def _val_ep_ttm(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    pe = clean_finite("pe_ttm", positive=True)
    val = pl.when((pl.col("bar_state") == "ACTUAL") & pe.is_not_null()).then(1.0 / pe)
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _val_bp_inv_pb(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    pb = clean_finite("pb", positive=True)
    val = pl.when((pl.col("bar_state") == "ACTUAL") & pb.is_not_null()).then(1.0 / pb)
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _val_dv_ttm(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    dv = clean_finite("dv_ttm", non_negative=True)
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(dv)
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _val_pe_pb_pct5y_low(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    pe_p = clean_finite("pe_ttm_pct5y")
    pb_p = clean_finite("pb_pct5y")
    val = pl.when(
        (pl.col("bar_state") == "ACTUAL") & pe_p.is_not_null() & pb_p.is_not_null()
    ).then(-(pe_p + pb_p) / 2.0)
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _qual_fscore_pit(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    joined = ctx.inputs[PRICE].join(
        ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1"
    )
    val = pl.when(pl.col("bar_state") == "ACTUAL").then(clean_finite("f_score"))
    return joined.select(*PANEL_KEYS, val.alias("factor_value"))


def _qual_sue_accrual(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    return weighted_midrank_combine(
        ctx.inputs[PRICE],
        ctx.inputs[SECTION],
        [
            (ctx.inputs[SECTION], "sue", 1, 0.5),
            (ctx.inputs[SECTION], "sloan_accrual", -1, 0.5),
        ],
        min_section_size=params[MIN_SECTION_PARAM.name],
    )


VALUATION_QUALITY_FACTORS = (
    make_builtin_plugin(
        "val_ep_ttm",
        "盈利收益率 EP (1/PE_TTM)",
        group_cn="估值红利",
        description_cn="市盈率倒数（仅保留盈利正 PE 标的，亏损股诚实置空），衡量盈利估值性价比。",
        formula_display="1 / pe_ttm (pe_ttm > 0)",
        compute=_val_ep_ttm,
        section=("pe_ttm",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "val_bp_inv_pb",
        "账面市值比 BP (1/PB)",
        group_cn="估值红利",
        description_cn="市净率倒数（仅保留净资产为正标的），经典价值深度因子。",
        formula_display="1 / pb (pb > 0)",
        compute=_val_bp_inv_pb,
        section=("pb",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "val_dv_ttm",
        "股息率红利因子",
        group_cn="估值红利",
        description_cn="近十二个月滚动股息率，偏好高现金分红回报标的。",
        formula_display="dv_ttm (dv_ttm >= 0)",
        compute=_val_dv_ttm,
        section=("dv_ttm",),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "val_pe_pb_pct5y_low",
        "五年低估值复合分位",
        group_cn="估值红利",
        description_cn="个股 PE_TTM 与 PB 自身五年历史分位均值取负，识别历史低估区间。",
        formula_display="-(pe_ttm_pct5y + pb_pct5y) / 2",
        compute=_val_pe_pb_pct5y_low,
        section=("pe_ttm_pct5y", "pb_pct5y"),
        window="TECH_ACTUAL_R1",
        sessions=0,
    ),
    make_builtin_plugin(
        "qual_fscore_pit",
        "PIT 财务健康度 F-Score",
        group_cn="财报质量",
        description_cn="基于公告日严格 PIT 对齐的 Piotroski 九维财务健康得分（W4 晚间波段）。",
        formula_display="f_score (PIT)",
        compute=_qual_fscore_pit,
        section=("f_score",),
        window="FISCAL_QUARTER",
        sessions=0,
    ),
    make_builtin_plugin(
        "qual_sue_accrual",
        "盈余惊喜 SUE × 低应计质量",
        group_cn="财报质量",
        description_cn="单季业绩超预期 SUE（正向）与 Sloan 应计项（负向）截面等权复合，识别真现金流业绩拐点。",
        formula_display="0.5 * midrank(sue) + 0.5 * midrank(-sloan_accrual)",
        compute=_qual_sue_accrual,
        section=("is_research_universe", "sue", "sloan_accrual"),
        window="CROSS_SECTION",
        sessions=0,
        needs_min_section=True,
    ),
)
