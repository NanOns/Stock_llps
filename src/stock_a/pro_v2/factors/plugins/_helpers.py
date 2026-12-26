"""多维原生因子插件共享纯函数原语（零磁盘 I/O，严守官方日历断段与精确中秩）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    FACTOR_MIN_SECTION_SIZE,
    FACTOR_SECTION_HARD_MIN,
)
from stock_a.pro_v2.factors.protocol import (
    PANEL_KEYS,
    FactorContext,
    FactorParameter,
    FactorSpec,
    InputField,
)
from stock_a.pro_v2.factors.registry import canonical_hash
from stock_a.pro_v2.lake.schemas import FACTOR_SECTION_DEGENERATE

PRICE = "price_features_by_sym"
SECTION = "daily_cross_section"
LIMITS = "limit_daily_status"
MONEYFLOW = "symbol_details/moneyflow_margin"
LIBRARY_VERSION = "2.0.0-pro-v2-lib"

MIN_SECTION_PARAM = FactorParameter(
    "min_section_size", FACTOR_MIN_SECTION_SIZE, FACTOR_SECTION_HARD_MIN
)


def clean_finite(
    column: str, *, positive: bool = False, non_negative: bool = False
) -> pl.Expr:
    value = pl.col(column).cast(pl.Float64)
    eligible = value.is_finite()
    if positive:
        eligible &= value > 0
    elif non_negative:
        eligible &= value >= 0
    return pl.when(eligible).then(value)


def actual_windows(frame: pl.DataFrame) -> pl.DataFrame:
    """DATA_MISSING 与未知/非上市区间切断历史；已证实停牌跳过且不切断。"""
    return (
        frame.sort(["ts_code", "trade_date"])
        .with_columns(
            (~pl.col("bar_state").is_in(["ACTUAL", "SUSPENDED"]))
            .cast(pl.UInt32)
            .cum_sum()
            .over("ts_code")
            .alias("_segment")
        )
        .filter(pl.col("bar_state") == "ACTUAL")
    )


def over_segment(expr: pl.Expr) -> pl.Expr:
    return expr.over(["ts_code", "_segment"])


def align_panel(base: pl.DataFrame, computed: pl.DataFrame) -> pl.DataFrame:
    return base.select(PANEL_KEYS).join(
        computed, on=PANEL_KEYS, how="left", validate="1:1"
    )


def weighted_midrank_combine(
    base: pl.DataFrame,
    section: pl.DataFrame,
    components: Sequence[tuple[pl.DataFrame, str, int, float]],
    *,
    min_section_size: int,
) -> pl.DataFrame:
    """在当日研究池 ACTUAL 共同有效交集上执行精确 [0,100] 中秩加权合成。"""
    eligible = (
        base.join(
            section.select(*PANEL_KEYS, "is_research_universe"),
            on=PANEL_KEYS,
            how="left",
            validate="1:1",
        )
        .filter((pl.col("bar_state") == "ACTUAL") & pl.col("is_research_universe"))
        .select(PANEL_KEYS)
    )
    keys: list[str] = []
    weights: list[float] = []
    for idx, (frame, col, direction, weight) in enumerate(components):
        alias = f"_c{idx}"
        vals = frame.select(
            *PANEL_KEYS, (clean_finite(col) * float(direction)).alias(alias)
        )
        eligible = eligible.join(vals, on=PANEL_KEYS, how="left", validate="1:1")
        keys.append(alias)
        weights.append(float(weight))

    total_w = sum(weights)
    if total_w <= 0:
        raise ValueError("合成权重总和必须大于 0")
    norm_w = [w / total_w for w in weights]

    shared = eligible.drop_nulls(keys)
    count = pl.len().over("trade_date")
    rank_exprs = [
        (
            (pl.col(k).rank(method="average").over("trade_date") - 1)
            * 100.0
            / (count - 1)
        )
        * w
        for k, w in zip(keys, norm_w, strict=True)
    ]
    weighted_sum = rank_exprs[0]
    for expr in rank_exprs[1:]:
        weighted_sum = weighted_sum + expr

    scores = shared.select(
        *PANEL_KEYS,
        pl.when(count >= min_section_size).then(weighted_sum).alias("factor_value"),
    )
    shared_counts = shared.group_by("trade_date").len().rename({"len": "_shared_count"})
    result = (
        eligible.select(PANEL_KEYS)
        .join(shared_counts, on="trade_date", how="left")
        .join(scores, on=PANEL_KEYS, how="left", validate="1:1")
        .select(
            *PANEL_KEYS,
            "factor_value",
            pl.when(pl.col("_shared_count").fill_null(0) < min_section_size)
            .then(pl.lit(FACTOR_SECTION_DEGENERATE))
            .when(pl.col("factor_value").is_null())
            .then(pl.lit("MISSING_ATOMIC_COMPONENT"))
            .alias("incomplete_reason"),
        )
    )
    return align_panel(base, result)


@dataclass(frozen=True)
class BuiltinFactor:
    spec: FactorSpec
    compute: Callable[[FactorContext, Mapping[str, int]], pl.DataFrame]


def make_builtin_plugin(
    factor_id: str,
    name_cn: str,
    *,
    group_cn: str,
    description_cn: str,
    formula_display: str,
    compute: Callable[[FactorContext, Mapping[str, int]], pl.DataFrame],
    price: tuple[str, ...] = (),
    section: tuple[str, ...] = (),
    limits: tuple[str, ...] = (),
    window: str = "TECH_ACTUAL_R1",
    sessions: int = 0,
    actual_window: int | None = None,
    direction: int = 1,
    dependencies: tuple[str, ...] = (),
    pit_price_mode: str | None = None,
    needs_min_section: bool = False,
    prior_session: bool = False,
) -> BuiltinFactor:
    price_cols = tuple(dict.fromkeys(("bar_state", *price)))
    fields = (
        tuple(InputField(PRICE, col) for col in price_cols)
        + tuple(InputField(SECTION, col) for col in dict.fromkeys(section))
        + tuple(InputField(LIMITS, col) for col in dict.fromkeys(limits))
    )
    actual_win = (
        actual_window
        if actual_window is not None
        else (0 if dependencies or window == "CROSS_SECTION" else sessions)
    )
    formula_hash = canonical_hash(
        [
            factor_id,
            LIBRARY_VERSION,
            formula_display,
            window,
            sessions,
            actual_win,
            direction,
            pit_price_mode,
            [(f.table, f.column) for f in fields],
            dependencies,
        ]
    )
    return BuiltinFactor(
        spec=FactorSpec(
            factor_id=factor_id,
            name_cn=name_cn,
            version=LIBRARY_VERSION,
            formula_hash=formula_hash,
            category="BUILTIN_LIBRARY",
            default_stage="DRAFT",
            direction=direction,
            window_type=window,
            warmup_sessions=sessions,
            required_fields=fields,
            depends_on=dependencies,
            pit_price_mode=pit_price_mode,
            params_schema=(MIN_SECTION_PARAM,) if needs_min_section else (),
            actual_window_sessions=actual_win,
            prior_session=prior_session,
            group_cn=group_cn,
            description_cn=description_cn,
            formula_display=formula_display,
        ),
        compute=compute,
    )
