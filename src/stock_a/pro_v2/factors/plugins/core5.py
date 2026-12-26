"""CORE_5_PRO_V2 五个原子因子与共同样本复合，向量化纯函数。"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    FACTOR_MIN_SECTION_SIZE,
    FACTOR_SECTION_HARD_MIN,
    FACTOR_STD_EPSILON,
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
AMIHUD_WINDOW = 20
OVERNIGHT_WINDOW = 15
VERSION = "2.0.0-pro-v2"
AMIHUD = "core5_lt_amihud_20"
UNIFORMITY = "core5_ai_amt_uniformity"
LIMIT_COUNT = "core5_sw_limit_up_count_20"
OVERNIGHT = "core5_ai_informed_overnight_snr"
PV_CORR = "core5_sw_pv_corr_20"
COMPOSITE = "core5_composite"
MIN_SECTION = FactorParameter(
    "min_section_size", FACTOR_MIN_SECTION_SIZE, FACTOR_SECTION_HARD_MIN
)


def _clean(column: str, *, positive: bool = False) -> pl.Expr:
    value = pl.col(column)
    eligible = value.is_finite()
    if positive:
        eligible &= value > 0
    return pl.when(eligible).then(value)


def _actual_windows(frame: pl.DataFrame) -> pl.DataFrame:
    # DATA_MISSING 与未知/非上市区间断开历史。已证实停牌跳过且不切断。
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


def _rolling(expr: pl.Expr) -> pl.Expr:
    return expr.over(["ts_code", "_segment"])


def _panel(base: pl.DataFrame, computed: pl.DataFrame) -> pl.DataFrame:
    return base.select(PANEL_KEYS).join(
        computed, on=PANEL_KEYS, how="left", validate="1:1"
    )


def _amihud(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    days = base.with_columns(
        pl.col("bar_state")
        .shift()
        .over("ts_code", order_by="trade_date")
        .alias("_prior")
    )
    shock = pl.when(pl.col("_prior").is_null() | (pl.col("_prior") == "ACTUAL")).then(
        _clean("ret1").abs() / (_clean("raw_amount", positive=True) / 1e8)
    )
    actual = _actual_windows(days).with_columns(shock.alias("_shock"))
    value = _rolling(_clean("_shock").rolling_mean(AMIHUD_WINDOW)).log1p()
    return _panel(base, actual.select(*PANEL_KEYS, value.alias("factor_value")))


def _uniformity(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    actual = _actual_windows(base)
    amount = _clean("raw_amount", positive=True) / 1e8
    amount_sum = _rolling(amount.rolling_sum(20))
    value = pl.when(amount_sum > 0).then(
        -_rolling(amount.pow(2).rolling_sum(20)) / amount_sum.pow(2)
    )
    return _panel(base, actual.select(*PANEL_KEYS, value.alias("factor_value")))


def _limit_count(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    actual = _actual_windows(
        base.join(ctx.inputs[LIMITS], on=PANEL_KEYS, how="left", validate="1:1")
    )
    assessable = (pl.col("limit_regime_status") == "ASSESSABLE") & pl.col(
        "is_limit_up"
    ).is_not_null()
    unlimited = (pl.col("limit_regime_status") == "NO_LIMIT_REGIME").fill_null(False)
    value = _rolling(
        pl.when(assessable).then(pl.col("is_limit_up").cast(pl.Float64)).rolling_sum(20)
    )
    reason = (
        pl.when(_rolling(unlimited.cast(pl.UInt8).rolling_max(20)) == 1)
        .then(pl.lit("NO_LIMIT_REGIME_IN_WINDOW"))
        .when(
            _rolling((~assessable.fill_null(False)).cast(pl.UInt8).rolling_max(20)) == 1
        )
        .then(pl.lit("LIMIT_STATE_UNKNOWN_IN_WINDOW"))
    )
    return _panel(
        base,
        actual.select(
            *PANEL_KEYS, value.alias("factor_value"), reason.alias("incomplete_reason")
        ),
    )


def _overnight(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    days = base.join(ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1")
    prev_actual = (
        pl.col("bar_state").shift().over("ts_code", order_by="trade_date") == "ACTUAL"
    )
    prev_close = (
        _clean("hfq_close", positive=True)
        .shift()
        .over("ts_code", order_by="trade_date")
    )
    valid = (
        prev_actual & (pl.col("bar_state") == "ACTUAL") & pl.col("is_research_universe")
    )
    days = days.with_columns(
        pl.when(valid)
        .then(_clean("hfq_open", positive=True) / prev_close - 1)
        .alias("_ov")
    )
    ov = _clean("_ov")
    days = days.with_columns(
        pl.when(ov.count().over("trade_date") >= params[MIN_SECTION.name])
        .then(ov - ov.median().over("trade_date"))
        .alias("_idio")
    )
    actual = _actual_windows(days)
    idio = _clean("_idio")
    std = _rolling(idio.rolling_std(OVERNIGHT_WINDOW, ddof=1))
    value = pl.when(std > FACTOR_STD_EPSILON).then(
        _rolling(idio.rolling_mean(OVERNIGHT_WINDOW)) / std
    )
    return _panel(base, actual.select(*PANEL_KEYS, value.alias("factor_value")))


def _pv_corr(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    actual = _actual_windows(base).with_columns(_clean("hfq_close"), _clean("raw_vol"))
    close, volume = pl.col("hfq_close"), pl.col("raw_vol")
    variable = (close.rolling_max(20) > close.rolling_min(20)) & (
        volume.rolling_max(20) > volume.rolling_min(20)
    )
    value = (
        pl.when(_rolling(variable))
        .then(-_rolling(pl.rolling_corr(close, volume, window_size=20, min_samples=20)))
        .clip(-1, 1)
    )
    return _panel(base, actual.select(*PANEL_KEYS, value.alias("factor_value")))


COMPONENTS = (
    (AMIHUD, 1),
    (UNIFORMITY, 1),
    (LIMIT_COUNT, -1),
    (OVERNIGHT, 1),
    (PV_CORR, 1),
)


def _composite(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
    base = ctx.inputs[PRICE]
    eligible = (
        base.join(ctx.inputs[SECTION], on=PANEL_KEYS, how="left", validate="1:1")
        .filter((pl.col("bar_state") == "ACTUAL") & pl.col("is_research_universe"))
        .select(PANEL_KEYS)
    )
    for key, direction in COMPONENTS:
        values = ctx.dependencies[key].select(
            *PANEL_KEYS, (_clean("factor_value") * direction).alias(key)
        )
        eligible = eligible.join(values, on=PANEL_KEYS, how="left", validate="1:1")
    keys = [key for key, _ in COMPONENTS]
    shared = eligible.drop_nulls(keys)
    count = pl.len().over("trade_date")
    ranks = [
        (pl.col(key).rank(method="average").over("trade_date") - 1) * 100 / (count - 1)
        for key in keys
    ]
    sufficient = count >= params[MIN_SECTION.name]
    scores = shared.select(
        *PANEL_KEYS,
        pl.when(sufficient).then(pl.mean_horizontal(ranks)).alias("factor_value"),
    )
    shared_counts = shared.group_by("trade_date").len().rename({"len": "_shared_count"})
    result = (
        eligible.select(PANEL_KEYS)
        .join(shared_counts, on="trade_date", how="left")
        .join(
            scores,
            on=PANEL_KEYS,
            how="left",
            validate="1:1",
        )
        .select(
            *PANEL_KEYS,
            "factor_value",
            pl.when(pl.col("_shared_count").fill_null(0) < params[MIN_SECTION.name])
            .then(pl.lit(FACTOR_SECTION_DEGENERATE))
            .when(pl.col("factor_value").is_null())
            .then(pl.lit("MISSING_ATOMIC_COMPONENT"))
            .alias("incomplete_reason"),
        )
    )
    return _panel(base, result)


@dataclass(frozen=True)
class _CoreFactor:
    spec: FactorSpec
    compute: Callable[[FactorContext, Mapping[str, int]], pl.DataFrame]


def _plugin(
    key: str,
    name: str,
    formula: str,
    compute: Callable[[FactorContext, Mapping[str, int]], pl.DataFrame],
    *,
    price: tuple[str, ...] = (),
    limits: tuple[str, ...] = (),
    section: bool = False,
    window: str = "TECH_ACTUAL_R1",
    sessions: int = 20,
    direction: int = 1,
    dependencies: tuple[str, ...] = (),
) -> _CoreFactor:
    fields = tuple(InputField(PRICE, col) for col in ("bar_state", *price)) + tuple(
        InputField(LIMITS, col) for col in limits
    )
    if section:
        fields += (InputField(SECTION, "is_research_universe"),)
    price_mode = "HFQ" if key in (AMIHUD, OVERNIGHT, PV_CORR, COMPOSITE) else None
    formula_hash = canonical_hash(
        [
            key,
            VERSION,
            formula,
            window,
            sessions,
            direction,
            price_mode,
            [(item.table, item.column) for item in fields],
            dependencies,
        ]
    )
    return _CoreFactor(
        FactorSpec(
            factor_id=key,
            name_cn=name,
            version=VERSION,
            formula_hash=formula_hash,
            category="PROPRIETARY",
            default_stage="DRAFT",
            direction=direction,
            window_type=window,
            warmup_sessions=sessions,
            required_fields=fields,
            depends_on=dependencies,
            pit_price_mode=price_mode,
            params_schema=(MIN_SECTION,) if section else (),
            actual_window_sessions=0 if dependencies else sessions,
            prior_session=window == "CROSS_SESSION_R1",
        ),
        compute,
    )


CORE_5_PRO_V2 = (
    _plugin(
        AMIHUD,
        "20 日非流动性冲击",
        "log1p(mean_20(abs(ret1)/(raw_amount/1e8)))",
        _amihud,
        price=("ret1", "raw_amount"),
        window="CROSS_SESSION_R1",
    ),
    _plugin(
        UNIFORMITY,
        "20 日成交额均匀度",
        "-sum_20(amount²)/sum_20(amount)²",
        _uniformity,
        price=("raw_amount",),
    ),
    _plugin(
        LIMIT_COUNT,
        "20 日收盘涨停次数",
        "sum_20(is_limit_up if ASSESSABLE else null)",
        _limit_count,
        limits=("is_limit_up", "limit_regime_status"),
        direction=-1,
    ),
    _plugin(
        OVERNIGHT,
        "15 日去市场隔夜信噪比",
        "mean_15(id_ov)/std_15(id_ov,ddof=1);id_ov=ov-median(ov)",
        _overnight,
        price=("hfq_open", "hfq_close"),
        section=True,
        window="CROSS_SESSION_R1",
        sessions=OVERNIGHT_WINDOW,
    ),
    _plugin(
        PV_CORR,
        "20 日反向量价相关",
        "-pearson_20(hfq_close,raw_vol)",
        _pv_corr,
        price=("hfq_close", "raw_vol"),
    ),
    _plugin(
        COMPOSITE,
        "CORE_5_PRO_V2 等权复合",
        "mean(signed_average_rank_0_100) on complete intersection",
        _composite,
        section=True,
        window="CROSS_SECTION",
        dependencies=tuple(key for key, _ in COMPONENTS),
    ),
)
