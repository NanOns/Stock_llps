"""按决策日做截面预处理、联合 WLS、分层排序及风格漂移诊断。"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    FACTOR_MIN_INDUSTRY_SIZE,
    FACTOR_MIN_SECTION_SIZE,
    FACTOR_ORTHOGONALITY_TOLERANCE,
    FACTOR_SECTION_HARD_MIN,
    FACTOR_STD_EPSILON,
)
from stock_a.pro_v2.lake.schemas import (
    FACTOR_NEUTRALIZE_MODES,
    FACTOR_SECTION_DEGENERATE,
)


@dataclass(frozen=True)
class NeutralizeSpec:
    mode: str = "WLS"
    industry: bool = True
    size: bool = True
    weighted: bool = True
    winsor_tail: float = 0.01
    min_section_size: int = FACTOR_MIN_SECTION_SIZE
    style_groups: int = 5

    def __post_init__(self) -> None:
        if (
            self.mode not in FACTOR_NEUTRALIZE_MODES
            or not 0 <= self.winsor_tail < 0.5
            or self.min_section_size < FACTOR_SECTION_HARD_MIN
            or self.style_groups < 2
        ):
            raise ValueError("无效的中性化方式、截尾或样本阈值")


@dataclass(frozen=True)
class NeutralizedSection:
    values: pl.DataFrame
    status: str
    industry_status: str


def neutralize_section(frame: pl.DataFrame, spec: NeutralizeSpec) -> NeutralizedSection:
    """单日截面处理。未知行业不进分组，市值无效时不进规模回归。"""
    if frame["ts_code"].n_unique() != frame.height:
        raise ValueError("单日中性化截面证券键重复")
    weight_by_size = spec.weighted and spec.mode == "WLS"
    has_size = spec.size or weight_by_size
    source = frame.filter(pl.col("factor_value").is_finite())
    if spec.industry:
        source = source.filter(
            pl.col("sw_l1_code").is_not_null()
            & (pl.col("sw_l1_code").cast(pl.String).str.strip_chars() != "")
        )
    if has_size:
        source = source.filter(pl.col("circ_mv").is_finite() & (pl.col("circ_mv") > 0))
    industry_status = "DISABLED_BY_SPEC"
    groups = np.zeros(source.height, dtype=int)
    if spec.industry and source.height:
        labels = source["sw_l1_code"].cast(pl.String).to_numpy()
        _, inverse, counts = np.unique(labels, return_inverse=True, return_counts=True)
        sparse = counts[inverse] < FACTOR_MIN_INDUSTRY_SIZE
        other_count = int(sparse.sum())
        if 0 < other_count < FACTOR_MIN_INDUSTRY_SIZE:
            industry_status = "OTHER_BELOW_MINIMUM_INDUSTRY_DISABLED"
        else:
            _, groups = np.unique(np.where(sparse, -1, inverse), return_inverse=True)
            industry_status = "ACTIVE_WITH_OTHER" if other_count else "ACTIVE"

    def finish(values: np.ndarray | None, status: str) -> NeutralizedSection:
        out = frame.select("ts_code").with_columns(
            pl.lit(None, dtype=pl.Float64).alias("factor_value")
        )
        if values is not None:
            out = out.select("ts_code").join(
                source.select("ts_code").with_columns(
                    pl.Series("factor_value", values, nan_to_null=True)
                ),
                on="ts_code",
                how="left",
                maintain_order="left",
                validate="1:1",
            )
        return NeutralizedSection(out, status, industry_status)

    if source.height < spec.min_section_size:
        return finish(None, FACTOR_SECTION_DEGENERATE)
    values = source["factor_value"].to_numpy()
    bounds = np.quantile(values, (spec.winsor_tail, 1 - spec.winsor_tail))
    values = np.clip(values, *bounds)
    if not np.isfinite(values).all() or np.std(values) <= FACTOR_STD_EPSILON:
        return finish(None, FACTOR_SECTION_DEGENERATE)

    if spec.mode == "CONDITIONAL_RANK":
        rank_frame = pl.DataFrame({"industry": groups, "value": values})
        if spec.size:
            rank_frame = rank_frame.with_columns(source["circ_mv"]).with_columns(
                (
                    (
                        (pl.col("circ_mv").rank("average").over("industry") - 1)
                        * spec.style_groups
                        / pl.len().over("industry")
                    )
                    .floor()
                    .cast(pl.Int64)
                ).alias("style")
            )
        strata = [name for name in ("industry", "style") if name in rank_frame.columns]
        n = pl.len().over(strata)
        ranks = rank_frame.select(
            pl.when(n >= FACTOR_SECTION_HARD_MIN)
            .then(100 * (pl.col("value").rank("average").over(strata) - 1) / (n - 1))
            .alias("rank")
        )["rank"].to_numpy()
        if np.isfinite(ranks).sum() < spec.min_section_size:
            return finish(None, FACTOR_SECTION_DEGENERATE)
        return finish(ranks, "READY")

    design = np.eye(int(groups.max()) + 1)[groups]
    weights = (
        np.sqrt(source["circ_mv"].to_numpy())
        if weight_by_size
        else np.ones(source.height)
    )
    # 整体缩放不改变 WLS 解，避免以元计的市值量级干扰绝对正交误差。
    weights = weights / weights.mean()
    scale = np.sqrt(weights)
    if spec.size:
        log_size = np.log(source["circ_mv"].to_numpy())
        design = np.column_stack(
            (design, log_size - np.average(log_size, weights=weights))
        )
    weighted_design = design * scale[:, None]
    coefficients, _, rank, _ = np.linalg.lstsq(
        weighted_design, values * scale, rcond=None
    )
    if rank != design.shape[1] or source.height <= rank:
        return finish(None, FACTOR_SECTION_DEGENERATE)
    residuals = values - design @ coefficients
    # 再投影浮点残差，消除大截面中求解精度引入的组均值残留。
    correction = np.linalg.lstsq(weighted_design, residuals * scale, rcond=None)[0]
    residuals -= design @ correction
    if (
        np.max(np.abs(design.T @ (weights * residuals)))
        >= FACTOR_ORTHOGONALITY_TOLERANCE
    ):
        return finish(None, FACTOR_SECTION_DEGENERATE)
    if np.std(residuals) <= FACTOR_STD_EPSILON:
        return finish(None, FACTOR_SECTION_DEGENERATE)
    return finish(residuals, "READY")


def top_k_style_drift(
    population: pl.DataFrame,
    selected: pl.DataFrame,
    *,
    top_k: int,
    direction: int = 1,
) -> dict[str, float | None]:
    """头部候选各维平均分位减去同日研究总体平均分位，单位为百分点。"""
    if top_k <= 0 or direction not in (-1, 1):
        raise ValueError("Top-K 与因子方向无效")
    chosen = (
        selected.filter(pl.col("factor_value").is_finite())
        .sort(
            ["factor_value", "ts_code"],
            descending=[direction == 1, False],
        )
        .head(top_k)
        .select("ts_code")
    )
    diagnostics = {}
    for column in ("circ_mv", "raw_amount", "volatility20"):
        axis = population.select("ts_code", column).filter(pl.col(column).is_finite())
        if axis.height < FACTOR_SECTION_HARD_MIN:
            diagnostics[column] = None
            continue
        axis = axis.select(
            "ts_code",
            ((pl.col(column).rank("average") - 1) * 100 / (axis.height - 1)).alias(
                "percentile"
            ),
        )
        head_mean = chosen.join(axis, on="ts_code", how="inner")["percentile"].mean()
        # 平均秩在完整轴上的均值恒为 50（平秩仍保持总秩）。
        diagnostics[column] = head_mean - 50.0 if head_mean is not None else None
    return diagnostics
