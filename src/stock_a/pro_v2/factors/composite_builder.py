"""可视化多因子合成器（支持等权 / 手动权重 / 防未来泄漏滚动 ICIR 动态加权 / 顺序正交化）。

核心防泄漏承诺（ROLLING_ICIR 模式）：
- 在决策日 T（官方会话索引 t_idx），计算历史子因子权重时严格只使用标签已完全结清的历史日
  `s_idx <= t_idx - forward_horizon - 1`（对应 `T_s+1` 开盘买入至 `T_s+1+H` 收盘卖出且
  `exit_date <= T`），绝不读取任何晚于 T 日的价格或收益数据；
- 有效已结清历史样本少于 5 日或全部分量 ICIR <= 0 时诚实回退为等权，绝不除零或偷看未来。
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.decision_contract import DECISION_AT_ORDER
from stock_a.pro_v2.compute.thresholds import (
    FACTOR_MIN_SECTION_SIZE,
    FACTOR_SECTION_HARD_MIN,
    FACTOR_STD_EPSILON,
    RRG_MAD_SCALE,
    RRG_WINSOR_SIGMA,
)
from stock_a.pro_v2.factors.custom_dsl import CUSTOM_FACTOR_ID_RE, _DynamicFactorPlugin
from stock_a.pro_v2.factors.plugins._helpers import (
    PRICE,
    SECTION,
    align_panel,
)
from stock_a.pro_v2.factors.protocol import (
    PANEL_KEYS,
    FactorContext,
    FactorSpec,
    InputField,
)
from stock_a.pro_v2.factors.registry import canonical_hash
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EOD_1720,
    FACTOR_SECTION_DEGENERATE,
)

COMPOSITE_VERSION = "2.0.0-custom-composite"
VALID_STANDARDIZE = frozenset({"RANK_0_100", "ZSCORE_MAD"})
VALID_WEIGHTING = frozenset({"EQUAL", "MANUAL", "ROLLING_ICIR"})
VALID_MISSING_POLICY = frozenset({"STRICT_INTERSECTION", "MIN_COVERAGE_RENORM"})
_MIN_ICIR_DAYS = 5


@dataclass(frozen=True)
class CompositeComponentSpec:
    factor_id: str
    direction: int = 1
    weight: float = 1.0


@dataclass(frozen=True)
class CompositeBuildMeta:
    normalized_spec: dict[str, Any]
    required_fields: tuple[InputField, ...]
    depends_on: tuple[str, ...]
    minimum_decision_at: str
    warmup_sessions: int
    formula_hash: str
    formula_display: str


def _parse_composite_spec(
    raw: Mapping[str, Any],
    *,
    self_factor_id: str | None,
    known_factor_ids: frozenset[str] | None,
) -> tuple[list[CompositeComponentSpec], dict[str, Any]]:
    if not isinstance(raw, Mapping):
        raise ValueError("composite_spec 必须为对象")
    raw_comps = raw.get("components")
    if not isinstance(raw_comps, list) or not (2 <= len(raw_comps) <= 15):
        raise ValueError("多因子合成至少选择 2 个、至多 15 个组件因子")

    seen: set[str] = set()
    comps: list[CompositeComponentSpec] = []
    for item in raw_comps:
        if not isinstance(item, Mapping):
            raise ValueError("组件因子配置必须为对象")
        fid = str(item.get("factor_id") or "").strip()
        if not fid or fid in seen:
            raise ValueError(f"组件因子 ID 无效或重复：{fid!r}")
        if self_factor_id and fid == self_factor_id:
            raise ValueError(f"合成因子不可自引用：{fid}")
        if known_factor_ids is not None and fid not in known_factor_ids:
            raise ValueError(f"合成引用了未注册因子：{fid}")
        direction = int(item.get("direction", 1))
        if direction not in (-1, 1):
            raise ValueError(f"组件 {fid} 方向必须为 +1 或 -1")
        weight = float(item.get("weight", 1.0))
        if not math.isfinite(weight) or weight <= 0:
            raise ValueError(f"组件 {fid} 权重必须为正有限实数")
        seen.add(fid)
        comps.append(CompositeComponentSpec(fid, direction, weight))

    standardize = str(raw.get("standardize") or "RANK_0_100").strip().upper()
    if standardize not in VALID_STANDARDIZE:
        raise ValueError(f"不支持的标准化方式：{standardize}")

    weighting = str(raw.get("weighting") or "EQUAL").strip().upper()
    if weighting not in VALID_WEIGHTING:
        raise ValueError(f"不支持的加权方式：{weighting}")

    icir_lookback = int(raw.get("icir_lookback_sessions", 20))
    icir_horizon = int(raw.get("icir_forward_horizon", 5))
    if weighting == "ROLLING_ICIR":
        if not (5 <= icir_lookback <= 120):
            raise ValueError("icir_lookback_sessions 必须在 [5, 120] 之间")
        if not (1 <= icir_horizon <= 20):
            raise ValueError("icir_forward_horizon 必须在 [1, 20] 之间")

    missing_policy = (
        str(raw.get("missing_policy") or "STRICT_INTERSECTION").strip().upper()
    )
    if missing_policy not in VALID_MISSING_POLICY:
        raise ValueError(f"不支持的缺失值策略：{missing_policy}")

    min_coverage = float(raw.get("min_coverage", 0.8))
    if not math.isfinite(min_coverage) or not (0.0 < min_coverage <= 1.0):
        raise ValueError("min_coverage 必须在 (0, 1] 之间")

    orthogonalize = bool(raw.get("orthogonalize", False))
    min_section_size = int(raw.get("min_section_size", FACTOR_MIN_SECTION_SIZE))
    if min_section_size < FACTOR_SECTION_HARD_MIN:
        raise ValueError(f"min_section_size 不能小于 {FACTOR_SECTION_HARD_MIN}")

    normalized = {
        "components": [
            {"factor_id": c.factor_id, "direction": c.direction, "weight": c.weight}
            for c in comps
        ],
        "standardize": standardize,
        "weighting": weighting,
        "icir_lookback_sessions": icir_lookback,
        "icir_forward_horizon": icir_horizon,
        "missing_policy": missing_policy,
        "min_coverage": min_coverage,
        "orthogonalize": orthogonalize,
        "min_section_size": min_section_size,
    }
    return comps, normalized


def _average_rank(values: np.ndarray) -> np.ndarray:
    """对一维有限数组计算 1-based 平均秩（与 Polars average rank 完全等价）。"""
    n = values.size
    order = np.argsort(values, kind="mergesort")
    sorted_vals = values[order]
    ranks = np.empty(n, dtype=np.float64)
    i = 0
    while i < n:
        j = i + 1
        while j < n and sorted_vals[j] == sorted_vals[i]:
            j += 1
        avg_r = 0.5 * (i + j + 1)
        ranks[order[i:j]] = avg_r
        i = j
    return ranks


def _standardize_vector(arr: np.ndarray, mode: str) -> np.ndarray:
    """对一维向量（允许 NaN）执行截面标准化，返回同长数组（无效位保留 NaN）。"""
    out = np.full(arr.shape, np.nan, dtype=np.float64)
    valid = np.isfinite(arr)
    cnt = int(valid.sum())
    if cnt < FACTOR_SECTION_HARD_MIN:
        return out
    vals = arr[valid]
    if mode == "RANK_0_100":
        ranks = _average_rank(vals)
        out[valid] = (ranks - 1.0) * 100.0 / (cnt - 1.0)
        return out
    # ZSCORE_MAD
    med = float(np.median(vals))
    mad = float(np.median(np.abs(vals - med))) * RRG_MAD_SCALE
    if mad > FACTOR_STD_EPSILON:
        lo = med - RRG_WINSOR_SIGMA * mad
        hi = med + RRG_WINSOR_SIGMA * mad
        vals = np.clip(vals, lo, hi)
    std = float(np.std(vals, ddof=1))
    if std <= FACTOR_STD_EPSILON:
        return out
    out[valid] = (vals - float(np.mean(vals))) / std
    return out


def _spearman_corr(x: np.ndarray, y: np.ndarray) -> float | None:
    mask = np.isfinite(x) & np.isfinite(y)
    n = int(mask.sum())
    if n < 3:
        return None
    rx = _average_rank(x[mask])
    ry = _average_rank(y[mask])
    sx = float(np.std(rx, ddof=1))
    sy = float(np.std(ry, ddof=1))
    if sx <= FACTOR_STD_EPSILON or sy <= FACTOR_STD_EPSILON:
        return None
    cov = float(np.cov(rx, ry, ddof=1)[0, 1])
    val = cov / (sx * sy)
    return float(max(-1.0, min(1.0, val))) if math.isfinite(val) else None


def _orthogonalize_columns(mat: np.ndarray, mode: str) -> np.ndarray:
    """在当日共同有效样本上按组件顺序执行施密特正交化并重新标准化。"""
    n_rows, n_cols = mat.shape
    out = mat.copy()
    valid = np.all(np.isfinite(out), axis=1)
    if int(valid.sum()) <= n_cols + 1:
        return out
    sub = out[valid].copy()
    basis: list[np.ndarray] = []
    for col in range(n_cols):
        v = sub[:, col].copy()
        v = v - float(np.mean(v))
        for b in basis:
            denom = float(np.dot(b, b))
            if denom > FACTOR_STD_EPSILON:
                v = v - (float(np.dot(v, b)) / denom) * b
        if float(np.std(v, ddof=1)) > FACTOR_STD_EPSILON:
            basis.append(v)
            sub[:, col] = v
        else:
            sub[:, col] = np.nan
    out[valid] = sub
    for col in range(n_cols):
        out[:, col] = _standardize_vector(out[:, col], mode)
    return out


def validate_custom_composite(
    composite_spec: Mapping[str, Any],
    *,
    factor_id: str | None = None,
    direction: int = 1,
    known_factor_ids: Iterable[str] | None = None,
    upstream_min_decision: Mapping[str, str] | None = None,
    upstream_warmup: Mapping[str, int] | None = None,
) -> CompositeBuildMeta:
    if direction not in (-1, 1):
        raise ValueError("因子方向必须为 +1 或 -1")
    known_set = frozenset(known_factor_ids) if known_factor_ids is not None else None
    comps, normalized = _parse_composite_spec(
        composite_spec, self_factor_id=factor_id, known_factor_ids=known_set
    )
    deps = tuple(c.factor_id for c in comps)
    fields: list[InputField] = [
        InputField(PRICE, "bar_state"),
        InputField(SECTION, "is_research_universe"),
    ]
    if normalized["weighting"] == "ROLLING_ICIR":
        fields.extend([InputField(PRICE, "hfq_open"), InputField(PRICE, "hfq_close")])
    ordered_fields = tuple(sorted(set(fields)))

    waves = [DECISION_AT_EOD_1720]
    if upstream_min_decision:
        for dep in deps:
            if dep in upstream_min_decision:
                waves.append(upstream_min_decision[dep])
    min_wave = max(waves, key=DECISION_AT_ORDER.__getitem__)

    dep_warm = (
        max((upstream_warmup.get(dep, 0) for dep in deps), default=0)
        if upstream_warmup
        else 0
    )
    own_warm = (
        normalized["icir_lookback_sessions"] + normalized["icir_forward_horizon"] + 1
        if normalized["weighting"] == "ROLLING_ICIR"
        else 0
    )
    total_warm = max(dep_warm, own_warm)

    fhash = canonical_hash(
        ["CUSTOM_COMPOSITE", COMPOSITE_VERSION, direction, normalized]
    )
    display_parts = [
        f"{'-' if c.direction < 0 else '+'}{c.factor_id}"
        + (f"*{c.weight:g}" if normalized["weighting"] == "MANUAL" else "")
        for c in comps
    ]
    display = f"{normalized['weighting']}({', '.join(display_parts)})"
    return CompositeBuildMeta(
        normalized_spec=normalized,
        required_fields=ordered_fields,
        depends_on=deps,
        minimum_decision_at=min_wave,
        warmup_sessions=total_warm,
        formula_hash=fhash,
        formula_display=display,
    )


def compile_custom_composite(
    *,
    factor_id: str,
    name_cn: str,
    composite_spec: Mapping[str, Any],
    direction: int = 1,
    group_cn: str = "自定义合成",
    description_cn: str = "",
    known_factor_ids: Iterable[str] | None = None,
    upstream_min_decision: Mapping[str, str] | None = None,
    upstream_warmup: Mapping[str, int] | None = None,
) -> tuple[_DynamicFactorPlugin, CompositeBuildMeta]:
    if not CUSTOM_FACTOR_ID_RE.fullmatch(factor_id):
        raise ValueError(
            "自定义因子 ID 必须以 custom_ 开头，仅含小写字母、数字和下划线"
        )
    clean_name = str(name_cn or "").strip()
    if not clean_name:
        raise ValueError("自定义因子中文名称不能为空")

    meta = validate_custom_composite(
        composite_spec,
        factor_id=factor_id,
        direction=direction,
        known_factor_ids=known_factor_ids,
        upstream_min_decision=upstream_min_decision,
        upstream_warmup=upstream_warmup,
    )
    norm = meta.normalized_spec
    comps = [
        CompositeComponentSpec(c["factor_id"], c["direction"], c["weight"])
        for c in norm["components"]
    ]
    std_mode: str = norm["standardize"]
    weighting: str = norm["weighting"]
    missing_policy: str = norm["missing_policy"]
    min_coverage: float = norm["min_coverage"]
    orthogonalize: bool = norm["orthogonalize"]
    min_section_size: int = norm["min_section_size"]
    lookback: int = norm["icir_lookback_sessions"]
    fwd_h: int = norm["icir_forward_horizon"]

    def _compute(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
        base = ctx.inputs[PRICE]
        eligible = (
            base.join(
                ctx.inputs[SECTION].select(*PANEL_KEYS, "is_research_universe"),
                on=PANEL_KEYS,
                how="left",
                validate="1:1",
            )
            .filter(
                (pl.col("bar_state") == "ACTUAL")
                & pl.col("is_research_universe").eq(True)
            )
            .select(PANEL_KEYS)
        )
        for comp in comps:
            dep_df = ctx.dependencies[comp.factor_id].select(
                *PANEL_KEYS,
                (pl.col("factor_value").cast(pl.Float64) * float(comp.direction)).alias(
                    comp.factor_id
                ),
            )
            eligible = eligible.join(dep_df, on=PANEL_KEYS, how="left", validate="1:1")

        # 若为 ROLLING_ICIR，严格只使用已结清历史日（exit_idx <= t_idx）计算各日动态权重
        sessions = list(ctx.sessions)
        sess_idx = {d: i for i, d in enumerate(sessions)}
        ic_history_by_mature_idx: dict[int, list[float | None]] = {}
        if weighting == "ROLLING_ICIR" and sessions:
            # 建立 (day_idx, ts_code) -> (hfq_open, hfq_close) 映射（仅 ACTUAL）
            open_map: dict[tuple[int, str], float] = {}
            close_map: dict[tuple[int, str], float] = {}
            for d, sym, bs, ho, hc in base.select(
                "trade_date", "ts_code", "bar_state", "hfq_open", "hfq_close"
            ).iter_rows():
                if bs != "ACTUAL" or d not in sess_idx:
                    continue
                di = sess_idx[d]
                if ho is not None and math.isfinite(ho) and ho > 0:
                    open_map[(di, sym)] = float(ho)
                if hc is not None and math.isfinite(hc) and hc > 0:
                    close_map[(di, sym)] = float(hc)

            # 按信号日 s 预计算在 s+1+H 结清时的各子因子 RankIC，并归档到 mature_idx = s_idx + 1 + H
            for day_key, group in eligible.partition_by(
                "trade_date", as_dict=True
            ).items():
                sig_day: date = day_key[0]  # type: ignore[assignment]
                if sig_day not in sess_idx:
                    continue
                s_idx = sess_idx[sig_day]
                entry_idx = s_idx + 1
                exit_idx = s_idx + 1 + fwd_h
                if exit_idx >= len(sessions):
                    continue
                syms = group["ts_code"].to_list()
                fwd = np.full(len(syms), np.nan, dtype=np.float64)
                for j, sym in enumerate(syms):
                    op = open_map.get((entry_idx, sym))
                    cl = close_map.get((exit_idx, sym))
                    if op is not None and cl is not None and op > 0:
                        fwd[j] = cl / op - 1.0
                if int(np.isfinite(fwd).sum()) < 3:
                    continue
                day_ics: list[float | None] = []
                for comp in comps:
                    vals = (
                        group[comp.factor_id].to_numpy().astype(np.float64, copy=False)
                    )
                    day_ics.append(_spearman_corr(vals, fwd))
                ic_history_by_mature_idx[exit_idx] = day_ics

        static_weights = np.array(
            [1.0 if weighting == "EQUAL" else comp.weight for comp in comps],
            dtype=np.float64,
        )
        static_weights = static_weights / static_weights.sum()

        out_dates: list[date] = []
        out_syms: list[str] = []
        out_vals: list[float | None] = []
        out_reasons: list[str | None] = []

        for day_key, group in sorted(
            eligible.partition_by("trade_date", as_dict=True).items(),
            key=lambda kv: kv[0][0],
        ):
            trade_day: date = day_key[0]  # type: ignore[assignment]
            syms = group["ts_code"].to_list()
            n_stocks = len(syms)
            n_comps = len(comps)
            mat = np.full((n_stocks, n_comps), np.nan, dtype=np.float64)
            for j, comp in enumerate(comps):
                raw_v = group[comp.factor_id].to_numpy().astype(np.float64, copy=False)
                mat[:, j] = _standardize_vector(raw_v, std_mode)

            if orthogonalize:
                mat = _orthogonalize_columns(mat, std_mode)

            # 确定当日权重
            if weighting == "ROLLING_ICIR" and trade_day in sess_idx:
                t_idx = sess_idx[trade_day]
                # 仅读取 mature_idx <= t_idx 的最近 lookback 个已结清交易日（严格零泄漏）
                matured_keys = [
                    m for m in sorted(ic_history_by_mature_idx) if m <= t_idx
                ][-lookback:]
                dyn_w = np.zeros(n_comps, dtype=np.float64)
                for j in range(n_comps):
                    series = [
                        ic_history_by_mature_idx[m][j]
                        for m in matured_keys
                        if ic_history_by_mature_idx[m][j] is not None
                    ]
                    if len(series) >= _MIN_ICIR_DAYS:
                        arr = np.asarray(series, dtype=np.float64)
                        sd = float(np.std(arr, ddof=1))
                        if sd > FACTOR_STD_EPSILON:
                            icir = float(np.mean(arr)) / sd
                            dyn_w[j] = max(0.0, icir)
                if float(dyn_w.sum()) > FACTOR_STD_EPSILON:
                    weights = dyn_w / float(dyn_w.sum())
                else:
                    weights = np.full(n_comps, 1.0 / n_comps, dtype=np.float64)
            else:
                weights = static_weights

            scores = np.full(n_stocks, np.nan, dtype=np.float64)
            reasons: list[str | None] = [None] * n_stocks
            if missing_policy == "STRICT_INTERSECTION":
                complete = np.all(np.isfinite(mat), axis=1)
                if int(complete.sum()) < min_section_size:
                    reasons = [FACTOR_SECTION_DEGENERATE] * n_stocks
                else:
                    scores[complete] = mat[complete] @ weights
                    for i in range(n_stocks):
                        if not complete[i]:
                            reasons[i] = "MISSING_ATOMIC_COMPONENT"
            else:
                valid_mask = np.isfinite(mat)
                cov_w = valid_mask.astype(np.float64) @ weights
                ok = cov_w >= (min_coverage - 1e-12)
                if int(ok.sum()) < min_section_size:
                    reasons = [FACTOR_SECTION_DEGENERATE] * n_stocks
                else:
                    safe_mat = np.where(valid_mask, mat, 0.0)
                    scores[ok] = (safe_mat[ok] @ weights) / cov_w[ok]
                    for i in range(n_stocks):
                        if not ok[i]:
                            reasons[i] = "BELOW_MIN_COMPONENT_COVERAGE"

            out_dates.extend([trade_day] * n_stocks)
            out_syms.extend(syms)
            out_vals.extend([float(v) if math.isfinite(v) else None for v in scores])
            out_reasons.extend(reasons)

        if not out_dates:
            computed = pl.DataFrame(
                schema={
                    "trade_date": pl.Date,
                    "ts_code": pl.String,
                    "factor_value": pl.Float64,
                    "incomplete_reason": pl.String,
                }
            )
        else:
            computed = pl.DataFrame(
                {
                    "trade_date": out_dates,
                    "ts_code": out_syms,
                    "factor_value": out_vals,
                    "incomplete_reason": out_reasons,
                },
                schema={
                    "trade_date": pl.Date,
                    "ts_code": pl.String,
                    "factor_value": pl.Float64,
                    "incomplete_reason": pl.String,
                },
            )
        return align_panel(base, computed)

    spec = FactorSpec(
        factor_id=factor_id,
        name_cn=clean_name,
        version=COMPOSITE_VERSION,
        formula_hash=meta.formula_hash,
        category="CUSTOM_COMPOSITE",
        default_stage="DRAFT",
        direction=direction,
        window_type="CROSS_SECTION",
        warmup_sessions=meta.warmup_sessions,
        required_fields=meta.required_fields,
        depends_on=meta.depends_on,
        pit_price_mode="HFQ" if weighting == "ROLLING_ICIR" else None,
        params_schema=(),
        actual_window_sessions=0,
        prior_session=False,
        group_cn=str(group_cn or "自定义合成").strip() or "自定义合成",
        description_cn=str(description_cn or ""),
        formula_display=meta.formula_display,
    )
    return _DynamicFactorPlugin(spec=spec, _compute_fn=_compute), meta


__all__ = [
    "CompositeBuildMeta",
    "CompositeComponentSpec",
    "compile_custom_composite",
    "validate_custom_composite",
]
