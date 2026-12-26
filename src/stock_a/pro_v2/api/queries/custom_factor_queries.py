"""自定义公式因子与可视化多因子合成器 REST 查询与注册装配层。"""

from __future__ import annotations

from typing import Any

from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.factors.composite_builder import validate_custom_composite
from stock_a.pro_v2.factors.custom_dsl import (
    list_dsl_available_fields,
    validate_custom_expression,
)
from stock_a.pro_v2.lake.schemas import (
    CUSTOM_FACTOR_DEF_COMPOSITE,
    CUSTOM_FACTOR_DEF_EXPRESSION,
)


def get_custom_factors(ctx: Any) -> dict[str, Any]:
    items = ctx.custom_factor_store.list_definitions(include_archived=False)
    return build_v2_envelope(
        {
            "items": items,
            "total": len(items),
            "available_fields": list_dsl_available_fields(),
            "supported_functions": {
                "scalar": [
                    "abs",
                    "log",
                    "log1p",
                    "sqrt",
                    "sign",
                    "clip",
                    "min2",
                    "max2",
                    "where",
                ],
                "cross_section": ["cs_rank", "cs_pct", "cs_zscore", "cs_demean"],
                "time_series": [
                    "ts_delay",
                    "ts_delta",
                    "ts_mean",
                    "ts_std",
                    "ts_sum",
                    "ts_min",
                    "ts_max",
                    "ts_rank",
                    "ts_corr",
                ],
                "factor_ref": ["factor"],
            },
        },
        state="READY",
    )


def post_validate_custom_factor(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    def_kind = str(body.get("def_kind") or "").strip().upper()
    direction = int(body.get("direction", 1))
    factor_id = str(body.get("factor_id") or "").strip() or None
    reg = ctx.factor_engine.registry
    known_ids = set(reg.factor_ids)
    min_waves = {fid: reg.minimum_decision_at(fid) for fid in known_ids}
    warmups = {fid: reg.order(fid)[-1].spec.warmup_sessions for fid in known_ids}

    if def_kind == CUSTOM_FACTOR_DEF_EXPRESSION:
        meta = validate_custom_expression(
            str(body.get("formula_expr") or ""),
            factor_id=factor_id,
            direction=direction,
            known_factor_ids=known_ids,
            upstream_min_decision=min_waves,
            upstream_warmup=warmups,
        )
        return build_v2_envelope(
            {
                "valid": True,
                "def_kind": def_kind,
                "formula_expr": meta.formula_expr,
                "minimum_decision_at": meta.minimum_decision_at,
                "warmup_sessions": meta.warmup_sessions,
                "depends_on": list(meta.depends_on),
                "required_fields": [
                    {"table": f.table, "column": f.column} for f in meta.required_fields
                ],
                "formula_hash": meta.formula_hash,
            },
            state="READY",
        )
    if def_kind == CUSTOM_FACTOR_DEF_COMPOSITE:
        raw_spec = body.get("composite_spec")
        if raw_spec is None:
            raw_spec = body.get("composite_spec_json")
        meta_c = validate_custom_composite(
            raw_spec or {},
            factor_id=factor_id,
            direction=direction,
            known_factor_ids=known_ids,
            upstream_min_decision=min_waves,
            upstream_warmup=warmups,
        )
        return build_v2_envelope(
            {
                "valid": True,
                "def_kind": def_kind,
                "normalized_spec": meta_c.normalized_spec,
                "formula_display": meta_c.formula_display,
                "minimum_decision_at": meta_c.minimum_decision_at,
                "warmup_sessions": meta_c.warmup_sessions,
                "depends_on": list(meta_c.depends_on),
                "required_fields": [
                    {"table": f.table, "column": f.column}
                    for f in meta_c.required_fields
                ],
                "formula_hash": meta_c.formula_hash,
            },
            state="READY",
        )
    raise ValueError(f"不支持的自定义因子类型：{def_kind}")


def post_create_custom_factor(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    record, plugins = ctx.custom_factor_store.create_definition(
        body, builtin_plugins=ctx.factor_engine.builtin_plugins
    )
    ctx.factor_engine.reload_custom_plugins(plugins)
    return build_v2_envelope({"factor": record}, state="READY")


def put_update_custom_factor(
    ctx: Any, factor_id: str, body: dict[str, Any]
) -> dict[str, Any]:
    record, plugins = ctx.custom_factor_store.update_definition(
        factor_id, body, builtin_plugins=ctx.factor_engine.builtin_plugins
    )
    ctx.factor_engine.reload_custom_plugins(plugins)
    return build_v2_envelope({"factor": record}, state="READY")


def delete_custom_factor(ctx: Any, factor_id: str) -> dict[str, Any]:
    plugins = ctx.custom_factor_store.delete_definition(
        factor_id, builtin_plugins=ctx.factor_engine.builtin_plugins
    )
    ctx.factor_engine.reload_custom_plugins(plugins)
    return build_v2_envelope({"deleted": True, "factor_id": factor_id}, state="READY")


__all__ = [
    "delete_custom_factor",
    "get_custom_factors",
    "post_create_custom_factor",
    "post_validate_custom_factor",
    "put_update_custom_factor",
]
