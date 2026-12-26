"""stock.custom_factor_defs 的 PG 事务化存储与动态 FactorPlugin 装配器。"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from stock_a.pro_v2.api.serializers import sanitize_json_value
from stock_a.pro_v2.backtest.experiment_store import ResearchConflict
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.factors.composite_builder import (
    compile_custom_composite,
    validate_custom_composite,
)
from stock_a.pro_v2.factors.custom_dsl import (
    CUSTOM_FACTOR_ID_RE,
    compile_custom_expression,
    validate_custom_expression,
)
from stock_a.pro_v2.factors.protocol import FactorPlugin
from stock_a.pro_v2.factors.registry import FactorRegistry
from stock_a.pro_v2.lake.schemas import (
    CUSTOM_FACTOR_DEF_COMPOSITE,
    CUSTOM_FACTOR_DEF_EXPRESSION,
    CUSTOM_FACTOR_DEF_KINDS,
)
from stock_a.pro_v2.scheduler.pg_state import connect_v2


def _json_text(value: Any) -> str:
    return json.dumps(
        sanitize_json_value(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def _row_to_dict(row: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("created_at", "updated_at"):
        val = out.get(key)
        if isinstance(val, datetime):
            out[key] = val.isoformat()
    return out


def compile_custom_definitions(
    rows: Sequence[Mapping[str, Any]],
    *,
    builtin_plugins: Sequence[FactorPlugin],
) -> tuple[FactorPlugin, ...]:
    """按依赖拓扑顺序将全部自定义因子定义编译为 FactorPlugin，并经 FactorRegistry 整体验证。"""
    base_reg = FactorRegistry(builtin_plugins)
    builtin_ids = set(base_reg.factor_ids)
    min_waves: dict[str, str] = {
        fid: base_reg.minimum_decision_at(fid) for fid in builtin_ids
    }
    warmups: dict[str, int] = {
        fid: base_reg.order(fid)[-1].spec.warmup_sessions for fid in builtin_ids
    }

    pending: dict[str, Mapping[str, Any]] = {
        str(r["factor_id"]): r for r in rows if not r.get("is_archived", False)
    }
    all_known = frozenset(builtin_ids | set(pending.keys()))
    compiled_map: dict[str, FactorPlugin] = {}

    # 迭代拓扑编译：自定义因子可安全依赖内置因子或其他自定义因子，遇环立报
    while pending:
        progressed = False
        for fid in list(pending.keys()):
            row = pending[fid]
            def_kind = str(row["def_kind"])
            direction = int(row.get("direction", 1))
            if def_kind == CUSTOM_FACTOR_DEF_EXPRESSION:
                meta = validate_custom_expression(
                    str(row["formula_expr"] or ""),
                    factor_id=fid,
                    direction=direction,
                    known_factor_ids=all_known,
                )
                deps = meta.depends_on
            elif def_kind == CUSTOM_FACTOR_DEF_COMPOSITE:
                meta_c = validate_custom_composite(
                    row["composite_spec_json"] or {},
                    factor_id=fid,
                    direction=direction,
                    known_factor_ids=all_known,
                )
                deps = meta_c.depends_on
            else:
                raise ValueError(f"未知自定义因子类型：{def_kind}")

            if all(dep in min_waves for dep in deps):
                if def_kind == CUSTOM_FACTOR_DEF_EXPRESSION:
                    plugin, meta2 = compile_custom_expression(
                        factor_id=fid,
                        name_cn=str(row["name_cn"]),
                        formula_expr=str(row["formula_expr"]),
                        direction=direction,
                        group_cn=str(row.get("group_cn") or "自定义公式"),
                        description_cn=str(row.get("description_cn") or ""),
                        known_factor_ids=all_known,
                        upstream_min_decision=min_waves,
                        upstream_warmup=warmups,
                    )
                    min_waves[fid] = meta2.minimum_decision_at
                    warmups[fid] = meta2.warmup_sessions
                else:
                    plugin, meta2c = compile_custom_composite(
                        factor_id=fid,
                        name_cn=str(row["name_cn"]),
                        composite_spec=row["composite_spec_json"],
                        direction=direction,
                        group_cn=str(row.get("group_cn") or "自定义合成"),
                        description_cn=str(row.get("description_cn") or ""),
                        known_factor_ids=all_known,
                        upstream_min_decision=min_waves,
                        upstream_warmup=warmups,
                    )
                    min_waves[fid] = meta2c.minimum_decision_at
                    warmups[fid] = meta2c.warmup_sessions
                compiled_map[fid] = plugin
                del pending[fid]
                progressed = True
        if not progressed:
            raise ValueError(
                f"自定义因子依赖成环或缺少上游定义：{sorted(pending.keys())}"
            )

    plugins = tuple(compiled_map.values())
    # 整体过一遍 FactorRegistry，确保无重名、无环、全列合法
    FactorRegistry((*builtin_plugins, *plugins))
    return plugins


class CustomFactorStore:
    """stock.custom_factor_defs 的事务化 PG 存储层（唯一连接 stock_a_v2）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(validate_volume=False)
        self.dsn = dsn

    @contextmanager
    def _conn(self) -> Iterator[Any]:
        with connect_v2(config=self.config, dsn=self.dsn, autocommit=False) as conn:
            yield conn

    def list_definitions(
        self, *, include_archived: bool = False
    ) -> list[dict[str, Any]]:
        where = "" if include_archived else "WHERE is_archived = FALSE"
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"""
                    SELECT
                        factor_id, name_cn, group_cn, description_cn, def_kind,
                        formula_expr, composite_spec_json, direction,
                        minimum_decision_at, warmup_sessions, required_fields_json,
                        formula_hash, is_archived, created_at, updated_at
                    FROM stock.custom_factor_defs
                    {where}
                    ORDER BY updated_at DESC, factor_id ASC
                    """
                )
                return [_row_to_dict(r) for r in cur.fetchall()]

    def get_definition(self, factor_id: str) -> dict[str, Any]:
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    SELECT
                        factor_id, name_cn, group_cn, description_cn, def_kind,
                        formula_expr, composite_spec_json, direction,
                        minimum_decision_at, warmup_sessions, required_fields_json,
                        formula_hash, is_archived, created_at, updated_at
                    FROM stock.custom_factor_defs
                    WHERE factor_id = %s
                    """,
                    (factor_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise KeyError(f"未找到自定义因子：{factor_id}")
        return _row_to_dict(row)

    def _validate_and_prepare(
        self,
        payload: Mapping[str, Any],
        *,
        factor_id: str,
        existing_rows: Sequence[Mapping[str, Any]],
        builtin_plugins: Sequence[FactorPlugin],
    ) -> tuple[dict[str, Any], tuple[FactorPlugin, ...]]:
        if not CUSTOM_FACTOR_ID_RE.fullmatch(factor_id):
            raise ValueError(
                "自定义因子 ID 必须以 custom_ 开头，仅含小写字母、数字和下划线（长度 8-68）"
            )
        name_cn = str(payload.get("name_cn") or "").strip()
        if not name_cn:
            raise ValueError("自定义因子中文名称不能为空")
        def_kind = str(payload.get("def_kind") or "").strip().upper()
        if def_kind not in CUSTOM_FACTOR_DEF_KINDS:
            raise ValueError(f"不支持的自定义因子类型：{def_kind}")
        direction = int(payload.get("direction", 1))
        if direction not in (-1, 1):
            raise ValueError("因子方向必须为 +1 或 -1")
        group_cn = str(payload.get("group_cn") or "").strip() or (
            "自定义公式" if def_kind == CUSTOM_FACTOR_DEF_EXPRESSION else "自定义合成"
        )
        description_cn = str(payload.get("description_cn") or "")

        formula_expr: str | None = None
        composite_spec_json: dict[str, Any] | None = None
        if def_kind == CUSTOM_FACTOR_DEF_EXPRESSION:
            formula_expr = str(payload.get("formula_expr") or "").strip()
            if not formula_expr:
                raise ValueError("公式型自定义因子必须提供非空 formula_expr")
        else:
            raw_spec = payload.get("composite_spec")
            if raw_spec is None:
                raw_spec = payload.get("composite_spec_json")
            if not isinstance(raw_spec, Mapping):
                raise ValueError("合成型自定义因子必须提供 composite_spec 对象")
            composite_spec_json = dict(raw_spec)

        candidate_row = {
            "factor_id": factor_id,
            "name_cn": name_cn,
            "group_cn": group_cn,
            "description_cn": description_cn,
            "def_kind": def_kind,
            "formula_expr": formula_expr,
            "composite_spec_json": composite_spec_json,
            "direction": direction,
            "is_archived": False,
        }
        merged_rows = [r for r in existing_rows if str(r["factor_id"]) != factor_id] + [
            candidate_row
        ]
        compiled_plugins = compile_custom_definitions(
            merged_rows, builtin_plugins=builtin_plugins
        )
        target_plugin = next(
            p for p in compiled_plugins if p.spec.factor_id == factor_id
        )
        reg = FactorRegistry((*builtin_plugins, *compiled_plugins))
        min_wave = reg.minimum_decision_at(factor_id)
        req_fields = [
            {"table": f.table, "column": f.column}
            for f in sorted(target_plugin.spec.required_fields)
        ]

        # 如果是合成型，把规范化后的 spec 落盘
        if def_kind == CUSTOM_FACTOR_DEF_COMPOSITE:
            assert composite_spec_json is not None
            norm_meta = validate_custom_composite(
                composite_spec_json,
                factor_id=factor_id,
                direction=direction,
            )
            composite_spec_json = norm_meta.normalized_spec

        prepared = {
            "factor_id": factor_id,
            "name_cn": name_cn,
            "group_cn": group_cn,
            "description_cn": description_cn,
            "def_kind": def_kind,
            "formula_expr": formula_expr,
            "composite_spec_json": composite_spec_json,
            "direction": direction,
            "minimum_decision_at": min_wave,
            "warmup_sessions": target_plugin.spec.warmup_sessions,
            "required_fields_json": req_fields,
            "formula_hash": target_plugin.spec.formula_hash,
        }
        return prepared, compiled_plugins

    def create_definition(
        self,
        payload: Mapping[str, Any],
        *,
        builtin_plugins: Sequence[FactorPlugin],
    ) -> tuple[dict[str, Any], tuple[FactorPlugin, ...]]:
        factor_id = str(payload.get("factor_id") or "").strip()
        existing = self.list_definitions(include_archived=True)
        if any(str(r["factor_id"]) == factor_id for r in existing):
            raise ResearchConflict(
                "CUSTOM_FACTOR_ALREADY_EXISTS",
                reasons=(f"自定义因子 {factor_id} 已存在，请更换标识或使用更新接口",),
            )
        prepared, plugins = self._validate_and_prepare(
            payload,
            factor_id=factor_id,
            existing_rows=existing,
            builtin_plugins=builtin_plugins,
        )
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO stock.custom_factor_defs (
                        factor_id, name_cn, group_cn, description_cn, def_kind,
                        formula_expr, composite_spec_json, direction,
                        minimum_decision_at, warmup_sessions, required_fields_json,
                        formula_hash
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s::jsonb, %s,
                        %s, %s, %s::jsonb,
                        %s
                    )
                    RETURNING
                        factor_id, name_cn, group_cn, description_cn, def_kind,
                        formula_expr, composite_spec_json, direction,
                        minimum_decision_at, warmup_sessions, required_fields_json,
                        formula_hash, is_archived, created_at, updated_at
                    """,
                    (
                        prepared["factor_id"],
                        prepared["name_cn"],
                        prepared["group_cn"],
                        prepared["description_cn"],
                        prepared["def_kind"],
                        prepared["formula_expr"],
                        (
                            _json_text(prepared["composite_spec_json"])
                            if prepared["composite_spec_json"] is not None
                            else None
                        ),
                        prepared["direction"],
                        prepared["minimum_decision_at"],
                        prepared["warmup_sessions"],
                        _json_text(prepared["required_fields_json"]),
                        prepared["formula_hash"],
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return _row_to_dict(row), plugins

    def update_definition(
        self,
        factor_id: str,
        payload: Mapping[str, Any],
        *,
        builtin_plugins: Sequence[FactorPlugin],
    ) -> tuple[dict[str, Any], tuple[FactorPlugin, ...]]:
        existing = self.list_definitions(include_archived=True)
        current = next((r for r in existing if str(r["factor_id"]) == factor_id), None)
        if current is None:
            raise KeyError(f"未找到自定义因子：{factor_id}")
        merged_payload = {
            "name_cn": payload.get("name_cn", current["name_cn"]),
            "group_cn": payload.get("group_cn", current["group_cn"]),
            "description_cn": payload.get("description_cn", current["description_cn"]),
            "def_kind": payload.get("def_kind", current["def_kind"]),
            "formula_expr": payload.get("formula_expr", current["formula_expr"]),
            "composite_spec": payload.get(
                "composite_spec",
                payload.get("composite_spec_json", current["composite_spec_json"]),
            ),
            "direction": payload.get("direction", current["direction"]),
        }
        prepared, plugins = self._validate_and_prepare(
            merged_payload,
            factor_id=factor_id,
            existing_rows=existing,
            builtin_plugins=builtin_plugins,
        )
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    UPDATE stock.custom_factor_defs
                    SET name_cn = %s,
                        group_cn = %s,
                        description_cn = %s,
                        def_kind = %s,
                        formula_expr = %s,
                        composite_spec_json = %s::jsonb,
                        direction = %s,
                        minimum_decision_at = %s,
                        warmup_sessions = %s,
                        required_fields_json = %s::jsonb,
                        formula_hash = %s,
                        is_archived = FALSE,
                        updated_at = NOW()
                    WHERE factor_id = %s
                    RETURNING
                        factor_id, name_cn, group_cn, description_cn, def_kind,
                        formula_expr, composite_spec_json, direction,
                        minimum_decision_at, warmup_sessions, required_fields_json,
                        formula_hash, is_archived, created_at, updated_at
                    """,
                    (
                        prepared["name_cn"],
                        prepared["group_cn"],
                        prepared["description_cn"],
                        prepared["def_kind"],
                        prepared["formula_expr"],
                        (
                            _json_text(prepared["composite_spec_json"])
                            if prepared["composite_spec_json"] is not None
                            else None
                        ),
                        prepared["direction"],
                        prepared["minimum_decision_at"],
                        prepared["warmup_sessions"],
                        _json_text(prepared["required_fields_json"]),
                        prepared["formula_hash"],
                        factor_id,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return _row_to_dict(row), plugins

    def delete_definition(
        self,
        factor_id: str,
        *,
        builtin_plugins: Sequence[FactorPlugin],
    ) -> tuple[FactorPlugin, ...]:
        existing = self.list_definitions(include_archived=False)
        if not any(str(r["factor_id"]) == factor_id for r in existing):
            raise KeyError(f"未找到活跃自定义因子：{factor_id}")
        remaining = [r for r in existing if str(r["factor_id"]) != factor_id]
        try:
            plugins = compile_custom_definitions(
                remaining, builtin_plugins=builtin_plugins
            )
        except ValueError as exc:
            raise ResearchConflict(
                "CUSTOM_FACTOR_IN_USE",
                reasons=(
                    f"存在下游自定义因子引用了 {factor_id}，请先修改或删除下游因子：{exc}",
                ),
            ) from exc
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM stock.custom_factor_defs WHERE factor_id = %s",
                    (factor_id,),
                )
            conn.commit()
        return plugins


__all__ = ["CustomFactorStore", "compile_custom_definitions"]
