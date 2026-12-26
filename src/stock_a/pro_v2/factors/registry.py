"""不可变原生因子注册、依赖求序与波段校验。"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from hashlib import sha256

from stock_a.pro_v2.compute.decision_contract import (
    DECISION_AT_ORDER,
    FIELD_EARLIEST_DECISION_AT,
    DecisionContractValidation,
    validate_decision_at_fields,
)
from stock_a.pro_v2.factors.protocol import PANEL_KEYS, FactorPlugin, InputField
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_NEXT_OPEN_0905,
    FACTOR_CATEGORIES,
    FACTOR_STAGES,
    FACTOR_WINDOW_TYPES,
    LAKE_TABLE_SCHEMAS,
    TABLE_REQUIRED_KEYS,
)


def canonical_hash(value: object) -> str:
    """给规范 JSON 生成稳定内容标识，保持参数键序无关。"""
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return sha256(encoded.encode("utf-8")).hexdigest()


class FactorRegistry:
    """批量装载声明，使重复、缺依赖与循环可以在启动时发现。"""

    def __init__(self, plugins: Iterable[FactorPlugin]) -> None:
        self._plugins: dict[str, FactorPlugin] = {}
        for plugin in plugins:
            spec = plugin.spec
            if (
                not re.fullmatch(r"[a-z][a-z0-9_]*", spec.factor_id)
                or spec.factor_id in self._plugins
            ):
                raise ValueError(f"无效或重复的因子 ID：{spec.factor_id}")
            if (
                spec.category not in FACTOR_CATEGORIES
                or spec.default_stage not in FACTOR_STAGES
                or spec.window_type not in FACTOR_WINDOW_TYPES
                or spec.direction not in (-1, 1)
                or spec.warmup_sessions < 0
                or not 0 <= spec.actual_window_sessions <= spec.warmup_sessions
                or not spec.version
                or not spec.name_cn
                or not re.fullmatch(r"[a-f0-9]{64}", spec.formula_hash)
            ):
                raise ValueError(f"因子声明不符合合同：{spec.factor_id}")
            if (not spec.required_fields and not spec.depends_on) or len(
                set(spec.depends_on)
            ) != len(spec.depends_on):
                raise ValueError(f"因子必须声明输入且不可重复依赖：{spec.factor_id}")
            validate_decision_at_fields(
                DECISION_AT_NEXT_OPEN_0905, (f.column for f in spec.required_fields)
            )
            for item in spec.required_fields:
                if (
                    item.table not in LAKE_TABLE_SCHEMAS
                    or set(TABLE_REQUIRED_KEYS[item.table]) != set(PANEL_KEYS)
                    or item.column not in LAKE_TABLE_SCHEMAS[item.table].names
                ):
                    raise ValueError(f"因子输入须指向已登记的个股日级权威列：{item}")
            if len({p.name for p in spec.params_schema}) != len(
                spec.params_schema
            ) or any(
                type(p.default) is not int or p.default < p.minimum
                for p in spec.params_schema
            ):
                raise ValueError(f"因子参数声明无效：{spec.factor_id}")
            self._plugins[spec.factor_id] = plugin
        for factor_id in self._plugins:
            self.order(factor_id)
            self.parameters(factor_id)

    @property
    def factor_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._plugins))

    def order(self, factor_id: str) -> tuple[FactorPlugin, ...]:
        ordered: dict[str, FactorPlugin] = {}
        visiting: set[str] = set()

        def visit(key: str) -> None:
            if key in visiting:
                raise ValueError(f"因子依赖成环：{key}")
            if key in ordered:
                return
            if key not in self._plugins:
                raise ValueError(f"因子未注册：{key}")
            plugin = self._plugins[key]
            visiting.add(key)
            for dependency in plugin.spec.depends_on:
                visit(dependency)
            visiting.remove(key)
            ordered[key] = plugin

        visit(factor_id)
        return tuple(ordered.values())

    def fields(self, factor_id: str) -> frozenset[InputField]:
        return frozenset(
            item for p in self.order(factor_id) for item in p.spec.required_fields
        )

    def minimum_decision_at(self, factor_id: str) -> str:
        return max(
            (
                FIELD_EARLIEST_DECISION_AT[item.column]
                for item in self.fields(factor_id)
            ),
            key=DECISION_AT_ORDER.__getitem__,
        )

    def validate_wave(
        self, factor_id: str, decision_at: str, extra_fields: Iterable[InputField] = ()
    ) -> DecisionContractValidation:
        return validate_decision_at_fields(
            decision_at,
            (item.column for item in self.fields(factor_id).union(extra_fields)),
            min_required_decision_at=self.minimum_decision_at(factor_id),
        )

    def parameters(
        self, factor_id: str, values: Mapping[str, int] | None = None
    ) -> dict[str, int]:
        declared = {}
        for plugin in self.order(factor_id):
            for item in plugin.spec.params_schema:
                if declared.setdefault(item.name, item) != item:
                    raise ValueError(f"因子依赖图存在互相冲突的参数声明：{item.name}")
        values = dict(values or {})
        if unknown := values.keys() - declared.keys():
            raise ValueError(f"未知因子参数：{sorted(unknown)}")
        resolved = {
            key: values.get(key, item.default) for key, item in declared.items()
        }
        for key, value in resolved.items():
            if type(value) is not int or value < declared[key].minimum:
                raise ValueError(
                    f"因子参数 {key} 必须为不小于 {declared[key].minimum} 的整数"
                )
        return resolved

    def upstream_versions_hash(self, factor_id: str) -> str:
        return canonical_hash(
            [
                (p.spec.factor_id, p.spec.version, p.spec.formula_hash)
                for p in self.order(factor_id)[:-1]
            ]
        )

    def downstream(self, factor_id: str) -> tuple[str, ...]:
        self.order(factor_id)
        return tuple(
            key
            for key in self.factor_ids
            if any(p.spec.factor_id == factor_id for p in self.order(key)[:-1])
        )
