"""原生插件协议及因子面板、输入版本证据的类型合同。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Protocol

import polars as pl

PANEL_KEYS = ("trade_date", "ts_code")
PANEL_SCHEMA = {"trade_date": pl.Date, "ts_code": pl.String, "factor_value": pl.Float64}


@dataclass(frozen=True, order=True)
class InputField:
    """明确列的权威表，避免同名列由读取端任意选择。"""

    table: str
    column: str


@dataclass(frozen=True)
class FactorParameter:
    name: str
    default: int
    minimum: int


@dataclass(frozen=True)
class FactorSpec:
    factor_id: str
    name_cn: str
    version: str
    formula_hash: str
    category: str
    default_stage: str
    direction: int
    window_type: str
    warmup_sessions: int
    required_fields: tuple[InputField, ...]
    depends_on: tuple[str, ...] = ()
    pit_price_mode: str | None = None
    params_schema: tuple[FactorParameter, ...] = ()
    actual_window_sessions: int = 0
    prior_session: bool = False
    group_cn: str = "基准核心"
    description_cn: str = ""
    formula_display: str = ""


@dataclass(frozen=True)
class FactorContext:
    """每次调用的独立帧句柄，只开放声明输入、上游因子与截至决策日的会话。"""

    as_of_date: date
    decision_at: str
    sessions: tuple[date, ...]
    inputs: Mapping[str, pl.DataFrame]
    dependencies: Mapping[str, pl.DataFrame]


class FactorPlugin(Protocol):
    spec: FactorSpec

    def compute(self, ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
        """返回 PANEL_SCHEMA 所列字段，可附加逐行 `incomplete_reason`。"""
        ...


@dataclass(frozen=True, order=True)
class InputVersion:
    """实际受读快照中指定日期、指定投影的内容版本。"""

    trade_date: date
    table: str
    columns: tuple[str, ...]
    content_hash: str


@dataclass(frozen=True)
class InputObservation:
    """上游不可变归档的观测记录。日级依据精度用 date 表达，不能签发严格 PIT。"""

    version: InputVersion
    origin_snapshot_seq: int
    schema_contract_version: str
    available_at: date | datetime
    evidence_source: str


@dataclass(frozen=True)
class InputEvidence:
    """由可信快照读端提供的观测记录与独立归档版本目录。"""

    observations: tuple[InputObservation, ...]
    origin_versions: Mapping[tuple[int, str], frozenset[InputVersion]]


@dataclass(frozen=True)
class FactorPanelResult:
    factor_id: str
    snapshot_seq: int
    schema_contract_version: str
    sample_origin: str
    as_of_date: date
    decision_at: str
    panel: pl.DataFrame
    events: pl.DataFrame
    signal_state: str
    pit_wave_tag: str
    coverage: Mapping[str, int]
    incomplete_reasons: Mapping[str, int]
    pit_rejections: Mapping[str, int]
    required_sessions: int
    available_sessions: int
    cache_hit: bool
    cache_key: str
    style_diagnostics: Mapping[date, Mapping[str, float | None]] = field(
        default_factory=dict
    )
