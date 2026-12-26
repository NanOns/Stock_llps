"""受波段约束的因子执行、快照读取、纯面板缓存与重新取证。"""

from __future__ import annotations

import json
import os
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from types import MappingProxyType

import polars as pl

from stock_a.pro_v2.compute.decision_contract import (
    DecisionContractValidation,
    parse_evidence_timestamp_cst,
    resolve_decision_cutoff_at,
    verify_external_events_pit,
)
from stock_a.pro_v2.factors.neutralizer import (
    NeutralizeSpec,
    neutralize_section,
    top_k_style_drift,
)
from stock_a.pro_v2.factors.plugins import BUILTIN_PRO_V2_FACTORS
from stock_a.pro_v2.factors.protocol import (
    PANEL_KEYS,
    PANEL_SCHEMA,
    FactorContext,
    FactorPanelResult,
    FactorPlugin,
    InputEvidence,
    InputField,
    InputVersion,
)
from stock_a.pro_v2.factors.registry import FactorRegistry, canonical_hash
from stock_a.pro_v2.lake.duckdb_reader import LeasedSnapshotCursor
from stock_a.pro_v2.lake.schemas import (
    CURRENT_SCHEMA_CONTRACT_VERSION,
    DECISION_AT_EOD_1720,
    FACTOR_SAMPLE_ORIGINS,
    PIT_WAVE_TAG_APPROX,
    PIT_WAVE_TAG_STRICT,
    PIT_WAVE_TAG_UNVERIFIED,
    SAMPLE_ORIGIN_REAL_LAKE,
    SAMPLE_ORIGIN_SYNTHETIC_TEST,
    SIGNAL_STATE_INSUFFICIENT_INPUT,
    SIGNAL_STATE_LEGALLY_EMPTY,
    SIGNAL_STATE_READY,
    SIGNAL_STATE_WARMUP_NOT_READY,
    create_empty_polars_df,
)

_CALENDAR = "dims/trade_cal"
_PRICE = "price_features_by_sym"
_SECTION = "daily_cross_section"
_ROSTER = "is_research_universe"
_BAR = "bar_state"
_REASON = "incomplete_reason"
_VALUE = "factor_value"
_EVENT_SCHEMA = {
    **PANEL_SCHEMA,
    "signal_score": pl.Float64,
    "factor_rank": pl.UInt32,
    "available_at": pl.String,
    "evidence_source": pl.String,
    "pit_wave_tag": pl.String,
    "pit_reason": pl.String,
}


def _project(
    frame: pl.DataFrame, columns: tuple[str, ...], *, keys: tuple[str, ...]
) -> pl.DataFrame:
    out = frame.select(columns)
    casts = {
        name: pl.String for name, dtype in out.schema.items() if dtype == pl.Categorical
    }
    casts.update({key: pl.Date if key == "trade_date" else pl.String for key in keys})
    out = out.cast(casts)
    if (
        any(out[key].null_count() for key in keys)
        or out.select(keys).is_duplicated().any()
    ):
        raise ValueError(f"因子输入业务键缺失或重复：{keys}")
    return out.sort(keys)


def input_versions(table: str, frame: pl.DataFrame) -> tuple[InputVersion, ...]:
    """按日期为读取或归档的真实投影生成规范内容版本。列顺序与行顺序不改变版本。"""
    columns = tuple(sorted(frame.columns))
    keys = ("trade_date", "exchange") if table == _CALENDAR else PANEL_KEYS
    ordered = _project(frame, columns, keys=keys)
    # 类型、列序和逻辑值共同定义版本，避免 Arrow 缓冲区偏移和位图尾位参与指纹。
    layout = [(name, str(dtype)) for name, dtype in ordered.schema.items()]
    versions = []
    for day, group in ordered.partition_by("trade_date", as_dict=True).items():
        rows = [
            [
                0.0 if isinstance(value, float) and value == 0.0 else value
                for value in row
            ]
            for row in group.iter_rows()
        ]
        logical = json.dumps(
            ["factor-input-values-v1", layout, rows],
            ensure_ascii=False,
            separators=(",", ":"),
            default=date.isoformat,
        ).encode("utf-8")
        versions.append(
            InputVersion(day[0], table, columns, sha256(logical).hexdigest())
        )
    return tuple(versions)


def _projection(fields: Iterable[InputField]) -> dict[str, tuple[str, ...]]:
    tables: dict[str, set[str]] = defaultdict(set)
    for item in fields:
        tables[item.table].add(item.column)
    return {
        table: tuple(sorted(columns.union(PANEL_KEYS)))
        for table, columns in sorted(tables.items())
    }


def _calendar(frame: pl.DataFrame) -> pl.DataFrame:
    return _project(
        frame.filter((pl.col("exchange") == "SSE") & (pl.col("is_open") == 1)),
        ("trade_date", "exchange", "is_open"),
        keys=("trade_date", "exchange"),
    ).with_columns(pl.col("is_open").cast(pl.UInt8))


def _align(
    prices: pl.DataFrame, sections: pl.DataFrame, sessions: tuple[date, ...]
) -> pl.DataFrame:
    first_seen = (
        pl.concat([prices.select(PANEL_KEYS), sections.select(PANEL_KEYS)])
        .group_by("ts_code")
        .agg(pl.col("trade_date").min().alias("_first_input"))
    )
    calendar = pl.DataFrame({"trade_date": sessions}, schema={"trade_date": pl.Date})
    return (
        calendar.join(first_seen, how="cross")
        .filter(pl.col("trade_date") >= pl.col("_first_input"))
        .drop("_first_input")
        .join(
            prices,
            on=PANEL_KEYS,
            how="left",
            validate="1:1",
        )
        .with_columns(pl.col(_BAR).fill_null("DATA_MISSING"))
        .sort(["ts_code", "trade_date"])
    )


def _normalize_panel(frame: pl.DataFrame, base: pl.DataFrame) -> pl.DataFrame:
    if _REASON not in frame.columns:
        frame = frame.with_columns(pl.lit(None, dtype=pl.String).alias(_REASON))
    panel = _project(
        frame.cast({**PANEL_SCHEMA, _REASON: pl.String}),
        (*PANEL_SCHEMA, _REASON),
        keys=PANEL_KEYS,
    )
    if not panel.join(base.select(PANEL_KEYS), on=PANEL_KEYS, how="anti").is_empty():
        raise ValueError("因子输出含超出官方会话或证券输入的键")
    return (
        base.select(*PANEL_KEYS, _BAR)
        .join(panel, on=PANEL_KEYS, how="left", validate="1:1")
        .with_columns(
            pl.when((pl.col(_BAR) == "ACTUAL") & pl.col(_VALUE).is_finite())
            .then(pl.col(_VALUE))
            .alias(_VALUE),
        )
        .drop(_BAR)
        .sort(PANEL_KEYS)
    )


def _compute(
    order: tuple[FactorPlugin, ...],
    frames: Mapping[str, pl.DataFrame],
    base: pl.DataFrame,
    sessions: tuple[date, ...],
    as_of_date: date,
    wave: str,
    params: Mapping[str, int],
) -> pl.DataFrame:
    results = {}
    for plugin in order:
        spec = plugin.spec
        context = FactorContext(
            as_of_date,
            wave,
            sessions,
            MappingProxyType(
                {
                    table: frames[table].select(cols)
                    for table, cols in _projection(spec.required_fields).items()
                }
            ),
            MappingProxyType(
                {
                    key: results[key].select(PANEL_SCHEMA.keys())
                    for key in spec.depends_on
                }
            ),
        )
        local_params = MappingProxyType(
            {p.name: params[p.name] for p in spec.params_schema}
        )
        results[spec.factor_id] = _normalize_panel(
            plugin.compute(context, local_params), base
        )
    return results[order[-1].spec.factor_id]


def _apply_neutralizer(
    panel: pl.DataFrame, section: pl.DataFrame, spec: NeutralizeSpec
) -> pl.DataFrame:
    if panel.is_empty():
        return panel
    parts = []
    for day in panel.join(
        section, on=PANEL_KEYS, how="left", validate="1:1"
    ).partition_by("trade_date"):
        eligible = day.filter(pl.col(_ROSTER))
        adjusted = neutralize_section(eligible, spec)
        new_reason = (
            pl.col(_REASON)
            if adjusted.status == "READY"
            else pl.coalesce(_REASON, pl.lit(adjusted.status))
        )
        parts.append(
            day.select(*PANEL_KEYS, _REASON)
            .join(adjusted.values, on="ts_code", how="left", validate="1:1")
            .with_columns(
                pl.when(pl.col(_VALUE).is_null()).then(new_reason).alias(_REASON),
            )
        )
    return pl.concat(parts).sort(PANEL_KEYS)


def _window_requirements(
    order: tuple[FactorPlugin, ...],
    base: pl.DataFrame,
    sessions: tuple[date, ...],
    extra_tables: set[str],
) -> dict[date, dict[str, date]]:
    """逐日收集必要输入范围。日内按全投影取证以覆盖排名、横截面与资格。"""
    position = {day: index for index, day in enumerate(sessions)}
    actual = base.filter(pl.col(_BAR) == "ACTUAL")
    window_starts = {}
    requirements = {}
    for plugin in order:
        spec = plugin.spec
        count = spec.actual_window_sessions
        if count and count not in window_starts:
            window_starts[count] = dict(
                actual.select(
                    "trade_date",
                    pl.col("trade_date")
                    .shift(count - 1)
                    .over("ts_code")
                    .alias("first"),
                )
                .group_by("trade_date")
                .agg(pl.col("first").min())
                .iter_rows()
            )
        own_tables = {item.table for item in spec.required_fields}
        if count or spec.prior_session:
            own_tables.add(_PRICE)
        by_day = {}
        for day in sessions:
            if count:
                start = window_starts[count].get(day) or sessions[0]
            elif spec.window_type == "CROSS_SECTION":
                start = day
            elif spec.window_type in ("TECH_ACTUAL_R1", "CROSS_SESSION_R1"):
                start = sessions[
                    max(0, position[day] - max(0, spec.warmup_sessions - 1))
                ]
            else:
                start = sessions[0]
            if spec.prior_session:
                start = sessions[max(0, position[start] - 1)]
            spans = dict.fromkeys(own_tables, start)
            for parent in spec.depends_on:
                for upstream_day in sessions[position[start] : position[day] + 1]:
                    for table, since in requirements[parent][upstream_day].items():
                        spans[table] = min(spans.get(table, since), since)
            by_day[day] = spans
        requirements[spec.factor_id] = by_day
    result = requirements[order[-1].spec.factor_id]
    for day, spans in result.items():
        for table in extra_tables:
            spans.setdefault(table, day)
        spans[_CALENDAR] = min(spans.values(), default=day)
    return result


def _proof_index(
    evidence: InputEvidence | None,
    frames: Mapping[str, pl.DataFrame],
    snapshot_seq: int,
    schema_version: str,
) -> dict[tuple[str, date], tuple[datetime | None, str | None, str | None]]:
    """证据来自不可变观测归档，按实际投影内容版本核对。旧序号仅为范围上界。"""
    if evidence is None:
        return {}
    observations = defaultdict(list)
    for item in evidence.observations:
        if (
            item.schema_contract_version == schema_version
            and 0 < item.origin_snapshot_seq <= snapshot_seq
            and item.version
            in evidence.origin_versions.get(
                (item.origin_snapshot_seq, schema_version), ()
            )
        ):
            version = item.version
            observations[version.table, version.trade_date, version.columns].append(
                item
            )
    proof = {}
    for table, frame in frames.items():
        if not any(key[0] == table for key in observations):
            continue
        for actual in input_versions(table, frame):
            known = observations[table, actual.trade_date, actual.columns]
            matched = [
                item
                for item in known
                if item.version == actual and item.evidence_source.strip()
            ]
            by_capture = defaultdict(set)
            for item in matched:
                timestamp = parse_evidence_timestamp_cst(item.available_at)
                if timestamp is not None:
                    by_capture[
                        item.origin_snapshot_seq, item.evidence_source.strip()
                    ].add(timestamp)
            if any(len(stamps) > 1 for stamps in by_capture.values()):
                proof[table, actual.trade_date] = (
                    None,
                    None,
                    "INPUT_VERSION_TIMESTAMP_CONFLICT",
                )
            elif by_capture:
                timestamp, source = min(
                    (min(stamps), source) for (_, source), stamps in by_capture.items()
                )
                proof[table, actual.trade_date] = (timestamp, source, None)
            elif any(type(item.available_at) is date for item in matched):
                proof[table, actual.trade_date] = (
                    None,
                    None,
                    "DAY_LEVEL_EVIDENCE_ONLY",
                )
            elif known and not matched:
                proof[table, actual.trade_date] = (
                    None,
                    None,
                    "INPUT_VERSION_MISMATCH",
                )
    return proof


def _events(
    candidates: pl.DataFrame,
    order: tuple[FactorPlugin, ...],
    base: pl.DataFrame,
    frames: Mapping[str, pl.DataFrame],
    sessions: tuple[date, ...],
    cutoff_sessions: tuple[date, ...],
    contract: DecisionContractValidation,
    evidence: InputEvidence | None,
    snapshot_seq: int,
    schema_version: str,
    strict: bool,
) -> tuple[pl.DataFrame, Counter, str]:
    if candidates.is_empty():
        return pl.DataFrame(schema=_EVENT_SCHEMA), Counter(), PIT_WAVE_TAG_UNVERIFIED
    proof = _proof_index(evidence, frames, snapshot_seq, schema_version)
    requirements = (
        _window_requirements(order, base, sessions, {_PRICE, _SECTION}) if proof else {}
    )
    rejected: Counter = Counter()
    event_evidence = []
    for day, count in candidates.group_by("trade_date").len().iter_rows():
        spans = requirements.get(day, {})
        latest = None
        sources = set()
        flags = set()
        cutoff = resolve_decision_cutoff_at(day, contract.decision_at, cutoff_sessions)
        for table, first in spans.items():
            for input_date in sessions[
                bisect_left(sessions, first) : bisect_right(sessions, day)
            ]:
                timestamp, source, reason = proof.get(
                    (table, input_date),
                    (None, None, "INPUT_VERSION_LINEAGE_UNVERIFIED"),
                )
                if reason:
                    flags.add(reason)
                if timestamp is not None:
                    latest = max(timestamp, latest) if latest is not None else timestamp
                    sources.add(source)
        if latest is not None and cutoff is not None and latest > cutoff:
            rejected["LATE_EVENT_AFTER_CUTOFF"] += count
            continue
        reason = None
        tag = PIT_WAVE_TAG_STRICT
        if "INPUT_VERSION_TIMESTAMP_CONFLICT" in flags:
            reason, tag = "INPUT_VERSION_TIMESTAMP_CONFLICT", PIT_WAVE_TAG_UNVERIFIED
        elif "INPUT_VERSION_MISMATCH" in flags:
            reason, tag = "INPUT_VERSION_MISMATCH", PIT_WAVE_TAG_UNVERIFIED
        elif flags == {"DAY_LEVEL_EVIDENCE_ONLY"}:
            reason, tag = "DAY_LEVEL_EVIDENCE_ONLY", PIT_WAVE_TAG_APPROX
        elif latest is None or flags or cutoff is None:
            reason = (
                "DECISION_CUTOFF_UNRESOLVED"
                if cutoff is None
                else "INPUT_VERSION_LINEAGE_UNVERIFIED"
            )
            tag = (
                PIT_WAVE_TAG_APPROX
                if contract.approx_trigger_fields
                else PIT_WAVE_TAG_UNVERIFIED
            )
        if reason and strict:
            rejected[reason] += count
            continue
        event_evidence.append(
            (
                day,
                latest.isoformat() if not reason else None,
                " | ".join(sorted(sources)) if not reason else None,
                tag,
                reason,
            )
        )

    verified = pl.DataFrame(
        event_evidence,
        orient="row",
        schema={
            "trade_date": pl.Date,
            "available_at": pl.String,
            "evidence_source": pl.String,
            "pit_wave_tag": pl.String,
            "pit_reason": pl.String,
        },
    )
    joined = candidates.join(verified, on="trade_date", how="inner", validate="m:1")
    strict_rows = joined.filter(pl.col("pit_wave_tag") == PIT_WAVE_TAG_STRICT)
    approved, late, unverified, _ = verify_external_events_pit(
        strict_rows,
        key_col="ts_code",
        decision_at=contract.decision_at,
        sessions=cutoff_sessions,
        contract=contract,
        strict_pit=True,
    )
    if late:
        rejected["LATE_EVENT_AFTER_CUTOFF"] += late
    if unverified:
        rejected["INPUT_VERSION_LINEAGE_UNVERIFIED"] += unverified
    events = pl.concat(
        [
            strict_rows.join(approved, on=PANEL_KEYS, how="semi"),
            joined.filter(pl.col("pit_wave_tag") != PIT_WAVE_TAG_STRICT),
        ]
    )
    events = events.select(_EVENT_SCHEMA.keys()).sort(
        ["trade_date", "factor_rank", "ts_code"]
    )
    tags = set(events["pit_wave_tag"])
    tag = PIT_WAVE_TAG_UNVERIFIED
    if tags and PIT_WAVE_TAG_UNVERIFIED not in tags:
        tag = (
            PIT_WAVE_TAG_APPROX if PIT_WAVE_TAG_APPROX in tags else PIT_WAVE_TAG_STRICT
        )
    return events, rejected, tag


class FactorEngine:
    def __init__(
        self,
        registry: FactorRegistry | None = None,
        *,
        lake_root: Path | None = None,
        builtin_plugins: Iterable[FactorPlugin] | None = None,
    ) -> None:
        self._builtin_plugins: tuple[FactorPlugin, ...] = tuple(
            builtin_plugins if builtin_plugins is not None else BUILTIN_PRO_V2_FACTORS
        )
        self.registry = (
            registry if registry is not None else FactorRegistry(self._builtin_plugins)
        )
        self.lake_root = lake_root

    @property
    def builtin_plugins(self) -> tuple[FactorPlugin, ...]:
        return self._builtin_plugins

    def reload_custom_plugins(self, custom_plugins: Iterable[FactorPlugin]) -> None:
        """原子替换不可变 FactorRegistry，使新增/修改/删除的自定义因子立即全域生效。"""
        self.registry = FactorRegistry((*self._builtin_plugins, *custom_plugins))

    @staticmethod
    def _extra_fields(
        neutralize: NeutralizeSpec | None, top_k: int | None
    ) -> set[InputField]:
        extra = {InputField(_SECTION, _ROSTER), InputField(_PRICE, _BAR)}
        if neutralize is not None:
            if neutralize.industry:
                extra.add(InputField(_SECTION, "sw_l1_code"))
            if neutralize.size or (neutralize.weighted and neutralize.mode == "WLS"):
                extra.add(InputField(_SECTION, "circ_mv"))
        if top_k is not None:
            extra.update(
                InputField(_SECTION, column)
                for column in ("circ_mv", "raw_amount", "volatility20")
            )
        return extra

    def projected_columns(
        self,
        factor_id: str,
        decision_at: str,
        *,
        neutralize: NeutralizeSpec | None = None,
        top_k: int | None = None,
    ) -> dict[str, tuple[str, ...]]:
        extra = self._extra_fields(neutralize, top_k)
        self.registry.validate_wave(factor_id, decision_at, extra)
        return _projection(self.registry.fields(factor_id).union(extra))

    def evaluate_snapshot(
        self,
        snapshot: LeasedSnapshotCursor,
        factor_id: str,
        *,
        as_of_date: date,
        sample_origin: str,
        decision_at: str = DECISION_AT_EOD_1720,
        params: Mapping[str, int] | None = None,
        neutralize: NeutralizeSpec | None = None,
        top_k: int | None = None,
        evidence: InputEvidence | None = None,
        strict_pit: bool = True,
        cache: bool = False,
    ) -> FactorPanelResult:
        """在同一个正式快照游标上查询，物理投影排除未声明列和未来行情。"""
        if sample_origin not in FACTOR_SAMPLE_ORIGINS:
            raise ValueError("因子快照来源必须显式使用已登记的来源值")
        if sample_origin == SAMPLE_ORIGIN_REAL_LAKE and (
            self.lake_root is None
            or snapshot.snapshot_root.resolve().parent
            != (self.lake_root / "derived" / "snapshots").resolve()
        ):
            raise ValueError("REAL_LAKE 快照必须位于配置的正式快照目录")
        columns = self.projected_columns(
            factor_id, decision_at, neutralize=neutralize, top_k=top_k
        )
        if (
            snapshot.latest_trade_date is not None
            and as_of_date > snapshot.latest_trade_date
        ):
            raise ValueError("因子截止日超出所读快照的最新业务日")
        tables = {}
        for table, names in columns.items():
            if not snapshot.has_table(table):
                tables[table] = create_empty_polars_df(table).select(names)
                continue
            projection = ", ".join(f'"{name}"' for name in names)
            tables[table] = snapshot.cursor.execute(
                f"SELECT {projection} FROM {snapshot.read_parquet_sql(table)} WHERE trade_date <= ?",
                [as_of_date],
            ).pl()
        tables[_CALENDAR] = create_empty_polars_df(_CALENDAR)
        if snapshot.has_table(_CALENDAR):
            tables[_CALENDAR] = snapshot.cursor.execute(
                f"SELECT trade_date, exchange, is_open FROM {snapshot.read_parquet_sql(_CALENDAR)} WHERE exchange = ? AND is_open = 1",
                ["SSE"],
            ).pl()
        return self._evaluate(
            tables,
            factor_id,
            as_of_date,
            decision_at,
            snapshot.snapshot_seq,
            snapshot.schema_contract_version,
            sample_origin,
            params,
            neutralize,
            top_k,
            evidence,
            strict_pit,
            cache,
        )

    def evaluate_synthetic(
        self,
        tables: Mapping[str, pl.DataFrame],
        factor_id: str,
        *,
        as_of_date: date,
        snapshot_seq: int,
        decision_at: str = DECISION_AT_EOD_1720,
        params: Mapping[str, int] | None = None,
        neutralize: NeutralizeSpec | None = None,
        top_k: int | None = None,
        evidence: InputEvidence | None = None,
        strict_pit: bool = True,
        cache: bool = False,
    ) -> FactorPanelResult:
        """内存合成研究与回归验收，数据来源固定为 SYNTHETIC_TEST。"""
        return self._evaluate(
            tables,
            factor_id,
            as_of_date,
            decision_at,
            snapshot_seq,
            CURRENT_SCHEMA_CONTRACT_VERSION,
            SAMPLE_ORIGIN_SYNTHETIC_TEST,
            params,
            neutralize,
            top_k,
            evidence,
            strict_pit,
            cache,
        )

    def _evaluate(
        self,
        tables: Mapping[str, pl.DataFrame],
        factor_id: str,
        as_of_date: date,
        wave: str,
        snapshot_seq: int,
        schema_version: str,
        sample_origin: str,
        params: Mapping[str, int] | None,
        neutralize: NeutralizeSpec | None,
        top_k: int | None,
        evidence: InputEvidence | None,
        strict: bool,
        cache: bool,
    ) -> FactorPanelResult:
        if top_k is not None and top_k <= 0:
            raise ValueError("Top-K 必须为正数")
        order = self.registry.order(factor_id)
        spec = order[-1].spec
        params = self.registry.parameters(factor_id, params)
        contract = self.registry.validate_wave(
            factor_id, wave, self._extra_fields(neutralize, top_k)
        )
        columns = self.projected_columns(
            factor_id, contract.decision_at, neutralize=neutralize, top_k=top_k
        )
        calendar = _calendar(
            tables[_CALENDAR]
            if _CALENDAR in tables
            else create_empty_polars_df(_CALENDAR)
        )
        cutoff_sessions = tuple(calendar["trade_date"])
        days = calendar.filter(pl.col("trade_date") <= as_of_date)
        frames = {}
        for table, names in columns.items():
            source = tables[table] if table in tables else create_empty_polars_df(table)
            projected = source.select(names).filter(pl.col("trade_date") <= as_of_date)
            frames[table] = _project(
                projected.join(days.select("trade_date"), on="trade_date", how="semi"),
                names,
                keys=PANEL_KEYS,
            )
        first_date = min(
            (frame["trade_date"].min() for frame in frames.values() if frame.height),
            default=None,
        )
        sessions = tuple(
            day
            for day in days["trade_date"]
            if first_date is not None and day >= first_date
        )
        proof_frames = {
            table: frames[table].select(names)
            for table, names in self.projected_columns(
                factor_id, contract.decision_at, neutralize=neutralize
            ).items()
        }
        base = _align(frames[_PRICE], frames[_SECTION], sessions)
        required = max(p.spec.warmup_sessions for p in order)
        available = frames[_PRICE]["trade_date"].n_unique()
        # 快照与契约锁定真实输入。合成输入也须绑定内容，避免相同编号被测试复用。
        upstream = self.registry.upstream_versions_hash(factor_id)
        if sample_origin == SAMPLE_ORIGIN_SYNTHETIC_TEST and cache:
            upstream = canonical_hash(
                [
                    upstream,
                    [
                        v.content_hash
                        for t, f in proof_frames.items()
                        for v in input_versions(t, f)
                    ],
                    [day.isoformat() for day in sessions],
                ]
            )
        key = canonical_hash(
            [
                snapshot_seq,
                schema_version,
                contract.decision_at,
                spec.factor_id,
                spec.version,
                spec.formula_hash,
                canonical_hash(params),
                canonical_hash(asdict(neutralize) if neutralize else None),
                upstream,
                as_of_date.isoformat(),
            ]
        )
        if cache and self.lake_root is None:
            raise ValueError("开启因子缓存须配置受控 lake_root")
        path = (
            self.lake_root / "_factor_cache" / sample_origin / f"{key}.parquet"
            if cache
            else None
        )
        cache_hit = path is not None and path.is_file()
        incomplete = any(frame.is_empty() for frame in frames.values())
        if cache_hit:
            panel = _normalize_panel(pl.read_parquet(path), base)
        elif incomplete or not sessions:
            panel = _normalize_panel(pl.DataFrame(schema=PANEL_SCHEMA), base)
        else:
            panel = _compute(
                order,
                {**frames, _PRICE: base},
                base,
                sessions,
                as_of_date,
                contract.decision_at,
                params,
            )
            if neutralize is not None:
                panel = _apply_neutralizer(panel, frames[_SECTION], neutralize)
            if path is not None:
                _publish_cache(panel, path)

        joined = panel.join(
            frames[_SECTION].select(*PANEL_KEYS, _ROSTER),
            on=PANEL_KEYS,
            how="left",
            validate="1:1",
        )
        candidates = (
            joined.filter(pl.col(_ROSTER) & pl.col(_VALUE).is_finite())
            .select(*PANEL_SCHEMA)
            .with_columns(
                (pl.col(_VALUE) * spec.direction).alias("signal_score"),
            )
            .sort(
                ["trade_date", "signal_score", "ts_code"],
                descending=[False, True, False],
            )
            .with_columns(
                pl.col("ts_code").cum_count().over("trade_date").alias("factor_rank"),
            )
        )
        events, rejected, tag = _events(
            candidates,
            order,
            base,
            {**proof_frames, _CALENDAR: days},
            sessions,
            cutoff_sessions,
            contract,
            evidence,
            snapshot_seq,
            schema_version,
            strict,
        )
        diagnostics = {}
        if top_k is not None:
            for group in events.partition_by("trade_date"):
                day = group["trade_date"][0]
                population = frames[_SECTION].filter(
                    (pl.col("trade_date") == day) & pl.col(_ROSTER)
                )
                diagnostics[day] = top_k_style_drift(
                    population, group, top_k=top_k, direction=spec.direction
                )
        today = joined.filter(pl.col("trade_date") == as_of_date)
        today_research = today.filter(pl.col(_ROSTER))
        today_events = events.filter(pl.col("trade_date") == as_of_date).height
        reasons = Counter(
            today_research.filter(pl.col(_VALUE).is_null())[_REASON].fill_null(
                "ROLLING_OR_INPUT_INCOMPLETE"
            )
        )
        if incomplete or not sessions:
            state = SIGNAL_STATE_INSUFFICIENT_INPUT
        elif len(sessions) < required:
            state = SIGNAL_STATE_WARMUP_NOT_READY
        elif today_events:
            state = SIGNAL_STATE_READY
        elif (
            today.height
            and today[_ROSTER].null_count() == 0
            and not today_research.height
        ):
            state = SIGNAL_STATE_LEGALLY_EMPTY
        else:
            state = SIGNAL_STATE_INSUFFICIENT_INPUT
        coverage = {
            "population": today.height,
            "research": today_research.height,
            "finite": today_research[_VALUE].len()
            - today_research[_VALUE].null_count(),
            "candidates": candidates.height,
            "eligible_events": events.height,
            "eligible_on_as_of_date": today_events,
        }
        return FactorPanelResult(
            factor_id,
            snapshot_seq,
            schema_version,
            sample_origin,
            as_of_date,
            contract.decision_at,
            panel,
            events,
            state,
            tag,
            coverage,
            dict(reasons),
            dict(rejected),
            required,
            available,
            cache_hit,
            key,
            diagnostics,
        )


def _publish_cache(panel: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as handle:
        temporary = Path(handle.name)
    try:
        panel.write_parquet(temporary)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
