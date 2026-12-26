"""固定快照上的七步因子研究及影子观察池写入。"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import date
from threading import Event, Thread
from time import monotonic
from typing import Any

import polars as pl

from stock_a.pro_v2.backtest.experiment_store import (
    ExperimentEvidence,
    ExperimentStore,
    HoldoutSpec,
    ResearchConflict,
    ResearchIdentity,
    row_fingerprint,
)
from stock_a.pro_v2.backtest.portfolio_sim import (
    PortfolioOptions,
    PortfolioResult,
    evaluate_portfolio_snapshot,
)
from stock_a.pro_v2.compute.backtest_engine import (
    _extract_sse_open_sessions,
    _read_leased_table,
)
from stock_a.pro_v2.config import RegimeCalendarContract
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
from stock_a.pro_v2.factors.protocol import PANEL_KEYS, FactorPanelResult, InputEvidence
from stock_a.pro_v2.factors.registry import canonical_hash
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader, LeasedSnapshotCursor
from stock_a.pro_v2.lake.schemas import (
    FACTOR_SAMPLE_ORIGINS,
    PIT_WAVE_TAG_APPROX,
    PIT_WAVE_TAG_STRICT,
    PIT_WAVE_TAG_UNVERIFIED,
    SAMPLE_ORIGIN_REAL_LAKE,
)
from stock_a.pro_v2.scheduler.pg_state import PRO_V2_PUBLISH_LOCK_KEY


@dataclass(frozen=True)
class ResearchVariant:
    """预登记中只允许添加或删除一个注册依赖的消融插件。"""

    factor_id: str
    operation: str
    params: Mapping[str, int] | None = None


@dataclass(frozen=True)
class StudyOptions:
    start_date: date
    portfolio: PortfolioOptions
    top_k: int
    benchmark_index_code: str
    embargo_sessions: int = 0
    alpha: float = 0.05
    variants: tuple[ResearchVariant, ...] = ()

    def __post_init__(self) -> None:
        if (
            type(self.top_k) is not int
            or self.top_k <= 0
            or type(self.embargo_sessions) is not int
            or self.embargo_sessions < 0
            or not 0 < self.alpha < 1
            or not self.benchmark_index_code.strip()
            or self.portfolio.cost_multiplier != 1.0
            or self.portfolio.scale_stamp_duty
        ):
            raise ValueError(
                "研究组合的选入数量、禁隔期、显著性水平、宽指或单倍成本基线非法"
            )


@dataclass(frozen=True)
class ResearchRun:
    status: str
    experiment_id: int
    holdout_reuse_flag: bool = False
    shadow: bool = False
    reason: str | None = None


@dataclass(frozen=True)
class ShadowWatchResult:
    status: str
    watch_ids: tuple[int, ...]
    snapshot_seq: int
    shadow_experiment_id: int


class _LookaheadDetected(RuntimeError):
    pass


@contextmanager
def _research_lease(
    reader: DuckDBReader,
) -> Iterator[tuple[LeasedSnapshotCursor, Callable[[], None]]]:
    """研究超出短查询租期时续约同一个 UUID，失去保护即停止落账。"""
    with reader.leased_cursor() as snapshot:
        if snapshot.lease is None:
            yield snapshot, lambda: None
            return
        ttl = reader.config.duckdb.lease_ttl_seconds
        started = monotonic()
        stop, lost = Event(), Event()

        def keep_alive() -> None:
            nonlocal started
            while not stop.wait(ttl / 3):
                renewed_at = monotonic()
                try:
                    if not snapshot.renew():
                        lost.set()
                        return
                except Exception:
                    lost.set()
                    return
                started = renewed_at

        def require_alive() -> None:
            if lost.is_set() or monotonic() - started >= ttl:
                raise ResearchConflict("SNAPSHOT_LEASE_LOST")

        thread = Thread(target=keep_alive, name="pro-v2-research-lease", daemon=True)
        thread.start()
        try:
            yield snapshot, require_alive
        finally:
            stop.set()
            thread.join()


def _select_events(panel: FactorPanelResult, top_k: int) -> pl.DataFrame:
    return panel.events.filter(pl.col("factor_rank") <= top_k)


def _compare_prefix(
    full: pl.DataFrame, prefix: pl.DataFrame, cutoff: date, numeric: tuple[str, ...]
) -> bool:
    expected = full.filter(pl.col("trade_date") <= cutoff).sort(PANEL_KEYS)
    actual = prefix.sort(PANEL_KEYS)
    if expected.schema != actual.schema or expected.height != actual.height:
        return False
    if not expected.drop(*numeric).equals(actual.drop(*numeric)):
        return False
    for key in numeric:
        left, right = expected[key], actual[key]
        if not left.is_null().equals(right.is_null()):
            return False
        if ((left - right).abs().fill_null(0) > 1e-12).any():
            return False
    return True


def _future_truncation(
    full: FactorPanelResult, prefix: FactorPanelResult, cutoff: date
) -> None:
    if (
        full.decision_at != prefix.decision_at
        or full.snapshot_seq != prefix.snapshot_seq
        or full.schema_contract_version != prefix.schema_contract_version
        or not _compare_prefix(full.panel, prefix.panel, cutoff, ("factor_value",))
        or not _compare_prefix(
            full.events, prefix.events, cutoff, ("factor_value", "signal_score")
        )
    ):
        raise _LookaheadDetected(f"FUTURE_TRUNCATION_MISMATCH:{cutoff.isoformat()}")


def _sse_sessions(snapshot: LeasedSnapshotCursor) -> tuple[date, ...]:
    cal = _read_leased_table(
        snapshot,
        "dims/trade_cal",
        projected_columns=("trade_date", "exchange", "is_open"),
        where_sql="exchange = ?",
        params=("SSE",),
    )
    if cal is None:
        raise ValueError("固定快照缺官方 SSE 会话")
    return _extract_sse_open_sessions(cal)


def _train_boundaries(
    sessions: tuple[date, ...],
    plan: HoldoutSpec,
    start: date,
    embargo: int,
) -> tuple[date, date]:
    positions = {day: i for i, day in enumerate(sessions)}
    required = (
        start,
        plan.train_end_date,
        plan.validation_start_date,
        plan.validation_end_date,
        plan.oos_settlement_cutoff_date,
    )
    if any(day not in positions for day in required):
        raise ValueError("训练、留出与结清边界须落在固定快照的官方会话")
    end_index = positions[plan.validation_start_date] - embargo - 1
    if end_index < positions[start] or start > plan.train_end_date:
        raise ValueError("清洗与禁隔后的训练窗为空")
    settlement = sessions[end_index]
    return min(plan.train_end_date, settlement), settlement


def _declared_fields(
    engine: FactorEngine, identity: ResearchIdentity, neutralize: NeutralizeSpec | None
) -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                column
                for names in engine.projected_columns(
                    identity.factor_id,
                    identity.decision_at,
                    neutralize=neutralize,
                ).values()
                for column in names
            }
            - set(PANEL_KEYS)
        )
    )


def _panel(
    snapshot: LeasedSnapshotCursor,
    engine: FactorEngine,
    identity: ResearchIdentity,
    *,
    day: date,
    origin: str,
    evidence: InputEvidence | None,
    strict_pit: bool,
    neutralize: NeutralizeSpec | None,
) -> FactorPanelResult:
    return engine.evaluate_snapshot(
        snapshot,
        identity.factor_id,
        as_of_date=day,
        sample_origin=origin,
        decision_at=identity.decision_at,
        params=json.loads(identity.params_json),
        neutralize=neutralize,
        evidence=evidence,
        strict_pit=strict_pit,
        cache=False,
    )


def _simulate(
    snapshot: LeasedSnapshotCursor,
    panel: FactorPanelResult,
    options: StudyOptions,
    portfolio: PortfolioOptions,
    regime: RegimeCalendarContract,
    *,
    start: date,
    last_signal: date,
    settlement: date,
    fields: tuple[str, ...],
    engine: FactorEngine,
) -> PortfolioResult:
    result = evaluate_portfolio_snapshot(
        snapshot,
        options=portfolio,
        regime=regime,
        start_date=start,
        decision_end_date=last_signal,
        end_date=settlement,
        sample_origin=panel.sample_origin,
        events=_select_events(panel, options.top_k),
        declared_fields=fields,
        benchmark_index_code=options.benchmark_index_code,
        timeout_sec=None,
        real_lake_root=engine.lake_root,
    )
    if any(
        row.label_mature_date is not None and row.label_mature_date > settlement
        for row in result.positions
    ):
        raise _LookaheadDetected("LABEL_SETTLEMENT_BOUNDARY_VIOLATION")
    return result


def _summary(result: PortfolioResult) -> dict[str, Any]:
    return {
        "signal_state": result.signal_state,
        "counts": dict(result.counts),
        "benchmarks": {
            key: {name: value for name, value in baseline.items() if name != "returns"}
            for key, baseline in result.benchmarks.items()
        },
        "statistics": result.statistics,
        "last_maturity_date": max(
            (
                row.label_mature_date.isoformat()
                for row in result.positions
                if row.label_mature_date
            ),
            default=None,
        ),
    }


def _corrected_p(result: PortfolioResult, trials: int) -> float | None:
    hac = result.statistics.get("hac", {})
    widest = hac[max(hac)] if hac else None
    if widest is None or not math.isfinite(widest):
        return None
    # 双侧正态近似检验，使用最大带宽，按预登记的族预算进行 Bonferroni 校正。
    return min(1.0, trials * math.erfc(abs(widest) / math.sqrt(2)))


def _verdict(
    training: PortfolioResult,
    holdout: PortfolioResult,
    double: PortfolioResult,
    *,
    options: StudyOptions,
    plan: HoldoutSpec,
) -> tuple[str, str | None, float | None, bool]:
    pvalue = _corrected_p(holdout, plan.planned_trial_budget)
    double_passed = (
        double.statistics["status"] == "READY"
        and double.statistics.get("date_equal_return", 0) > 0
    )
    if pvalue is None or any(
        result.statistics["status"] != "READY" for result in (training, holdout, double)
    ):
        return (
            "INSUFFICIENT_EVIDENCE",
            "独立结清样本或稳健统计不足",
            pvalue,
            double_passed,
        )
    if (
        training.statistics.get("date_equal_return", 0) <= 0
        or holdout.statistics.get("date_equal_return", 0) <= 0
        or not double_passed
        or pvalue > options.alpha
    ):
        return "FAILED", "训练、留出、双倍成本或校正检验未通过", pvalue, double_passed
    return "PASSED", None, pvalue, double_passed


def _variant_identities(
    engine: FactorEngine,
    identity: ResearchIdentity,
    options: StudyOptions,
    neutralize: NeutralizeSpec | None,
) -> tuple[tuple[str, ResearchIdentity], ...]:
    base = set(engine.registry.order(identity.factor_id)[-1].spec.depends_on)
    variants = []
    seen = {identity.factor_id}
    for variant in options.variants:
        changed = set(engine.registry.order(variant.factor_id)[-1].spec.depends_on)
        one_add = changed > base and len(changed - base) == 1
        one_drop = changed < base and len(base - changed) == 1
        if variant.factor_id in seen or (variant.operation, True) not in (
            ("ADD_ONE", one_add),
            ("DROP_ONE", one_drop),
        ):
            raise ValueError("消融试验须使用不同插件且恰好增减一个注册依赖")
        seen.add(variant.factor_id)
        variants.append(
            (
                variant.operation,
                ResearchIdentity.from_registry(
                    engine.registry,
                    variant.factor_id,
                    identity.decision_at,
                    params=dict(variant.params or {}),
                    neutralize=neutralize,
                ),
            )
        )
    return tuple(variants)


def run_research(
    reader: DuckDBReader,
    store: ExperimentStore,
    engine: FactorEngine,
    *,
    factor_id: str,
    plan_id: int,
    options: StudyOptions,
    regime: RegimeCalendarContract,
    sample_origin: str,
    params: dict[str, int] | None = None,
    neutralize: NeutralizeSpec | None = None,
    evidence: InputEvidence | None = None,
    expected_snapshot_seq: int | None = None,
) -> ResearchRun:
    """固定一个快照，先检验和训练，再取得留出占用；结果落账后才返给调用方。"""
    portfolio = options.portfolio
    identity = ResearchIdentity.from_registry(
        engine.registry,
        factor_id,
        portfolio.decision_at,
        params=params,
        neutralize=neutralize,
    )
    plan = store.get_plan(plan_id)
    variants = _variant_identities(engine, identity, options, neutralize)
    if len(variants) + 1 > plan.planned_trial_budget:
        raise ValueError("原模型及消融次数超过预登记多重检验预算")
    if sample_origin not in FACTOR_SAMPLE_ORIGINS:
        raise ValueError("试验必须显式区分真实湖与合成样本")

    with _research_lease(reader) as (snapshot, require_alive):
        if (
            expected_snapshot_seq is not None
            and snapshot.snapshot_seq != expected_snapshot_seq
        ):
            raise ResearchConflict("SNAPSHOT_MISMATCH_CONFLICT")
        if sample_origin == SAMPLE_ORIGIN_REAL_LAKE and (
            engine.lake_root is None
            or snapshot.snapshot_root.resolve().parent
            != (engine.lake_root / "derived" / "snapshots").resolve()
        ):
            raise ValueError("REAL_LAKE 研究必须使用配置的正式快照目录")
        if (
            snapshot.latest_trade_date is None
            or plan.oos_settlement_cutoff_date > snapshot.latest_trade_date
        ):
            raise ValueError("留出结清截止超出锁定快照")

        config_hash = canonical_hash(
            [
                identity.fingerprint,
                options.start_date.isoformat(),
                asdict(portfolio),
                options.top_k,
                options.benchmark_index_code,
                options.embargo_sessions,
                options.alpha,
                sample_origin,
                snapshot.snapshot_dir,
                snapshot.schema_contract_version,
                [(operation, variant.fingerprint) for operation, variant in variants],
                {
                    key: value.isoformat() if isinstance(value, date) else value
                    for key, value in asdict(regime).items()
                },
            ]
        )
        previous = store.unchanged(
            identity, plan_id, snapshot.snapshot_seq, config_hash
        )
        if previous is not None:
            return ResearchRun("NO_CHANGE", previous)

        def result_evidence(
            status: str,
            reason: str | None,
            *,
            tag: str = PIT_WAVE_TAG_UNVERIFIED,
            metrics: dict[str, Any] | None = None,
            double: bool = False,
            leakage: bool = False,
        ) -> ExperimentEvidence:
            return ExperimentEvidence(
                snapshot.snapshot_seq,
                snapshot.snapshot_dir,
                snapshot.schema_contract_version,
                sample_origin,
                portfolio.corporate_action_mode,
                tag,
                portfolio.horizon,
                status,
                reason,
                metrics,
                double,
                leakage,
            )

        def measure_panel(which: ResearchIdentity, day: date) -> FactorPanelResult:
            panel = _panel(
                snapshot,
                engine,
                which,
                day=day,
                origin=sample_origin,
                evidence=evidence,
                strict_pit=portfolio.strict_pit,
                neutralize=neutralize,
            )
            require_alive()
            return panel

        sessions = _sse_sessions(snapshot)
        last_train_signal, train_settlement = _train_boundaries(
            sessions,
            plan,
            options.start_date,
            options.embargo_sessions,
        )
        fields = _declared_fields(engine, identity, neutralize)
        try:
            full = measure_panel(identity, plan.validation_end_date)
            trained = measure_panel(identity, last_train_signal)
            _future_truncation(full, trained, last_train_signal)
            _future_truncation(
                full,
                measure_panel(identity, plan.validation_start_date),
                plan.validation_start_date,
            )
            extra = []
            for operation, variant in variants:
                complete = measure_panel(variant, plan.validation_end_date)
                _future_truncation(
                    complete,
                    measure_panel(variant, last_train_signal),
                    last_train_signal,
                )
                extra.append((operation, variant, complete))
            training = _simulate(
                snapshot,
                trained,
                options,
                portfolio,
                regime,
                start=options.start_date,
                last_signal=last_train_signal,
                settlement=train_settlement,
                fields=fields,
                engine=engine,
            )
            require_alive()
        except _LookaheadDetected as failure:
            reservation = store.reserve(identity, plan_id, config_hash)
            reason = "HOLDOUT_WINDOW_REUSED" if reservation.reuse else str(failure)
            exp = store.record(
                identity,
                reservation,
                result_evidence("REJECTED", reason),
                exposed=False,
            )
            return ResearchRun(
                "REJECTED", exp.experiment_id, reservation.reuse, reason=reason
            )
        except Exception as failure:
            reservation = store.reserve(identity, plan_id, config_hash)
            reason = (
                "HOLDOUT_WINDOW_REUSED" if reservation.reuse else type(failure).__name__
            )
            status = "REJECTED" if reservation.reuse else "FAILED"
            store.record(
                identity, reservation, result_evidence(status, reason), exposed=False
            )
            raise

        reservation = store.reserve(identity, plan_id, config_hash)
        if reservation.reuse:
            reason = "HOLDOUT_WINDOW_REUSED"
            exp = store.record(
                identity,
                reservation,
                result_evidence("REJECTED", reason),
                exposed=False,
            )
            return ResearchRun("REJECTED", exp.experiment_id, True, reason=reason)

        def validate_panel(
            panel: FactorPanelResult,
            which: ResearchIdentity,
            execution: PortfolioOptions,
        ) -> PortfolioResult:
            result = _simulate(
                snapshot,
                panel,
                options,
                execution,
                regime,
                start=plan.validation_start_date,
                last_signal=plan.validation_end_date,
                settlement=plan.oos_settlement_cutoff_date,
                fields=_declared_fields(engine, which, neutralize),
                engine=engine,
            )
            require_alive()
            return result

        try:
            holdout = validate_panel(full, identity, portfolio)
            double_options = replace(
                portfolio, cost_multiplier=2.0, scale_stamp_duty=False
            )
            double = validate_panel(full, identity, double_options)
            comparisons = [
                {
                    "operation": operation,
                    "factor_id": variant.factor_id,
                    "result": _summary(validate_panel(panel, variant, portfolio)),
                }
                for operation, variant, panel in extra
            ]
            status, reason, pvalue, double_passed = _verdict(
                training,
                holdout,
                double,
                options=options,
                plan=plan,
            )
            metrics = {
                "training": _summary(training),
                "holdout": _summary(holdout),
                "double_cost": _summary(double),
                "train_last_decision": last_train_signal.isoformat(),
                "train_settlement_cutoff": train_settlement.isoformat(),
                "embargo_sessions": options.embargo_sessions,
                "adjusted_pvalue": pvalue,
                "multiple_testing": "BONFERRONI",
                "ablation_status": "READY" if comparisons else "NOT_RUN",
                "ablations": comparisons,
                "top_k": options.top_k,
                "strict_pit": portfolio.strict_pit,
            }
            require_alive()
        except _LookaheadDetected as failure:
            exp = store.record(
                identity,
                reservation,
                result_evidence("REJECTED", str(failure)),
                exposed=False,
            )
            return ResearchRun("REJECTED", exp.experiment_id, reason=str(failure))
        except Exception as failure:
            store.record(
                identity,
                reservation,
                result_evidence("FAILED", type(failure).__name__),
                exposed=False,
            )
            raise

        tags = set(
            _select_events(full, options.top_k).filter(
                pl.col("trade_date").is_between(
                    plan.validation_start_date, plan.validation_end_date
                )
            )["pit_wave_tag"]
        )
        tag = PIT_WAVE_TAG_UNVERIFIED
        if tags and PIT_WAVE_TAG_UNVERIFIED not in tags:
            tag = (
                PIT_WAVE_TAG_APPROX
                if PIT_WAVE_TAG_APPROX in tags
                else PIT_WAVE_TAG_STRICT
            )
        exp = store.record(
            identity,
            reservation,
            result_evidence(
                status,
                reason,
                tag=tag,
                metrics=metrics,
                double=double_passed,
                leakage=True,
            ),
            exposed=True,
            advance_shadow=status == "PASSED",
        )
        return ResearchRun(status, exp.experiment_id, shadow=exp.shadow, reason=reason)


def push_shadow_watch(
    reader: DuckDBReader,
    store: ExperimentStore,
    engine: FactorEngine,
    *,
    factor_id: str,
    trade_date: date,
    expected_shadow_experiment_id: int,
    expected_snapshot_seq: int | None = None,
    evidence: InputEvidence | None = None,
) -> ShadowWatchResult:
    state, exp = store.read_shadow(factor_id)
    if state["shadow_experiment_id"] != expected_shadow_experiment_id:
        raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")
    settings = json.loads(exp["neutralize_spec_json"])
    neutralize = NeutralizeSpec(**settings) if settings is not None else None
    metrics = json.loads(exp["metrics_summary"])
    identity = ResearchIdentity.from_registry(
        engine.registry,
        factor_id,
        state["decision_at"],
        params=json.loads(state["active_params_canonical_json"]),
        neutralize=neutralize,
    )
    if identity.fingerprint != row_fingerprint(state, active=True):
        raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")

    with _research_lease(reader) as (lease, require_alive):
        if (
            expected_snapshot_seq is not None
            and expected_snapshot_seq != lease.snapshot_seq
            or lease.latest_trade_date != trade_date
        ):
            raise ResearchConflict("SNAPSHOT_MISMATCH_CONFLICT")
        panel = _panel(
            lease,
            engine,
            identity,
            day=trade_date,
            origin=exp["sample_origin"],
            evidence=evidence,
            strict_pit=metrics["strict_pit"],
            neutralize=neutralize,
        )
        codes = _select_events(panel, metrics["top_k"]).filter(
            pl.col("trade_date") == trade_date
        )["ts_code"]
        rows = []
        if len(codes):
            prices = _read_leased_table(
                lease,
                "price_features_by_sym",
                projected_columns=("ts_code", "raw_close", "hfq_close", "bar_state"),
                where_sql="trade_date = ? AND ts_code IN (SELECT unnest(?))",
                params=(trade_date, codes.to_list()),
            )
            if (
                prices is None
                or prices["ts_code"].n_unique() != len(codes)
                or prices.height != len(codes)
            ):
                raise ResearchConflict("SHADOW_WATCH_PRICE_UNVERIFIED")
            for code, raw, hfq, bar_state in prices.iter_rows():
                if bar_state != "ACTUAL" or not all(
                    value is not None and math.isfinite(value) and value > 0
                    for value in (raw, hfq)
                ):
                    raise ResearchConflict("SHADOW_WATCH_PRICE_UNVERIFIED")
                rows.append((code, raw, hfq))

        ids = []
        with store.transaction() as cur:
            require_alive()
            cur.execute(
                "SELECT pg_advisory_xact_lock_shared(%s)", (PRO_V2_PUBLISH_LOCK_KEY,)
            )
            cur.execute(
                """SELECT snapshot_seq, active_snapshot_dir, schema_contract_version
                   FROM stock.active_snapshot WHERE singleton_id = 1 FOR SHARE"""
            )
            active = cur.fetchone()
            if not active or (
                active["snapshot_seq"],
                active["active_snapshot_dir"],
                active["schema_contract_version"],
            ) != (
                lease.snapshot_seq,
                lease.snapshot_dir,
                lease.schema_contract_version,
            ):
                raise ResearchConflict("SNAPSHOT_MISMATCH_CONFLICT")
            cur.execute(
                "SELECT * FROM stock.factor_registry_state WHERE factor_id = %s FOR SHARE",
                (factor_id,),
            )
            fresh = cur.fetchone()
            if not fresh or (
                fresh["current_stage"] != "SHADOW"
                or fresh["shadow_experiment_id"] != expected_shadow_experiment_id
                or row_fingerprint(fresh, active=True) != identity.fingerprint
            ):
                raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")
            reason = json.dumps(
                {
                    "factor_id": factor_id,
                    "version": identity.version,
                    "formula_hash": identity.formula_hash,
                    "shadow_experiment_id": expected_shadow_experiment_id,
                    "snapshot_seq": lease.snapshot_seq,
                },
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            for code, raw, hfq in rows:
                key = canonical_hash(
                    ["FACTOR_SIGNAL", factor_id, trade_date.isoformat(), code]
                )
                cur.execute(
                    """INSERT INTO stock.watch_pool (
                           ts_code, strategy_track, entry_source, strategy_id, entry_date,
                           entry_raw_close, entry_hfq_close, entry_reason, request_idempotency_key
                       ) VALUES (%s,'FACTOR_TRACK','FACTOR_SIGNAL',%s,%s,%s,%s,%s,%s)
                       ON CONFLICT DO NOTHING RETURNING watch_id""",
                    (code, factor_id, trade_date, raw, hfq, reason, key),
                )
                inserted = cur.fetchone()
                if inserted:
                    ids.append(inserted["watch_id"])
            require_alive()
        return ShadowWatchResult(
            "READY" if ids else "NO_CHANGE",
            tuple(ids),
            lease.snapshot_seq,
            expected_shadow_experiment_id,
        )
