"""独立 PG 试验账本、留出窗占用与因子状态事务。"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass
from datetime import date
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row

from stock_a.pro_v2.config import ProV2Config
from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
from stock_a.pro_v2.factors.registry import FactorRegistry, canonical_hash
from stock_a.pro_v2.lake.schemas import (
    PIT_WAVE_TAG_STRICT,
    PIT_WAVE_TAG_UNVERIFIED,
    STRICT_DIVIDEND_CONTRACT_VERSIONS,
)
from stock_a.pro_v2.scheduler.pg_state import connect_v2

# 统一引用 schemas.STRICT_DIVIDEND_CONTRACT_VERSIONS（E06 登记 'v3.1'，自动拒斥旧版 'v3.0'/'v2.7'）
_VERIFIED_STRICT_DIVIDEND_CONTRACTS: frozenset[str] = STRICT_DIVIDEND_CONTRACT_VERSIONS
_STRICT_DIVIDEND = "STRICT_DIVIDEND_LEDGER"
_PASS = "PASSED"
_FINAL_STATES = {_PASS, "FAILED", "INSUFFICIENT_EVIDENCE", "REJECTED"}

_ACTIVE = (
    "active_version",
    "active_formula_hash",
    "active_params_hash",
    "active_neutralize_spec_hash",
    "active_upstream_versions_hash",
    "decision_at",
)
_EXPERIMENT = (
    "factor_version",
    "formula_hash",
    "params_hash",
    "neutralize_spec_hash",
    "upstream_versions_hash",
    "decision_at",
)


class ResearchConflict(RuntimeError):
    """留出窗、影子证据或晋级条件不满足。"""

    def __init__(self, code: str, *, reasons: tuple[str, ...] = ()) -> None:
        self.code = code
        self.reasons = reasons or (code,)
        super().__init__(code)


def _json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


@dataclass(frozen=True)
class ResearchIdentity:
    factor_id: str
    factor_name: str
    category: str
    direction: int
    version: str
    formula_hash: str
    params_json: str
    params_hash: str
    neutralize_json: str
    neutralize_hash: str
    upstream_hash: str
    decision_at: str

    @classmethod
    def from_registry(
        cls,
        registry: FactorRegistry,
        factor_id: str,
        decision_at: str,
        *,
        params: dict[str, int] | None = None,
        neutralize: NeutralizeSpec | None = None,
    ) -> ResearchIdentity:
        spec = registry.order(factor_id)[-1].spec
        canonical = registry.parameters(factor_id, params)
        contract = registry.validate_wave(factor_id, decision_at)
        styles = asdict(neutralize) if neutralize is not None else None
        return cls(
            spec.factor_id,
            spec.name_cn,
            spec.category,
            spec.direction,
            spec.version,
            spec.formula_hash,
            _json(canonical),
            canonical_hash(canonical),
            _json(styles),
            canonical_hash(styles),
            registry.upstream_versions_hash(factor_id),
            contract.decision_at,
        )

    @property
    def fingerprint(self) -> tuple[str, ...]:
        return (
            self.factor_id,
            self.version,
            self.formula_hash,
            self.params_hash,
            self.neutralize_hash,
            self.upstream_hash,
            self.decision_at,
        )


@dataclass(frozen=True)
class HoldoutSpec:
    objective_key: str
    train_end_date: date
    validation_start_date: date
    validation_end_date: date
    oos_settlement_cutoff_date: date
    planned_trial_budget: int

    def __post_init__(self) -> None:
        if (
            not self.objective_key.strip()
            or type(self.planned_trial_budget) is not int
            or self.planned_trial_budget <= 0
            or not self.train_end_date
            < self.validation_start_date
            <= self.validation_end_date
            <= self.oos_settlement_cutoff_date
        ):
            raise ValueError("留出预登记日期、目标或预算无效")


@dataclass(frozen=True)
class Reservation:
    plan_id: int
    trial_seq: int | None
    token: UUID | None
    config_hash: str
    started_stage: str
    reuse: bool


@dataclass(frozen=True)
class ExperimentEvidence:
    snapshot_seq: int
    snapshot_id: str
    schema_contract_version: str
    sample_origin: str
    corporate_action_mode: str
    pit_wave_tag: str
    horizon_sessions: int
    status: str
    failure_reason: str | None
    metrics: dict[str, Any] | None
    double_cost_passed: bool
    leakage_check_passed: bool


@dataclass(frozen=True)
class ExperimentRecord:
    experiment_id: int
    shadow: bool


def row_fingerprint(row: dict[str, Any], *, active: bool) -> tuple[str, ...]:
    return (
        row["factor_id"],
        *(row[key] for key in (_ACTIVE if active else _EXPERIMENT)),
    )


def _locked_row(cur: Any, table: str, key: str, value: Any) -> dict[str, Any]:
    # 表和列仅由本模块的固定调用点给出。
    cur.execute(f"SELECT * FROM stock.{table} WHERE {key} = %s FOR UPDATE", (value,))
    row = cur.fetchone()
    if row is None:
        raise ResearchConflict("RESEARCH_RECORD_NOT_FOUND")
    return row


def _ensure_database(cur: Any) -> None:
    cur.execute(
        "SELECT current_database() AS database, current_setting('transaction_isolation') AS isolation"
    )
    connection = cur.fetchone()
    if connection["database"] != "stock_a_v2":
        raise RuntimeError("因子研究账本只允许连接 stock_a_v2")
    if connection["isolation"] != "read committed":
        raise RuntimeError("留出窗事务须在取得锁后看到其他计划已提交的占用")


def _scope_lock(cur: Any, factor_id: str, objective: str) -> dict[str, Any]:
    cur.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (_json(["stock.factor_holdout_plans", factor_id, objective]),),
    )
    return _locked_row(cur, "factor_registry_state", "factor_id", factor_id)


def _overlap(
    cur: Any, factor_id: str, plan: HoldoutSpec, except_id: int | None = None
) -> bool:
    # 从首个留出决策至最后允许结清的证券收益区间均属于访问范围。
    cur.execute(
        """
        SELECT status, holdout_consumed FROM stock.factor_holdout_plans
        WHERE factor_id = %s AND objective_key = %s
          AND (%s::bigint IS NULL OR plan_id <> %s)
          AND validation_start_date <= %s AND oos_settlement_cutoff_date >= %s
          AND (status IN ('IN_PROGRESS', 'HOLDOUT_CONSUMED') OR holdout_consumed)
        """,
        (
            factor_id,
            plan.objective_key,
            except_id,
            except_id,
            plan.oos_settlement_cutoff_date,
            plan.validation_start_date,
        ),
    )
    rows = cur.fetchall()
    if any(row["status"] == "IN_PROGRESS" for row in rows):
        raise ResearchConflict("HOLDOUT_WINDOW_IN_PROGRESS_CONFLICT")
    return any(
        row["holdout_consumed"] or row["status"] == "HOLDOUT_CONSUMED" for row in rows
    )


def _plan_spec(row: dict[str, Any]) -> HoldoutSpec:
    return HoldoutSpec(
        row["objective_key"],
        row["train_end_date"],
        row["validation_start_date"],
        row["validation_end_date"],
        row["oos_settlement_cutoff_date"],
        row["planned_trial_budget"],
    )


def _quality_eligible(evidence: ExperimentEvidence) -> bool:
    return (
        evidence.status == _PASS
        and evidence.double_cost_passed
        and evidence.leakage_check_passed
        and evidence.pit_wave_tag == PIT_WAVE_TAG_STRICT
        and evidence.sample_origin == "REAL_LAKE"
        and evidence.corporate_action_mode == _STRICT_DIVIDEND
        and evidence.schema_contract_version in _VERIFIED_STRICT_DIVIDEND_CONTRACTS
        and evidence.snapshot_seq > 0
    )


def _verified_strict_contract(cur: Any, schema_version: str) -> bool:
    if schema_version not in _VERIFIED_STRICT_DIVIDEND_CONTRACTS:
        return False
    cur.execute(
        """SELECT 1 FROM stock.job_runs WHERE job_kind = 'STAGE2_SHORT_WINDOW'
           AND status = 'SUCCESS' AND gate_verified IS TRUE
           AND snapshot_seq_after > 0 AND schema_contract_version = %s LIMIT 1""",
        (schema_version,),
    )
    return cur.fetchone() is not None


class ExperimentStore:
    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
        connection: Callable[[], AbstractContextManager[psycopg.Connection[Any]]]
        | None = None,
    ) -> None:
        self._config = config
        self._dsn = dsn
        self._custom_connection = connection is not None
        self._connection = connection or (
            lambda: connect_v2(config=config, dsn=dsn, read_only=False)
        )

    @contextmanager
    def _read_cursor(self) -> Iterator[Any]:
        if self._custom_connection:
            with self._connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                _ensure_database(cur)
                yield cur
        else:
            with (
                connect_v2(config=self._config, dsn=self._dsn, read_only=True) as conn,
                conn.cursor(row_factory=dict_row) as cur,
            ):
                _ensure_database(cur)
                yield cur

    def read_ledger(
        self,
        *,
        factor_id: str | None = None,
        page: int = 1,
        page_size: int = 50,
    ) -> dict[str, Any]:
        with self._read_cursor() as cur:
            cur.execute(
                """SELECT factor_id, current_stage, active_version, decision_at,
                          shadow_experiment_id, active_params_canonical_json
                   FROM stock.factor_registry_state ORDER BY factor_id"""
            )
            states = {row["factor_id"]: row for row in cur.fetchall()}
            condition = "factor_id=%s" if factor_id else "factor_id IS NOT NULL"
            args = (factor_id,) if factor_id else ()
            cur.execute(
                f"SELECT count(*) AS total FROM stock.factor_experiments WHERE {condition}",
                args,
            )
            total = cur.fetchone()["total"]
            cur.execute(
                f"""SELECT experiment_id, factor_id, stage, status, sample_origin, holdout_plan_id,
                           snapshot_seq, decision_at, promotion_eligible, holdout_reuse_flag,
                           failure_reason, created_at
                    FROM stock.factor_experiments WHERE {condition}
                    ORDER BY experiment_id DESC LIMIT %s OFFSET %s""",
                (*args, page_size, (page - 1) * page_size),
            )
            trials = cur.fetchall()
            cur.execute(
                f"""SELECT plan_id, factor_id, objective_key, train_end_date, validation_start_date,
                           validation_end_date, oos_settlement_cutoff_date, planned_trial_budget,
                           consumed_trials, status, holdout_consumed
                    FROM stock.factor_holdout_plans WHERE {condition}
                    ORDER BY plan_id DESC LIMIT %s OFFSET %s""",
                (*args, page_size, (page - 1) * page_size),
            )
            return {
                "states": states,
                "experiments": trials,
                "total_count": total,
                "holdout_plans": cur.fetchall(),
            }

    @contextmanager
    def transaction(self) -> Iterator[Any]:
        """提供同一写事务，外置验收可用最外层回滚包裹。"""
        with (
            self._connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=dict_row) as cur,
        ):
            _ensure_database(cur)
            yield cur

    def register_plan(self, identity: ResearchIdentity, plan: HoldoutSpec) -> int:
        with self.transaction() as cur:
            cur.execute(
                """
                INSERT INTO stock.factor_registry_state (
                    factor_id, factor_name, category, active_version, active_formula_hash,
                    active_params_canonical_json, active_params_hash, active_neutralize_spec_hash,
                    active_upstream_versions_hash, decision_at
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (factor_id) DO NOTHING
                """,
                (
                    identity.factor_id,
                    identity.factor_name,
                    identity.category,
                    identity.version,
                    identity.formula_hash,
                    identity.params_json,
                    identity.params_hash,
                    identity.neutralize_hash,
                    identity.upstream_hash,
                    identity.decision_at,
                ),
            )
            _scope_lock(cur, identity.factor_id, plan.objective_key)
            _overlap(cur, identity.factor_id, plan)
            cur.execute(
                """
                INSERT INTO stock.factor_holdout_plans (
                    factor_id, objective_key, formula_hash, train_end_date, validation_start_date,
                    validation_end_date, oos_settlement_cutoff_date, planned_trial_budget
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING plan_id
                """,
                (
                    identity.factor_id,
                    plan.objective_key,
                    identity.formula_hash,
                    plan.train_end_date,
                    plan.validation_start_date,
                    plan.validation_end_date,
                    plan.oos_settlement_cutoff_date,
                    plan.planned_trial_budget,
                ),
            )
            return cur.fetchone()["plan_id"]

    def get_plan(self, plan_id: int) -> HoldoutSpec:
        with self.transaction() as cur:
            cur.execute(
                "SELECT * FROM stock.factor_holdout_plans WHERE plan_id = %s",
                (plan_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise ResearchConflict("RESEARCH_RECORD_NOT_FOUND")
            return _plan_spec(row)

    @staticmethod
    def _lock_plan(
        cur: Any, identity: ResearchIdentity, plan_id: int
    ) -> tuple[dict, dict]:
        cur.execute(
            "SELECT factor_id, objective_key FROM stock.factor_holdout_plans WHERE plan_id = %s",
            (plan_id,),
        )
        plan = cur.fetchone()
        if plan is None or plan["factor_id"] != identity.factor_id:
            raise ResearchConflict("HOLDOUT_PLAN_FACTOR_MISMATCH")
        state = _scope_lock(cur, identity.factor_id, plan["objective_key"])
        row = _locked_row(cur, "factor_holdout_plans", "plan_id", plan_id)
        return state, row

    def reserve(
        self, identity: ResearchIdentity, plan_id: int, config_hash: str
    ) -> Reservation:
        with self.transaction() as cur:
            state, row = self._lock_plan(cur, identity, plan_id)
            stage = state["current_stage"]
            reused = _overlap(cur, identity.factor_id, _plan_spec(row), plan_id)
            if reused or row["holdout_consumed"]:
                return Reservation(plan_id, None, None, config_hash, stage, True)
            if row["status"] == "IN_PROGRESS":
                raise ResearchConflict("HOLDOUT_WINDOW_IN_PROGRESS_CONFLICT")
            if row["formula_hash"] != identity.formula_hash:
                raise ResearchConflict("HOLDOUT_PLAN_FORMULA_MISMATCH")
            if row["status"] not in {"OPEN", "FAILED_UNEXPOSED"}:
                raise ResearchConflict("HOLDOUT_PLAN_NOT_AVAILABLE")
            retry = row["status"] == "FAILED_UNEXPOSED"
            identity_hash = canonical_hash(identity.fingerprint)
            if retry and (
                config_hash != row["trial_config_hash"]
                or identity_hash != row["trial_identity_hash"]
            ):
                raise ResearchConflict("HOLDOUT_RETRY_CONFIG_MISMATCH")
            seq = row["consumed_trials"] + int(not retry)
            if seq > row["planned_trial_budget"]:
                raise ResearchConflict("HOLDOUT_TRIAL_BUDGET_EXHAUSTED")
            token = uuid4()
            cur.execute(
                """UPDATE stock.factor_holdout_plans SET status = 'IN_PROGRESS', reservation_token = %s,
                   consumed_trials = %s, trial_config_hash = %s, trial_identity_hash = %s,
                   started_at = NOW(), updated_at = NOW()
                   WHERE plan_id = %s""",
                (token, seq, config_hash, identity_hash, plan_id),
            )
            return Reservation(plan_id, seq, token, config_hash, stage, False)

    @staticmethod
    def _require_reservation(
        plan: dict[str, Any], reservation: Reservation, identity: ResearchIdentity
    ) -> None:
        if (
            plan["status"] != "IN_PROGRESS"
            or plan["reservation_token"] != reservation.token
            or plan["trial_config_hash"] != reservation.config_hash
            or plan["consumed_trials"] != reservation.trial_seq
        ):
            raise ResearchConflict("HOLDOUT_RESERVATION_CHANGED")
        if plan["trial_identity_hash"] != canonical_hash(identity.fingerprint):
            raise ResearchConflict("HOLDOUT_RESERVATION_IDENTITY_MISMATCH")

    def recover_unexposed(
        self,
        identity: ResearchIdentity,
        reservation: Reservation,
        *,
        stopped_and_unexposed: bool,
    ) -> None:
        if stopped_and_unexposed is not True or reservation.reuse:
            raise ResearchConflict("HOLDOUT_RECOVERY_REQUIRES_STOPPED_UNEXPOSED_WORKER")
        with self.transaction() as cur:
            _, plan = self._lock_plan(cur, identity, reservation.plan_id)
            self._require_reservation(plan, reservation, identity)
            cur.execute(
                """SELECT 1 FROM stock.factor_experiments
                   WHERE holdout_plan_id = %s AND trial_seq_in_plan = %s""",
                (reservation.plan_id, reservation.trial_seq),
            )
            if cur.fetchone() is not None:
                raise ResearchConflict("HOLDOUT_ALREADY_EXPOSED")
            cur.execute(
                """UPDATE stock.factor_holdout_plans SET status = 'FAILED_UNEXPOSED',
                   reservation_token = NULL, updated_at = NOW() WHERE plan_id = %s""",
                (reservation.plan_id,),
            )

    def interrupted_reservation(
        self, identity: ResearchIdentity, plan_id: int
    ) -> Reservation:
        with self.transaction() as cur:
            state, row = self._lock_plan(cur, identity, plan_id)
            if row["status"] != "IN_PROGRESS":
                raise ResearchConflict("HOLDOUT_RESERVATION_CHANGED")
            if row["trial_identity_hash"] != canonical_hash(identity.fingerprint):
                raise ResearchConflict("HOLDOUT_RESERVATION_IDENTITY_MISMATCH")
            return Reservation(
                plan_id,
                row["consumed_trials"],
                row["reservation_token"],
                row["trial_config_hash"],
                state["current_stage"],
                False,
            )

    def unchanged(
        self,
        identity: ResearchIdentity,
        plan_id: int,
        snapshot_seq: int,
        config_hash: str,
    ) -> int | None:
        with self.transaction() as cur:
            cur.execute(
                """SELECT e.* FROM stock.factor_holdout_plans p
                   JOIN stock.factor_experiments e ON e.experiment_id = p.holdout_consumed_experiment_id
                   WHERE p.plan_id = %s AND p.trial_config_hash = %s AND e.snapshot_seq = %s""",
                (plan_id, config_hash, snapshot_seq),
            )
            row = cur.fetchone()
            return (
                row["experiment_id"]
                if row and row_fingerprint(row, active=False) == identity.fingerprint
                else None
            )

    def record(
        self,
        identity: ResearchIdentity,
        reservation: Reservation,
        evidence: ExperimentEvidence,
        *,
        exposed: bool,
        advance_shadow: bool = False,
    ) -> ExperimentRecord:
        if evidence.status not in _FINAL_STATES:
            raise ValueError("试验结论不是已登记终态")
        if (
            reservation.reuse
            and (
                exposed or evidence.status != "REJECTED" or evidence.metrics is not None
            )
            or not exposed
            and (evidence.status == _PASS or evidence.metrics is not None)
            or advance_shadow
            and evidence.status != _PASS
        ):
            raise ValueError("只有正式留出评估可产出通过或暴露指标")
        with self.transaction() as cur:
            _, plan = self._lock_plan(cur, identity, reservation.plan_id)
            if reservation.reuse:
                reused = _overlap(
                    cur, identity.factor_id, _plan_spec(plan), reservation.plan_id
                )
                if not (plan["holdout_consumed"] or reused):
                    raise ResearchConflict("HOLDOUT_REUSE_EVIDENCE_MISSING")
            else:
                self._require_reservation(plan, reservation, identity)
            eligible = exposed and not reservation.reuse and _quality_eligible(evidence)
            eligible = eligible and _verified_strict_contract(
                cur, evidence.schema_contract_version
            )
            cur.execute(
                """
                INSERT INTO stock.factor_experiments (
                    factor_name, category, stage, expression_text, direction, horizon_sessions, train_end_date,
                    validation_start_date, validation_end_date, status, failure_reason, metrics_summary,
                    factor_id, objective_key, factor_version, formula_hash, params_canonical_json, params_hash,
                    neutralize_spec_hash, neutralize_spec_json, upstream_versions_hash, decision_at, engine_mode,
                    pit_wave_tag, corporate_action_mode, sample_origin, snapshot_seq, snapshot_id,
                    schema_contract_version, holdout_plan_id, oos_settlement_cutoff_date, trial_seq_in_plan,
                    holdout_reuse_flag, multiple_testing_trials, double_cost_passed, leakage_check_passed,
                    promotion_eligible
                ) VALUES (
                    %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                    'RESEARCH_PIPELINE',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                ) RETURNING experiment_id
                """,
                (
                    identity.factor_name,
                    identity.category,
                    reservation.started_stage,
                    identity.factor_id,
                    identity.direction,
                    evidence.horizon_sessions,
                    plan["train_end_date"],
                    plan["validation_start_date"],
                    plan["validation_end_date"],
                    evidence.status,
                    evidence.failure_reason,
                    _json(evidence.metrics) if evidence.metrics is not None else None,
                    identity.factor_id,
                    plan["objective_key"],
                    identity.version,
                    identity.formula_hash,
                    identity.params_json,
                    identity.params_hash,
                    identity.neutralize_hash,
                    identity.neutralize_json,
                    identity.upstream_hash,
                    identity.decision_at,
                    evidence.pit_wave_tag,
                    evidence.corporate_action_mode,
                    evidence.sample_origin,
                    evidence.snapshot_seq,
                    evidence.snapshot_id,
                    evidence.schema_contract_version,
                    plan["plan_id"],
                    plan["oos_settlement_cutoff_date"],
                    reservation.trial_seq if exposed else None,
                    reservation.reuse,
                    plan["planned_trial_budget"],
                    evidence.double_cost_passed,
                    evidence.leakage_check_passed,
                    eligible,
                ),
            )
            exp_id = cur.fetchone()["experiment_id"]
            if not reservation.reuse:
                cur.execute(
                    """UPDATE stock.factor_holdout_plans SET status = %s, holdout_consumed = %s,
                       holdout_consumed_experiment_id = %s, reservation_token = NULL, updated_at = NOW()
                       WHERE plan_id = %s""",
                    (
                        "HOLDOUT_CONSUMED" if exposed else "FAILED_UNEXPOSED",
                        exposed,
                        exp_id if exposed else None,
                        plan["plan_id"],
                    ),
                )
            shadow = advance_shadow and self._enter_shadow(cur, identity, exp_id)
            return ExperimentRecord(exp_id, shadow)

    def _bound_trial(
        self, cur: Any, identity: ResearchIdentity, experiment_id: int
    ) -> tuple[dict, dict, dict]:
        state = _locked_row(
            cur, "factor_registry_state", "factor_id", identity.factor_id
        )
        exp = _locked_row(cur, "factor_experiments", "experiment_id", experiment_id)
        if (
            row_fingerprint(exp, active=False) != identity.fingerprint
            or exp["holdout_plan_id"] is None
        ):
            raise ResearchConflict("EXPERIMENT_CONFIGURATION_MISMATCH")
        plan = _locked_row(
            cur, "factor_holdout_plans", "plan_id", exp["holdout_plan_id"]
        )
        if (
            not plan["holdout_consumed"]
            or plan["status"] != "HOLDOUT_CONSUMED"
            or plan["holdout_consumed_experiment_id"] != experiment_id
            or plan["factor_id"] != identity.factor_id
            or plan["objective_key"] != exp["objective_key"]
            or plan["formula_hash"] != identity.formula_hash
            or plan["trial_identity_hash"] != canonical_hash(identity.fingerprint)
            or exp["holdout_reuse_flag"] is not False
            or exp["oos_settlement_cutoff_date"] != plan["oos_settlement_cutoff_date"]
            or exp["status"] != _PASS
            or not exp["double_cost_passed"]
            or not exp["leakage_check_passed"]
        ):
            raise ResearchConflict("EXPERIMENT_EVIDENCE_NOT_PASSED")
        return state, exp, plan

    def enter_shadow(self, identity: ResearchIdentity, experiment_id: int) -> None:
        with self.transaction() as cur:
            if not self._enter_shadow(cur, identity, experiment_id):
                raise ResearchConflict("FACTOR_STAGE_TRANSITION_INVALID")

    def _enter_shadow(
        self, cur: Any, identity: ResearchIdentity, experiment_id: int
    ) -> bool:
        state, _, _ = self._bound_trial(cur, identity, experiment_id)
        if state["current_stage"] == "RETIRED" or (
            state["current_stage"] == "PRODUCTION"
            and row_fingerprint(state, active=True) == identity.fingerprint
        ):
            return False
        cur.execute(
            """
                UPDATE stock.factor_registry_state SET factor_name = %s, category = %s, active_version = %s,
                    active_formula_hash = %s, active_params_canonical_json = %s, active_params_hash = %s,
                    active_neutralize_spec_hash = %s, active_upstream_versions_hash = %s, decision_at = %s,
                    current_stage = 'SHADOW', verified_experiment_id = %s, shadow_experiment_id = %s,
                    production_experiment_id = NULL, promoted_note = NULL, promoted_at = NULL,
                    updated_at = NOW() WHERE factor_id = %s
                """,
            (
                identity.factor_name,
                identity.category,
                identity.version,
                identity.formula_hash,
                identity.params_json,
                identity.params_hash,
                identity.neutralize_hash,
                identity.upstream_hash,
                identity.decision_at,
                experiment_id,
                experiment_id,
                identity.factor_id,
            ),
        )
        return True

    def promote(
        self,
        identity: ResearchIdentity,
        experiment_id: int,
        *,
        confirm_promote: bool,
        promoted_note: str,
    ) -> None:
        """API 与 CLI 共用的正式阶段晋级事务，绑定当前影子证据。"""
        if confirm_promote is not True or not promoted_note.strip():
            raise ResearchConflict("PROMOTION_CONFIRMATION_REQUIRED")
        with self.transaction() as cur:
            state, exp, _ = self._bound_trial(cur, identity, experiment_id)
            if (
                state["current_stage"] != "SHADOW"
                or state["shadow_experiment_id"] != experiment_id
                or row_fingerprint(state, active=True) != identity.fingerprint
            ):
                raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")
            reasons = []
            if exp["sample_origin"] != "REAL_LAKE":
                reasons.append("PROMOTION_REQUIRES_REAL_LAKE")
            if exp["corporate_action_mode"] != _STRICT_DIVIDEND:
                reasons.append("PROMOTION_REQUIRES_STRICT_DIVIDEND")
            if (
                not exp["snapshot_seq"]
                or exp["snapshot_seq"] < 0
                or not _verified_strict_contract(cur, exp["schema_contract_version"])
            ):
                reasons.append("PROMOTION_UNVERIFIED_SCHEMA_CONTRACT")
            if (
                exp["pit_wave_tag"] in {None, PIT_WAVE_TAG_UNVERIFIED}
                or not exp["promotion_eligible"]
            ):
                reasons.append("PROMOTION_INELIGIBLE")
            if reasons:
                raise ResearchConflict(reasons[0], reasons=tuple(reasons))
            cur.execute(
                """UPDATE stock.factor_registry_state SET current_stage = 'PRODUCTION',
                   production_experiment_id = %s, promoted_note = %s, promoted_at = NOW(), updated_at = NOW()
                   WHERE factor_id = %s""",
                (experiment_id, promoted_note.strip(), identity.factor_id),
            )

    def read_shadow(self, factor_id: str) -> tuple[dict, dict]:
        with self.transaction() as cur:
            cur.execute(
                "SELECT * FROM stock.factor_registry_state WHERE factor_id = %s",
                (factor_id,),
            )
            state = cur.fetchone()
            if not state or state["current_stage"] != "SHADOW":
                raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")
            cur.execute(
                "SELECT * FROM stock.factor_experiments WHERE experiment_id = %s",
                (state["shadow_experiment_id"],),
            )
            exp = cur.fetchone()
            if not exp or row_fingerprint(state, active=True) != row_fingerprint(
                exp, active=False
            ):
                raise ResearchConflict("SHADOW_EVIDENCE_CHANGED_CONFLICT")
            return state, exp

    def retire(
        self, factor_id: str, *, identity: ResearchIdentity | None = None
    ) -> bool:
        with self.transaction() as cur:
            if identity is not None:
                cur.execute(
                    """
                    INSERT INTO stock.factor_registry_state (
                        factor_id, factor_name, category, active_version, active_formula_hash,
                        active_params_canonical_json, active_params_hash, active_neutralize_spec_hash,
                        active_upstream_versions_hash, decision_at
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (factor_id) DO NOTHING
                    """,
                    (
                        identity.factor_id,
                        identity.factor_name,
                        identity.category,
                        identity.version,
                        identity.formula_hash,
                        identity.params_json,
                        identity.params_hash,
                        identity.neutralize_hash,
                        identity.upstream_hash,
                        identity.decision_at,
                    ),
                )
            state = _locked_row(cur, "factor_registry_state", "factor_id", factor_id)
            if state["current_stage"] == "RETIRED":
                return False
            cur.execute(
                """UPDATE stock.factor_registry_state SET current_stage = 'RETIRED',
                   updated_at = NOW() WHERE factor_id = %s""",
                (factor_id,),
            )
            return True
