"""按正式观察、冻结成员和官方端点核验M5同事务结算状态。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.domain.formal_forward_benchmarks import is_forward_output_complete
from stock_a.storage.postgres import completeness_ledger


def record_m5_completion_in_cursor(
    cursor: Any,
    *,
    t0: date,
    cutoff: date,
    sessions: Sequence[date],
    revision: str,
    horizons: Sequence[int],
    endpoints: Mapping[int, date],
    observation_kinds: Sequence[str],
    observations: Sequence[Sequence[Any]],
    target_specs: Mapping[int, Sequence[tuple[str, str, Sequence[str]]]],
    frozen_controls: Mapping[int, Mapping[str, Any]],
    frozen_members: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]],
) -> None:
    cursor.execute(
        """SELECT id,rule_id,entity_type,entity_id,source_symbol,enrollment_kind
           FROM stock.formal_research_observations
           WHERE t0_session=%s AND enrollment_kind=ANY(%s::text[])""",
        (t0, list(observation_kinds)),
    )
    stored_observations = set(cursor.fetchall())
    expected_observations = {tuple(obs[:6]) for obs in observations}
    stock_ids = {obs[0] for obs in expected_observations if obs[2] == "STOCK"}
    benchmark_keys = {
        (f"OBS:{obs_id}", kind): ref
        for obs_id, specs in target_specs.items()
        for kind, ref, _ in specs
    }
    cursor.execute(
        """SELECT observation_id,horizon,endpoint_session,outcome_quality,reason_codes
           FROM stock.formal_forward_target_outcomes
           WHERE t0_session=%s AND horizon=ANY(%s::smallint[])""",
        (t0, list(endpoints)),
    )
    target_rows = {
        (oid, h): (ep, quality, reasons)
        for oid, h, ep, quality, reasons in cursor.fetchall()
    }
    cursor.execute(
        """SELECT target_key,horizon,benchmark_kind,benchmark_ref_id,endpoint_session,
                  basket_member_count,outcome_quality,reason_codes
           FROM stock.formal_forward_benchmarks
           WHERE t0_session=%s AND horizon=ANY(%s::smallint[])""",
        (t0, list(endpoints)),
    )
    benchmark_rows = {
        (key, h, kind): (ref, ep, count, quality, reasons)
        for key, h, kind, ref, ep, count, quality, reasons in cursor.fetchall()
    }
    cursor.execute(
        """SELECT o.observation_id,o.horizon,o.variant,o.match_status,o.match_k,
                  o.outcome_quality,o.reason_codes
           FROM stock.formal_m5_control_outcomes o
           JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
           WHERE ob.t0_session=%s AND o.horizon=ANY(%s::smallint[])""",
        (t0, list(endpoints)),
    )
    control_rows = {
        (oid, h, variant): (status, count, quality, reasons)
        for oid, h, variant, status, count, quality, reasons in cursor.fetchall()
    }
    completed = []
    for horizon, endpoint in endpoints.items():
        actual_targets = {oid for oid, h in target_rows if h == horizon}
        actual_controls = {
            (oid, variant) for oid, h, variant in control_rows if h == horizon
        }
        actual_benchmarks = {
            (key, kind) for key, h, kind in benchmark_rows if h == horizon
        }
        if (
            stored_observations != expected_observations
            or actual_targets != stock_ids
            or actual_controls
            != {(oid, v) for oid in stock_ids for v in ("ITT", "CLEAN_SENSITIVITY")}
            or actual_benchmarks != benchmark_keys.keys()
            or any(
                target_rows[oid, horizon][0] != endpoint
                or not is_forward_output_complete(*target_rows[oid, horizon][1:])
                for oid in stock_ids
            )
        ):
            continue
        valid = True
        for key, kind in actual_benchmarks:
            ref, ep, count, quality, reasons = benchmark_rows[key, horizon, kind]
            members = frozen_members.get((kind, ref), ())
            weights = [m["weight"] for m in members]
            bm_complete = is_forward_output_complete(
                quality, reasons, benchmark_kind=kind
            )
            if not bm_complete and count == 0 and not members and quality == "UNKNOWN":
                rset = {str(x) for x in (reasons or ())}
                if kind == "SUPPORT_CONCEPT" and ref == "UNRESOLVED":
                    bm_complete = bool(
                        rset
                        & {
                            "T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT",
                            "T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                            "T0_LOO_SUPPORT_CONCEPT_FACT_MISSING",
                            "T0_LOO_CANDIDATE_SET_MISSING",
                            "T0_LOO_CANDIDATE_SET_INCOMPLETE_OR_CONFLICTED",
                            "T0_SUPPORT_CONCEPT_NOT_SELECTED_OR_UNKNOWN",
                        }
                    )
                elif kind == "SELF_BASKET" and ref == "ROTATION_UNRESOLVED":
                    bm_complete = "T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS" in rset
                elif kind in {"PRIMARY_INDUSTRY", "SUPPORT_CONCEPT", "SELF_BASKET"}:
                    bm_complete = bool(
                        rset
                        & {
                            f"{kind}_T0_MEMBER_IDENTITY_UNKNOWN",
                            f"{kind}_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
                            f"{kind}_BOARD_ABSENT_FROM_T0_SNAPSHOT",
                            f"{kind}_T0_BOARD_HAS_UNMAPPED_MEMBER_SLOT",
                            f"{kind}_T0_BOARD_HAS_NO_MEMBERS",
                        }
                    )
            if (
                ref != benchmark_keys[key, kind]
                or ep != endpoint
                or not bm_complete
                or (
                    count > 0
                    and (
                        count != len(members)
                        or None in weights
                        or sum(weights, Fraction()) != 1
                    )
                )
            ):
                valid = False
                break
        if not valid:
            continue
        for oid, variant in actual_controls:
            status, count, quality, reasons = control_rows[oid, horizon, variant]
            frozen = frozen_controls.get(oid)
            if (
                frozen is None
                or status != frozen["match_status"]
                or (variant == "ITT" and count != frozen["match_k"])
                or (variant == "CLEAN_SENSITIVITY" and count > frozen["match_k"])
                or not is_forward_output_complete(quality, reasons)
            ):
                valid = False
                break
        if valid:
            completed.append(horizon)
    due, holes, _ = completeness_ledger.compute_verified_due_cutoff_for_horizons(
        t0_session=t0,
        research_cutoff=cutoff,
        official_sessions=sessions,
        applicable_horizons=horizons,
        completed_horizons=completed,
    )
    count_per_horizon = len(stock_ids) * 3 + len(benchmark_keys)
    completeness_ledger.upsert_module_session_completeness_in_cursor(
        cursor,
        module_code="FORMAL_BENCHMARK_M5",
        target_session=t0,
        completeness_status="INCOMPLETE"
        if holes
        else "NOT_DUE"
        if due is None
        else "COMPLETE",
        expected_row_count=count_per_horizon * len(endpoints),
        row_count=count_per_horizon * len(completed),
        calendar_revision=revision,
        due_cutoff_session=due,
        verified_research_cutoff=cutoff,
        invalidated_reason="M5_DUE_KEYS_OR_INPUT_UNVERIFIED" if holes else None,
    )


# 收益字段与T0冻结引用共用现役事实行。依赖修订仅清空结算字段，保留原篮子引用和首次覆盖率。
INVALIDATE_BENCHMARK_VALUES = """UPDATE stock.formal_forward_benchmarks AS b
SET evaluable_member_count=0, benchmark_return_num=NULL, benchmark_return_den=NULL,
    relative_return_num=NULL, relative_return_den=NULL, mfe_close_num=NULL, mfe_close_den=NULL,
    mae_close_num=NULL, mae_close_den=NULL, mdd_close_num=NULL, mdd_close_den=NULL,
    estimated_member_count=0, max_quote_age_sessions=NULL,
    outcome_quality='UNKNOWN',
    reason_codes=CASE WHEN 'BENCHMARK_INPUT_RESTATED'=ANY(b.reason_codes)
                      THEN b.reason_codes ELSE array_append(b.reason_codes,'BENCHMARK_INPUT_RESTATED') END,
    updated_at=clock_timestamp()
"""
