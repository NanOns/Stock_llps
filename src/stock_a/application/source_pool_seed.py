"""来源池Seed原始谓词及板块完整成员的只读研究消费。"""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
from datetime import date
from fractions import Fraction
from math import sqrt
import multiprocessing
import os
from statistics import median
from typing import Any, Mapping, Sequence

from stock_a.domain import FieldValue, unknown
from stock_a.domain.tri_state import (
    reduce_seed_with_safety,
    reduce_source_seed_shape,
    tri_and,
    tri_or,
)
from stock_a.application.pg_price_profiles import (
    PgPriceProfileError,
    query_source_symbol_price_profiles,
)
from stock_a.application.research_window import resolve_pg_history_window
from stock_a.application.source_pool_factors import read_source_pool_rps
from stock_a.application.tdx_sector_members import (
    read_tdx_sector_members,
)
from stock_a.research.core import MarketSessionCalendar, calculate_core_ma20
from stock_a.research.entry_history.support import _core_observation_from_pg_price_row
from stock_a.research.entry_history.history_preview import (
    _resolve_qfq_coordinates,
    research_stock_pg_history_preview,
)
from stock_a.research.entry_context.errors import ResearchEntryError
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.storage.postgres.baostock_price_facts import (
    read_baostock_price_history_batch,
    read_baostock_price_history_bulk,
    read_baostock_price_page,
)
from stock_a.storage.postgres.baostock_universe import resolve_date_effective_universe
from stock_a.storage.postgres.static_research_facts import (
    StaticResearchPgError,
    read_price_limit_facts_by_symbol,
    read_source_d0_scenario_day,
    read_source_pool_seed_facts,
    read_seed_profile_returns,
)

SOURCE_POOL_SEED_PRODUCER_VERSION = "SOURCE_POOL_SEED_CORE_PROFILE_R2"


def _tri(value: bool | None, reason: str | None = None) -> dict[str, Any]:
    return {
        "state": "UNKNOWN" if value is None else "TRUE" if value else "FALSE",
        "reason": reason,
    }


def _and(*values: dict[str, Any]) -> dict[str, Any]:
    return tri_and(*values)


def _or(*values: dict[str, Any]) -> dict[str, Any]:
    return tri_or(*values)


def _tri_state(value: Mapping[str, Any] | str) -> str:
    if isinstance(value, str):
        return value
    return str(value.get("state", "UNKNOWN"))


def _state_counts(values) -> dict[str, int]:
    counts = Counter(_tri_state(value) for value in values)
    return {state: counts[state] for state in ("TRUE", "FALSE", "UNKNOWN")}


def _from_field(
    field: Mapping[str, Any], predicate, *, false_reason: str | None = None
) -> dict[str, Any]:
    if field.get("quality") != "OBSERVED":
        return _tri(None, str(field.get("reason") or "FIELD_UNKNOWN"))
    value = field.get("value")
    if isinstance(value, dict):
        value = Fraction(value["exact"])
    result = bool(predicate(value))
    return _tri(result, None if result else false_reason)


def source_qualification_explanation(
    predicates: Mapping[str, Mapping[str, Any]],
    *,
    s1: Mapping[str, Any],
    s2: Mapping[str, Any],
    safety: Mapping[str, Any],
    seed: Mapping[str, Any],
    formal_candidate_seed: Mapping[str, Any],
    source_seed: Mapping[str, Any],
    prewatch: Mapping[str, Any],
    formal_prewatch: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """以同一组三态谓词说明来源形态、正式门、排除与缺证。"""
    public_conditions = (
        "research_universe",
        "actual_bar",
        "normal_listing_phase",
        "limited_price_rule",
        "coordinate_ready",
    )
    seed_safety_conditions = (
        "research_universe",
        "actual_bar",
        "coordinate_ready",
        "liquidity_mean20",
        "no_damage",
        "no_severe_extension",
    )
    public_gate = _and(*(dict(predicates[key]) for key in public_conditions))
    public_failures = [
        {"condition": key, "reason": predicates[key].get("reason")}
        for key in public_conditions
        if _tri_state(predicates[key]) == "FALSE"
    ]
    seed_failures = [
        {"condition": key, "reason": predicates[key].get("reason")}
        for key in seed_safety_conditions
        if _tri_state(predicates[key]) == "FALSE"
    ]
    route_failures = []
    for route_name, route in (("S1", s1), ("S2", s2)):
        if _tri_state(route) == "FALSE":
            route_failures.append(
                {
                    "route": route_name,
                    "reasons": list(route.get("reasons", [])),
                }
            )

    relevant = list(dict.fromkeys(public_conditions + seed_safety_conditions))
    unknown_gaps = [
        {"condition": key, "reason": predicates[key].get("reason")}
        for key in relevant
        if _tri_state(predicates[key]) == "UNKNOWN"
    ]
    for route_name, route in (("S1", s1), ("S2", s2)):
        if _tri_state(route) == "UNKNOWN":
            unknown_gaps.append(
                {
                    "condition": route_name,
                    "reason": list(route.get("reasons", [])),
                }
            )

    first_exclusion = next(iter(public_failures or seed_failures), None)
    if first_exclusion:
        primary = {
            "kind": "PROVED_FORMAL_GATE_EXCLUSION",
            **first_exclusion,
        }
    elif _tri_state(s1) == _tri_state(s2) == "FALSE":
        primary = {
            "kind": "NO_SEED_ROUTE_MATCHED",
            "reason": "S1_AND_S2_FALSE",
        }
    elif _tri_state(formal_candidate_seed) == "TRUE":
        primary = {"kind": "FORMAL_CANDIDATE_SEED_TRUE", "reason": None}
    else:
        primary = {
            "kind": "FORMAL_CANDIDATE_SEED_UNKNOWN",
            "reason": (formal_candidate_seed.get("reasons") or [None])[0],
        }

    exclusion_pairs = list(
        dict.fromkeys(
            (item["condition"], item.get("reason"))
            for item in public_failures + seed_failures
        )
    )
    effective_formal_prewatch = (
        dict(formal_prewatch)
        if formal_prewatch is not None
        else _and(public_gate, dict(prewatch))
    )
    return {
        "contract": "UNIVERSE_ELIGIBILITY_R1+ALG-19/20",
        "evidence_scope": "SOURCE_ONLY_NON_PIT",
        "data_universe": {
            "state": "TRUE",
            "evidence_status": "TRACEABLE_SOURCE_ROW",
            "identity_partition": "UNRESOLVED_SOURCE_SYMBOL",
            "reason": "RAW_SOURCE_POOL_MEMBERSHIP_ONLY",
        },
        "research_universe": dict(predicates["research_universe"]),
        "ordinary_candidate_public_gate": public_gate,
        "ordinary_candidate_state_counts_scope": "ONE_SOURCE_SYMBOL",
        "s1": dict(s1),
        "s2": dict(s2),
        "source_seed_shape": dict(source_seed),
        "source_seed": dict(source_seed),
        "seed_safety": dict(safety),
        "formal_seed": dict(formal_candidate_seed),
        "formal_candidate_seed": dict(formal_candidate_seed),
        "formal_prewatch": effective_formal_prewatch,
        "raw_prewatch": dict(prewatch),
        "known_exclusions": [
            {"condition": condition, "reason": reason}
            for condition, reason in exclusion_pairs
        ],
        "seed_routes_not_matched": route_failures,
        "unknown_gaps": unknown_gaps,
        "primary_explanation": primary,
        "counts": {
            "ordinary_candidate_public_gate": _state_counts([public_gate]),
            "formal_seed": _state_counts([formal_candidate_seed]),
            "formal_candidate_seed": _state_counts([formal_candidate_seed]),
            "formal_prewatch": _state_counts([effective_formal_prewatch]),
            "raw_prewatch": _state_counts([prewatch]),
        },
    }


def summarize_source_qualification(
    facts: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """按完整来源池分母汇总资格三态、已知排除和缺证原因。"""
    state_counts = {
        name: Counter()
        for name in (
            "data_universe",
            "research_universe",
            "ordinary_candidate_public_gate",
            "formal_seed",
            "formal_candidate_seed",
            "raw_prewatch",
        )
    }
    reasons: dict[str, Counter[str]] = {
        "known_exclusions": Counter(),
        "seed_route_failures": Counter(),
        "seed_route_reasons": Counter(),
        "unknown_gaps": Counter(),
        "primary_explanations": Counter(),
    }
    shape_counts = {name: Counter() for name in ("s1", "s2", "seed")}
    prewatch_implementation = Counter()
    for fact in facts.values():
        explanation = fact.get("qualification") or {}
        for name in state_counts:
            node = explanation.get(name) or {}
            state_counts[name][_tri_state(node)] += 1
        for name in shape_counts:
            shape_counts[name][_tri_state(fact.get(name) or {})] += 1
        prewatch_implementation[
            (explanation.get("raw_prewatch") or {}).get(
                "implementation_status", "NOT_IMPLEMENTED"
            )
        ] += 1
        for item in explanation.get("known_exclusions", []):
            reasons["known_exclusions"][item["condition"]] += 1
        for item in explanation.get("seed_routes_not_matched", []):
            reasons["seed_route_failures"][item["route"]] += 1
            reasons["seed_route_reasons"].update(item.get("reasons", []))
        for item in explanation.get("unknown_gaps", []):
            reasons["unknown_gaps"][item["condition"]] += 1
        primary = explanation.get("primary_explanation") or {}
        reasons["primary_explanations"][primary.get("kind", "NOT_EVALUATED")] += 1

    return {
        "scope": "FULL_SOURCE_POOL",
        "source_pool_total": len(facts),
        "source_shape_status": "SOURCE_ONLY_NON_PIT",
        "shape_states": {
            name: {
                state: shape_counts[name][state]
                for state in ("TRUE", "FALSE", "UNKNOWN")
            }
            for name in shape_counts
        },
        "eligibility_states": {
            name: {
                state: state_counts[name][state]
                for state in ("TRUE", "FALSE", "UNKNOWN")
            }
            for name in state_counts
        },
        "raw_prewatch_implementation": dict(prewatch_implementation),
        "reason_counts": {
            name: dict(sorted(counter.items())) for name, counter in reasons.items()
        },
    }


def unavailable_source_qualification(reason: str) -> dict[str, Any]:
    """历史输入冲突时保留完整三态形状并说明局部不可评估。"""
    predicates = {
        name: _tri(None, reason)
        for name in (
            "research_universe",
            "actual_bar",
            "non_st",
            "normal_listing_phase",
            "limited_price_rule",
            "coordinate_ready",
            "liquidity_mean20",
            "no_damage",
            "no_severe_extension",
        )
    }
    s1 = _and(_tri(None, reason), _tri(None, reason), _tri(None, reason))
    s2 = _and(
        _tri(None, reason),
        _tri(None, reason),
        _or(_tri(None, reason), _tri(None, reason)),
    )
    safety = _and(
        predicates["research_universe"],
        predicates["actual_bar"],
        predicates["coordinate_ready"],
        predicates["liquidity_mean20"],
        predicates["no_damage"],
        predicates["no_severe_extension"],
    )
    source_seed = reduce_source_seed_shape(s1, s2)
    public_gate = _and(
        predicates["research_universe"],
        predicates["actual_bar"],
        predicates["normal_listing_phase"],
        predicates["limited_price_rule"],
        predicates["coordinate_ready"],
    )
    seed = reduce_seed_with_safety(safety, source_seed)
    formal_candidate_seed = _and(public_gate, seed)
    prewatch = _and(seed, _tri(None, reason))
    return source_qualification_explanation(
        predicates,
        s1=s1,
        s2=s2,
        safety=safety,
        seed=seed,
        formal_candidate_seed=formal_candidate_seed,
        source_seed=source_seed,
        prewatch=prewatch,
    )


def resolve_ordinary_candidate_gates(
    *,
    source_symbol: str | None,
    universe_result: Mapping[str, Any] | None,
    target_row: Mapping[str, Any] | None = None,
    price_limit_fact: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """按UNIVERSE_ELIGIBILITY_R1独立判定ResearchUniverse、normal_listing_phase与limited_price_rule。"""
    if (
        isinstance(universe_result, Mapping)
        and universe_result.get("status") == "AVAILABLE"
        and source_symbol
    ):
        missing_basic = set(universe_result.get("missing_basic_symbols", ()))
        quarantined = set(universe_result.get("quarantined_symbols", ()))
        partial_unknown = set(universe_result.get("partial_unknown_symbols", ()))
        members = set(universe_result.get("members", ()))
        if (
            source_symbol in missing_basic
            or source_symbol in quarantined
            or source_symbol in partial_unknown
        ):
            formal_universe = _tri(None, "STOCK_BASIC_IDENTITY_MISSING_OR_QUARANTINED")
        elif source_symbol in members:
            formal_universe = _tri(True)
        else:
            formal_universe = _tri(False, "OUTSIDE_RESEARCH_UNIVERSE")
    else:
        missing_reason = (
            str(universe_result.get("reason"))
            if isinstance(universe_result, Mapping) and universe_result.get("reason")
            else "DATE_VALID_IDENTITY_LIFECYCLE_EVIDENCE_MISSING"
        )
        formal_universe = _tri(None, missing_reason)

    explicit_phase = (
        target_row.get("listing_phase") if isinstance(target_row, Mapping) else None
    )
    if explicit_phase is None and isinstance(universe_result, Mapping):
        phase_map = universe_result.get("listing_phase_by_symbol")
        if isinstance(phase_map, Mapping) and source_symbol:
            explicit_phase = phase_map.get(source_symbol)

    explicit_limit = (
        target_row.get("limit_applicability")
        if isinstance(target_row, Mapping)
        else None
    )
    if explicit_limit is None and isinstance(universe_result, Mapping):
        limit_map = universe_result.get("limit_applicability_by_symbol")
        if isinstance(limit_map, Mapping) and source_symbol:
            explicit_limit = limit_map.get(source_symbol)

    limit_fact = price_limit_fact
    if limit_fact is None and isinstance(target_row, Mapping):
        candidate_fact = target_row.get("price_limit_fact")
        if isinstance(candidate_fact, Mapping):
            limit_fact = candidate_fact
    if limit_fact is None and isinstance(universe_result, Mapping) and source_symbol:
        fact_map = universe_result.get("price_limit_by_symbol")
        if isinstance(fact_map, Mapping):
            candidate_fact = fact_map.get(source_symbol)
            if isinstance(candidate_fact, Mapping):
                limit_fact = candidate_fact

    if isinstance(explicit_phase, str) and explicit_phase:
        if explicit_phase == "NORMAL":
            normal_listing = _tri(True)
        elif explicit_phase in {
            "SPECIAL_PHASE",
            "IPO_SPECIAL_PHASE",
            "DELISTING_PERIOD",
            "PRE_LISTING",
            "DELISTED",
        }:
            normal_listing = _tri(
                False,
                "SPECIAL_PHASE"
                if explicit_phase == "IPO_SPECIAL_PHASE"
                else explicit_phase,
            )
        else:
            normal_listing = _tri(None, "DATE_VALID_LISTING_PHASE_EVIDENCE_MISSING")
    elif isinstance(limit_fact, Mapping):
        l_status = limit_fact.get("limit_status")
        l_reason = str(limit_fact.get("reason") or "")
        l_rule = str(limit_fact.get("rule_id") or "")
        if l_status == "ASSESSABLE":
            normal_listing = _tri(True)
        elif (
            l_status == "NA_NO_PRICE_LIMIT"
            or l_reason == "IPO_FIRST_5_SESSIONS_NO_PRICE_LIMIT"
            or l_rule == "CN_IPO_FIRST_5_SESSIONS_NO_LIMIT_R1"
        ):
            normal_listing = _tri(False, "SPECIAL_PHASE")
        elif l_reason == "TARGET_SESSION_BEFORE_IPO_DATE":
            normal_listing = _tri(False, "PRE_LISTING_BEFORE_IPO_DATE")
        elif l_status == "NA_SUSPENDED":
            normal_listing = _tri(None, "SUSPENDED_LISTING_PHASE_UNPROVED")
        else:
            normal_listing = _tri(
                None, l_reason or "DATE_VALID_LISTING_PHASE_EVIDENCE_MISSING"
            )
    elif formal_universe["state"] == "FALSE":
        normal_listing = _tri(False, "OUTSIDE_RESEARCH_UNIVERSE")
    else:
        normal_listing = _tri(None, "DATE_VALID_LISTING_PHASE_EVIDENCE_MISSING")

    if isinstance(explicit_limit, str) and explicit_limit:
        if explicit_limit == "LIMITED":
            limited_price_rule = _tri(True)
        elif explicit_limit in {"UNLIMITED", "NO_PRICE_LIMIT", "NA_NO_PRICE_LIMIT"}:
            limited_price_rule = _tri(False, "UNLIMITED")
        else:
            limited_price_rule = _tri(
                None, "DATE_VALID_LIMIT_APPLICABILITY_EVIDENCE_MISSING"
            )
    elif isinstance(limit_fact, Mapping):
        l_status = limit_fact.get("limit_status")
        l_reason = str(limit_fact.get("reason") or "")
        l_rule = str(limit_fact.get("rule_id") or "")
        if l_status == "ASSESSABLE":
            limited_price_rule = _tri(True)
        elif (
            l_status == "NA_NO_PRICE_LIMIT"
            or l_reason == "IPO_FIRST_5_SESSIONS_NO_PRICE_LIMIT"
            or l_rule == "CN_IPO_FIRST_5_SESSIONS_NO_LIMIT_R1"
        ):
            limited_price_rule = _tri(False, "UNLIMITED")
        elif l_reason == "TARGET_SESSION_BEFORE_IPO_DATE":
            limited_price_rule = _tri(False, "PRE_LISTING_BEFORE_IPO_DATE")
        elif l_status == "NA_SUSPENDED":
            limited_price_rule = _tri(None, "SUSPENDED_LIMIT_RULE_UNPROVED")
        else:
            limited_price_rule = _tri(
                None, l_reason or "DATE_VALID_LIMIT_APPLICABILITY_EVIDENCE_MISSING"
            )
    elif formal_universe["state"] == "FALSE":
        limited_price_rule = _tri(False, "OUTSIDE_RESEARCH_UNIVERSE")
    else:
        limited_price_rule = _tri(
            None, "DATE_VALID_LIMIT_APPLICABILITY_EVIDENCE_MISSING"
        )

    return formal_universe, normal_listing, limited_price_rule


def source_seed_predicates(
    preview: Mapping[str, Any],
    delta,
    previous_cross: dict[str, Any],
    *,
    source_symbol: str | None = None,
    universe_result: Mapping[str, Any] | None = None,
    target_row: Mapping[str, Any] | None = None,
    price_limit_fact: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """按ALG-19/20归约实际字段；接入日期有效Research Universe、CNY_VERIFIED流动性、QFQ坐标与PREWATCH。"""
    core = preview["core"]["fields"]
    components = {
        item["field_id"]: item for item in preview["profile_preview"]["components"]
    }
    bias = _from_field(
        core["core.bias20_atr"],
        lambda value: value < 3,
        false_reason="BIAS20_ATR_NOT_BELOW_3",
    )
    delta3 = (
        _tri(delta.value >= 3, None if delta.value >= 3 else "RPS5_DELTA3_BELOW_3")
        if delta.quality == "OBSERVED"
        else _tri(None, delta.reason)
    )
    delta10 = (
        _tri(delta.value >= 10, None if delta.value >= 10 else "RPS5_DELTA3_BELOW_10")
        if delta.quality == "OBSERVED"
        else _tri(None, delta.reason)
    )
    compression = _from_field(
        components["profile.compression"],
        lambda value: value in {"COMPRESSING", "COMPRESSING_STRONG"},
        false_reason="COMPRESSION_NOT_QUALIFIED",
    )
    bull = _from_field(
        components["profile.ma_structure"],
        lambda value: value == "BULL_TRANSITION",
        false_reason="MA_STRUCTURE_NOT_BULL_TRANSITION",
    )
    damage = _from_field(
        core["core.price_damage"],
        lambda value: value is False,
        false_reason="PRICE_DAMAGE_PROVED",
    )
    extension = _from_field(
        components["profile.extension"],
        lambda value: value != "EXTREME",
        false_reason="EXTENSION_EXTREME_PROVED",
    )
    unit_verified = (
        target_row.get("amount_unit_status") == "CNY_VERIFIED"
        if isinstance(target_row, Mapping)
        else preview.get("amount_unit_status") == "CNY_VERIFIED"
    )
    if unit_verified:
        liquidity = _from_field(
            core["core.liquidity_mean20"],
            lambda value: value >= Fraction(20_000_000),
            false_reason="LIQUIDITY_MEAN20_BELOW_20M",
        )
    else:
        liquidity = _tri(None, "UNKNOWN_UNIT_UNVERIFIED")
    actual = (
        _tri(True)
        if preview.get("actual_quote_state") == "ACTUAL"
        else _tri(False, "CONFIRMED_SUSPENSION_NO_ACTUAL_QUOTE")
        if preview.get("actual_quote_state") == "CONFIRMED_SUSPENSION"
        else _tri(
            None,
            str(preview.get("actual_quote_reason") or "TARGET_ACTUAL_OR_PRICE_UNKNOWN"),
        )
    )
    formal_universe, normal_listing, limited_price_rule = (
        resolve_ordinary_candidate_gates(
            source_symbol=source_symbol,
            universe_result=universe_result,
            target_row=target_row,
            price_limit_fact=price_limit_fact,
        )
    )

    if (
        isinstance(target_row, Mapping)
        and target_row.get("raw_is_st_quality") == "OBSERVED"
        and str(target_row.get("raw_is_st_value") or "") in {"0", "1"}
    ):
        is_st_val = str(target_row.get("raw_is_st_value")) == "1"
        non_st = _tri(not is_st_val, "ST_STATUS_OBSERVED" if is_st_val else None)
    else:
        non_st = _tri(None, "DATE_VALID_ST_STATUS_EVIDENCE_MISSING")

    qfq_coord_ok = (
        target_row.get("qfq_price_coordinate") == "FORWARD_ADJUSTED"
        if isinstance(target_row, Mapping)
        and target_row.get("qfq_price_coordinate") is not None
        else True
    )
    if (
        preview.get("price_research_status") == "AVAILABLE"
        and core["core.ma20"].get("quality") == "OBSERVED"
        and qfq_coord_ok
    ):
        formal_coordinate = _tri(True)
    else:
        formal_coordinate = _tri(
            None,
            str(
                preview.get("actual_quote_reason") or "QFQ_COORDINATE_WINDOW_NOT_READY"
            ),
        )

    safety = _and(
        formal_universe, actual, formal_coordinate, liquidity, damage, extension
    )
    s1 = _and(bias, compression, delta3)
    s2 = _and(bias, delta10, _or(bull, previous_cross))
    source_seed = reduce_source_seed_shape(s1, s2)
    seed = reduce_seed_with_safety(safety, source_seed)
    public_gate = _and(
        formal_universe,
        actual,
        normal_listing,
        limited_price_rule,
        formal_coordinate,
    )
    formal_candidate_seed = _and(public_gate, seed)

    mandatory_core_keys = (
        "core.ma20",
        "core.atr20",
        "core.bias20_atr",
        "core.liquidity_mean20",
        "core.price_damage",
    )
    missing_core = [
        key for key in mandatory_core_keys if core[key].get("quality") != "OBSERVED"
    ]
    if actual["state"] == "FALSE":
        mandatory_core_ready = _tri(False, actual.get("reason"))
    elif formal_coordinate["state"] != "TRUE":
        mandatory_core_ready = _tri(
            False if formal_coordinate["state"] == "FALSE" else None,
            formal_coordinate.get("reason") or "QFQ_COORDINATE_NOT_READY",
        )
    elif missing_core:
        first_missing = missing_core[0]
        mandatory_core_ready = _tri(
            None,
            str(core[first_missing].get("reason") or f"{first_missing}_UNKNOWN"),
        )
    else:
        mandatory_core_ready = _tri(True)

    prewatch = _and(seed, mandatory_core_ready)
    formal_prewatch = _and(formal_candidate_seed, mandatory_core_ready)
    predicates = {
        "research_universe": formal_universe,
        "actual_bar": actual,
        "non_st": non_st,
        "normal_listing_phase": normal_listing,
        "limited_price_rule": limited_price_rule,
        "coordinate_ready": formal_coordinate,
        "liquidity_mean20": liquidity,
        "no_damage": damage,
        "no_severe_extension": extension,
        "bias_below_3": bias,
        "compression": compression,
        "rps5_delta3_at_least_3": delta3,
        "rps5_delta3_at_least_10": delta10,
        "bull_transition": bull,
        "previous_ma20_cross": previous_cross,
        "mandatory_core_quality_ready": mandatory_core_ready,
    }
    qualification = source_qualification_explanation(
        predicates,
        s1=s1,
        s2=s2,
        safety=safety,
        seed=seed,
        formal_candidate_seed=formal_candidate_seed,
        source_seed=source_seed,
        prewatch=prewatch,
        formal_prewatch=formal_prewatch,
    )
    return {
        "predicates": predicates,
        "safety": safety,
        "s1": s1,
        "s2": s2,
        "source_seed": source_seed,
        "seed": seed,
        "formal_seed": formal_candidate_seed,
        "formal_prewatch": formal_prewatch,
        "raw_prewatch": prewatch,
        "formal_eligibility": (
            "FORMAL_UNIVERSE_AND_QUALITY_BOUND"
            if public_gate["state"] == "TRUE"
            else "EXCLUDED"
            if public_gate["state"] == "FALSE"
            else "UNKNOWN"
        ),
        "qualification": qualification,
    }


_SEED_WORKER_CONTEXT: tuple[Any, ...] | None = None


def validate_seed_worker_count(worker_count: int) -> None:
    if type(worker_count) is not int or not 1 <= worker_count <= min(
        8, os.cpu_count() or 1
    ):
        raise ValueError("工作进程数超出本机有界范围")


def _stored_seed_core(candidate: Mapping[str, Any], saved: Mapping[str, Any]):
    """仅复用同一来源捕获、窗口及精确质量均闭合的画像字段。"""
    rows = candidate["history_rows"]
    if not saved or not rows:
        return None
    saved_cap = str(saved.get("source_capture_id"))
    last_row = rows[-1]
    row_caps = {
        str(c)
        for c in (
            last_row.get("source_capture_id"),
            last_row.get("qfq_source_capture_id"),
        )
        if c is not None
    }
    if (
        saved.get("source_symbol") != candidate["source_symbol"]
        or saved.get("price_coordinate") != "FORWARD_ADJUSTED"
        or saved_cap not in row_caps
        or saved.get("history_window_start") != rows[0].get("session_date")
        or saved.get("history_window_end") != last_row.get("session_date")
        or saved.get("history_stored_session_count") != len(rows)
    ):
        return None
    names = (
        "ma5",
        "ma10",
        "ma20",
        "atr20",
        "ma_slope20_atr",
        "amount_ratio20",
        "liquidity_mean20",
        "bias20_atr",
        "ret1",
        "ret5",
        "ret20",
        "price_damage",
    )
    result = {}
    for name in names:
        quality = saved.get(f"{name}_quality")
        reason = saved.get(f"{name}_reason")
        if quality == "OBSERVED":
            if reason is not None:
                return None
            if name == "price_damage":
                value = saved.get(name)
                if type(value) is not bool:
                    return None
            else:
                numerator = saved.get(f"{name}_exact_numerator")
                denominator = saved.get(f"{name}_exact_denominator")
                if numerator is None or denominator is None or denominator <= 0:
                    return None
                value = Fraction(int(numerator), int(denominator))
            result[f"core.{name}"] = FieldValue(value)
        elif (
            quality in {"UNKNOWN", "NOT_APPLICABLE"}
            and isinstance(reason, str)
            and reason
        ):
            result[f"core.{name}"] = FieldValue(
                None, "UNKNOWN_DATA" if quality == "UNKNOWN" else quality, reason
            )
        else:
            return None
    return result


def _resolve_seed_target_capture_ids(
    target_row: Mapping[str, Any] | None,
) -> tuple[int | None, int | None]:
    """提取目标日行真实的QFQ与RAW来源捕获ID，允许双坐标独立捕获且不伪造缺失身份。"""
    if not isinstance(target_row, Mapping):
        return None, None
    if "qfq_source_capture_id" in target_row:
        raw_qfq = target_row.get("qfq_source_capture_id")
        qfq_capture_id = raw_qfq if type(raw_qfq) is int and raw_qfq > 0 else None
    else:
        raw_cap = target_row.get("source_capture_id")
        qfq_capture_id = raw_cap if type(raw_cap) is int and raw_cap > 0 else None
    if "raw_source_capture_id" in target_row:
        raw_val = target_row.get("raw_source_capture_id")
        raw_capture_id = raw_val if type(raw_val) is int and raw_val > 0 else None
    else:
        raw_capture_id = qfq_capture_id
    return qfq_capture_id, raw_capture_id


def _seed_preview_init(context: tuple[Any, ...]) -> None:
    global _SEED_WORKER_CONTEXT
    _SEED_WORKER_CONTEXT = context


def _seed_preview(candidate: Mapping[str, Any], context: tuple[Any, ...]):
    target_session, _representative_capture_id, sessions, profile_contract, revision = (
        context
    )
    rows = candidate["history_rows"]
    symbol = candidate["source_symbol"]
    by_date = {row.get("session_date"): row for row in rows}
    target_row = by_date.get(target_session)
    symbol_qfq_capture_id, symbol_raw_capture_id = _resolve_seed_target_capture_ids(
        target_row
    )
    try:
        preview = research_stock_pg_history_preview(
            symbol=symbol,
            target_session=target_session.isoformat(),
            source_capture_id=symbol_qfq_capture_id,
            price_coordinate="FORWARD_ADJUSTED",
            session_dates=sessions,
            history_rows=rows,
            profile_contract=profile_contract,
            selected_profile_fields=frozenset(
                {"profile.compression", "profile.extension", "profile.ma_structure"}
            ),
            seed_core_inputs=_stored_seed_core(
                candidate, candidate.get("saved_profile", {})
            ),
            _include_seed_cross_inputs=True,
        )
    except ResearchEntryError as error:
        if error.code != "PG_HISTORY_INPUT_CONFLICT":
            raise
        return None, error.code
    if preview.get("ok") is not True:
        raise ResearchEntryError(
            str(preview.get("reason_code") or "PG_HISTORY_CAPTURE_BINDING_INVALID"),
            str(preview.get("reason") or "Seed目标日QFQ来源身份无效或不可计算"),
        )
    raw_coordinate_id = (
        f"RAW_UNADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{symbol_raw_capture_id}:{symbol}"
        if symbol_raw_capture_id is not None
        else f"RAW_UNADJUSTED:BAOSTOCK_COORDINATE_UNKNOWN:{symbol}"
    )
    target_observation = _core_observation_from_pg_price_row(
        target_row,
        session=target_session,
        source_capture_id=symbol_qfq_capture_id,
        price_coordinate="RAW_UNADJUSTED",
        coordinate_id=raw_coordinate_id,
    )
    actual_quote_reason = (
        target_observation.close.reason
        if target_observation.state == "UNKNOWN"
        else "CONFIRMED_SUSPENSION_NO_ACTUAL_QUOTE"
        if target_observation.state == "CONFIRMED_SUSPENSION"
        else None
    )
    previous, prior_close, current_close = preview.pop("_seed_cross_inputs")
    return {
        "window": {"calendar_id": preview["window"]["calendar_id"]},
        "target_bar_status": preview["target_bar_status"],
        "price_research_status": preview["price_research_status"],
        "actual_quote_state": target_observation.state,
        "actual_quote_reason": actual_quote_reason,
        "core": preview["core"],
        "profile_preview": {
            "components": [
                {
                    key: item.get(key)
                    for key in ("field_id", "quality", "value", "reason")
                }
                for item in preview["profile_preview"]["components"]
            ]
        },
        "_seed_cross_inputs": (previous, prior_close, current_close),
    }, None


def _seed_preview_worker(candidate: Mapping[str, Any]):
    if _SEED_WORKER_CONTEXT is None:
        raise RuntimeError("Seed工作进程未初始化")
    try:
        return _seed_preview(candidate, _SEED_WORKER_CONTEXT)
    except ResearchEntryError as error:
        return None, (error.code, str(error))


def _seed_preview_batch_worker(
    args: tuple[Sequence[Mapping[str, Any]], tuple[Any, ...]],
) -> list[tuple[Any, Any]]:
    candidates_chunk, ctx = args
    out: list[tuple[Any, Any]] = []
    for candidate in candidates_chunk:
        try:
            out.append(_seed_preview(candidate, ctx))
        except ResearchEntryError as error:
            out.append((None, (error.code, str(error))))
    return out


def compute_source_pool_seed(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int,
    profile_revision: str | None = None,
    profile_contract: dict[str, Any],
    history_session_count: int,
    selected_symbols: frozenset[str] | None = None,
    include_rps_read: bool = False,
    allow_qfq_profile_recompute: bool = False,
    worker_count: int = 1,
    cross_section_universe_version: str | None = None,
    cross_section_universe_capture_id: int | None = None,
    universe_result: Mapping[str, Any] | None = None,
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    prefetched_history_sessions: frozenset[date] = frozenset(),
    shared_compute_pool: ProcessPoolExecutor | None = None,
) -> dict[str, Any]:
    """按现役Core/Profile公式从已存PG原始行计算Seed，供初始化生产使用。"""
    validate_seed_worker_count(worker_count)
    if universe_result is None:
        universe_result = resolve_date_effective_universe(
            config,
            session_date=target_session,
            research_eligible_only=True,
        )
    if selected_symbols is not None and (
        not isinstance(selected_symbols, frozenset)
        or any(not isinstance(symbol, str) or not symbol for symbol in selected_symbols)
    ):
        raise ValueError("来源模式的指定代码集合无效")
    _, sessions, revision = resolve_pg_history_window(
        target_session.isoformat(), history_session_count
    )
    price_limit_by_symbol = read_price_limit_facts_by_symbol(
        config,
        target_session=target_session,
        calendar_revision=revision,
    )
    from stock_a.storage.postgres.cross_section import read_cross_section_day_bundle

    cross_bundle = read_cross_section_day_bundle(
        config,
        target_session=target_session,
        price_capture_id=source_capture_id,
        universe_capture_id=cross_section_universe_capture_id,
        calendar_revision=revision,
    )
    explicit_cross_section_scope = cross_section_universe_capture_id is not None
    if cross_bundle.get("reason") == "CROSS_SECTION_SCOPE_AMBIGUOUS":
        raise ValueError("SEED_CROSS_SECTION_SCOPE_AMBIGUOUS:请明确指定横截面捕获")
    if explicit_cross_section_scope and cross_bundle.get("status") != "AVAILABLE":
        raise ValueError(
            "SEED_SELECTED_CROSS_SECTION_SCOPE_UNAVAILABLE:"
            f"{cross_bundle.get('reason') or cross_bundle.get('status')}"
        )
    # R05/D03：严格区分同总体切换、更大排名池子集评价与显式回退，绝不用 issubset 冒充同一正式总体。
    # S1：优先利用已存横截面 bundle 避免白算一遍 24 天全池 read_source_pool_rps，仅在不命中时回退。
    cross_by_entity = (
        cross_bundle.get("by_entity", {})
        if cross_bundle.get("status") == "AVAILABLE"
        else {}
    )
    new_symbols = set(cross_by_entity)
    univ_symbols = (
        set(universe_result.get("members", ()))
        if isinstance(universe_result, Mapping)
        and universe_result.get("status") == "AVAILABLE"
        else set()
    )
    can_skip_fallback_rps = (
        cross_bundle.get("status") == "AVAILABLE"
        and bool(new_symbols)
        and bool(univ_symbols)
        and (univ_symbols == new_symbols or univ_symbols < new_symbols)
    )
    if can_skip_fallback_rps:
        old_symbols = univ_symbols
        rps: dict[str, Any] = {
            "target_session": target_session,
            "research_cutoff": research_cutoff,
            "source_capture_id": source_capture_id,
            "scope": "SOURCE_POOL_NON_PIT_EXPLORATORY",
            "coordinate": "FORWARD_ADJUSTED",
            "price_coordinate": "FORWARD_ADJUSTED",
            "time_role": "NON_PIT_RETROSPECTIVE",
            "corporate_action_continuity": "NON_PIT_RETROSPECTIVE",
            "formal_research_universe": "UNKNOWN",
            "calendar_revision": revision,
            "endpoint_counts": {},
            "facts": {sym: {} for sym in sorted(old_symbols)},
        }
    else:
        rps = read_source_pool_rps(
            config,
            target_session=target_session,
            research_cutoff=research_cutoff,
            source_capture_id=source_capture_id,
            prefetched_histories=prefetched_histories,
            prefetched_history_sessions=prefetched_history_sessions,
        )
        old_symbols = set(rps["facts"])
    exact_match = (
        cross_bundle.get("status") == "AVAILABLE"
        and bool(new_symbols)
        and old_symbols == new_symbols
    )
    ranking_superset = (
        cross_bundle.get("status") == "AVAILABLE"
        and bool(new_symbols)
        and bool(old_symbols)
        and old_symbols < new_symbols
    )
    if exact_match or ranking_superset:
        replaced_facts: dict[str, dict[str, Any]] = {}
        for symbol in rps["facts"]:
            cs_fields = cross_by_entity[symbol]
            replaced_facts[symbol] = {
                "rps5": cs_fields.get("cross.rps5", unknown("CROSS_RPS5_MISSING")),
                "rps5_delta3_pp": cs_fields.get(
                    "cross.rps5_delta3_pp", unknown("CROSS_RPS5_DELTA3_MISSING")
                ),
                "rps20": cs_fields.get("cross.rps20", unknown("CROSS_RPS20_MISSING")),
                "rps20_delta3_pp": cs_fields.get(
                    "cross.rps20_delta3_pp", unknown("CROSS_RPS20_DELTA3_MISSING")
                ),
            }
        rps["facts"] = replaced_facts
        rank_meta = cross_bundle.get("rank_metadata", {})
        rel_meta = cross_bundle.get("relative_metadata", {})
        rps["endpoint_counts"] = {
            "rank_endpoints": len(rank_meta),
            "relative_endpoints": len(rel_meta),
            "rank_endpoint_details": {
                k: {
                    "endpoint_date": v.get("endpoint_date"),
                    "universe_member_count": v.get("universe_member_count"),
                    "evaluable_count": v.get("evaluable_count"),
                    "quality": v.get("quality"),
                }
                for k, v in rank_meta.items()
                if isinstance(v, Mapping)
            },
            "relative_endpoint_details": {
                k: {
                    "endpoint_date": v.get("endpoint_date"),
                    "universe_member_count": v.get("universe_member_count"),
                    "evaluable_count": v.get("evaluable_count"),
                    "quality": v.get("quality"),
                }
                for k, v in rel_meta.items()
                if isinstance(v, Mapping)
            },
        }
        rps["ranking_universe_count"] = len(new_symbols)
        rps["evaluation_universe_count"] = len(old_symbols)
        if exact_match:
            rps["scope"] = f"PG_CROSS_SECTION:{target_session.isoformat()}"
            rps["formal_research_universe"] = True
            rps["rps_source"] = "PG_CROSS_SECTION_DAY_FACTS"
        else:
            rps["scope"] = (
                f"PG_CROSS_SECTION_RANKING_SUPERSET:{target_session.isoformat()}"
            )
            rps["formal_research_universe"] = False
            rps["ranking_universe_is_formal"] = True
            rps["rps_source"] = "PG_CROSS_SECTION_RANKING_SUPERSET"
    else:
        rps["rps_source"] = "SOURCE_RELATIVE_POSITION_FALLBACK"
        rps["formal_research_universe"] = False
        rps["ranking_universe_count"] = (
            len(new_symbols)
            if cross_bundle.get("status") == "AVAILABLE"
            else None
            if cross_bundle.get("status") == "INCOMPLETE"
            else len(old_symbols)
        )
        rps["evaluation_universe_count"] = len(old_symbols)
    profile_offset = 0
    profiles = {}
    profile_snapshot_missing = False
    while True:
        try:
            profile_page = query_source_symbol_price_profiles(
                config,
                target_session=target_session,
                max_target_session=research_cutoff,
                source_capture_id=source_capture_id,
                offset=profile_offset,
                limit=10000,
                _allow_full_pool=True,
            )
        except PgPriceProfileError as error:
            if (
                not allow_qfq_profile_recompute
                or profile_offset != 0
                or error.code != "PROFILE_CHANGE_SNAPSHOT_MISSING"
            ):
                raise
            profile_snapshot_missing = True
            profiles = {symbol: {} for symbol in rps["facts"]}
            break
        if (
            profile_page["source_pool_total"] < len(rps["facts"])
            or profile_page["history_window"]["requested_session_count"]
            != history_session_count
        ):
            raise ValueError("画像与精确来源池身份、窗口或分母不一致")
        from stock_a.sources.baostock.identity import eligible_research_board

        for item in profile_page["rows"]:
            if eligible_research_board(item["source_symbol"]) is None:
                continue
            if item["source_symbol"] in profiles:
                raise ValueError("画像来源代码重复")
            profiles[item["source_symbol"]] = item
        profile_offset = profile_page["page"]["next_offset"]
        if profile_offset is None:
            break
    if set(profiles) != set(rps["facts"]):
        raise ValueError("画像没有覆盖完整来源池")
    seed_facts = {}
    offset = 0
    context = (target_session, source_capture_id, sessions, profile_contract, revision)
    bulk_target_symbols = tuple(
        sorted(
            sym
            for sym in profiles
            if selected_symbols is None or sym in selected_symbols
        )
    )
    bulk_histories: dict[str, list[dict[str, Any]]] | None = None
    session_set_seed = set(sessions)
    if (
        prefetched_histories is not None
        and bulk_target_symbols
        and all(sym in prefetched_histories for sym in bulk_target_symbols)
    ):
        sliced_histories: dict[str, list[dict[str, Any]]] = {}
        prefetch_ok = True
        for sym in bulk_target_symbols:
            sym_rows = [
                r
                for r in prefetched_histories[sym]
                if r.get("session_date") in session_set_seed
            ]
            if len(sym_rows) > 1 and any(
                sym_rows[i]["session_date"] > sym_rows[i + 1]["session_date"]
                for i in range(len(sym_rows) - 1)
            ):
                sym_rows.sort(key=lambda item: item["session_date"])
            if not any(r.get("session_date") == target_session for r in sym_rows):
                prefetch_ok = False
                break
            sliced_histories[sym] = sym_rows  # type: ignore[assignment]
        if prefetch_ok:
            bulk_histories = sliced_histories
    if bulk_histories is None and len(bulk_target_symbols) > 100:
        bulk_resp = read_baostock_price_history_bulk(
            config,
            source_symbols=bulk_target_symbols,
            sessions=sessions,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=research_cutoff,
            slim_qfq=True,
        )
        if bulk_resp.get("status") != "AVAILABLE" or any(
            item.get("coverage_status") != "COMPLETE"
            for item in bulk_resp.get("coverage", ())
        ):
            raise ValueError("Seed QFQ历史请求或行覆盖未闭合")
        from stock_a.application.pg_price_profiles import _slim_profile_history_row

        bulk_histories = {
            sym: [_slim_profile_history_row(r) for r in rs]
            for sym, rs in bulk_resp["rows_by_symbol"].items()
        }
        del bulk_resp
    using_shared_pool = shared_compute_pool is not None and worker_count > 1
    pool = (
        shared_compute_pool
        if using_shared_pool
        else (
            ProcessPoolExecutor(
                max_workers=worker_count,
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_seed_preview_init,
                initargs=(context,),
            )
            if worker_count > 1
            else None
        )
    )
    pool_faulted = False
    try:
        page_limit = 500 if bulk_histories is not None else 100
        while True:
            target_page = read_baostock_price_page(
                config,
                target_session=target_session,
                cutoff=research_cutoff,
                source_capture_id=None,
                price_coordinate="FORWARD_ADJUSTED",
                offset=offset,
                limit=page_limit,
                market="ALL",
                board="ALL",
                allow_full_pool_page=(page_limit > 100),
            )
            if (
                target_page["total_count"] < len(profiles)
                or target_page["version_status"] != "CLOSED"
                or target_page["partition_closed"] is not True
            ):
                raise ValueError("BaoStock QFQ来源池与画像身份不一致")
            from stock_a.sources.baostock.identity import eligible_research_board

            selected_target_rows = [
                row
                for row in target_page["rows"]
                if eligible_research_board(row.get("source_symbol")) is not None
                and (
                    selected_symbols is None or row["source_symbol"] in selected_symbols
                )
            ]
            page_symbols = tuple(row["source_symbol"] for row in selected_target_rows)
            if bulk_histories is not None and all(
                symbol in bulk_histories for symbol in page_symbols
            ):
                histories_by_symbol = {
                    symbol: list(bulk_histories[symbol]) for symbol in page_symbols
                }
            else:
                histories_by_symbol = {symbol: [] for symbol in page_symbols}
                history_offset = 0
                history_total = None
                while page_symbols:
                    history_page = read_baostock_price_history_batch(
                        config,
                        source_symbols=page_symbols,
                        sessions=sessions,
                        source_capture_id=None,
                        price_coordinate="FORWARD_ADJUSTED",
                        cutoff=research_cutoff,
                        offset=history_offset,
                        limit=5000,
                    )
                    page_info = history_page["page"]
                    if history_total is None:
                        history_total = int(page_info["total"])
                    elif int(page_info["total"]) != history_total:
                        raise ValueError("Seed QFQ历史分页期间分母发生变化")
                    if any(
                        item.get("coverage_status") != "COMPLETE"
                        for item in history_page.get("coverage", ())
                    ):
                        raise ValueError("Seed QFQ历史请求或行覆盖未闭合")
                    for row in history_page.get("rows", ()):
                        histories_by_symbol[row["source_symbol"]].append(row)
                    next_history = page_info.get("next_offset")
                    if next_history is None:
                        break
                    history_offset = int(next_history)
                if (
                    history_total is not None
                    and sum(map(len, histories_by_symbol.values())) != history_total
                ):
                    raise ValueError("Seed QFQ历史页没有闭合")
            target_row_by_symbol = {
                row["source_symbol"]: row for row in selected_target_rows
            }
            candidates = [
                {
                    "source_symbol": symbol,
                    "market": target_row_by_symbol[symbol].get("market"),
                    "board": target_row_by_symbol[symbol].get("board"),
                    "history_rows": histories_by_symbol[symbol],
                    "saved_profile": profiles[symbol],
                }
                for symbol in page_symbols
            ]
            if pool is not None and using_shared_pool:
                from stock_a.application.pg_price_profiles import (
                    DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS as _SEED_WORKER_TIMEOUT,
                    await_compute_future as _await_seed_future,
                )

                chunk_len = max(1, (len(candidates) + worker_count - 1) // worker_count)
                chunks = [
                    (candidates[i : i + chunk_len], context)
                    for i in range(0, len(candidates), chunk_len)
                ]
                seed_futs = [
                    pool.submit(_seed_preview_batch_worker, ch) for ch in chunks
                ]
                previews = []
                try:
                    for sf in seed_futs:
                        part = _await_seed_future(
                            sf,
                            timeout_seconds=_SEED_WORKER_TIMEOUT,
                            timeout_error_factory=lambda err: ResearchEntryError(
                                "SEED_COMPUTE_WORKER_TIMEOUT",
                                f"Seed工作进程在{_SEED_WORKER_TIMEOUT:.1f}s内无响应（target={target_session.isoformat()}）",
                            ),
                            broken_error_factory=lambda err: ResearchEntryError(
                                "SEED_COMPUTE_WORKER_BROKEN",
                                f"Seed工作进程异常退出（target={target_session.isoformat()}）：{err}",
                            ),
                        )
                        previews.extend(part)
                except Exception:
                    for sf in seed_futs:
                        sf.cancel()
                    raise
            elif pool is not None:
                from stock_a.application.pg_price_profiles import (
                    DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS as _SEED_WORKER_TIMEOUT,
                    await_compute_future as _await_seed_future,
                )

                chunk_len = max(1, (len(candidates) + worker_count - 1) // worker_count)
                chunks = [
                    candidates[i : i + chunk_len]
                    for i in range(0, len(candidates), chunk_len)
                ]
                seed_futs = [
                    pool.submit(_seed_preview_batch_worker, (ch, context))
                    for ch in chunks
                ]
                previews = []
                try:
                    for sf in seed_futs:
                        part = _await_seed_future(
                            sf,
                            timeout_seconds=_SEED_WORKER_TIMEOUT,
                            timeout_error_factory=lambda err: ResearchEntryError(
                                "SEED_COMPUTE_WORKER_TIMEOUT",
                                f"Seed工作进程在{_SEED_WORKER_TIMEOUT:.1f}s内无响应（target={target_session.isoformat()}）",
                            ),
                            broken_error_factory=lambda err: ResearchEntryError(
                                "SEED_COMPUTE_WORKER_BROKEN",
                                f"Seed工作进程异常退出（target={target_session.isoformat()}）：{err}",
                            ),
                        )
                        previews.extend(part)
                except Exception:
                    for sf in seed_futs:
                        sf.cancel()
                    raise
            else:
                previews = (
                    _seed_preview(candidate, context) for candidate in candidates
                )
            for candidate, (preview, error_code) in zip(
                candidates, previews, strict=True
            ):
                symbol = candidate["source_symbol"]
                rows = candidate["history_rows"]
                if isinstance(error_code, tuple):
                    raise ResearchEntryError(*error_code)
                if error_code is not None:
                    unavailable = {"state": "UNKNOWN", "reasons": [error_code]}
                    seed_facts[symbol] = {
                        "predicates": {},
                        "safety": unavailable,
                        "s1": unavailable,
                        "s2": unavailable,
                        "seed": unavailable,
                        "raw_prewatch": unavailable,
                        "formal_eligibility": "NOT_AUTHORIZED",
                        "qualification": unavailable_source_qualification(error_code),
                        "reason": error_code,
                    }
                    continue
                target_row = next(
                    row for row in rows if row.get("session_date") == target_session
                )
                previous, prior_close, current_close = preview.pop("_seed_cross_inputs")
                qfq_close_quality = target_row.get("qfq_close_quality")
                qfq_close_reason = target_row.get("qfq_close_reason")
                if "qfq_close_quality" not in target_row:
                    qfq_close_quality = current_close.quality
                    qfq_close_reason = current_close.reason
                qfq_close_value = target_row.get("qfq_close")
                if "qfq_close_quality" not in target_row:
                    qfq_close_value = current_close.value
                if qfq_close_quality == "OBSERVED":
                    if qfq_close_value is None:
                        raise ResearchEntryError(
                            "QFQ_TARGET_CLOSE_QUALITY_VALUE_MISMATCH",
                            "QFQ收盘质量为OBSERVED但目标行收盘值缺失",
                        )
                    try:
                        qfq_close_fraction = Fraction(qfq_close_value)
                    except (TypeError, ValueError, ZeroDivisionError) as error:
                        raise ResearchEntryError(
                            "QFQ_TARGET_CLOSE_VALUE_INVALID",
                            "QFQ目标收盘不是精确数值",
                        ) from error
                    if qfq_close_fraction <= 0:
                        raise ResearchEntryError(
                            "QFQ_TARGET_CLOSE_VALUE_INVALID",
                            "QFQ目标收盘必须为正数",
                        )
                    qfq_close_value = str(qfq_close_fraction)
                elif qfq_close_value is not None:
                    raise ResearchEntryError(
                        "QFQ_TARGET_CLOSE_QUALITY_VALUE_MISMATCH",
                        "非OBSERVED的QFQ收盘质量不能携带数值",
                    )
                actual_quote_state = preview["actual_quote_state"]
                raw_quote = tuple(
                    target_row.get(column)
                    for column in ("raw_open", "raw_high", "raw_low", "raw_close")
                )
                current_ma = preview["core"]["fields"]["core.ma20"]
                if (
                    previous is not None
                    and previous.quality == "OBSERVED"
                    and prior_close
                    and prior_close.quality == "OBSERVED"
                    and current_close
                    and current_close.quality == "OBSERVED"
                    and current_ma["quality"] == "OBSERVED"
                ):
                    crossed = Fraction(prior_close.value) <= Fraction(
                        previous.value
                    ) and Fraction(current_close.value) > Fraction(
                        current_ma["value"]["exact"]
                    )
                    cross = _tri(
                        crossed,
                        None if crossed else "PREVIOUS_MA20_CROSS_NOT_MET",
                    )
                else:
                    cross = _tri(None, "PREVIOUS_MA20_CROSS_INPUT_UNKNOWN")
                seed = source_seed_predicates(
                    preview,
                    rps["facts"][symbol]["rps5_delta3_pp"],
                    cross,
                    source_symbol=symbol,
                    universe_result=universe_result,
                    target_row=target_row,
                    price_limit_fact=price_limit_by_symbol.get(symbol),
                )
                seed["core"] = {
                    key: preview["core"]["fields"][key]
                    for key in (
                        "core.bias20_atr",
                        "core.liquidity_mean20",
                        "core.price_damage",
                        "core.ma20",
                        "core.range_ratio",
                        "core.atr_ratio",
                        "core.vol_ratio",
                    )
                }
                seed["native_price"] = {
                    "actual_quote": actual_quote_state == "ACTUAL",
                    "actual_quote_state": actual_quote_state,
                    "actual_quote_reason": preview["actual_quote_reason"],
                    "raw_close": (
                        str(Fraction(raw_quote[3]))
                        if actual_quote_state == "ACTUAL"
                        else None
                    ),
                    "qfq_close": str(qfq_close_value)
                    if qfq_close_quality == "OBSERVED"
                    else None,
                    "qfq_close_quality": qfq_close_quality or "UNKNOWN",
                    "qfq_close_reason": qfq_close_reason,
                    "qfq_price_quality": current_close.quality
                    if current_close
                    else "UNKNOWN_DATA",
                    "qfq_price_reason": current_close.reason
                    if current_close
                    else "QFQ_TARGET_PRICE_UNAVAILABLE",
                    "fields": {
                        key: preview["core"]["fields"][key]
                        for key in ("core.ret1", "core.ret5", "core.ret20", "core.ma20")
                    },
                }
                saved = profiles[symbol]
                seed["saved_profile_core"] = {
                    name: {
                        "value": str(saved[name])
                        if saved.get(name) is not None
                        else None,
                        "quality": "UNKNOWN"
                        if profile_snapshot_missing
                        else saved.get(f"{name}_quality"),
                        "reason": "PROFILE_SNAPSHOT_MISSING"
                        if profile_snapshot_missing
                        else saved.get(f"{name}_reason"),
                    }
                    for name in ("bias20_atr", "ma20", "price_damage")
                }
                seed["profile"] = {
                    item["field_id"]: {
                        key: item.get(key) for key in ("quality", "value", "reason")
                    }
                    for item in preview["profile_preview"]["components"]
                    if item["field_id"]
                    in {
                        "profile.compression",
                        "profile.extension",
                        "profile.ma_structure",
                    }
                }
                seed["rps"] = {
                    key: {
                        "quality": value.quality,
                        "value": str(value.value) if value.value is not None else None,
                        "reason": value.reason,
                    }
                    for key, value in rps["facts"][symbol].items()
                }
                seed_facts[symbol] = seed
            offset = target_page["next_offset"]
            if offset is None:
                break
    except Exception:
        pool_faulted = True
        if pool is not None and not using_shared_pool:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_seed_pool,
            )

            _shutdown_seed_pool(pool, force_terminate=True)
            pool = None
        raise
    finally:
        if pool is not None and not using_shared_pool:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_seed_pool,
            )

            _shutdown_seed_pool(pool, force_terminate=pool_faulted)
    if bulk_histories is not None:
        bulk_histories.clear()
        bulk_histories = None
    expected_symbols = (
        set(profiles) if selected_symbols is None else set(profiles) & selected_symbols
    )
    if set(seed_facts) != expected_symbols:
        raise ValueError("Seed事实没有覆盖完整来源池")
    seed_counts = Counter(fact["seed"]["state"] for fact in seed_facts.values())
    result = {
        "producer_version": SOURCE_POOL_SEED_PRODUCER_VERSION,
        "target_session": target_session,
        "research_cutoff": research_cutoff,
        "source_capture_id": source_capture_id,
        "history_session_count": history_session_count,
        "profile_input_note": (
            "该日无已存画像；以同一BaoStock paired capture的QFQ与现役Core/Profile合同即时计算，未生成画像快照。"
            if profile_snapshot_missing
            else "同源、同窗口摘要且质量完整的已存Core字段直接复用；未保存的比率和画像分项按现役合同从QFQ计算，画像不合格时回算。"
        ),
        "stored_profile_status": "MISSING_QFQ_RECOMPUTED"
        if profile_snapshot_missing
        else "AVAILABLE",
        "scope": rps["scope"],
        "rps_source": rps["rps_source"],
        "ranking_universe_count": rps["ranking_universe_count"],
        "evaluation_universe_count": rps["evaluation_universe_count"],
        "price_coordinate": rps["coordinate"],
        "corporate_action_continuity": rps["corporate_action_continuity"],
        "formal_research_universe": rps["formal_research_universe"],
        "endpoint_counts": rps["endpoint_counts"],
        "source_pool_total": sum(
            1 for symbol in profiles if eligible_research_board(symbol) is not None
        ),
        "seed_evaluated_count": len(seed_facts),
        "seed_evaluation_scope": "FULL_SOURCE_POOL"
        if selected_symbols is None
        else "EXPLICIT_SOURCE_SYMBOLS",
        "seed_counts": {
            state: seed_counts[state] for state in ("TRUE", "FALSE", "UNKNOWN")
        },
        "facts": seed_facts,
    }
    if include_rps_read:
        result["rps_read"] = rps
    return result


def read_source_pool_seed(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int,
    profile_revision: str | None = None,
    profile_contract: dict[str, Any],
    history_session_count: int,
    selected_symbols: frozenset[str] | None = None,
    include_rps_read: bool = False,
    allow_qfq_profile_recompute: bool = False,
    cross_section_universe_version: str | None = None,
    cross_section_universe_capture_id: int | None = None,
    cross_section_contract_version: str | None = None,
    universe_match_status: str | None = None,
) -> dict[str, Any]:
    """读取完整PG Seed事实；没有精确已存结果时明确失败，不在GET重算全池。"""
    if target_session > research_cutoff:
        raise ValueError("研究目标不得晚于显式截止日")
    if selected_symbols is not None and (
        not isinstance(selected_symbols, frozenset)
        or any(not isinstance(symbol, str) or not symbol for symbol in selected_symbols)
    ):
        raise ValueError("来源模式的指定代码集合无效")
    d0 = read_source_d0_scenario_day(
        config,
        target_session=target_session,
        research_cutoff=research_cutoff,
        source_capture_id=source_capture_id,
        scenario="LAUNCH_CONFIRM",
        price_coordinate="FORWARD_ADJUSTED",
    )
    source_capture_id = d0["source_version"]["source_capture_id"]
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise StaticResearchPgError(
            "STATIC_SEED_CAPTURE_INVALID", "D0来源捕获ID不是有效数字业务键"
        )
    rows = read_source_pool_seed_facts(
        config,
        target_session=target_session,
        research_cutoff=research_cutoff,
        source_capture_id=source_capture_id,
        price_coordinate="FORWARD_ADJUSTED",
    )
    d0_by_symbol = {item["source_symbol"]: item for item in d0["results"]}
    if (
        len(rows) != d0["source_pool"]["source_count"]
        or {item["source_symbol"] for item in rows} != set(d0_by_symbol)
        or any(
            str(item["source_capture_id"])
            != str(d0["source_version"]["source_capture_id"])
            or item["source_capture_id"] != d0["source_version"]["source_capture_id"]
            for item in rows
        )
    ):
        raise StaticResearchPgError(
            "STATIC_SEED_IDENTITY_OR_PARTITION_MISMATCH",
            "PG Seed与D0来源捕获或完整分母不一致",
        )
    if any(item["history_session_count"] != history_session_count for item in rows):
        raise StaticResearchPgError(
            "STATIC_SEED_WINDOW_MISMATCH", "PG Seed历史窗口与请求不一致"
        )
    seed_scope = {
        (
            item.get("ranking_universe_count"),
            item.get("evaluation_universe_count"),
        )
        for item in rows
    }
    if len(seed_scope) != 1:
        raise StaticResearchPgError(
            "STATIC_SEED_SCOPE_CONTENT_MISMATCH",
            "Seed全池行的排名总体或评价总体计数不一致",
        )
    ranking_universe_count, evaluation_universe_count = next(iter(seed_scope))
    if ranking_universe_count is None or evaluation_universe_count is None:
        rps_source = "SOURCE_RELATIVE_POSITION_FALLBACK"
        formal_research_universe: bool | str = False
    elif ranking_universe_count == evaluation_universe_count:
        rps_source = "PG_CROSS_SECTION_DAY_FACTS"
        formal_research_universe = True
    elif ranking_universe_count > evaluation_universe_count:
        rps_source = "PG_CROSS_SECTION_RANKING_SUPERSET"
        formal_research_universe = False
    else:
        rps_source = "SOURCE_RELATIVE_POSITION_FALLBACK"
        formal_research_universe = False
    _target, _sessions, calendar_revision = resolve_pg_history_window(
        target_session.isoformat(), history_session_count
    )

    legacy_returns = any(
        item[f"core_{name}_quality"] == "UNKNOWN"
        and item[f"core_{name}_reason"] is None
        and item[f"core_{name}_numerator"] is None
        and item[f"core_{name}_denominator"] is None
        for item in rows
        for name in ("ret1", "ret5", "ret20")
    )
    profile_returns = (
        read_seed_profile_returns(
            config,
            target_session=target_session,
            source_capture_id=source_capture_id,
        )
        if legacy_returns
        else {}
    )
    for item in rows:
        profile = profile_returns.get(item["source_symbol"], {})
        item["return_field_sources"] = {}
        for name in ("ret1", "ret5", "ret20"):
            stem = f"core_{name}"
            if not (
                item[f"{stem}_quality"] == "UNKNOWN"
                and item[f"{stem}_reason"] is None
                and item[f"{stem}_numerator"] is None
                and item[f"{stem}_denominator"] is None
            ):
                item["return_field_sources"][name] = "SAVED_SEED"
                continue
            quality = profile.get(f"{name}_quality")
            reason = profile.get(f"{name}_reason")
            numerator = profile.get(f"{name}_exact_numerator")
            denominator = profile.get(f"{name}_exact_denominator")
            if (
                quality == "OBSERVED"
                and numerator is not None
                and denominator is not None
                and denominator > 0
            ):
                item[f"{stem}_quality"] = quality
                item[f"{stem}_numerator"] = numerator
                item[f"{stem}_denominator"] = denominator
                item["return_field_sources"][name] = "SAME_WINDOW_SAVED_PROFILE"
            elif quality in {"UNKNOWN", "NOT_APPLICABLE"} and reason:
                item[f"{stem}_quality"] = quality
                item[f"{stem}_reason"] = reason
                item["return_field_sources"][name] = "SAME_WINDOW_SAVED_PROFILE"
            else:
                item[f"{stem}_reason"] = "LEGACY_SEED_RETURN_NOT_STORED"
                item["return_field_sources"][name] = "UNAVAILABLE"

    def field_value(row: Mapping[str, Any], stem: str) -> FieldValue:
        quality = row[f"{stem}_quality"]
        numerator, denominator = (
            row.get(f"{stem}_numerator"),
            row.get(f"{stem}_denominator"),
        )
        if quality == "OBSERVED" and numerator is not None and denominator is not None:
            return FieldValue(Fraction(int(numerator), int(denominator)))
        return unknown(str(row.get(f"{stem}_reason") or f"{stem.upper()}_UNKNOWN"))

    def as_field(row: Mapping[str, Any], stem: str) -> dict[str, Any]:
        value = field_value(row, stem)
        return {
            "quality": "OBSERVED" if value.quality == "OBSERVED" else "UNKNOWN",
            "value": str(value.value) if value.quality == "OBSERVED" else None,
            "reason": value.reason,
        }

    facts: dict[str, dict[str, Any]] = {}
    rps_facts = {}
    rps_endpoint_counts: dict[str, dict[str, Any]] = {}
    core_measures = (
        "bias20_atr",
        "liquidity_mean20",
        "ma20",
        "ret1",
        "ret5",
        "ret20",
        "range_ratio",
        "atr_ratio",
        "vol_ratio",
    )
    for row in rows:
        symbol = row["source_symbol"]
        predicates = {
            name: _tri(
                state == "TRUE" if state in {"TRUE", "FALSE"} else None, reason or None
            )
            for name, state, reason in zip(
                row["predicate_ids"],
                row["predicate_states"],
                row["predicate_reasons"],
                strict=True,
            )
        }
        safety = {"state": row["safety_state"], "reasons": list(row["safety_reasons"])}
        s1 = {"state": row["s1_state"], "reasons": list(row["s1_reasons"])}
        s2 = {"state": row["s2_state"], "reasons": list(row["s2_reasons"])}
        source_seed = reduce_source_seed_shape(s1, s2)
        if source_seed["state"] != row["source_seed_state"]:
            raise StaticResearchPgError(
                "STATIC_SEED_STATE_CONFLICT", "PG来源Seed状态与S1/S2归约不一致"
            )
        seed = reduce_seed_with_safety(safety, source_seed)
        raw_prewatch = {
            "state": row["raw_prewatch_state"],
            "reasons": list(row["raw_prewatch_reasons"]),
            "implementation_status": "NOT_IMPLEMENTED",
            "unbound_condition": "MANDATORY_CORE_QUALITY_CONTRACT_UNBOUND",
        }
        public_gate = _and(
            *(
                dict(predicates[key])
                for key in (
                    "research_universe",
                    "actual_bar",
                    "normal_listing_phase",
                    "limited_price_rule",
                    "coordinate_ready",
                )
            )
        )
        formal_candidate = _and(public_gate, seed)
        formal_seed = (
            {
                "state": row["formal_seed_state"],
                "reasons": list(row.get("formal_seed_reasons") or ()),
            }
            if row.get("formal_seed_state") in {"TRUE", "FALSE", "UNKNOWN"}
            else formal_candidate
        )
        formal_prewatch = (
            {
                "state": row["formal_prewatch_state"],
                "reasons": list(row.get("formal_prewatch_reasons") or ()),
            }
            if row.get("formal_prewatch_state") in {"TRUE", "FALSE", "UNKNOWN"}
            else _and(formal_candidate, raw_prewatch)
        )
        qualification = source_qualification_explanation(
            predicates,
            s1=s1,
            s2=s2,
            safety=safety,
            seed=seed,
            formal_candidate_seed=formal_seed,
            source_seed=source_seed,
            prewatch=raw_prewatch,
            formal_prewatch=formal_prewatch,
        )
        core = {}
        for name in core_measures:
            item = as_field(row, f"core_{name}")
            if item["quality"] == "OBSERVED":
                item["value"] = {"exact": item["value"]}
            core[f"core.{name}"] = item
        core["core.price_damage"] = {
            "quality": row["core_price_damage_quality"],
            "value": row["core_price_damage"],
            "reason": row["core_price_damage_reason"],
        }
        native_fields = {}
        for name in ("ret1", "ret5", "ret20", "ma20"):
            item = as_field(row, f"core_{name}")
            if item["quality"] == "OBSERVED":
                item["value"] = {"exact": item["value"]}
            native_fields[f"core.{name}"] = item
        stored_close = (
            Fraction(
                int(row["target_close_numerator"]),
                int(row["target_close_denominator"]),
            )
            if row["target_close_numerator"] is not None
            and row["target_close_denominator"] is not None
            else None
        )
        native = {
            "actual_quote": bool(row["target_actual_quote"]),
            "actual_quote_state": predicates["actual_bar"]["state"],
            "actual_quote_reason": predicates["actual_bar"]["reason"],
            "close": str(stored_close) if stored_close is not None else None,
            "qfq_close": str(stored_close) if stored_close is not None else None,
            "qfq_close_quality": row["target_close_quality"],
            "qfq_close_reason": row["target_close_reason"],
            "fields": native_fields,
            "return_field_sources": row["return_field_sources"],
        }
        profile = {}
        for name in ("compression", "extension", "ma_structure"):
            profile[f"profile.{name}"] = {
                "value": row[f"profile_{name}_value"],
                "quality": row[f"profile_{name}_quality"],
                "reason": row[f"profile_{name}_reason"],
            }
        rps = {
            source_name: as_field(row, stored_name)
            for source_name, stored_name in (
                ("rps5", "rps5"),
                ("rps5_delta3_pp", "rps5_delta3"),
                ("rps20", "rps20"),
                ("rps20_delta3_pp", "rps20_delta3"),
            )
        }
        fact = {
            "predicates": predicates,
            "safety": safety,
            "s1": s1,
            "s2": s2,
            "seed": seed,
            "source_seed": source_seed,
            "formal_seed": formal_seed,
            "formal_prewatch": formal_prewatch,
            "raw_prewatch": raw_prewatch,
            "formal_eligibility": (
                "FORMAL_UNIVERSE_AND_QUALITY_BOUND"
                if public_gate["state"] == "TRUE"
                else "EXCLUDED"
                if public_gate["state"] == "FALSE"
                else "UNKNOWN"
            ),
            "qualification": qualification,
            "core": core,
            "native_price": native,
            "profile": profile,
            "rps": rps,
        }
        saved = {}
        for name in ("bias20_atr", "ma20", "price_damage"):
            key = f"core_{name}"
            saved[name] = (
                {
                    "value": str(row[key]) if row[key] is not None else None,
                    "quality": row[f"{key}_quality"],
                    "reason": row[f"{key}_reason"],
                }
                if name == "price_damage"
                else as_field(row, key)
            )
        fact["saved_profile_core"] = saved
        facts[symbol] = fact
        rps_facts[symbol] = {
            name: field_value(row, stored_name)
            for name, stored_name in (
                ("rps5", "rps5"),
                ("rps5_delta3_pp", "rps5_delta3"),
                ("rps20", "rps20"),
                ("rps20_delta3_pp", "rps20_delta3"),
            )
        }
    all_sessions = _load_calendar(target_session)[3]
    target_index = all_sessions.index(target_session)
    previous_rps_session = all_sessions[target_index - 3] if target_index >= 3 else None
    prior_rows = None
    if previous_rps_session is not None:
        try:
            prior_d0 = read_source_d0_scenario_day(
                config,
                target_session=previous_rps_session,
                research_cutoff=research_cutoff,
                source_capture_id=source_capture_id,
                scenario="LAUNCH_CONFIRM",
                price_coordinate="FORWARD_ADJUSTED",
            )
            prior_capture_id = prior_d0["source_version"]["source_capture_id"]
            if type(prior_capture_id) is not int or prior_capture_id <= 0:
                raise StaticResearchPgError(
                    "STATIC_SEED_CAPTURE_INVALID", "前一D0来源捕获ID不是有效数字业务键"
                )
            prior_rows = read_source_pool_seed_facts(
                config,
                target_session=previous_rps_session,
                research_cutoff=research_cutoff,
                source_capture_id=prior_capture_id,
                price_coordinate="FORWARD_ADJUSTED",
            )
            if (
                len(prior_rows) != prior_d0["source_pool"]["source_count"]
                or {item["source_symbol"] for item in prior_rows}
                != {item["source_symbol"] for item in prior_d0["results"]}
                or any(
                    str(item["source_capture_id"])
                    != str(prior_d0["source_version"]["source_capture_id"])
                    or item["source_capture_id"]
                    != prior_d0["source_version"]["source_capture_id"]
                    for item in prior_rows
                )
            ):
                raise StaticResearchPgError(
                    "STATIC_PRIOR_RPS_INCOMPLETE", "前一RPS端点来源池未闭合"
                )
        except StaticResearchPgError as error:
            if error.code not in {"STATIC_SEED_NOT_COMPUTED", "STATIC_D0_NOT_COMPUTED"}:
                raise
            prior_rows = None
    for period in (5, 20):
        current_key = f"rps{period}"
        current_known = sum(row[f"{current_key}_quality"] == "OBSERVED" for row in rows)
        prior_known = (
            sum(row[f"{current_key}_quality"] == "OBSERVED" for row in prior_rows)
            if prior_rows is not None
            else None
        )
        rps_endpoint_counts[f"{current_key}_0"] = {
            "total": len(rows),
            "known": current_known,
            "unknown": len(rows) - current_known,
            "session": target_session.isoformat(),
        }
        rps_endpoint_counts[f"{current_key}_3"] = {
            "total": len(prior_rows) if prior_rows is not None else None,
            "known": prior_known,
            "unknown": len(prior_rows) - prior_known
            if prior_rows is not None
            else None,
            "status": "SAVED" if prior_rows is not None else "NOT_COMPUTED",
            "session": previous_rps_session.isoformat()
            if previous_rps_session
            else None,
        }
    if selected_symbols is not None:
        facts = {
            symbol: facts[symbol] for symbol in sorted(selected_symbols & set(facts))
        }
    seed_counts = Counter(item["seed"]["state"] for item in facts.values())
    first = rows[0]
    seed_scope_label = (
        f"PG_CROSS_SECTION:{target_session.isoformat()}"
        if rps_source == "PG_CROSS_SECTION_DAY_FACTS"
        else f"PG_CROSS_SECTION_RANKING_SUPERSET:{target_session.isoformat()}"
        if rps_source == "PG_CROSS_SECTION_RANKING_SUPERSET"
        else "SOURCE_POOL_NON_PIT_EXPLORATORY"
    )
    result = {
        "status": "SAVED",
        "producer_version": SOURCE_POOL_SEED_PRODUCER_VERSION,
        "target_session": target_session,
        "research_cutoff": research_cutoff,
        "source_capture_id": source_capture_id,
        "history_session_count": history_session_count,
        "profile_input_note": "Seed、D0和RPS读取已存事实；旧Seed遗漏的收益字段仅从同捕获、同窗口画像补充，保留来源标记。",
        "stored_profile_status": "AVAILABLE",
        "scope": seed_scope_label,
        "rps_source": rps_source,
        "ranking_universe_count": ranking_universe_count,
        "evaluation_universe_count": evaluation_universe_count,
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "corporate_action_continuity": "UNKNOWN",
        "formal_research_universe": formal_research_universe,
        "calendar_revision": first["calendar_revision"],
        "endpoint_counts": rps_endpoint_counts,
        "source_pool_total": len(rows),
        "seed_evaluated_count": len(facts),
        "seed_evaluation_scope": "FULL_SOURCE_POOL"
        if selected_symbols is None
        else "EXPLICIT_SOURCE_SYMBOLS",
        "seed_counts": {
            state: seed_counts[state] for state in ("TRUE", "FALSE", "UNKNOWN")
        },
        "facts": facts,
    }
    if include_rps_read:
        result["rps_read"] = {
            "target_session": target_session,
            "research_cutoff": research_cutoff,
            "source_capture_id": source_capture_id,
            "scope": seed_scope_label,
            "rps_source": rps_source,
            "ranking_universe_count": ranking_universe_count,
            "evaluation_universe_count": evaluation_universe_count,
            "coordinate": "FORWARD_ADJUSTED",
            "price_coordinate": "FORWARD_ADJUSTED",
            "time_role": "NON_PIT_RETROSPECTIVE",
            "corporate_action_continuity": "UNKNOWN",
            "formal_research_universe": formal_research_universe,
            "calendar_revision": first["calendar_revision"],
            "endpoint_counts": rps_endpoint_counts,
            "facts": rps_facts,
        }
    return result


def _board_native(pool, symbols, peer_members, board_id, *, peer_cache=None):
    """以完整成员槽位计算非PIT板块事实，缺失值不缩减质量分母。"""
    facts = pool["facts"]

    def field(symbol, key):
        item = (
            facts.get(symbol, {}).get("native_price", {}).get("fields", {}).get(key, {})
        )
        value = item.get("value")
        return Fraction(value["exact"]) if item.get("quality") == "OBSERVED" else None

    def quote_state(symbol):
        native = facts.get(symbol, {}).get("native_price", {})
        state = native.get("actual_quote_state")
        if state in {"ACTUAL", "TRUE"}:
            return "TRUE"
        if state in {"CONFIRMED_SUSPENSION", "FALSE"}:
            return "FALSE"
        if state == "UNKNOWN":
            return "UNKNOWN"
        return "TRUE" if native.get("actual_quote") is True else "UNKNOWN"

    def metrics(members):
        n = len(members)
        quote_states = [quote_state(symbol) for symbol in members]
        quotes = quote_states.count("TRUE")
        suspended_quotes = quote_states.count("FALSE")
        unknown_quotes = quote_states.count("UNKNOWN")
        quote_ok = n >= 5 and quotes >= 5 and 5 * quotes >= 4 * n
        out = {
            "member_count": n,
            "actual_quote_count": quotes,
            "actual_quote_suspended_count": suspended_quotes,
            "actual_quote_unknown_count": unknown_quotes,
            "matched_source_count": sum(s in facts for s in members),
            "unmapped_source_count": sum(s not in facts for s in members),
            "quote_coverage": str(Fraction(quotes, n)) if n else None,
        }
        for period in (1, 5, 20):
            values = [
                v for s in members if (v := field(s, f"core.ret{period}")) is not None
            ]
            qualified = quote_ok and len(values) >= 5 and 5 * len(values) >= 4 * n
            out[f"ret{period}"] = {
                "known": len(values),
                "unknown": n - len(values),
                "median": str(median(values)) if qualified else None,
            }
            if period == 1:
                out["breadth"] = {
                    "known": len(values),
                    "unknown": n - len(values),
                    "positive": sum(v > 0 for v in values),
                    "value": str(Fraction(sum(v > 0 for v in values), len(values)))
                    if qualified
                    else None,
                }
        ma_pairs = []
        for s in members:
            native = facts.get(s, {}).get("native_price", {})
            ma = field(s, "core.ma20")
            if (
                quote_state(s) == "TRUE"
                and native.get("qfq_close") is not None
                and native.get("qfq_close_quality") == "OBSERVED"
                and ma is not None
            ):
                ma_pairs.append(Fraction(native["qfq_close"]) > ma)
        qualified = quote_ok and len(ma_pairs) >= 5 and 5 * len(ma_pairs) >= 4 * n
        out["ma20_width"] = {
            "known": len(ma_pairs),
            "unknown": n - len(ma_pairs),
            "above": sum(ma_pairs),
            "value": str(Fraction(sum(ma_pairs), len(ma_pairs))) if qualified else None,
        }
        return out

    if peer_cache is not None and "peers" in peer_cache:
        peers = peer_cache["peers"]
    else:
        peers = {key: metrics(members) for key, members in peer_members.items()}
        if peer_cache is not None:
            peer_cache["peers"] = peers
    result = deepcopy(peers[board_id])
    for period in (5, 20):
        key = f"ret{period}"
        values = sorted(
            Fraction(v[key]["median"])
            for v in peers.values()
            if v[key]["median"] is not None
        )
        own = result[key]["median"]
        rank = None
        if own is not None and len(values) >= 2:
            value = Fraction(own)
            rank = (
                Fraction(100)
                * (
                    sum(v < value for v in values)
                    + Fraction(sum(v == value for v in values) - 1, 2)
                )
                / (len(values) - 1)
            )
        result[key]["percentile"] = str(rank) if rank is not None else None
        result[key]["peer_count"] = len(values)
        result[key]["peer_total"] = len(peers)
    patterns = Counter()
    for symbol in symbols:
        fact = facts.get(symbol)
        state = _or(fact["s1"], fact["s2"])["state"] if fact else "UNKNOWN"
        patterns[state] += 1
    known = patterns["TRUE"] + patterns["FALSE"]
    k = patterns["TRUE"]
    wilson = None
    if known:
        z = 1.96
        p = k / known
        wilson = (
            p
            + z * z / (2 * known)
            - z * sqrt(p * (1 - p) / known + z * z / (4 * known * known))
        ) / (1 + z * z / known)
    result["source_pattern_width_non_pit"] = {
        "true": k,
        "false": patterns["FALSE"],
        "unknown": patterns["UNKNOWN"],
        "known_denominator": known,
        "width": str(Fraction(k, known)) if known else None,
        "wilson_lower": wilson,
        "meaning": "SOURCE_PATTERN_WIDTH_NON_PIT",
    }
    result["formal_seed_adjusted_width"] = {
        "state": "UNKNOWN",
        "reason": "FORMAL_SEED_ELIGIBILITY_UNPROVED",
    }
    result["history_changes"] = {
        "state": "UNKNOWN",
        "reason": "FORMAL_COMMON_COORDINATE_AND_MEMBERSHIP_UNPROVED",
    }
    safety = _and(
        _tri(
            len(symbols) >= 5
            and result["actual_quote_count"] >= 5
            and 5 * result["actual_quote_count"] >= 4 * len(symbols)
        ),
        _tri(None, "FORMAL_COORDINATE_UNPROVED"),
    )

    def threshold(value, minimum):
        return (
            _tri(Fraction(value) >= minimum)
            if value is not None
            else _tri(None, "NATIVE_INPUT_UNKNOWN")
        )

    seed_width = _tri(None, "FORMAL_SEED_WIDTH_UNKNOWN")
    delta = _tri(None, "FORMAL_COMMON_MEMBERSHIP_DELTA_UNKNOWN")
    warm = _and(
        safety,
        threshold(result["ret5"]["percentile"], 60),
        threshold(result["ret20"]["percentile"], 50),
        threshold(result["breadth"]["value"], Fraction(1, 2)),
        threshold(result["ma20_width"]["value"], Fraction(1, 2)),
        seed_width,
    )
    result["raw_qualification"] = {
        "safety": safety,
        "prewatch_raw": _and(safety, delta, seed_width),
        "warm_raw": warm,
        "confirmed_raw": _and(
            warm,
            threshold(result["ret5"]["percentile"], 70),
            threshold(result["ret20"]["percentile"], 60),
            threshold(result["breadth"]["value"], Fraction(55, 100)),
            threshold(result["ma20_width"]["value"], Fraction(55, 100)),
            delta,
            _tri(None, "CNY_CONCENTRATION_UNKNOWN"),
        ),
    }
    result["formal_eligibility"] = "NOT_AUTHORIZED"
    result["scope"] = "SOURCE_POOL_NON_PIT_EXPLORATORY"
    result["source_capture_id"] = pool["source_capture_id"]
    result["price_coordinate"] = "FORWARD_ADJUSTED"
    result["time_role"] = "NON_PIT_RETROSPECTIVE"
    return result


def _cross_period_boards(peer_members, inputs):
    """固定成员下逐字段取双端交集，再对同类型板块全集求中秩。"""
    target, prior, previous = (
        "target",
        "three_official_sessions_before",
        "previous_official_session",
    )
    results = {}
    for board_id, members in peer_members.items():
        n = len(members)
        endpoints = {}
        for endpoint in (target, prior, previous):
            states = []
            for symbol in members:
                item = inputs.get(symbol, {}).get(endpoint, {})
                state = item.get("actual_quote_state")
                if state in {"ACTUAL", "TRUE"}:
                    states.append("TRUE")
                elif state in {"CONFIRMED_SUSPENSION", "FALSE"}:
                    states.append("FALSE")
                elif state == "UNKNOWN":
                    states.append("UNKNOWN")
                else:
                    states.append(
                        "TRUE" if item.get("actual_quote") is True else "UNKNOWN"
                    )
            quotes = states.count("TRUE")
            endpoints[endpoint] = {
                "actual_quote_count": quotes,
                "suspended_quote_count": states.count("FALSE"),
                "unknown_quote_count": states.count("UNKNOWN"),
                "quote_coverage": str(Fraction(quotes, n)) if n else None,
            }
        result = {
            "scope": "SOURCE_POOL_NON_PIT_EXPLORATORY",
            "membership_mode": "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT",
            "price_coordinate": "FORWARD_ADJUSTED",
            "member_count": n,
            "mapped_count": sum(bool(inputs.get(s, {}).get("mapped")) for s in members),
            "unmapped_count": sum(not inputs.get(s, {}).get("mapped") for s in members),
            "endpoints": endpoints,
        }
        for field, earlier in (
            ("ret5", prior),
            ("ret20", prior),
            ("ret1", prior),
            ("above_ma20", prior),
            ("ret1_delta1", previous),
        ):
            raw_field = "ret1" if field == "ret1_delta1" else field
            a = {s: inputs.get(s, {}).get(target, {}).get(raw_field) for s in members}
            b = {s: inputs.get(s, {}).get(earlier, {}).get(raw_field) for s in members}
            common = [s for s in members if a[s] is not None and b[s] is not None]
            qualified = (
                n >= 5
                and len(common) >= 5
                and 5 * len(common) >= 4 * n
                and all(
                    endpoints[e]["actual_quote_count"] >= 5
                    and 5 * endpoints[e]["actual_quote_count"] >= 4 * n
                    for e in (target, earlier)
                )
            )

            def aggregate(values):
                if not qualified:
                    return None
                if raw_field == "above_ma20":
                    return Fraction(sum(values), len(values))
                numbers = [Fraction(v) for v in values]
                if raw_field == "ret1":
                    return Fraction(sum(v > 0 for v in numbers), len(numbers))
                return median(numbers)

            now = aggregate([a[s] for s in common])
            before = aggregate([b[s] for s in common])
            result[field] = {
                "target_known": sum(v is not None for v in a.values()),
                "prior_known": sum(v is not None for v in b.values()),
                "target_unknown": sum(v is None for v in a.values()),
                "prior_unknown": sum(v is None for v in b.values()),
                "common_count": len(common),
                "denominator": n,
                "target": str(now) if now is not None else None,
                "prior": str(before) if before is not None else None,
                "delta": str(now - before)
                if now is not None and before is not None
                else None,
            }
        results[board_id] = result
    for field in ("ret5", "ret20"):
        for endpoint in ("target", "prior"):
            values = [
                Fraction(row[field][endpoint])
                for row in results.values()
                if row[field][endpoint] is not None
            ]
            for row in results.values():
                own = row[field][endpoint]
                rank = None
                if own is not None and len(values) >= 2:
                    value = Fraction(own)
                    rank = (
                        100
                        * (
                            sum(v < value for v in values)
                            + Fraction(sum(v == value for v in values) - 1, 2)
                        )
                        / (len(values) - 1)
                    )
                row[field][endpoint + "_percentile"] = (
                    str(rank) if rank is not None else None
                )
                row[field][endpoint + "_peer_count"] = len(values)
        for row in results.values():
            metric = row[field]
            a, b = metric["target_percentile"], metric["prior_percentile"]
            metric["percentile_delta_pp"] = (
                str(Fraction(a) - Fraction(b))
                if a is not None and b is not None
                else None
            )
    for row in results.values():
        dq = row["ret5"]["percentile_delta_pp"]
        delta1 = row["ret1_delta1"]["delta"]
        pulse = _and(
            _tri(Fraction(dq) >= 10) if dq is not None else _tri(None, "DQ5_UNKNOWN"),
            _tri(Fraction(delta1) >= Fraction(5, 100))
            if delta1 is not None
            else _tri(None, "BREADTH_DELTA1_UNKNOWN"),
        )
        row["rotation"] = {
            "scope": "SOURCE_POOL_NON_PIT_EXPLORATORY",
            "dq5_pp": dq,
            "breadth_delta3": row["ret1"]["delta"],
            "breadth_delta1": delta1,
            "pulse": pulse,
            "formal_state": "NOT_EVALUATED",
            "reason": "FROZEN_EPISODE_AND_BASKET_UNAVAILABLE",
        }
    return results


def _loo_differences(before, after):
    """仅对两侧均已知的同口径板块结果计算差值。"""

    def difference(left, right):
        return (
            str(Fraction(right) - Fraction(left))
            if left is not None and right is not None
            else None
        )

    return {
        "ret5_median": difference(before["ret5"]["median"], after["ret5"]["median"]),
        "ret20_median": difference(before["ret20"]["median"], after["ret20"]["median"]),
        "breadth": difference(before["breadth"]["value"], after["breadth"]["value"]),
        "ma20_width": difference(
            before["ma20_width"]["value"], after["ma20_width"]["value"]
        ),
        "rs5_pp": difference(before["ret5"]["percentile"], after["ret5"]["percentile"]),
        "rs20_pp": difference(
            before["ret20"]["percentile"], after["ret20"]["percentile"]
        ),
    }


def read_board_seed_facts(
    config: dict[str, Any],
    pool: Mapping[str, Any],
    *,
    snapshot_id: str,
    board_kind: str,
    board_native_id: str,
    peer_members: Mapping[str, list[str]] | None = None,
    cross_period_inputs: Mapping[str, Any] | None = None,
    cross_period_sessions: Mapping[str, str] | None = None,
    loo_symbol: str | None = None,
) -> dict[str, Any]:
    """复用现役成员读取，按完整成员计数并保留未映射未知。"""
    offset = 0
    symbols = []
    while True:
        page = read_tdx_sector_members(
            config,
            snapshot_id=snapshot_id,
            board_kind=board_kind,
            board_native_id=board_native_id,
            target_session=pool["target_session"],
            research_cutoff=pool["research_cutoff"],
            source_capture_id=pool["source_capture_id"],
            profile_revision=pool.get("profile_revision"),
            offset=offset,
            limit=100,
        )
        symbols.extend(row["source_symbol"] for row in page["rows"])
        offset += len(page["rows"])
        if offset >= page["source_member_count"]:
            break
        if not page["rows"]:
            raise ValueError("板块成员分页未闭合")
    if len(symbols) != len(set(symbols)) or len(symbols) != page["source_member_count"]:
        raise ValueError("板块成员重复或分母不闭合")
    counts = Counter(
        pool["facts"][symbol]["seed"]["state"] if symbol in pool["facts"] else "UNKNOWN"
        for symbol in symbols
    )
    result = {
        "board_kind": board_kind,
        "board_native_id": board_native_id,
        "snapshot_id": snapshot_id,
        "membership_mode": page["membership_mode"],
        "member_count": len(symbols),
        "matched_source_count": sum(symbol in pool["facts"] for symbol in symbols),
        "seed_counts": {state: counts[state] for state in ("TRUE", "FALSE", "UNKNOWN")},
        "evaluable_count": counts["TRUE"] + counts["FALSE"],
        "members": [
            {
                "source_symbol": symbol,
                "seed": pool["facts"].get(symbol)
                or {
                    "seed": {
                        "state": "UNKNOWN",
                        "reasons": ["MEMBER_NOT_IN_EXACT_TARGET_SOURCE_POOL"],
                    }
                },
            }
            for symbol in symbols
        ],
    }
    if peer_members is not None:
        if set(peer_members.get(board_native_id, ())) != set(symbols):
            raise ValueError("板块完整成员与同类板块读取不一致")
        result["native"] = _board_native(pool, symbols, peer_members, board_native_id)
        if cross_period_inputs is not None:
            result["native"]["cross_period"] = _cross_period_boards(
                peer_members, cross_period_inputs
            )[board_native_id]
            result["native"]["cross_period"]["sessions"] = cross_period_sessions
        if loo_symbol is not None:
            known_symbol = loo_symbol in pool["facts"] or any(
                loo_symbol in members for members in peer_members.values()
            )
            if not known_symbol:
                result["loo"] = {
                    "source_symbol": loo_symbol,
                    "state": "UNKNOWN",
                    "reason": "SOURCE_SYMBOL_NOT_FOUND",
                }
            elif loo_symbol not in symbols:
                result["loo"] = {"source_symbol": loo_symbol, "state": "NOT_APPLICABLE"}
            else:
                reduced = {
                    key: [s for s in members if s != loo_symbol]
                    for key, members in peer_members.items()
                }
                after = _board_native(
                    pool, reduced[board_native_id], reduced, board_native_id
                )
                if cross_period_inputs is not None:
                    after["cross_period"] = _cross_period_boards(
                        reduced, cross_period_inputs
                    )[board_native_id]
                    after["cross_period"]["sessions"] = cross_period_sessions
                result["loo"] = {
                    "source_symbol": loo_symbol,
                    "state": "APPLIED",
                    "source_mapping": "MAPPED"
                    if loo_symbol in pool["facts"]
                    else "UNMAPPED",
                    "affected_board_count": sum(
                        loo_symbol in members for members in peer_members.values()
                    ),
                    "before": result["native"],
                    "after": after,
                    "differences": _loo_differences(result["native"], after),
                }
    return result
