"""LAUNCH正式准入纯投影与已存事实的用户解释。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.domain import FieldValue, unknown
from stock_a.research.admission import SCENARIOS, admit


def _raw_field(state: object, reason: str) -> FieldValue:
    if state == "TRUE":
        return FieldValue(True)
    if state == "FALSE":
        return FieldValue(False)
    return unknown(reason)


def _unique(values: Sequence[object]) -> list[str]:
    return sorted({value for value in values if isinstance(value, str) and value})


def prepare_source_d0_launch_formal_admission(
    *,
    entity_id: str,
    target_session: date,
    source_capture_id: int,
    raw_fact_id: int,
    raw_state: str,
    raw_reason: str,
    raw_role: str,
    gates: Mapping[str, FieldValue],
    gate_reasons: Mapping[str, Any],
    close: FieldValue,
    phc20: FieldValue | None = None,
    session_ordinal: int,
    next_session: date | None,
    window_start: date,
    evidence_ref: str,
    scenario: str = "LAUNCH_CONFIRM",
    ma5: FieldValue | None = None,
    ma20: FieldValue | None = None,
    r5: FieldValue | None = None,
    r20: FieldValue | None = None,
    prior_episode_id: str | None = None,
    prior_episode_valid: FieldValue | None = None,
    support_anchor_id: str | None = None,
    support_lower: FieldValue | None = None,
    support_valid: FieldValue | None = None,
) -> dict[str, Any]:
    """将闭合的已存D0原始事实送入R1纯核（支持LAUNCH_CONFIRM、RECOVERY_TURN及预留PB/CONT接口）。"""
    gate_order = (
        "research_universe",
        "actual_quote",
        "coordinate_window",
        "d0_liquidity",
        "non_core_damage",
        "non_extreme_extension",
        "non_first_day_damage",
        "non_severe_drop",
    )
    if (
        not entity_id
        or type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(raw_fact_id) is not int
        or raw_fact_id <= 0
        or scenario not in SCENARIOS
        or raw_state not in {"TRUE", "FALSE", "UNKNOWN"}
        or raw_role not in {"FORMAL", "DIAGNOSTIC"}
        or set(gates) != set(gate_order)
        or set(gate_reasons) != set(gate_order)
        or any(
            not (
                isinstance(reason, str)
                and reason
                or isinstance(reason, Mapping)
                and set(reason) == {"TRUE", "FALSE", "UNKNOWN"}
                and all(isinstance(value, str) and value for value in reason.values())
            )
            for reason in gate_reasons.values()
        )
        or type(window_start) is not date
        or window_start > target_session
        or not evidence_ref
    ):
        raise ValueError("D0正式准入必须绑定精确的原始事实、场景、角色、窗口和来源键")

    raw = _raw_field(raw_state, raw_reason or "RAW_SCENARIO_UNKNOWN")
    effective_role = raw_role
    if raw_state in {"FALSE", "UNKNOWN"}:
        # 无事件候选时保留契约三态；诊断TRUE不会被提升为正式事件。
        effective_role = "FORMAL"
    window_ref_suffix = (
        "PHC20_STRICT_PRIOR_20"
        if scenario == "LAUNCH_CONFIRM"
        else "RECOVERY_R20_OR_R5"
        if scenario == "RECOVERY_TURN"
        else f"{scenario}_WINDOW"
    )
    decision = admit(
        entity_id=entity_id,
        ordinal=session_ordinal,
        next_ordinal=session_ordinal + 1,
        coordinate_id=f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{source_capture_id}:{entity_id}",
        scenario=scenario,
        role=effective_role,
        raw=raw,
        gates=tuple(gates[key] for key in gate_order),
        close=close,
        phc20=phc20 if phc20 is not None else unknown("PHC20_NOT_PROVIDED"),
        ma5=ma5 if ma5 is not None else unknown(f"{scenario}_MA5_NOT_APPLICABLE"),
        ma20=ma20 if ma20 is not None else unknown(f"{scenario}_MA20_NOT_APPLICABLE"),
        r5=r5 if r5 is not None else unknown(f"{scenario}_R5_NOT_APPLICABLE"),
        r20=r20 if r20 is not None else unknown(f"{scenario}_R20_NOT_APPLICABLE"),
        prior_episode_id=prior_episode_id,
        prior_episode_valid=prior_episode_valid
        if prior_episode_valid is not None
        else unknown(f"{scenario}_PRIOR_EPISODE_NOT_REQUIRED"),
        support_anchor_id=support_anchor_id,
        support_lower=support_lower
        if support_lower is not None
        else unknown(f"{scenario}_SUPPORT_NOT_APPLICABLE"),
        support_valid=support_valid
        if support_valid is not None
        else unknown(f"{scenario}_SUPPORT_NOT_APPLICABLE"),
        evidence_ref=evidence_ref,
        window_ref=f"{window_start.isoformat()}..{target_session.isoformat()}:{window_ref_suffix}",
        capability_state="READY",
    )
    status = decision.status
    reason = decision.reason
    if status == "DIAGNOSTIC":
        status = "NOT_READY"
        reason = "RAW_ROLE_DIAGNOSTIC_NOT_FORMAL"

    gate_result: dict[str, dict[str, str]] = {}
    reason_codes = [raw_reason] if raw_reason else []
    for key in gate_order:
        field = gates[key]
        state = (
            "TRUE"
            if field.quality == "OBSERVED" and field.value is True
            else "FALSE"
            if field.quality == "OBSERVED" and field.value is False
            else "UNKNOWN"
        )
        reason_contract = gate_reasons[key]
        gate_reason = field.reason or (
            reason_contract.get(state)
            if isinstance(reason_contract, Mapping)
            else reason_contract
        )
        if raw_state != "TRUE" and state == "UNKNOWN" and gate_reason is None:
            gate_reason = "RAW_NOT_TRUE"
        gate_result[key] = {"state": state, "reason": gate_reason}
        if raw_state == "TRUE" and state != "TRUE":
            reason_codes.append(gate_reason)
    if status == "NOT_READY" and reason == "RAW_ROLE_DIAGNOSTIC_NOT_FORMAL":
        reason_codes.append(reason)
    elif status in {"BLOCKED", "NOT_READY"}:
        reason_codes.append(reason)
    if status == "NOT_REQUIRED":
        reason_codes.append("RAW_FALSE_NOT_REQUIRED")
    if status == "NOT_READY" and raw_state == "UNKNOWN":
        reason_codes.append("RAW_UNKNOWN")

    event = decision.event if status == "READY" else None
    line_value = Fraction(event.failure_line.value) if event is not None else None
    line_source = None
    line_window_count = 20
    if event is not None:
        raw_source_ref = event.failure_line.source_ref
        if scenario == "RECOVERY_TURN":
            if raw_source_ref == "T0_MA20":
                line_source = "R20_MA20"
                line_window_count = 20
            elif raw_source_ref == "T0_MA5":
                line_source = "R5_MA5"
                line_window_count = 5
            else:
                line_source = raw_source_ref
        else:
            line_source = raw_source_ref
    frozen_line = (
        {
            "numerator": line_value.numerator,
            "denominator": line_value.denominator,
            "coordinate": "FORWARD_ADJUSTED",
            "source": line_source,
            "source_window_start": window_start.isoformat(),
            "source_window_session_count": line_window_count,
            "source_event_ref": evidence_ref,
            "effective_from_session": next_session.isoformat()
            if next_session is not None
            else None,
        }
        if line_value is not None and next_session is not None
        else None
    )
    if status == "READY" and frozen_line is None:
        raise ValueError("READY事件缺少下一官方会话，不能生成出生冻结线")
    return {
        "scenario": scenario,
        "raw_role": raw_role,
        "raw_state": raw_state,
        "raw_reason": raw_reason,
        "admission_status": status,
        "admission_reason": reason,
        "formal_state": "TRUE"
        if status == "READY"
        else "FALSE"
        if status in {"BLOCKED", "NOT_REQUIRED"}
        else "UNKNOWN",
        "gates": gate_result,
        "reason_codes": _unique(reason_codes),
        "event_id": event.event_id if event is not None else None,
        "frozen_line": frozen_line,
        "raw_fact_id": raw_fact_id,
        "effective_from_session": next_session.isoformat()
        if frozen_line is not None and next_session is not None
        else None,
        "formal_episode_status": "NOT_CREATED",
        "d2_status": "NOT_IMPLEMENTED",
        "identity_scope": "SOURCE_SYMBOL_ONLY",
        "research_mode": "NON_PIT_EXPLORATORY",
        "price_coordinate": "FORWARD_ADJUSTED",
    }


prepare_source_d0_formal_admission = prepare_source_d0_launch_formal_admission


_SCENARIO_LABELS_ZH = {
    "LAUNCH_CONFIRM": "LAUNCH",
    "RECOVERY_TURN": "RECOVERY",
    "STRONG_PULLBACK": "PULLBACK",
    "TREND_CONTINUE": "CONTINUE",
}


def _project_scenario_admission(
    *,
    scenario: str,
    stored_day: Mapping[str, Any] | None,
    source_symbol: str,
    raw_fact: Mapping[str, Any],
) -> dict[str, Any]:
    label = _SCENARIO_LABELS_ZH.get(scenario, scenario)
    stored = (
        (stored_day.get("by_symbol") or {}).get(source_symbol)
        if isinstance(stored_day, Mapping)
        else None
    )
    if stored is None:
        raw_state = raw_fact.get("scenario_raw", "NOT_COMPUTED")
        day_status = (
            stored_day.get("status") if isinstance(stored_day, Mapping) else None
        )
        missing_reason = (
            stored_day.get("reason_code") if isinstance(stored_day, Mapping) else None
        ) or (
            "FORMAL_ADMISSION_SOURCE_SYMBOL_NOT_IN_PARTITION"
            if day_status == "AVAILABLE"
            else "FORMAL_ADMISSION_NOT_COMPUTED_FOR_EXACT_INPUT"
        )
        return {
            "raw_status": "AVAILABLE"
            if raw_state in {"TRUE", "FALSE", "UNKNOWN"}
            else "NOT_COMPUTED",
            "raw_state": raw_state,
            "formal_state": "NOT_COMPUTED",
            "admission_status": "NOT_COMPUTED",
            "message_zh": f"{label}正式准入typed事实未对该精确输入完成生产。",
            "reason_code": missing_reason,
            "reason_codes": [missing_reason],
            "raw_reason_codes": [raw_fact.get("main_reason")]
            if raw_fact.get("main_reason")
            else [],
            "event_status": "NOT_CREATED",
            "frozen_line_status": "NOT_CREATED",
            "effective_from_session": None,
            "frozen_line": None,
        }
    status = stored["admission_status"]
    formal_state = (
        "TRUE"
        if status == "READY"
        else "FALSE"
        if status in {"BLOCKED", "NOT_REQUIRED"}
        else "UNKNOWN"
    )
    message = {
        "READY": f"{label}原始条件与公共准入门均已证实；已创建正式事件与冻结参考线。",
        "BLOCKED": f"{label}原始条件为TRUE，但至少一个公共硬门已证FALSE；未创建事件或冻结线。",
        "NOT_READY": f"{label}正式准入仍有必需输入未知；未创建事件或冻结线。",
        "NOT_REQUIRED": f"{label}原始条件已证FALSE；本场景正式准入为NOT_REQUIRED。",
    }.get(status, f"{label}正式准入状态为{status}。")
    return {
        **stored,
        "raw_status": "AVAILABLE",
        "raw_state": stored["raw_state"],
        "formal_state": formal_state,
        "message_zh": message,
        "reason_code": stored["admission_reason"],
        "event_status": stored["event_status"],
        "frozen_line_status": "FROZEN"
        if status == "READY" and stored.get("frozen_line")
        else "NOT_REQUIRED"
        if status == "NOT_REQUIRED"
        else "NOT_CREATED",
        "effective_from_session": (stored.get("frozen_line") or {}).get(
            "effective_from_session"
        ),
    }


def _project_r04_symbol_summary(
    r04_formal_summary: Mapping[str, Any] | None,
    source_symbol: str,
) -> dict[str, Any]:
    if (
        not isinstance(r04_formal_summary, Mapping)
        or r04_formal_summary.get("status") != "AVAILABLE"
    ):
        reason = (
            r04_formal_summary.get("reason")
            if isinstance(r04_formal_summary, Mapping)
            else "R04_FORMAL_LIFECYCLE_NOT_COMPUTED"
        )
        return {
            "status": "NOT_COMPUTED",
            "reason": reason,
            "formal_episode_status": "NOT_COMPUTED",
            "d2_status": "NOT_COMPUTED",
            "risk_status": "NOT_COMPUTED",
            "priority_status": "NOT_COMPUTED",
            "d2_primary": None,
            "stock_risk": None,
            "stock_priority": None,
            "radar_events": [],
            "near_miss_items": [],
        }
    d2_primary = (r04_formal_summary.get("d2_primary_by_symbol") or {}).get(
        source_symbol
    )
    risk_by_symbol = (r04_formal_summary.get("stock_risk_summary") or {}).get(
        "by_symbol"
    ) or {}
    stock_risk = risk_by_symbol.get(source_symbol)
    priority_items = (r04_formal_summary.get("stock_priority") or {}).get("items") or ()
    stock_priority = next(
        (
            item
            for item in priority_items
            if isinstance(item, Mapping) and item.get("source_symbol") == source_symbol
        ),
        None,
    )
    radar_events = [
        item
        for item in (r04_formal_summary.get("radar_events") or ())
        if isinstance(item, Mapping) and item.get("source_symbol") == source_symbol
    ]
    near_miss_items = [
        item
        for item in (r04_formal_summary.get("near_miss_items") or ())
        if isinstance(item, Mapping) and item.get("source_symbol") == source_symbol
    ]
    if isinstance(d2_primary, Mapping):
        raw_primary_status = d2_primary.get("primary_status")
        formal_episode_status = (
            str(raw_primary_status) if raw_primary_status else "UNKNOWN"
        )
    else:
        formal_episode_status = "NO_ACTIVE_EPISODE"
    if isinstance(stock_risk, Mapping):
        rq = stock_risk.get("risk_quality")
        rl = stock_risk.get("risk_level")
        risk_status = (
            str(rl) if rq == "OBSERVED" and rl else str(rq) if rq else "UNKNOWN"
        )
    else:
        risk_status = "NOT_IN_FORMAL_UNIVERSE"
    if isinstance(stock_priority, Mapping):
        raw_priority_status = stock_priority.get("priority_status")
        priority_status = str(raw_priority_status) if raw_priority_status else "UNKNOWN"
    else:
        priority_status = "NOT_IN_FORMAL_UNIVERSE"
    return {
        "status": "AVAILABLE",
        "reason": None,
        "formal_episode_status": formal_episode_status,
        "d2_status": "AVAILABLE",
        "risk_status": risk_status,
        "priority_status": priority_status,
        "d2_primary": d2_primary,
        "stock_risk": stock_risk,
        "stock_priority": stock_priority,
        "radar_events": radar_events,
        "near_miss_items": near_miss_items,
    }


def present_source_formal_admission(
    *,
    stored_day: Mapping[str, Any],
    source_symbol: str,
    target_session: date,
    source_capture_id: int,
    d0_evidence: Mapping[str, Any] | None = None,
    stored_days_by_scenario: Mapping[str, Mapping[str, Any]] | None = None,
    r04_formal_summary: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """将PG完成事实或明确未计算状态投影给Focus和单股解释器（覆盖四场景与R04正式域）。"""
    if (
        not isinstance(source_symbol, str)
        or type(target_session) is not date
        or type(source_capture_id) is not int
    ):
        raise ValueError("准入页面投影必须绑定来源代码、日期、来源包和捕获")
    d0_scenarios = (d0_evidence or {}).get("scenarios") or {}
    days_by_scenario: dict[str, Mapping[str, Any] | None] = {
        "LAUNCH_CONFIRM": stored_day
    }
    if isinstance(stored_days_by_scenario, Mapping):
        for sc, day_data in stored_days_by_scenario.items():
            if sc in SCENARIOS and isinstance(day_data, Mapping):
                days_by_scenario[sc] = day_data
    projected_scenarios: dict[str, Any] = {}
    counts_by_scenario: dict[str, Any] = {}
    for scenario in SCENARIOS:
        sc_day = days_by_scenario.get(scenario)
        projected_scenarios[scenario] = _project_scenario_admission(
            scenario=scenario,
            stored_day=sc_day,
            source_symbol=source_symbol,
            raw_fact=d0_scenarios.get(scenario) or {},
        )
        if isinstance(sc_day, Mapping):
            counts_by_scenario[scenario] = sc_day.get("counts")
    r04_proj = _project_r04_symbol_summary(r04_formal_summary, source_symbol)
    any_scenario_available = any(
        isinstance(days_by_scenario.get(sc), Mapping)
        and days_by_scenario[sc].get("status") == "AVAILABLE"
        for sc in SCENARIOS
    )
    overall_status = (
        "AVAILABLE"
        if any_scenario_available or r04_proj["status"] == "AVAILABLE"
        else stored_day.get("status", "NOT_COMPUTED")
    )
    counts = stored_day.get("counts")
    total = stored_day.get("source_count")
    return {
        "contract": "STOCK_A_D0_EVENT_ADMISSION_R1",
        "status": overall_status,
        "scope": "SOURCE_SYMBOL_FORMAL_ADMISSION",
        "target_session": target_session.isoformat(),
        "source_capture_id": source_capture_id,
        "source_symbol": source_symbol,
        "identity_scope": "SOURCE_SYMBOL_ONLY",
        "research_mode": "NON_PIT_EXPLORATORY",
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "source_role_boundary": {
            "formal_admission_role": "FORMAL",
            "source_d0_raw_reader_role": "DIAGNOSTIC",
        },
        "source_count": total,
        "admission_counts": counts,
        "admission_counts_by_scenario": counts_by_scenario,
        "scenarios": projected_scenarios,
        "formal_episode_status": r04_proj["formal_episode_status"],
        "d2_status": r04_proj["d2_status"],
        "risk_status": r04_proj["risk_status"],
        "priority_status": r04_proj["priority_status"],
        "r04_formal": r04_proj,
        "qualification_status": (
            r04_proj["priority_status"]
            if r04_proj["status"] == "AVAILABLE"
            else "NOT_COMPUTED"
        ),
        "reason_codes": _unique(
            [
                code
                for item in projected_scenarios.values()
                for code in item.get("reason_codes", ())
            ]
        ),
        "database_write_attempted": False,
    }
