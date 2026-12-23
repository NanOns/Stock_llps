"""以只读Raw历史接通现役D1来源结构生成与后继观察。"""

from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from datetime import date
from fractions import Fraction
import os
import re
import time
from typing import Any, Mapping, Sequence

from stock_a.application.pg_research import (
    PgResearchBindingError,
    read_source_version_context,
)
from stock_a.application.research_window import resolve_pg_history_window
from stock_a.domain import FieldValue, exact_number, unknown
from stock_a.research.admission import Event
from stock_a.research.core import (
    CoreObservation,
    MarketSessionCalendar,
    calculate_core,
)
from stock_a.research.entry import _load_calendar
from stock_a.research.entry_core.fields import _render_field, _render_value
from stock_a.research.entry_history.support import _core_observation_from_pg_price_row
from stock_a.research.entry_history.history_preview import (
    _resolve_qfq_coordinates,
    prepare_source_d1_preview_context,
    research_stock_pg_d1_history_previews,
)
from stock_a.research.facts import boolean
from stock_a.research.d1_impulse import evaluate_d1_impulse_anchors
from stock_a.research.structure import (
    Anchor,
    Bar,
    CONTRACT as STRUCTURE_CONTRACT,
    SupportObservation,
    gap_fill,
    generate,
    impulse_retention,
    observe_support,
)
from stock_a.storage.postgres.baostock_price_facts import (
    read_baostock_price_history_batch,
    read_baostock_price_history_bulk,
    read_baostock_price_page,
)

STRUCTURE_TYPES = (
    "PIVOT_LOW",
    "PIVOT_HIGH",
    "RANGE_FLOOR",
    "RANGE_CEILING",
    "GAP_ZONE",
)
IMPULSE_STRUCTURE_TYPES = (
    "IMPULSE_BODY",
    "IMPULSE_LOW",
)
EXTENDED_STRUCTURE_TYPES = (
    "BREAKOUT_PLATFORM",
    "DYNAMIC_MA5",
    "DYNAMIC_MA20",
)
SEVEN_STRUCTURE_TYPES = STRUCTURE_TYPES + IMPULSE_STRUCTURE_TYPES
ALL_STRUCTURE_TYPES = SEVEN_STRUCTURE_TYPES + EXTENDED_STRUCTURE_TYPES
D1_PRODUCER_VERSION_5 = "STOCK_A_D1_BAOSTOCK_QFQ_R3"
D1_PRODUCER_VERSION_7 = "STOCK_A_D1_BAOSTOCK_QFQ_R4"
D1_PRODUCER_VERSION_10 = "STOCK_A_D1_BAOSTOCK_QFQ_R5"
D1_SUPPORTED_PRODUCER_VERSIONS = (
    D1_PRODUCER_VERSION_5,
    D1_PRODUCER_VERSION_7,
    D1_PRODUCER_VERSION_10,
)
_STRUCTURE_CORE_FIELD_NAMES = (
    "core.amount_ratio20",
    "core.prior_high20",
    "core.ma5",
    "core.ma20",
    "core.atr20",
    "core.clv",
    "core.ma_slope20_atr",
)


def expected_d1_structure_types_for_version(
    producer_version: str,
) -> tuple[str, ...]:
    """按D1生产者版本返回合同期望结构类型集合，不把缺行的新版降级为旧版。"""
    if producer_version == D1_PRODUCER_VERSION_10:
        return ALL_STRUCTURE_TYPES
    if producer_version == D1_PRODUCER_VERSION_7:
        return SEVEN_STRUCTURE_TYPES
    if producer_version == D1_PRODUCER_VERSION_5:
        return STRUCTURE_TYPES
    raise PgResearchBindingError(
        "D1_PRODUCER_VERSION_UNSUPPORTED",
        f"不支持的D1生产者版本: {producer_version}",
    )


MATERIAL_CHANGE_REASONS = (
    "SUPPORT_STATE_TRANSITION",
    "SUPPORT_ACCEPTANCE_TRANSITION",
    "SUPPORT_FRESHNESS_TRANSITION",
    "RETEST_QUALIFICATION_TRANSITION",
    "FIRST_VALID_TEST_OBSERVED",
    "FIRST_SEPARATED_SESSION_OBSERVED",
    "GAP_FILL_STAGE_TRANSITION",
)
_RANGE_TYPES = {"RANGE_FLOOR", "RANGE_CEILING"}
_SYMBOL = re.compile(r"(?:SH|SZ)\.[0-9]{6}")


def _field_from_rendered(value: Mapping[str, Any] | None, label: str) -> FieldValue:
    if not isinstance(value, Mapping):
        return unknown(f"{label.upper().replace('.', '_')}_NOT_PROVIDED")
    quality = value.get("quality")
    if quality == "OBSERVED":
        raw = value.get("value")
        if isinstance(raw, Mapping):
            raw = raw.get("exact")
        try:
            if isinstance(raw, bool) or raw is None:
                raise ValueError("非精确数值")
            return FieldValue(Fraction(str(raw)))
        except (TypeError, ValueError, ZeroDivisionError) as error:
            raise PgResearchBindingError(
                "D1_STRUCTURE_CORE_VALUE_INVALID",
                f"现役Core字段{label}不是精确有限数值",
            ) from error
    reason = value.get("reason")
    if not isinstance(reason, str) or not reason:
        reason = f"{label.upper().replace('.', '_')}_QUALITY_UNKNOWN"
    if quality == "NOT_APPLICABLE":
        return FieldValue(None, "NOT_APPLICABLE", reason)
    return unknown(reason)


def _valid_ohlc(values: Sequence[Any]) -> tuple[Fraction, ...] | None:
    try:
        o, h, low, close = tuple(exact_number(value) for value in values)
    except (TypeError, ValueError, ZeroDivisionError):
        return None
    if min(o, h, low, close) <= 0 or not low <= min(o, close) <= max(o, close) <= h:
        return None
    return o, h, low, close


def _history_observations(
    *,
    symbol: str,
    sessions: Sequence[date],
    history_rows: Sequence[Mapping[str, Any]],
    source_capture_id: int,
) -> tuple[
    tuple[CoreObservation, ...],
    tuple[Bar, ...],
    dict[date, Mapping[str, Any]],
]:
    normalized = symbol.strip().upper()
    if _SYMBOL.fullmatch(normalized) is None:
        raise PgResearchBindingError(
            "D1_STRUCTURE_SYMBOL_INVALID", "D1结构来源代码必须是SH./SZ.六位代码"
        )
    days = tuple(sessions)
    if (
        not days
        or tuple(sorted(set(days))) != days
        or any(type(day) is not date for day in days)
    ):
        raise PgResearchBindingError(
            "D1_STRUCTURE_SESSION_WINDOW_INVALID", "D1结构历史必须为唯一递增官方会话"
        )
    row_map: dict[date, Mapping[str, Any]] = {}
    for row in history_rows:
        day = row.get("session_date")
        row_qfq_cap = row.get("qfq_source_capture_id")
        if (
            type(day) is not date
            or day not in days
            or day in row_map
            or row.get("source_symbol") != normalized
            or (
                day == days[-1]
                and row.get("source_capture_id") != source_capture_id
                and not (type(row_qfq_cap) is int and row_qfq_cap > 0)
            )
        ):
            raise PgResearchBindingError(
                "D1_STRUCTURE_RAW_BINDING_INVALID",
                "D1结构历史混入错日、错代码或错包",
            )
        row_map[day] = row

    coords_by_session = _resolve_qfq_coordinates(normalized, days, row_map)
    observations: list[CoreObservation] = []
    bars: list[Bar] = []
    for ordinal, day in enumerate(days):
        row = row_map.get(day)
        day_expected_cap = (
            (row.get("qfq_source_capture_id") or source_capture_id)
            if day == days[-1] and isinstance(row, Mapping)
            else None
        )
        observation = _core_observation_from_pg_price_row(
            row,
            session=day,
            source_capture_id=day_expected_cap,
            price_coordinate="FORWARD_ADJUSTED",
            coordinate_id=coords_by_session[day],
        )
        values = (
            _valid_ohlc(
                tuple(
                    field.value
                    for field in (
                        observation.open,
                        observation.high,
                        observation.low,
                        observation.close,
                    )
                )
            )
            if observation.state == "ACTUAL"
            else None
        )
        if values is not None:
            observations.append(observation)
            bars.append(Bar(ordinal, FieldValue(values)))
            continue

        reason = (
            observation.close.reason or observation.close.quality or "QFQ_PRICE_UNKNOWN"
        )
        observations.append(observation)
        bars.append(Bar(ordinal, unknown(reason)))
    return tuple(observations), tuple(bars), row_map


def _core_at(
    observations: Sequence[CoreObservation],
    sessions: Sequence[date],
    *,
    end_index: int,
    calendar_id: str,
    calendar_revision: str,
) -> dict[str, FieldValue]:
    prefix = tuple(sessions[: end_index + 1])
    return calculate_core(
        tuple(observations[: end_index + 1]),
        official_calendar=MarketSessionCalendar(
            calendar_id=calendar_id,
            revision=calendar_revision,
            sessions=prefix,
        ),
    )


def _actual_field(observation: CoreObservation) -> FieldValue:
    if observation.state == "ACTUAL":
        return FieldValue(True)
    if observation.state == "CONFIRMED_SUSPENSION":
        return FieldValue(False)
    return unknown("UNKNOWN_ACTUAL_BAR_OR_PRICE_QUALITY")


def _window_statuses(
    observations: Sequence[CoreObservation], end_index: int
) -> tuple[tuple[int, str], ...]:
    return tuple(
        (
            position,
            item.state
            if item.state in {"ACTUAL", "CONFIRMED_SUSPENSION"}
            else "UNKNOWN",
        )
        for position, item in enumerate(observations[: end_index + 1])
    )


def _actual_bars_window(
    observations: Sequence[CoreObservation],
    bars: Sequence[Bar],
    end_index: int,
    count: int,
    *,
    exclude_current: bool = False,
) -> tuple[Bar, ...]:
    """按ACTUAL数量回溯取窗，允许跨越CONFIRMED_SUSPENSION，不可跳过UNKNOWN。"""
    start = end_index - 1 if exclude_current else end_index
    collected: list[Bar] = []
    for pos in range(start, -1, -1):
        state = observations[pos].state
        if state == "ACTUAL":
            collected.append(bars[pos])
            if len(collected) >= count:
                break
        elif state == "CONFIRMED_SUSPENSION":
            continue
        else:
            break
    collected.reverse()
    return tuple(collected)


def _is_valid_coordinate_id(coordinate_id: str | None) -> bool:
    return (
        isinstance(coordinate_id, str)
        and bool(coordinate_id)
        and "COORDINATE_UNKNOWN" not in coordinate_id
    )


def _window_coordinates_comparable(
    observations: Sequence[CoreObservation],
    window_bars: Sequence[Bar],
    target_coordinate_id: str | None,
) -> bool:
    if not _is_valid_coordinate_id(target_coordinate_id):
        return False
    return all(
        observations[bar.ordinal].coordinate_id == target_coordinate_id
        for bar in window_bars
    )


def _official_session_ordinals(sessions: Sequence[date]) -> tuple[int, ...] | None:
    if not sessions:
        return ()
    try:
        _, _, _, all_sessions = _load_calendar(sessions[-1])
        index_by_day = {day: idx for idx, day in enumerate(all_sessions)}
        if all(day in index_by_day for day in sessions):
            return tuple(index_by_day[day] for day in sessions)
    except Exception:
        return None
    return None


def _normalize_dynamic_ma_source_ref(source_ref: str | None) -> str | None:
    if source_ref == "R5_MA5":
        return "T0_MA5"
    if source_ref == "R20_MA20":
        return "T0_MA20"
    return source_ref


def _match_all_dynamic_ma_events(
    *,
    events_by_symbol: Mapping[str, Sequence[Any]] | None,
    symbol: str,
    entity_id: str,
    ordinal: int,
    official_ordinal: int | None = None,
    target_session: date | None = None,
    coordinate_id: str,
    source_capture_id: int | None = None,
    allowed_refs: set[str],
    expected_ma_value: Any = None,
) -> list[tuple[Event, str]]:
    """匹配当日全部真实获准的动态MA事件（保留同类型多事件，按event_id排序去重）。"""
    from stock_a.research.admission import FrozenLine

    if not isinstance(events_by_symbol, Mapping):
        return []
    accepted_entities = {symbol, entity_id}
    matched: list[tuple[Event, str]] = []
    seen_event_ids: set[str] = set()
    seen_evidence_keys: set[tuple[str, str, str]] = set()
    for raw_event in events_by_symbol.get(symbol, ()):
        if isinstance(raw_event, Event):
            if raw_event.entity_id not in accepted_entities:
                continue
            session_matches = (
                raw_event.session_ordinal == official_ordinal
                if official_ordinal is not None
                else False
            ) or raw_event.session_ordinal == ordinal
            if not session_matches:
                continue
            original_ref = raw_event.failure_line.source_ref
            normalized_ref = _normalize_dynamic_ma_source_ref(original_ref)
            if normalized_ref not in allowed_refs:
                continue
            event_coord = raw_event.failure_line.coordinate_id
            if not _is_valid_coordinate_id(coordinate_id):
                continue
            if event_coord == "FORWARD_ADJUSTED":
                continue
            if event_coord != coordinate_id:
                continue
            if raw_event.event_id in seen_event_ids:
                continue
            ev_ref_key = (
                (raw_event.scenario, str(normalized_ref), str(raw_event.evidence_ref))
                if raw_event.evidence_ref
                and raw_event.evidence_ref != raw_event.event_id
                else None
            )
            if ev_ref_key is not None and ev_ref_key in seen_evidence_keys:
                continue
            seen_event_ids.add(raw_event.event_id)
            if ev_ref_key is not None:
                seen_evidence_keys.add(ev_ref_key)
            adapted = Event(
                event_id=raw_event.event_id,
                entity_id=entity_id,
                session_ordinal=ordinal,
                scenario=raw_event.scenario,
                failure_line=FrozenLine(
                    value=raw_event.failure_line.value,
                    coordinate_id=coordinate_id,
                    source_ref=normalized_ref,
                    source_window=raw_event.failure_line.source_window,
                    effective_ordinal=ordinal + 1,
                ),
                linked_anchor_id=raw_event.linked_anchor_id,
                prior_episode_id=raw_event.prior_episode_id,
                evidence_ref=raw_event.evidence_ref,
            )
            matched.append((adapted, str(original_ref)))
            continue
        if isinstance(raw_event, Mapping):
            if raw_event.get("admission_status") not in (None, "READY"):
                continue
            ev_symbol = raw_event.get("source_symbol") or raw_event.get("entity_id")
            if ev_symbol not in accepted_entities:
                continue
            ev_session = raw_event.get("target_session") or raw_event.get(
                "session_date"
            )
            if isinstance(ev_session, str):
                ev_session = date.fromisoformat(ev_session)
            if target_session is not None and ev_session is not None:
                if ev_session != target_session:
                    continue
            elif official_ordinal is not None:
                if raw_event.get("session_ordinal") != official_ordinal:
                    continue
            elif raw_event.get("session_ordinal") != ordinal:
                continue
            original_ref = raw_event.get("failure_source") or raw_event.get(
                "source_ref"
            )
            normalized_ref = _normalize_dynamic_ma_source_ref(original_ref)
            if normalized_ref not in allowed_refs:
                continue
            if not _is_valid_coordinate_id(coordinate_id):
                continue
            ev_coord = raw_event.get("coordinate_id") or raw_event.get(
                "failure_coordinate"
            )
            ev_cap = raw_event.get("source_capture_id")
            if _is_valid_coordinate_id(ev_coord) and ev_coord != "FORWARD_ADJUSTED":
                if ev_coord != coordinate_id:
                    continue
            elif ev_coord == "FORWARD_ADJUSTED":
                if (
                    source_capture_id is None
                    or type(ev_cap) is not int
                    or ev_cap != source_capture_id
                ):
                    continue
            else:
                continue
            event_id = raw_event.get("event_id")
            if not isinstance(event_id, str) or not event_id:
                continue
            if event_id in seen_event_ids:
                continue
            raw_scenario = str(raw_event.get("scenario") or "RECOVERY_TURN")
            raw_evidence_ref = str(
                raw_event.get("failure_source_event_ref") or ""
            ).strip()
            ev_ref_key = (
                (raw_scenario, str(normalized_ref), raw_evidence_ref)
                if raw_evidence_ref and raw_evidence_ref != event_id
                else None
            )
            if ev_ref_key is not None and ev_ref_key in seen_evidence_keys:
                continue
            raw_val = raw_event.get("failure_line_value")
            if raw_val is None:
                num = raw_event.get("failure_level_numerator")
                den = raw_event.get("failure_level_denominator")
                if num is None or den is None:
                    continue
                raw_val = exact_number(num) / exact_number(den)
            else:
                raw_val = exact_number(raw_val)
            # 后验前复权(QFQ)因后续除权修订历史价格时，下游表(formal_admission/d2_episodes)
            # 尚未重算的旧记录仍保留除权前出生值；跳过坐标已过期的旧Mapping事件，待下游重算后回填。
            if expected_ma_value is not None and raw_val != exact_number(
                expected_ma_value
            ):
                continue
            seen_event_ids.add(event_id)
            if ev_ref_key is not None:
                seen_evidence_keys.add(ev_ref_key)
            adapted = Event(
                event_id=event_id,
                entity_id=entity_id,
                session_ordinal=ordinal,
                scenario=raw_scenario,
                failure_line=FrozenLine(
                    value=raw_val,
                    coordinate_id=coordinate_id,
                    source_ref=normalized_ref,
                    source_window=str(raw_event.get("failure_window_start") or ""),
                    effective_ordinal=ordinal + 1,
                ),
                linked_anchor_id=raw_event.get("linked_anchor_id"),
                prior_episode_id=raw_event.get("prior_episode_id"),
                evidence_ref=str(raw_event.get("failure_source_event_ref") or event_id),
            )
            matched.append((adapted, str(original_ref)))
    matched.sort(key=lambda item: item[0].event_id)
    return matched


def _match_dynamic_ma_event(
    *,
    events_by_symbol: Mapping[str, Sequence[Any]] | None,
    symbol: str,
    entity_id: str,
    ordinal: int,
    official_ordinal: int | None = None,
    target_session: date | None = None,
    coordinate_id: str,
    source_capture_id: int | None = None,
    allowed_refs: set[str],
) -> tuple[Event | None, str | None]:
    """匹配真实获准的动态MA事件（兼容单事件接口，返回按event_id排序的首项）。"""
    matched = _match_all_dynamic_ma_events(
        events_by_symbol=events_by_symbol,
        symbol=symbol,
        entity_id=entity_id,
        ordinal=ordinal,
        official_ordinal=official_ordinal,
        target_session=target_session,
        coordinate_id=coordinate_id,
        source_capture_id=source_capture_id,
        allowed_refs=allowed_refs,
    )
    return matched[0] if matched else (None, None)


def _source_row_identity(row: Mapping[str, Any] | None) -> dict[str, Any]:
    if row is None:
        return {"status": "UNKNOWN_HISTORY_SESSION_NOT_STORED"}
    return {
        "session": row["session_date"].isoformat(),
        "bar_status": row.get("bar_status"),
        "bar_reason": row.get("bar_reason"),
        "qfq_bar_status": row.get("qfq_bar_status"),
        "qfq_bar_reason": row.get("qfq_bar_reason"),
        "source_capture_id": row.get("source_capture_id"),
        "price_coordinate": "FORWARD_ADJUSTED",
        "qfq_price_quality": row.get("qfq_price_quality"),
        "qfq_price_reason": row.get("qfq_price_reason"),
        "raw_price_quality": row.get("price_quality"),
        "raw_price_reason": row.get("price_reason"),
        "source_clock_role": row.get("source_clock_role"),
        "source_time_quality": row.get("source_time_quality"),
        "source_available_at": row.get("source_available_at"),
        "time_role": "NON_PIT_RETROSPECTIVE",
        "observed_started_at": row.get("observed_started_at"),
        "observed_completed_at": row.get("observed_completed_at"),
    }


def _bar_values(bar: Bar) -> dict[str, Any]:
    if bar.ohlc.quality != "OBSERVED":
        return {"quality": bar.ohlc.quality, "reason": bar.ohlc.reason}
    return {
        "quality": "OBSERVED",
        "open": _render_value(bar.ohlc.value[0]),
        "high": _render_value(bar.ohlc.value[1]),
        "low": _render_value(bar.ohlc.value[2]),
        "close": _render_value(bar.ohlc.value[3]),
    }


def _generation_evidence(
    *,
    kind: str,
    index: int,
    sessions: Sequence[date],
    bars: Sequence[Bar],
    row_map: Mapping[date, Mapping[str, Any]],
    core_previous: Mapping[str, FieldValue] | None,
) -> dict[str, Any]:
    def bar_ref(position: int) -> dict[str, Any]:
        return {
            "ordinal": position,
            "bar": _bar_values(bars[position]),
            "source": _source_row_identity(row_map.get(sessions[position])),
        }

    result: dict[str, Any] = {
        "target": bar_ref(index),
        "price_coordinate": "FORWARD_ADJUSTED",
        "identity_status": "SOURCE_SYMBOL_ONLY",
    }
    if kind.startswith("PIVOT_"):
        start = max(0, index - 4)
        result["pivot_five_session_window"] = [
            bar_ref(position) for position in range(start, index + 1)
        ]
        result["required_actual_bars"] = 5
        result["right_confirmation_session"] = sessions[index].isoformat()
    elif kind in _RANGE_TYPES:
        start = max(0, index - 20)
        result["strict_prior_twenty_window"] = [
            bar_ref(position) for position in range(start, index)
        ]
        if core_previous is not None:
            result["core_previous_inputs"] = {
                "core.atr20": _render_field(core_previous["core.atr20"]),
                "core.ma_slope20_atr": _render_field(
                    core_previous["core.ma_slope20_atr"]
                ),
            }
        else:
            result["core_previous_inputs"] = {
                "core.atr20": _render_field(unknown("PREVIOUS_CORE_UNAVAILABLE")),
                "core.ma_slope20_atr": _render_field(
                    unknown("PREVIOUS_CORE_UNAVAILABLE")
                ),
            }
        result["required_actual_bars"] = 20
    elif kind == "GAP_ZONE" and index > 0:
        result["previous_official_session"] = bar_ref(index - 1)
        result["intervening_session_status"] = "ADJACENT_OFFICIAL_SESSIONS_ONLY"
    return result


def _anchor_payload(anchor: Anchor, sessions: Sequence[date]) -> dict[str, Any]:
    return {
        "anchor_id": anchor.anchor_id,
        "type": anchor.kind,
        "relation": anchor.relation,
        "created_session": sessions[anchor.created_ordinal].isoformat(),
        "available_from_session": sessions[anchor.available_from].isoformat(),
        "test_from_session": (
            sessions[anchor.test_from].isoformat()
            if anchor.test_from < len(sessions)
            else None
        ),
        "test_from_in_request_window": anchor.test_from < len(sessions),
        "coordinate_id": anchor.coordinate_id,
        "price_coordinate": "FORWARD_ADJUSTED",
        "identity_status": "SOURCE_SYMBOL_ONLY",
        "lower": _render_value(anchor.lower),
        "upper": _render_value(anchor.upper),
        "source_event_id": anchor.source_event_id,
        "source_ref": anchor.source_ref,
        "research_mode": "NON_PIT_RETROSPECTIVE",
    }


def _evaluate_generated(
    value: FieldValue,
    *,
    kind: str,
    prior_range_state: FieldValue | None = None,
    prior_range_anchor: Anchor | None = None,
) -> dict[str, Any]:
    if value.quality == "NOT_APPLICABLE":
        return {
            "state": "NOT_GENERATED",
            "reason": value.reason,
            "anchor": None,
        }
    if value.quality != "OBSERVED" or not isinstance(value.value, Anchor):
        return {
            "state": "UNKNOWN",
            "reason": value.reason or "STRUCTURE_GENERATION_UNKNOWN",
            "anchor": None,
        }
    anchor = value.value
    if kind in _RANGE_TYPES:
        if prior_range_state is None or prior_range_state.quality != "OBSERVED":
            prior_reason = (
                prior_range_state.reason
                if prior_range_state is not None
                else "RANGE_PRIOR_STATE_UNAVAILABLE"
            )
            if prior_reason == "RANGE_ANCHOR_LEFT_CENSORED":
                if prior_range_anchor is None:
                    return {
                        "state": "UNKNOWN",
                        "reason": "RANGE_ANCHOR_LEFT_CENSORED",
                        "anchor": None,
                        "carry_anchor": anchor,
                    }
                if (prior_range_anchor.lower, prior_range_anchor.upper) == (
                    anchor.lower,
                    anchor.upper,
                ):
                    return {
                        "state": "UNKNOWN",
                        "reason": "RANGE_ANCHOR_LEFT_CENSORED",
                        "anchor": None,
                        "carry_anchor": prior_range_anchor,
                    }
                return {"state": "GENERATED", "reason": None, "anchor": anchor}
            else:
                return {
                    "state": "UNKNOWN",
                    "reason": prior_reason,
                    "anchor": None,
                }
        if prior_range_state.value is True and prior_range_anchor is None:
            return {
                "state": "UNKNOWN",
                "reason": "RANGE_PRIOR_ANCHOR_LEFT_CENSORED",
                "anchor": None,
            }
        if (
            prior_range_state.value is True
            and prior_range_anchor is not None
            and (prior_range_anchor.lower, prior_range_anchor.upper)
            == (anchor.lower, anchor.upper)
        ):
            return {
                "state": "NOT_GENERATED",
                "reason": "RANGE_ANCHOR_REUSED_UNCHANGED_BOUNDS",
                "anchor": None,
            }
    return {"state": "GENERATED", "reason": None, "anchor": anchor}


def _range_outcome_is_left_censored(
    *,
    session_index: int,
    observations: Sequence[CoreObservation],
    reason: str | None,
    core_previous: Mapping[str, FieldValue] | None,
) -> bool:
    if session_index >= 25 or any(
        observation.state != "ACTUAL"
        for observation in observations[: session_index + 1]
    ):
        return False
    if reason == "RANGE_PRIOR_WINDOW_UNKNOWN" and session_index < 20:
        return True
    return reason == "STRUCTURE_INPUT_UNKNOWN" and any(
        core_previous is None
        or core_previous.get(name) is None
        or core_previous[name].quality != "OBSERVED"
        and core_previous[name].reason == "SHORT_HISTORY"
        for name in ("core.atr20", "core.ma_slope20_atr")
    )


def _generate_day(
    *,
    symbol: str,
    target_index: int,
    sessions: Sequence[date],
    observations: Sequence[CoreObservation],
    bars: Sequence[Bar],
    row_map: Mapping[date, Mapping[str, Any]],
    source_capture_id: int,
    calendar_id: str,
    calendar_revision: str,
    core_previous: Mapping[str, FieldValue] | None,
    core_today: Mapping[str, FieldValue] | None = None,
    rel_market_1: FieldValue | None = None,
    include_impulse: bool = False,
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Any]] | None = None,
    official_ordinals: Sequence[int] | None = None,
    prior_range_results: Mapping[str, dict[str, Any]] | None = None,
    prior_range_states: Mapping[str, FieldValue] | None = None,
    prior_range_anchors: Mapping[str, Anchor | None] | None = None,
    include_generation_evidence: bool = True,
    dynamic_ma_only: bool = False,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any], dict[str, Anchor]]:
    day = sessions[target_index]
    target_obs = observations[target_index]
    target_coord = target_obs.coordinate_id
    coordinate_id = target_coord or (
        f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{source_capture_id}:{symbol}"
    )
    target_coord_valid = _is_valid_coordinate_id(target_coord)
    window_ref = (
        f"{source_capture_id}:{symbol}:{sessions[0].isoformat()}:{day.isoformat()}"
    )
    source_ref = f"source_raw_daily:{source_capture_id}:{symbol}"
    core_fields = core_previous or {}
    actual = _actual_field(target_obs)
    today_is_actual = actual.quality == "OBSERVED" and actual.value is True
    previous_values = prior_range_results or {}
    previous_states = prior_range_states or {}
    previous_anchors = prior_range_anchors or {}
    results: dict[str, dict[str, Any]] = {}
    anchor_models: dict[str, Anchor] = {}
    if not dynamic_ma_only:
        statuses = _window_statuses(observations, target_index)
        pivot5 = _actual_bars_window(
            observations, bars, target_index, 5, exclude_current=False
        )
        prior20 = _actual_bars_window(
            observations, bars, target_index, 20, exclude_current=True
        )
        immediate_prior = _actual_bars_window(
            observations, bars, target_index, 1, exclude_current=True
        )
        range_inputs = {
            "atr_previous": core_fields.get(
                "core.atr20", unknown("PREVIOUS_CORE_UNAVAILABLE")
            ),
            "slope_previous": core_fields.get(
                "core.ma_slope20_atr", unknown("PREVIOUS_CORE_UNAVAILABLE")
            ),
        }
        prev_obs = observations[target_index - 1] if target_index > 0 else None
        prev_actual_same_coord = (
            prev_obs is None
            or prev_obs.state != "ACTUAL"
            or (target_coord_valid and prev_obs.coordinate_id == target_coord)
        )
    for kind in () if dynamic_ma_only else STRUCTURE_TYPES:
        coord_block_reason: str | None = None
        if today_is_actual:
            if not target_coord_valid:
                coord_block_reason = "TARGET_COORDINATE_UNKNOWN"
            elif kind.startswith("PIVOT_") and len(pivot5) == 5:
                if not _window_coordinates_comparable(
                    observations, pivot5, target_coord
                ):
                    coord_block_reason = "PIVOT_COORDINATE_NOT_COMPARABLE"
            elif kind in _RANGE_TYPES and (
                (
                    len(prior20) == 20
                    and not _window_coordinates_comparable(
                        observations, prior20, target_coord
                    )
                )
                or not prev_actual_same_coord
            ):
                coord_block_reason = "RANGE_COORDINATE_NOT_COMPARABLE"
            elif kind == "GAP_ZONE" and len(immediate_prior) == 1:
                if not _window_coordinates_comparable(
                    observations, immediate_prior, target_coord
                ):
                    coord_block_reason = "GAP_COORDINATE_NOT_COMPARABLE"
        if coord_block_reason is not None:
            results[kind] = {
                "state": "UNKNOWN",
                "reason": coord_block_reason,
                "anchor": None,
                "generation_evidence": (
                    _generation_evidence(
                        kind=kind,
                        index=target_index,
                        sessions=sessions,
                        bars=bars,
                        row_map=row_map,
                        core_previous=core_previous,
                    )
                    if include_generation_evidence
                    else None
                ),
            }
            continue
        if kind == "GAP_ZONE" and (target_index == 0 or len(immediate_prior) != 1):
            results[kind] = {
                "state": "NOT_GENERATED"
                if actual.quality == "OBSERVED" and actual.value is False
                else "UNKNOWN",
                "reason": "NO_ACTUAL_BAR"
                if actual.quality == "OBSERVED" and actual.value is False
                else (
                    "GAP_PREVIOUS_OFFICIAL_SESSION_UNAVAILABLE"
                    if target_index == 0
                    else "GAP_STATUS_OR_ENDPOINT_UNKNOWN"
                ),
                "anchor": None,
                "generation_evidence": (
                    _generation_evidence(
                        kind=kind,
                        index=target_index,
                        sessions=sessions,
                        bars=bars,
                        row_map=row_map,
                        core_previous=core_previous,
                    )
                    if include_generation_evidence
                    else None
                ),
            }
            continue
        value = generate(
            kind,
            entity_id=f"SOURCE_SYMBOL_ONLY:{symbol}",
            ordinal=target_index,
            coordinate_id=coordinate_id,
            source_ref=source_ref,
            window_ref=window_ref,
            actual=actual,
            today=bars[target_index],
            inputs=range_inputs if kind in _RANGE_TYPES else {},
            prior20=immediate_prior if kind == "GAP_ZONE" else prior20,
            pivot5=pivot5,
            statuses=statuses,
            previous_anchor=(
                previous_anchors.get(kind) if kind in _RANGE_TYPES else None
            ),
            prior_qualified=(
                previous_states.get(kind, unknown("RANGE_PRIOR_STATE_UNAVAILABLE"))
                if kind in _RANGE_TYPES
                else None
            ),
            capability_state="READY",
        )
        prior_state = previous_states.get(kind) if kind in _RANGE_TYPES else None
        prior_anchor = previous_anchors.get(kind) if kind in _RANGE_TYPES else None
        classified = _evaluate_generated(
            value,
            kind=kind,
            prior_range_state=prior_state,
            prior_range_anchor=prior_anchor,
        )
        if (
            kind in _RANGE_TYPES
            and classified["state"] == "UNKNOWN"
            and _range_outcome_is_left_censored(
                session_index=target_index,
                observations=observations,
                reason=classified.get("reason"),
                core_previous=core_previous,
            )
        ):
            classified["reason"] = "RANGE_ANCHOR_LEFT_CENSORED"
        anchor = classified["anchor"]
        if isinstance(anchor, Anchor):
            anchor_models[kind] = anchor
        elif kind in _RANGE_TYPES and isinstance(
            classified.get("carry_anchor"), Anchor
        ):
            anchor_models[kind] = classified["carry_anchor"]
        results[kind] = {
            **{key: item for key, item in classified.items() if key != "carry_anchor"},
            "anchor": _anchor_payload(anchor, sessions) if anchor else None,
            "generation_evidence": (
                _generation_evidence(
                    kind=kind,
                    index=target_index,
                    sessions=sessions,
                    bars=bars,
                    row_map=row_map,
                    core_previous=core_previous,
                )
                if include_generation_evidence
                else None
            ),
        }
    enable_extended = (
        include_impulse
        or rel_market_1 is not None
        or dynamic_ma_events_by_symbol is not None
    )
    if enable_extended and not dynamic_ma_only:
        today_fields = core_today or {}
        entity_id = f"SOURCE_SYMBOL_ONLY:{symbol}"
        atr20_prev = core_fields.get("core.atr20", unknown("PREVIOUS_CORE_UNAVAILABLE"))
        if today_is_actual and not target_coord_valid:
            atr20_prev = unknown("TARGET_COORDINATE_UNKNOWN")
        elif today_is_actual and not prev_actual_same_coord:
            atr20_prev = unknown("IMPULSE_PREVIOUS_ATR_COORDINATE_NOT_COMPARABLE")
        clv_today = today_fields.get("core.clv", unknown("TODAY_CLV_UNAVAILABLE"))
        amount_ratio_today = today_fields.get(
            "core.amount_ratio20", unknown("TODAY_AMOUNT_RATIO20_UNAVAILABLE")
        )
        rel_m1 = (
            rel_market_1
            if isinstance(rel_market_1, FieldValue)
            else unknown("CROSS_REL_MARKET_1_UNAVAILABLE")
        )
        impulse_raw = evaluate_d1_impulse_anchors(
            entity_id=entity_id,
            ordinal=target_index,
            coordinate_id=coordinate_id,
            source_ref=source_ref,
            window_ref=window_ref,
            actual=actual,
            today=bars[target_index],
            atr20_previous=atr20_prev,
            clv=clv_today,
            amount_ratio20=amount_ratio_today,
            rel_market_1=rel_m1,
            capability_state="READY",
        )
        for kind in IMPULSE_STRUCTURE_TYPES:
            classified = _evaluate_generated(
                impulse_raw[kind],
                kind=kind,
                prior_range_state=None,
                prior_range_anchor=None,
            )
            anchor = classified["anchor"]
            if isinstance(anchor, Anchor):
                anchor_models[kind] = anchor
            results[kind] = {
                **{
                    key: item
                    for key, item in classified.items()
                    if key != "carry_anchor"
                },
                "anchor": _anchor_payload(anchor, sessions) if anchor else None,
                "generation_evidence": (
                    {
                        "target_session": day.isoformat(),
                        "atr20_previous": _render_field(atr20_prev),
                        "clv": _render_field(clv_today),
                        "amount_ratio20": _render_field(amount_ratio_today),
                        "rel_market_1": _render_field(rel_m1),
                    }
                    if include_generation_evidence
                    else None
                ),
            }

        prior_high20_today = today_fields.get(
            "core.prior_high20", unknown("TODAY_PRIOR_HIGH20_UNAVAILABLE")
        )
        atr20_today = today_fields.get("core.atr20", unknown("TODAY_ATR20_UNAVAILABLE"))
        if today_is_actual and (
            not target_coord_valid
            or (
                len(prior20) == 20
                and not _window_coordinates_comparable(
                    observations, prior20, target_coord
                )
            )
        ):
            results["BREAKOUT_PLATFORM"] = {
                "state": "UNKNOWN",
                "reason": (
                    "TARGET_COORDINATE_UNKNOWN"
                    if not target_coord_valid
                    else "BREAKOUT_COORDINATE_NOT_COMPARABLE"
                ),
                "anchor": None,
                "generation_evidence": (
                    {
                        "target_session": day.isoformat(),
                        "prior_high20": _render_field(prior_high20_today),
                        "atr_today": _render_field(atr20_today),
                        "clv": _render_field(clv_today),
                    }
                    if include_generation_evidence
                    else None
                ),
            }
        else:
            bp_value = generate(
                "BREAKOUT_PLATFORM",
                entity_id=entity_id,
                ordinal=target_index,
                coordinate_id=coordinate_id,
                source_ref=source_ref,
                window_ref=window_ref,
                actual=actual,
                today=bars[target_index],
                inputs={
                    "prior_high20": prior_high20_today,
                    "atr_today": atr20_today,
                    "clv": clv_today,
                },
                capability_state="READY",
            )
            bp_classified = _evaluate_generated(
                bp_value,
                kind="BREAKOUT_PLATFORM",
                prior_range_state=None,
                prior_range_anchor=None,
            )
            bp_anchor = bp_classified["anchor"]
            if isinstance(bp_anchor, Anchor):
                anchor_models["BREAKOUT_PLATFORM"] = bp_anchor
            results["BREAKOUT_PLATFORM"] = {
                **{
                    key: item
                    for key, item in bp_classified.items()
                    if key != "carry_anchor"
                },
                "anchor": _anchor_payload(bp_anchor, sessions) if bp_anchor else None,
                "generation_evidence": (
                    {
                        "target_session": day.isoformat(),
                        "prior_high20": _render_field(prior_high20_today),
                        "atr_today": _render_field(atr20_today),
                        "clv": _render_field(clv_today),
                    }
                    if include_generation_evidence
                    else None
                ),
            }

    if enable_extended or dynamic_ma_only:
        today_fields = core_today or {}
        entity_id = f"SOURCE_SYMBOL_ONLY:{symbol}"
        target_official_ordinal = (
            official_ordinals[target_index]
            if official_ordinals is not None and target_index < len(official_ordinals)
            else None
        )
        target_row = row_map.get(day)
        qfq_capture_id = (
            target_row.get("qfq_source_capture_id")
            if isinstance(target_row, Mapping)
            else None
        )
        for kind, ma_key, input_key, allowed_refs in (
            ("DYNAMIC_MA5", "core.ma5", "ma5", {"T0_MA5"}),
            ("DYNAMIC_MA20", "core.ma20", "ma20", {"T0_MA20", "T0_MA20_FALLBACK"}),
        ):
            ma_val = today_fields.get(
                ma_key, unknown(f"TODAY_{input_key.upper()}_UNAVAILABLE")
            )
            matched_list = _match_all_dynamic_ma_events(
                events_by_symbol=dynamic_ma_events_by_symbol,
                symbol=symbol,
                entity_id=entity_id,
                ordinal=target_index,
                official_ordinal=target_official_ordinal,
                target_session=day,
                coordinate_id=coordinate_id,
                source_capture_id=qfq_capture_id
                if type(qfq_capture_id) is int
                else source_capture_id,
                allowed_refs=allowed_refs,
                expected_ma_value=(
                    ma_val.value if ma_val.quality == "OBSERVED" else None
                ),
            )
            if (
                dynamic_ma_events_by_symbol is not None
                and not matched_list
                and today_is_actual
            ):
                results[kind] = {
                    "state": "NOT_GENERATED",
                    "reason": "NO_REGISTERED_MA_SOURCE_EVENT",
                    "anchor": None,
                    "anchors": [],
                    "generation_evidence": (
                        {
                            "target_session": day.isoformat(),
                            input_key: _render_field(ma_val),
                            "source_event_id": None,
                            "source_ref": None,
                        }
                        if include_generation_evidence
                        else None
                    ),
                }
                continue
            eval_pairs: list[tuple[Event | None, str | None]] = (
                list(matched_list) if matched_list else [(None, None)]
            )
            generated_anchors: list[Anchor] = []
            generated_payloads: list[dict[str, Any]] = []
            first_classified: dict[str, Any] | None = None
            first_event: Event | None = None
            first_ref: str | None = None
            for ev_item, ref_item in eval_pairs:
                ma_value = generate(
                    kind,
                    entity_id=entity_id,
                    ordinal=target_index,
                    coordinate_id=coordinate_id,
                    source_ref=source_ref,
                    window_ref=window_ref,
                    actual=actual,
                    today=bars[target_index],
                    inputs={input_key: ma_val},
                    source_event=ev_item,
                    event_admission_checked=(dynamic_ma_events_by_symbol is not None),
                    capability_state="READY",
                )
                ma_classified = _evaluate_generated(
                    ma_value,
                    kind=kind,
                    prior_range_state=None,
                    prior_range_anchor=None,
                )
                if first_classified is None:
                    first_classified = ma_classified
                    first_event = ev_item
                    first_ref = ref_item
                ma_anchor = ma_classified["anchor"]
                if isinstance(ma_anchor, Anchor):
                    generated_anchors.append(ma_anchor)
                    payload = _anchor_payload(ma_anchor, sessions)
                    if payload is not None:
                        generated_payloads.append(payload)
            assert first_classified is not None
            if generated_anchors:
                anchor_models[kind] = generated_anchors[0]
                if len(generated_anchors) > 1:
                    anchor_models[f"{kind}__EXTRA"] = generated_anchors[1:]  # type: ignore[assignment]
            results[kind] = {
                **{
                    key: item
                    for key, item in first_classified.items()
                    if key != "carry_anchor"
                },
                "anchor": generated_payloads[0] if generated_payloads else None,
                "anchors": generated_payloads,
                "generation_evidence": (
                    {
                        "target_session": day.isoformat(),
                        input_key: _render_field(ma_val),
                        "source_event_id": first_event.event_id
                        if first_event
                        else None,
                        "source_ref": first_ref,
                    }
                    if include_generation_evidence
                    else None
                ),
            }
    return (
        results,
        {
            "prior_range_results": previous_values,
            "source_row": _source_row_identity(row_map.get(day)),
        },
        anchor_models,
    )


def evaluate_dynamic_ma_for_symbol_day(
    *,
    symbol: str,
    sessions: Sequence[date],
    target_index: int,
    history_rows: Sequence[Mapping[str, Any]],
    source_capture_id: int,
    core_previews_by_session: Mapping[date, Mapping[str, Any]],
    events: Sequence[Event | Mapping[str, Any]],
    official_ordinals: Sequence[int] | None = None,
) -> dict[str, Any]:
    """同日局部生成/补齐单只股票的DYNAMIC_MA5与DYNAMIC_MA20，不重跑全量D1。"""
    normalized = symbol.strip().upper()
    observations, bars, row_map = _history_observations(
        symbol=normalized,
        sessions=sessions,
        history_rows=history_rows,
        source_capture_id=source_capture_id,
    )
    day = sessions[target_index]
    target_obs = observations[target_index]
    target_coord = target_obs.coordinate_id
    coordinate_id = target_coord or (
        f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{source_capture_id}:{normalized}"
    )
    entity_id = f"SOURCE_SYMBOL_ONLY:{normalized}"
    window_ref = (
        f"{source_capture_id}:{normalized}:{sessions[0].isoformat()}:{day.isoformat()}"
    )
    source_ref = f"source_raw_daily:{source_capture_id}:{normalized}"
    actual = _actual_field(target_obs)
    today_is_actual = actual.quality == "OBSERVED" and actual.value is True
    preview = core_previews_by_session.get(day)
    fields = (
        preview.get("core", {}).get("fields") if isinstance(preview, Mapping) else None
    )
    fields = fields if isinstance(fields, Mapping) else {}
    target_official_ordinal = (
        official_ordinals[target_index]
        if official_ordinals is not None and target_index < len(official_ordinals)
        else _official_session_ordinals(sessions)[target_index]
        if _official_session_ordinals(sessions)
        else None
    )
    target_row = row_map.get(day)
    qfq_capture_id = (
        target_row.get("qfq_source_capture_id")
        if isinstance(target_row, Mapping)
        else None
    )
    events_by_symbol = {normalized: tuple(events)}
    results: dict[str, dict[str, Any]] = {}
    anchor_models: dict[str, Anchor] = {}
    for kind, ma_key, input_key, allowed_refs in (
        ("DYNAMIC_MA5", "core.ma5", "ma5", {"T0_MA5"}),
        ("DYNAMIC_MA20", "core.ma20", "ma20", {"T0_MA20", "T0_MA20_FALLBACK"}),
    ):
        ma_val = _field_from_rendered(fields.get(ma_key), ma_key)
        matched_list = _match_all_dynamic_ma_events(
            events_by_symbol=events_by_symbol,
            symbol=normalized,
            entity_id=entity_id,
            ordinal=target_index,
            official_ordinal=target_official_ordinal,
            target_session=day,
            coordinate_id=coordinate_id,
            source_capture_id=qfq_capture_id
            if type(qfq_capture_id) is int
            else source_capture_id,
            allowed_refs=allowed_refs,
            expected_ma_value=(ma_val.value if ma_val.quality == "OBSERVED" else None),
        )
        if not matched_list and today_is_actual:
            results[kind] = {
                "state": "NOT_GENERATED",
                "reason": "NO_REGISTERED_MA_SOURCE_EVENT",
                "anchor": None,
                "anchors": [],
                "generation_evidence": {
                    "target_session": day.isoformat(),
                    input_key: _render_field(ma_val),
                    "source_event_id": None,
                    "source_ref": None,
                },
            }
            continue
        eval_pairs: list[tuple[Event | None, str | None]] = (
            list(matched_list) if matched_list else [(None, None)]
        )
        generated_anchors: list[Anchor] = []
        generated_payloads: list[dict[str, Any]] = []
        first_classified: dict[str, Any] | None = None
        first_event: Event | None = None
        first_ref: str | None = None
        for ev_item, ref_item in eval_pairs:
            ma_value = generate(
                kind,
                entity_id=entity_id,
                ordinal=target_index,
                coordinate_id=coordinate_id,
                source_ref=source_ref,
                window_ref=window_ref,
                actual=actual,
                today=bars[target_index],
                inputs={input_key: ma_val},
                source_event=ev_item,
                capability_state="READY",
            )
            classified = _evaluate_generated(
                ma_value,
                kind=kind,
                prior_range_state=None,
                prior_range_anchor=None,
            )
            if first_classified is None:
                first_classified = classified
                first_event = ev_item
                first_ref = ref_item
            ma_anchor = classified["anchor"]
            if isinstance(ma_anchor, Anchor):
                generated_anchors.append(ma_anchor)
                payload = _anchor_payload(ma_anchor, sessions)
                if payload is not None:
                    generated_payloads.append(payload)
        assert first_classified is not None
        if generated_anchors:
            anchor_models[kind] = generated_anchors[0]
        results[kind] = {
            **{
                key: item
                for key, item in first_classified.items()
                if key != "carry_anchor"
            },
            "anchor": generated_payloads[0] if generated_payloads else None,
            "anchors": generated_payloads,
            "generation_evidence": {
                "target_session": day.isoformat(),
                input_key: _render_field(ma_val),
                "source_event_id": first_event.event_id if first_event else None,
                "source_ref": first_ref,
            },
        }
    return {
        "source_symbol": normalized,
        "target_session": day.isoformat(),
        "target_source": _source_row_identity(target_row),
        "history_row_count": len(history_rows),
        "structures": results,
        "anchors": anchor_models,
    }


def _range_candidates_for_previous_session(
    *,
    symbol: str,
    target_index: int,
    sessions: Sequence[date],
    observations: Sequence[CoreObservation],
    bars: Sequence[Bar],
    source_capture_id: int,
    calendar_id: str,
    calendar_revision: str,
    core_previous: Mapping[str, FieldValue] | None,
) -> tuple[dict[str, dict[str, Any]], dict[str, FieldValue], dict[str, Anchor | None]]:
    results: dict[str, dict[str, Any]] = {}
    states: dict[str, FieldValue] = {}
    anchors: dict[str, Anchor | None] = {}
    if target_index <= 0:
        return (
            {
                kind: {"state": "UNKNOWN", "reason": "RANGE_PRIOR_SESSION_UNAVAILABLE"}
                for kind in _RANGE_TYPES
            },
            {kind: unknown("RANGE_PRIOR_SESSION_UNAVAILABLE") for kind in _RANGE_TYPES},
            {kind: None for kind in _RANGE_TYPES},
        )
    previous_index = target_index - 1
    day = sessions[previous_index]
    coordinate_id = observations[previous_index].coordinate_id or (
        f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{source_capture_id}:{symbol}"
    )
    source_ref = f"source_raw_daily:{source_capture_id}:{symbol}"
    window_ref = (
        f"{source_capture_id}:{symbol}:{sessions[0].isoformat()}:{day.isoformat()}"
    )
    statuses = _window_statuses(observations, previous_index)
    prior20 = _actual_bars_window(
        observations, bars, previous_index, 20, exclude_current=True
    )
    actual = _actual_field(observations[previous_index])
    for kind in sorted(_RANGE_TYPES):
        inputs = {
            "atr_previous": (core_previous or {}).get(
                "core.atr20", unknown("PREVIOUS_CORE_UNAVAILABLE")
            ),
            "slope_previous": (core_previous or {}).get(
                "core.ma_slope20_atr", unknown("PREVIOUS_CORE_UNAVAILABLE")
            ),
        }
        value = generate(
            kind,
            entity_id=f"SOURCE_SYMBOL_ONLY:{symbol}",
            ordinal=previous_index,
            coordinate_id=coordinate_id,
            source_ref=source_ref,
            window_ref=window_ref,
            actual=actual,
            today=bars[previous_index],
            inputs=inputs,
            prior20=prior20,
            statuses=statuses,
            prior_qualified=unknown("PREVIOUS_RANGE_HISTORY_NOT_RECONSTRUCTED"),
            capability_state="READY",
        )
        if value.quality == "OBSERVED" and isinstance(value.value, Anchor):
            results[kind] = {"state": "TRUE", "anchor": value.value}
            states[kind] = FieldValue(True)
            anchors[kind] = value.value
        elif value.quality == "NOT_APPLICABLE":
            results[kind] = {"state": "FALSE", "reason": value.reason}
            states[kind] = FieldValue(False)
            anchors[kind] = None
        else:
            results[kind] = {
                "state": "UNKNOWN",
                "reason": value.reason or "RANGE_PREVIOUS_QUALIFICATION_UNKNOWN",
            }
            states[kind] = unknown(results[kind]["reason"])
            anchors[kind] = None
    return results, states, anchors


def _range_unknown_is_left_censored(
    *,
    session_index: int,
    observations: Sequence[CoreObservation],
    candidate: Mapping[str, Any],
    core_previous: Mapping[str, FieldValue] | None,
) -> bool:
    """区分请求窗口历史不足与窗口内部的真实缺值断点。"""
    reason = candidate.get("reason")
    if session_index >= 25 or any(
        observation.state != "ACTUAL"
        for observation in observations[: session_index + 1]
    ):
        return False
    if reason == "RANGE_PRIOR_WINDOW_UNKNOWN" and session_index < 20:
        return True
    if reason == "STRUCTURE_INPUT_UNKNOWN":
        if core_previous is None:
            return True
        return any(
            core_previous.get(name) is not None
            and core_previous[name].quality != "OBSERVED"
            and core_previous[name].reason == "SHORT_HISTORY"
            for name in ("core.atr20", "core.ma_slope20_atr")
        )
    return False


def _pool_candidate_result(
    *,
    candidate: Mapping[str, Any],
    sessions: Sequence[date],
    target_index: int,
    source_capture_id: int,
    calendar_id: str,
    calendar_revision: str,
    history_inputs=None,
    core_previews_by_session: Mapping[date, Mapping[str, Any]] | None = None,
    rel_market_1: FieldValue | None = None,
    include_impulse: bool = False,
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Event]] | None = None,
    include_generation_evidence: bool = True,
) -> tuple[dict[str, dict[str, Any]], int, int, int]:
    symbol = candidate["source_symbol"]
    history_inputs_reused = history_inputs is not None
    if history_inputs is None:
        history_inputs = _history_observations(
            symbol=symbol,
            sessions=sessions,
            history_rows=candidate["history_rows"],
            source_capture_id=source_capture_id,
        )
    observations, bars, row_map = history_inputs
    core_cache: dict[int, dict[str, FieldValue]] = {}
    if core_previews_by_session is not None:
        if set(core_previews_by_session) != set(sessions):
            raise PgResearchBindingError(
                "D1_STRUCTURE_CORE_PREVIEW_INCOMPLETE",
                "共享结构Core预览未覆盖完整官方会话",
            )
        for index, day in enumerate(sessions):
            fields = core_previews_by_session[day]["core"]["fields"]
            core_cache[index] = {
                name: _field_from_rendered(fields.get(name), name)
                for name in _STRUCTURE_CORE_FIELD_NAMES
            }

    def core_at(end_index: int) -> dict[str, FieldValue] | None:
        if end_index < 0:
            return None
        if end_index not in core_cache:
            core_cache[end_index] = _core_at(
                observations,
                sessions,
                end_index=end_index,
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        return core_cache[end_index]

    previous_core = core_at(target_index - 1)
    prior_range_results, prior_range_states, prior_range_anchors = (
        _range_candidates_for_previous_session(
            symbol=symbol,
            target_index=target_index,
            sessions=sessions,
            observations=observations,
            bars=bars,
            source_capture_id=source_capture_id,
            calendar_id=calendar_id,
            calendar_revision=calendar_revision,
            core_previous=core_at(target_index - 2),
        )
    )
    range_history_checks = int(target_index > 0)
    range_history_evidence: dict[str, dict[str, Any]] = {}
    for kind in sorted(_RANGE_TYPES):
        prior_candidate = prior_range_results[kind]
        prior_index = target_index - 1
        if prior_range_states[kind].quality != "OBSERVED":
            left_censored = _range_unknown_is_left_censored(
                session_index=prior_index,
                observations=observations,
                candidate=prior_candidate,
                core_previous=core_at(prior_index - 1),
            )
            status = "LEFT_CENSORED" if left_censored else "UNKNOWN_DATA"
            reason = (
                "RANGE_ANCHOR_LEFT_CENSORED"
                if left_censored
                else prior_range_states[kind].reason
            )
            prior_range_states[kind] = unknown(reason)
            prior_range_anchors[kind] = None
            range_history_evidence[kind] = {
                "status": status,
                "reason": reason,
                "lookback_official_sessions": 1,
                "created_session": None,
                "trace_stop_session": sessions[prior_index].isoformat()
                if prior_index >= 0
                else None,
            }
            continue
        if prior_range_states[kind].value is not True:
            range_history_evidence[kind] = {
                "status": "NO_PRIOR_RANGE",
                "reason": prior_candidate.get("reason"),
                "lookback_official_sessions": 1,
                "created_session": None,
                "trace_stop_session": sessions[prior_index].isoformat(),
            }
            continue

        prior_anchor = prior_range_anchors[kind]
        if prior_anchor is None:
            prior_range_states[kind] = unknown("RANGE_PRIOR_ANCHOR_UNAVAILABLE")
            range_history_evidence[kind] = {
                "status": "UNKNOWN_DATA",
                "reason": "RANGE_PRIOR_ANCHOR_UNAVAILABLE",
                "lookback_official_sessions": 1,
                "created_session": None,
                "trace_stop_session": sessions[prior_index].isoformat(),
            }
            continue

        cursor = target_index - 2
        lookback = 1
        proof = None
        trace_stop_session = None
        while cursor >= 0:
            older_target_index = cursor + 1
            older_core = core_at(cursor - 1)
            older_results, older_states, older_anchors = (
                _range_candidates_for_previous_session(
                    symbol=symbol,
                    target_index=older_target_index,
                    sessions=sessions,
                    observations=observations,
                    bars=bars,
                    source_capture_id=source_capture_id,
                    calendar_id=calendar_id,
                    calendar_revision=calendar_revision,
                    core_previous=older_core,
                )
            )
            range_history_checks += 1
            lookback += 1
            older_candidate = older_results[kind]
            older_state = older_states[kind]
            trace_stop_session = sessions[cursor].isoformat()
            if older_state.quality != "OBSERVED":
                left_censored = _range_unknown_is_left_censored(
                    session_index=cursor,
                    observations=observations,
                    candidate=older_candidate,
                    core_previous=older_core,
                )
                reason = (
                    "RANGE_ANCHOR_LEFT_CENSORED"
                    if left_censored
                    else older_state.reason or "RANGE_HISTORY_UNKNOWN"
                )
                status = "LEFT_CENSORED" if left_censored else "UNKNOWN_DATA"
                prior_range_states[kind] = unknown(reason)
                # Only a continuous, valid candidate immediately before the
                # target can be carried across the left edge as an identity token.
                prior_range_anchors[kind] = prior_anchor if left_censored else None
                proof = {
                    "status": status,
                    "reason": reason,
                    "created_session": None,
                }
                break
            if older_state.value is False:
                proof = {
                    "status": "PROVEN_AFTER_NOT_QUALIFIED",
                    "reason": "PRIOR_RANGE_PREDICATE_FALSE",
                    "created_session": sessions[prior_index].isoformat(),
                }
                break
            older_anchor = older_anchors[kind]
            if older_anchor is None:
                prior_range_states[kind] = unknown("RANGE_PRIOR_ANCHOR_UNAVAILABLE")
                prior_range_anchors[kind] = None
                proof = {
                    "status": "UNKNOWN_DATA",
                    "reason": "RANGE_PRIOR_ANCHOR_UNAVAILABLE",
                    "created_session": None,
                }
                break
            if (older_anchor.lower, older_anchor.upper) != (
                prior_anchor.lower,
                prior_anchor.upper,
            ):
                proof = {
                    "status": "PROVEN_BOUNDARY_CHANGE",
                    "reason": "RANGE_BOUNDS_CHANGED_FROM_PREVIOUS_SESSION",
                    "created_session": sessions[prior_index].isoformat(),
                }
                break
            cursor -= 1
        if proof is None:
            prior_range_states[kind] = unknown("RANGE_ANCHOR_LEFT_CENSORED")
            prior_range_anchors[kind] = prior_anchor
            proof = {
                "status": "LEFT_CENSORED",
                "reason": "RANGE_ANCHOR_LEFT_CENSORED",
                "created_session": None,
            }
        range_history_evidence[kind] = {
            **proof,
            "lookback_official_sessions": lookback,
            "trace_stop_session": trace_stop_session,
        }
    results, _, _ = _generate_day(
        symbol=symbol,
        target_index=target_index,
        sessions=sessions,
        observations=observations,
        bars=bars,
        row_map=row_map,
        source_capture_id=source_capture_id,
        calendar_id=calendar_id,
        calendar_revision=calendar_revision,
        core_previous=previous_core,
        core_today=core_at(target_index)
        if (include_impulse or dynamic_ma_events_by_symbol is not None)
        else None,
        rel_market_1=rel_market_1 if include_impulse else None,
        include_impulse=include_impulse,
        dynamic_ma_events_by_symbol=dynamic_ma_events_by_symbol,
        official_ordinals=_official_session_ordinals(sessions),
        prior_range_results=prior_range_results,
        prior_range_states=prior_range_states,
        prior_range_anchors=prior_range_anchors,
        include_generation_evidence=include_generation_evidence,
    )
    # A prior UNKNOWN cannot prove a new range event; a known current FALSE remains FALSE.
    for kind in _RANGE_TYPES:
        if (
            prior_range_states[kind].quality != "OBSERVED"
            and results[kind]["state"] != "NOT_GENERATED"
            and not (
                prior_range_states[kind].reason == "RANGE_ANCHOR_LEFT_CENSORED"
                and prior_range_anchors[kind] is not None
                and results[kind]["state"] == "GENERATED"
            )
        ):
            results[kind] = {
                **results[kind],
                "state": "UNKNOWN",
                "reason": prior_range_states[kind].reason,
                "anchor": None,
            }
        results[kind]["prior_anchor_evidence"] = range_history_evidence[kind]
    return (
        results,
        0 if history_inputs_reused else len(row_map),
        len(core_cache),
        range_history_checks,
    )


def _structure_history_core_previews(
    *,
    symbol: str,
    sessions: Sequence[date],
    history_rows: Sequence[Mapping[str, Any]],
    source_capture_id: int,
    preview_context,
) -> dict[date, dict[str, Any]]:
    previews = research_stock_pg_d1_history_previews(
        symbol=symbol,
        event_sessions=sessions,
        followup_session=sessions[-1],
        session_dates=sessions,
        source_capture_id=source_capture_id,
        price_coordinate="FORWARD_ADJUSTED",
        history_rows=history_rows,
        context=preview_context,
    )
    return {
        day: {"core": {"fields": preview["structure_core_fields"]}}
        for day, preview in previews.items()
    }


def _observation_quality_reasons(observation: Mapping[str, Any] | None) -> list[str]:
    if not isinstance(observation, Mapping):
        return []
    reasons = []
    for group, fields in (
        (
            "SUPPORT_CORE",
            {
                "atr_previous": observation.get("atr_previous"),
                "clv": observation.get("clv"),
            },
        ),
        ("SUPPORT_PRICE", observation.get("price_inputs", {})),
    ):
        if not isinstance(fields, Mapping):
            continue
        for name, field in fields.items():
            if not isinstance(field, Mapping) or field.get("quality") == "OBSERVED":
                continue
            reason = field.get("reason") or field.get("quality") or "UNKNOWN"
            reasons.append(f"{group}_{name.upper()}:{reason}")
    source = observation.get("source")
    if isinstance(source, Mapping):
        for name in ("bar_reason", "price_reason"):
            reason = source.get(name)
            if reason:
                reasons.append(f"SOURCE_{name.upper()}:{reason}")
    if observation.get("state") == "UNKNOWN" and not reasons:
        reasons.append("SUPPORT_STATE_UNKNOWN_WITHOUT_FIELD_REASON")
    return sorted(set(reasons))


def _structure_timeline_changes(
    *,
    timeline: Mapping[str, Any],
    previous_session: date,
    target_session: date,
) -> list[dict[str, Any]]:
    support_fields = (
        "state",
        "acceptance",
        "freshness",
        "breach_streak",
        "acceptance_streak",
        "test_count",
        "separated_sessions",
        "retest_qualified",
    )
    changes: list[dict[str, Any]] = []
    for anchor_event in timeline.get("events", []):
        created_session = date.fromisoformat(anchor_event["created_session"])
        if created_session >= target_session:
            continue
        support_by_session = {
            item["session"]: item
            for item in anchor_event.get("support_observations", [])
        }
        gap_by_session = {
            item["session"]: item
            for item in anchor_event.get("gap_fill_observations", [])
        }
        before = support_by_session.get(previous_session.isoformat())
        after = support_by_session.get(target_session.isoformat())
        relation = anchor_event.get("relation")
        if relation != "SUPPORT":
            support_status = "NOT_APPLICABLE"
            support_reasons = ["RESISTANCE_ANCHOR_EXCLUDED_FROM_SUPPORT"]
            support_changed_fields: list[str] = []
        elif created_session >= previous_session:
            support_status = "NOT_COMPARABLE"
            support_reasons = ["ANCHOR_BIRTH_DAY_CANNOT_SELF_PROVE"]
            support_changed_fields = []
        elif before is None or after is None:
            support_status = "NOT_EVALUABLE"
            support_reasons = ["ADJACENT_SUPPORT_OBSERVATION_MISSING"]
            support_changed_fields = []
        elif before.get("state") == "UNKNOWN" or after.get("state") == "UNKNOWN":
            support_status = "UNKNOWN"
            support_reasons = ["ADJACENT_SUPPORT_OBSERVATION_UNKNOWN"]
            support_changed_fields = []
        else:
            support_changed_fields = [
                name for name in support_fields if before.get(name) != after.get(name)
            ]
            support_status = "CHANGED" if support_changed_fields else "UNCHANGED"
            support_reasons = [
                f"SUPPORT_{name.upper()}_CHANGED" for name in support_changed_fields
            ] or ["SAME_ANCHOR_SUPPORT_STATE_UNCHANGED"]

        gap_before = gap_by_session.get(previous_session.isoformat())
        gap_after = gap_by_session.get(target_session.isoformat())
        if anchor_event.get("type") != "GAP_ZONE":
            gap_status = "NOT_APPLICABLE"
            gap_reasons = ["NOT_A_GAP_ANCHOR"]
        elif created_session >= previous_session:
            gap_status = "NOT_COMPARABLE"
            gap_reasons = ["GAP_BIRTH_DAY_CANNOT_SELF_PROVE"]
        elif gap_before is None or gap_after is None:
            gap_status = "NOT_EVALUABLE"
            gap_reasons = ["ADJACENT_GAP_FILL_OBSERVATION_MISSING"]
        elif (
            gap_before.get("quality") != "OBSERVED"
            or gap_after.get("quality") != "OBSERVED"
            or gap_before.get("state") == "UNKNOWN"
            or gap_after.get("state") == "UNKNOWN"
        ):
            gap_status = "UNKNOWN"
            gap_reasons = ["ADJACENT_GAP_FILL_OBSERVATION_UNKNOWN"]
        elif gap_before.get("state") != gap_after.get("state"):
            gap_status = "CHANGED"
            gap_reasons = ["GAP_FILL_STATE_CHANGED"]
        else:
            gap_status = "UNCHANGED"
            gap_reasons = ["GAP_FILL_STATE_UNCHANGED"]

        quality_reasons = sorted(
            set(
                _observation_quality_reasons(before)
                + _observation_quality_reasons(after)
                + [
                    f"GAP_FILL_{name.upper()}:{item.get('reason')}"
                    for name, item in (("BEFORE", gap_before), ("AFTER", gap_after))
                    if isinstance(item, Mapping)
                    and item.get("quality") != "OBSERVED"
                    and item.get("reason")
                ]
            )
        )
        material_reasons = []
        if relation != "SUPPORT":
            material_status = "NOT_APPLICABLE"
            material_reasons = ["RESISTANCE_ANCHOR_EXCLUDED_FROM_MATERIAL_SUPPORT"]
        elif support_status in {"NOT_COMPARABLE", "NOT_EVALUABLE"}:
            material_status = support_status
            material_reasons = list(support_reasons)
        else:
            if support_status != "UNKNOWN" and before is not None and after is not None:
                for field, reason in (
                    ("state", "SUPPORT_STATE_TRANSITION"),
                    ("acceptance", "SUPPORT_ACCEPTANCE_TRANSITION"),
                    ("freshness", "SUPPORT_FRESHNESS_TRANSITION"),
                    ("retest_qualified", "RETEST_QUALIFICATION_TRANSITION"),
                ):
                    if before.get(field) != after.get(field):
                        material_reasons.append(reason)
                if before.get("test_count", 0) == 0 and after.get("test_count", 0) > 0:
                    material_reasons.append("FIRST_VALID_TEST_OBSERVED")
                if (
                    before.get("separated_sessions", 0) == 0
                    and after.get("separated_sessions", 0) > 0
                ):
                    material_reasons.append("FIRST_SEPARATED_SESSION_OBSERVED")
            if gap_status == "CHANGED":
                material_reasons.append("GAP_FILL_STAGE_TRANSITION")
            if material_reasons:
                material_status = "MATERIAL_CHANGE"
            elif support_status == "UNKNOWN" or gap_status == "UNKNOWN":
                material_status = "UNKNOWN"
                material_reasons = sorted(set(support_reasons + gap_reasons))
            elif support_status in {"NOT_COMPARABLE", "NOT_EVALUABLE"}:
                material_status = support_status
                material_reasons = list(support_reasons)
            elif support_changed_fields:
                material_status = "COUNT_ONLY"
                material_reasons = [
                    "DIAGNOSTIC_COUNTER_CHANGED_WITHOUT_STATE_TRANSITION"
                ]
            else:
                material_status = "UNCHANGED"
                material_reasons = ["NO_MATERIAL_SUPPORT_OR_GAP_FILL_TRANSITION"]

        if relation != "SUPPORT":
            classification = "NOT_APPLICABLE"
        elif support_status == "CHANGED" or gap_status == "CHANGED":
            classification = "CHANGED"
        elif support_status == "UNKNOWN" or gap_status == "UNKNOWN":
            classification = "UNKNOWN"
        elif support_status in {"NOT_COMPARABLE", "NOT_EVALUABLE"}:
            classification = support_status
        else:
            classification = "UNCHANGED"

        lower = anchor_event.get("lower")
        upper = anchor_event.get("upper")
        changes.append(
            {
                "source_symbol": anchor_event["source_symbol"],
                "type": anchor_event["type"],
                "relation": relation,
                "created_session": anchor_event["created_session"],
                "anchor_id": anchor_event["anchor_id"],
                "anchor_pairing_identity": {
                    "source_symbol": anchor_event["source_symbol"],
                    "type": anchor_event["type"],
                    "created_session": anchor_event["created_session"],
                    "coordinate_id": anchor_event.get("coordinate_id"),
                    "lower": lower,
                    "upper": upper,
                },
                "comparison_context": {
                    "previous_official_session": previous_session.isoformat(),
                    "target_session": target_session.isoformat(),
                    "official_sessions_adjacent": True,
                    "anchor_birth_before_previous_session": created_session
                    < previous_session,
                    "request_window_start": timeline["window"]["start_session"],
                    "anchor_id_used_across_request_windows": False,
                },
                "change_classification": classification,
                "field_change_classification": classification,
                "change_reasons": sorted(set(support_reasons + gap_reasons)),
                "quality_reasons": quality_reasons,
                "material_change": material_status == "MATERIAL_CHANGE",
                "material_change_classification": material_status,
                "material_change_reasons": sorted(set(material_reasons)),
                "support_change": {
                    "classification": support_status,
                    "reason_codes": support_reasons,
                    "changed_fields": support_changed_fields,
                    "before": before,
                    "after": after,
                },
                "gap_fill_change": {
                    "classification": gap_status,
                    "reason_codes": gap_reasons,
                    "before": gap_before,
                    "after": gap_after,
                    "independent_of_support_or_formal_invalidation": True,
                },
                "generation_evidence": anchor_event.get("generation_evidence"),
                "impulse_retention": anchor_event.get("impulse_retention"),
                "source_event_id": anchor_event.get("source_event_id"),
                "source": {
                    "birth": anchor_event.get("source_row"),
                    "previous": before.get("source") if before else None,
                    "target": after.get("source") if after else None,
                    "price_coordinate": "FORWARD_ADJUSTED",
                    "identity_status": "SOURCE_SYMBOL_ONLY",
                },
            }
        )
    return changes


def _read_baostock_d1_candidate_page(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    sessions: Sequence[date],
    source_capture_id: int,
    source_symbol: str | None = None,
    offset: int,
    limit: int = 100,
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
) -> dict[str, Any]:
    if source_symbol is not None:
        symbol = source_symbol.strip().upper()
        history = read_baostock_price_history_batch(
            config,
            source_symbols=(symbol,),
            sessions=sessions,
            source_capture_id=None,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=research_cutoff,
            limit=1000,
        )
        rows = tuple(history.get("rows", ()))
        target_row = next(
            (row for row in rows if row.get("session_date") == target_session),
            None,
        )
        if target_row is None:
            raise PgResearchBindingError(
                "D1_STRUCTURE_SYMBOL_TARGET_ROW_MISSING",
                "指定来源代码没有本次paired capture目标日价格行。",
            )
        context = read_source_version_context(
            config,
            target_session=target_session,
            research_cutoff=research_cutoff,
            source_capture_id=None,
            price_coordinate="FORWARD_ADJUSTED",
            target_raw_rows=(target_row,),
        )
        return {
            "status": "AVAILABLE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "price_coordinate": "FORWARD_ADJUSTED",
            "version_status": "CLOSED"
            if context["version_status"] == "COMPLETE"
            else "INCOMPLETE",
            "partition_closed": context["version_status"] == "COMPLETE",
            "total_count": 1,
            "version_row_count": context["coordinate_row_count"],
            "version_expected_row_count": context["capture_expected_row_count"],
            "offset": offset,
            "page_count": 1,
            "next_offset": None,
            "candidates": [
                {
                    "source_symbol": symbol,
                    "market": target_row.get("market"),
                    "board": target_row.get("board"),
                    "history_rows": [
                        row for row in rows if row.get("source_symbol") == symbol
                    ],
                }
            ],
            "rows": [target_row],
        }
    target_page = read_baostock_price_page(
        config,
        target_session=target_session,
        cutoff=research_cutoff,
        source_capture_id=None,
        price_coordinate="FORWARD_ADJUSTED",
        offset=offset,
        limit=limit,
        market="ALL",
        board="ALL",
        allow_full_pool_page=(limit > 100),
    )
    resolved_page_capture = target_page.get("source_capture_id")
    if (
        type(resolved_page_capture) is not int
        or resolved_page_capture <= 0
        or target_page.get("price_coordinate") != "FORWARD_ADJUSTED"
        or target_page.get("version_status") != "CLOSED"
        or target_page.get("partition_closed") is not True
    ):
        raise PgResearchBindingError(
            "D1_STRUCTURE_SOURCE_POOL_NOT_CLOSED",
            "目标日BaoStock QFQ总体未闭合。",
        )
    from stock_a.sources.baostock.identity import eligible_research_board

    target_rows = [
        row
        for row in target_page.get("rows", ())
        if eligible_research_board(row.get("source_symbol")) is not None
    ]
    symbols = tuple(row["source_symbol"] for row in target_rows)
    if len(set(symbols)) != len(symbols):
        raise PgResearchBindingError(
            "D1_STRUCTURE_TARGET_PAGE_INVALID", "目标日BaoStock证券页存在重复代码。"
        )
    if not symbols:
        return {
            "status": "AVAILABLE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "price_coordinate": "FORWARD_ADJUSTED",
            "version_status": target_page["version_status"],
            "partition_closed": target_page["partition_closed"],
            "total_count": target_page["total_count"],
            "version_row_count": target_page["version_row_count"],
            "version_expected_row_count": target_page["version_expected_row_count"],
            "offset": target_page["offset"],
            "page_count": target_page["page_count"],
            "next_offset": target_page["next_offset"],
            "candidates": [],
            "rows": [],
        }
    rows_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]] | None = None
    if prefetched_histories is not None and all(
        sym in prefetched_histories for sym in symbols
    ):
        session_set = set(sessions)
        sliced: dict[str, list[Mapping[str, Any]]] = {}
        ok_prefetch = True
        for sym in symbols:
            sym_rows = sorted(
                (
                    r
                    for r in prefetched_histories[sym]
                    if r.get("session_date") in session_set
                ),
                key=lambda item: item["session_date"],
            )
            if not any(r.get("session_date") == target_session for r in sym_rows):
                ok_prefetch = False
                break
            sliced[sym] = sym_rows
        if ok_prefetch:
            rows_by_symbol = sliced
    if rows_by_symbol is None:
        bulk_history = read_baostock_price_history_bulk(
            config,
            source_symbols=symbols,
            sessions=sessions,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=research_cutoff,
            chunk_size=min(500, len(symbols)),
            slim_qfq=True,
        )
        if bulk_history.get(
            "price_coordinate"
        ) != "FORWARD_ADJUSTED" or bulk_history.get("target_sessions") != [
            session.isoformat() for session in sessions
        ]:
            raise PgResearchBindingError(
                "D1_STRUCTURE_HISTORY_IDENTITY_MISMATCH",
                "批量历史响应与QFQ capture窗口不一致。",
            )
        if bulk_history.get("status") != "AVAILABLE" or any(
            not isinstance(item, Mapping) or item.get("coverage_status") != "COMPLETE"
            for item in bulk_history.get("coverage", ())
        ):
            raise PgResearchBindingError(
                "D1_STRUCTURE_HISTORY_COVERAGE_INCOMPLETE",
                "D1 QFQ历史会话行或来源请求未完整闭合。",
            )
        rows_by_symbol = bulk_history["rows_by_symbol"]
    candidates = [
        {
            "source_symbol": row["source_symbol"],
            "market": row.get("market"),
            "board": row.get("board"),
            "history_rows": rows_by_symbol[row["source_symbol"]],
        }
        for row in target_rows
    ]
    return {
        "status": "AVAILABLE",
        "target_session": target_session.isoformat(),
        "source_capture_id": resolved_page_capture,
        "price_coordinate": "FORWARD_ADJUSTED",
        "version_status": target_page["version_status"],
        "partition_closed": target_page["partition_closed"],
        "total_count": target_page["total_count"],
        "version_row_count": target_page["version_row_count"],
        "version_expected_row_count": target_page["version_expected_row_count"],
        "offset": target_page["offset"],
        "page_count": target_page["page_count"],
        "next_offset": target_page["next_offset"],
        "candidates": candidates,
        "rows": target_rows,
    }


_D1_WORKER_CTX: dict[str, Any] = {}


def _d1_page_worker_init(
    days: tuple[date, ...],
    target_session: date,
    previous_session: date | None,
    target_index: int,
    source_capture_id: int,
    calendar_id: str,
    target_calendar_revision: str,
    structure_changes: bool,
    include_impulse: bool,
    include_source_symbol_d1_details: bool,
    structure_symbol: str | None,
) -> None:
    """子进程初始化：仅接收轻量只读元数据，不广播全市场大字典。"""
    _D1_WORKER_CTX.clear()
    _D1_WORKER_CTX.update(
        {
            "days": days,
            "target_session": target_session,
            "previous_session": previous_session,
            "target_index": target_index,
            "source_capture_id": source_capture_id,
            "calendar_id": calendar_id,
            "target_calendar_revision": target_calendar_revision,
            "structure_changes": structure_changes,
            "include_impulse": include_impulse,
            "include_source_symbol_d1_details": include_source_symbol_d1_details,
            "structure_symbol": structure_symbol,
            "structure_preview_context": (
                prepare_source_d1_preview_context(days) if structure_changes else None
            ),
        }
    )


def _slice_d1_page_inputs(
    candidates: Sequence[Mapping[str, Any]],
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Event]] | None,
    rel_market_1_by_session_symbol: Mapping[date, Mapping[str, FieldValue]],
) -> tuple[
    dict[str, Sequence[Event]] | None,
    dict[date, dict[str, FieldValue]],
]:
    """仅切片当前页股票所需的动态均线与横截面字段，避免向每个 worker 广播全市场大字典。"""
    page_symbols = {item["source_symbol"] for item in candidates}
    page_dynamic_ma: dict[str, Sequence[Event]] | None = (
        {
            sym: dynamic_ma_events_by_symbol[sym]
            for sym in page_symbols
            if sym in dynamic_ma_events_by_symbol
        }
        if dynamic_ma_events_by_symbol is not None
        else None
    )
    page_rel_market_1: dict[date, dict[str, FieldValue]] = {}
    if rel_market_1_by_session_symbol:
        for q_day, day_map in rel_market_1_by_session_symbol.items():
            sliced = {sym: day_map[sym] for sym in page_symbols if sym in day_map}
            if sliced:
                page_rel_market_1[q_day] = sliced
    return page_dynamic_ma, page_rel_market_1


def _compute_d1_candidates_batch(
    candidates: Sequence[Mapping[str, Any]],
    ctx: Mapping[str, Any],
) -> list[dict[str, Any]]:
    days = ctx["days"]
    target_session = ctx["target_session"]
    previous_session = ctx["previous_session"]
    target_index = ctx["target_index"]
    source_capture_id = ctx["source_capture_id"]
    calendar_id = ctx["calendar_id"]
    target_calendar_revision = ctx["target_calendar_revision"]
    structure_changes = ctx["structure_changes"]
    include_impulse = ctx["include_impulse"]
    include_source_symbol_d1_details = ctx["include_source_symbol_d1_details"]
    structure_symbol = ctx["structure_symbol"]
    dynamic_ma_events_by_symbol = ctx["dynamic_ma_events_by_symbol"]
    rel_market_1_by_session_symbol = ctx["rel_market_1_by_session_symbol"]
    structure_preview_context = ctx["structure_preview_context"]

    batch_out: list[dict[str, Any]] = []
    for candidate in candidates:
        sym = candidate["source_symbol"]
        history_inputs = None
        core_previews = None
        decode_passes_inc = 0
        rows_decoded_inc = 0
        preview_count_inc = 0
        if structure_changes:
            decode_passes_inc += 2
            history_inputs = _history_observations(
                symbol=sym,
                sessions=days,
                history_rows=candidate["history_rows"],
                source_capture_id=source_capture_id,
            )
            rows_decoded_inc += len(history_inputs[2])
            core_previews = _structure_history_core_previews(
                symbol=sym,
                sessions=days,
                history_rows=candidate["history_rows"],
                source_capture_id=source_capture_id,
                preview_context=structure_preview_context,
            )
            rows_decoded_inc += len(history_inputs[2])
            preview_count_inc += len(core_previews)
        else:
            decode_passes_inc += 1
        target_rel_m1 = (
            rel_market_1_by_session_symbol.get(target_session, {}).get(
                sym,
                unknown("CROSS_REL_MARKET_1_UNAVAILABLE"),
            )
            if include_impulse
            else None
        )
        need_gen_evidence = sym == structure_symbol
        result, decoded_count, core_count, range_check_count = _pool_candidate_result(
            candidate=candidate,
            sessions=days,
            target_index=target_index,
            source_capture_id=source_capture_id,
            calendar_id=calendar_id,
            calendar_revision=target_calendar_revision,
            history_inputs=history_inputs,
            core_previews_by_session=core_previews,
            rel_market_1=target_rel_m1,
            include_impulse=include_impulse,
            dynamic_ma_events_by_symbol=dynamic_ma_events_by_symbol,
            include_generation_evidence=need_gen_evidence,
        )
        row = next(
            item
            for item in candidate["history_rows"]
            if item["session_date"] == target_session
        )
        target_source = _source_row_identity(row)
        candidate_changes = None
        active_events = None
        timeline_summary = None
        if structure_changes:
            sym_rel_by_day = (
                {
                    q_day: rel_market_1_by_session_symbol.get(q_day, {}).get(
                        sym,
                        unknown("CROSS_REL_MARKET_1_UNAVAILABLE"),
                    )
                    for q_day in days
                }
                if include_impulse
                else None
            )
            timeline = evaluate_source_d1_structure_timeline(
                symbol=sym,
                sessions=days,
                history_rows=candidate["history_rows"],
                source_capture_id=source_capture_id,
                core_previews_by_session=core_previews,
                history_inputs=history_inputs,
                rel_market_1_by_session=sym_rel_by_day,
                include_impulse=include_impulse,
                dynamic_ma_events_by_symbol=dynamic_ma_events_by_symbol,
                include_generation_evidence=need_gen_evidence,
            )
            candidate_changes = _structure_timeline_changes(
                timeline=timeline,
                previous_session=previous_session,
                target_session=target_session,
            )
            candidate_changes.sort(
                key=lambda item: (
                    item["source_symbol"],
                    item["type"],
                    item["created_session"],
                    str(item["anchor_pairing_identity"]["lower"]),
                    str(item["anchor_pairing_identity"]["upper"]),
                )
            )
            if include_source_symbol_d1_details:
                active_events = list(timeline.get("events", ()))
            if sym == structure_symbol:
                timeline_summary = {
                    key: value for key, value in timeline.items() if key != "points"
                }
        batch_out.append(
            {
                "source_symbol": sym,
                "market": candidate.get("market"),
                "board": candidate.get("board"),
                "history_row_count": len(candidate["history_rows"]),
                "target_source": target_source,
                "result": result,
                "decoded_count": decoded_count,
                "core_count": core_count,
                "range_check_count": range_check_count,
                "decode_passes_inc": decode_passes_inc,
                "rows_decoded_inc": rows_decoded_inc,
                "preview_count_inc": preview_count_inc,
                "candidate_changes": candidate_changes,
                "active_events": active_events,
                "timeline_summary": timeline_summary,
            }
        )
    return batch_out


_D1_PREVIEW_CTX_CACHE: dict[tuple[date, ...], Any] = {}


def _d1_page_worker_compute(
    candidates: Sequence[Mapping[str, Any]],
    page_dynamic_ma_events: Mapping[str, Sequence[Event]] | None = None,
    page_rel_market_1: Mapping[date, Mapping[str, FieldValue]] | None = None,
    day_ctx: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if day_ctx is not None:
        ctx = dict(day_ctx)
        if ctx.get("structure_changes"):
            days_key = ctx["days"]
            preview_ctx = _D1_PREVIEW_CTX_CACHE.get(days_key)
            if preview_ctx is None:
                if len(_D1_PREVIEW_CTX_CACHE) > 8:
                    _D1_PREVIEW_CTX_CACHE.clear()
                preview_ctx = prepare_source_d1_preview_context(days_key)
                _D1_PREVIEW_CTX_CACHE[days_key] = preview_ctx
            ctx["structure_preview_context"] = preview_ctx
        else:
            ctx["structure_preview_context"] = None
    else:
        ctx = dict(_D1_WORKER_CTX)
    ctx["dynamic_ma_events_by_symbol"] = page_dynamic_ma_events
    ctx["rel_market_1_by_session_symbol"] = page_rel_market_1 or {}
    return _compute_d1_candidates_batch(candidates, ctx)


def discover_source_d1_structures(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    sessions: Sequence[date],
    source_capture_id: int,
    price_coordinate: str = "FORWARD_ADJUSTED",
    offset: int,
    limit: int,
    structure_symbol: str | None = None,
    structure_changes: bool = False,
    structure_type: str | None = None,
    material_change_reason: str | None = None,
    structure_change_status: str | None = None,
    material_changes_only: bool = False,
    include_source_symbol_change_summary: bool = False,
    include_source_symbol_d1_details: bool = False,
    include_source_symbol_structure_results: bool = False,
    include_impulse: bool = False,
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Event]] | None = None,
    cross_section_universe_version: str | None = None,
    cross_section_universe_capture_id: int | None = None,
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    prefetched_rel_market_1: Mapping[date, Mapping[str, Any]] | None = None,
    shared_compute_pool: ProcessPoolExecutor | None = None,
) -> dict[str, Any]:
    """一遍完整扫描目标日Raw池，统计五种D1结构并按事件分页。"""
    started_wall = time.perf_counter()
    started_cpu = time.process_time()
    days = tuple(sessions)
    if (
        not days
        or days[-1] != target_session
        or target_session > research_cutoff
        or tuple(sorted(set(days))) != days
        or len(days) > 60
        or type(offset) is not int
        or offset < 0
        or type(limit) is not int
        or not 1 <= limit <= 100
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or price_coordinate != "FORWARD_ADJUSTED"
        or type(structure_changes) is not bool
        or type(material_changes_only) is not bool
        or type(include_source_symbol_change_summary) is not bool
        or type(include_source_symbol_d1_details) is not bool
        or type(include_source_symbol_structure_results) is not bool
        or (include_source_symbol_d1_details and not structure_changes)
        or (structure_type is not None and structure_type not in ALL_STRUCTURE_TYPES)
        or (
            material_change_reason is not None
            and material_change_reason not in MATERIAL_CHANGE_REASONS
        )
        or (
            structure_change_status is not None
            and structure_change_status
            not in {
                "CHANGED",
                "UNCHANGED",
                "UNKNOWN",
                "NOT_COMPARABLE",
                "NOT_EVALUABLE",
                "NOT_APPLICABLE",
            }
        )
        or (not structure_changes and structure_change_status is not None)
        or (not structure_changes and material_change_reason is not None)
        or (not structure_changes and material_changes_only)
        or (not structure_changes and structure_type is not None)
        or (structure_changes and target_session == days[0])
    ):
        raise PgResearchBindingError(
            "D1_STRUCTURE_REQUEST_INVALID", "D1结构全池请求的窗口、版本或分页无效"
        )
    if structure_symbol is not None:
        if (
            not isinstance(structure_symbol, str)
            or _SYMBOL.fullmatch(structure_symbol.strip().upper()) is None
        ):
            raise PgResearchBindingError(
                "D1_STRUCTURE_SYMBOL_INVALID", "结构下钻代码必须是SH./SZ.六位代码"
            )
        structure_symbol = structure_symbol.strip().upper()

    calendar_payload, calendar_metadata, calendar_revision, all_calendar_sessions = (
        _load_calendar(target_session)
    )
    official_window = tuple(
        day for day in all_calendar_sessions if days[0] <= day <= target_session
    )
    if days != official_window:
        raise PgResearchBindingError(
            "D1_STRUCTURE_CALENDAR_WINDOW_INVALID",
            "D1结构历史窗口未与版本化官方日历严格闭合",
        )
    calendar_meta = next(
        item for item in calendar_metadata if item["year"] == target_session.year
    )
    calendar_id = calendar_payload["calendar_id"]
    target_calendar_revision = calendar_revision
    target_index = len(days) - 1
    previous_session = days[target_index - 1] if target_index >= 1 else None
    structure_preview_context = (
        prepare_source_d1_preview_context(days) if structure_changes else None
    )
    active_structure_types = (
        ALL_STRUCTURE_TYPES
        if (include_impulse or dynamic_ma_events_by_symbol is not None)
        else STRUCTURE_TYPES
    )
    rel_market_1_by_session_symbol: dict[date, dict[str, FieldValue]] = {}
    target_cross_section_scope: dict[str, Any] | None = None
    if include_impulse:
        from stock_a.storage.postgres.cross_section import (
            read_cross_section_rel_market_1_bulk,
        )

        query_days = days if structure_changes else (target_session,)
        cs_bulk: Mapping[date, Mapping[str, Any]]
        if prefetched_rel_market_1 is not None:
            cs_bulk = prefetched_rel_market_1
        else:
            cs_bulk = read_cross_section_rel_market_1_bulk(
                config,
                sessions=query_days,
            )
        for q_day in query_days:
            bundle = cs_bulk.get(q_day)
            if bundle is None:
                continue
            is_target_scope = q_day == target_session
            if bundle.get("reason") == "CROSS_SECTION_SCOPE_AMBIGUOUS":
                raise PgResearchBindingError(
                    "D1_CROSS_SECTION_SCOPE_AMBIGUOUS",
                    f"D1实际依赖会话{q_day.isoformat()}存在多个横截面候选，拒绝按最新行猜选",
                )
            if (
                is_target_scope
                and cross_section_universe_capture_id is not None
                and bundle.get("status") != "AVAILABLE"
            ):
                raise PgResearchBindingError(
                    "D1_SELECTED_CROSS_SECTION_SCOPE_UNAVAILABLE",
                    "D1目标日指定的横截面捕获没有完整事实",
                )
            if is_target_scope and bundle.get("status") == "AVAILABLE":
                target_cross_section_scope = {
                    "universe_capture_id": bundle.get("universe_capture_id"),
                    "contract_version": bundle.get("contract_version"),
                    "status": bundle.get("status"),
                    "reason": bundle.get("reason"),
                }
            if bundle.get("status") == "AVAILABLE":
                day_rel = bundle.get("rel_market_1_by_symbol")
                if isinstance(day_rel, Mapping):
                    rel_market_1_by_session_symbol[q_day] = dict(day_rel)
                else:
                    rel_market_1_by_session_symbol[q_day] = {
                        sym: flds.get(
                            "cross.rel_market_1",
                            unknown("CROSS_REL_MARKET_1_UNAVAILABLE"),
                        )
                        for sym, flds in bundle.get("by_entity", {}).items()
                    }
    counts = {
        kind: {"GENERATED": 0, "NOT_GENERATED": 0, "UNKNOWN": 0}
        for kind in active_structure_types
    }
    reason_counts = {
        kind: {"not_generated": Counter(), "unknown": Counter()}
        for kind in active_structure_types
    }
    events: list[dict[str, Any]] = []
    selected_detail = None
    seen_symbols: set[str] = set()
    last_symbol = None
    source_context = None
    source_pool_total = None
    source_offset = 0
    source_page_count = 0
    source_context_read_count = 0
    history_rows_decoded = 0
    history_decode_passes = 0
    core_calculations = 0
    generation_calls = 0
    historical_change_page: list[dict[str, Any]] = []
    selected_symbol_anchor_changes: list[dict[str, Any]] | None = None
    filtered_anchor_count = 0
    historical_anchor_count_by_type: Counter[str] = Counter()
    change_status_counts: Counter[str] = Counter()
    material_change_status_counts: Counter[str] = Counter()
    material_change_status_counts_by_type = {
        kind: Counter() for kind in active_structure_types
    }
    material_change_reason_anchor_counts: Counter[str] = Counter()
    material_change_reason_anchor_counts_by_type = {
        kind: Counter() for kind in active_structure_types
    }
    material_change_reason_source_symbols = {
        reason: set() for reason in MATERIAL_CHANGE_REASONS
    }
    material_change_reason_source_symbols_by_type = {
        kind: {reason: set() for reason in MATERIAL_CHANGE_REASONS}
        for kind in active_structure_types
    }
    support_status_counts: Counter[str] = Counter()
    changed_source_symbols: set[str] = set()
    material_change_source_symbols: set[str] = set()
    source_symbol_change_summaries: dict[str, dict[str, Any]] = {}
    source_symbol_d1_details: dict[str, list[dict[str, Any]]] = {}
    source_symbol_active_anchors: dict[str, list[dict[str, Any]]] = {}
    source_symbol_structure_results: dict[str, dict[str, Any]] = {}
    range_history_status_counts = {kind: Counter() for kind in sorted(_RANGE_TYPES)}
    structure_core_preview_count = 0
    structure_timeline_candidate_count = 0

    if structure_changes and (
        structure_preview_context is None or previous_session is None
    ):
        raise PgResearchBindingError(
            "D1_STRUCTURE_CHANGE_CONTEXT_UNAVAILABLE",
            "全池结构变化缺少相邻会话Core上下文",
        )

    cpu_count = os.cpu_count() or 1
    d1_compute_workers = min(8, max(1, cpu_count - 2))
    local_worker_ctx = {
        "days": days,
        "target_session": target_session,
        "previous_session": previous_session,
        "target_index": target_index,
        "source_capture_id": source_capture_id,
        "calendar_id": calendar_id,
        "target_calendar_revision": target_calendar_revision,
        "structure_changes": structure_changes,
        "include_impulse": include_impulse,
        "include_source_symbol_d1_details": include_source_symbol_d1_details,
        "structure_symbol": structure_symbol,
        "dynamic_ma_events_by_symbol": dynamic_ma_events_by_symbol,
        "rel_market_1_by_session_symbol": rel_market_1_by_session_symbol,
        "structure_preview_context": structure_preview_context,
    }

    def _consume_computed_page(page_items: Sequence[Mapping[str, Any]]) -> None:
        nonlocal history_decode_passes, history_rows_decoded
        nonlocal structure_core_preview_count, core_calculations, generation_calls
        nonlocal filtered_anchor_count, structure_timeline_candidate_count
        nonlocal selected_symbol_anchor_changes, selected_detail

        for item in page_items:
            sym = item["source_symbol"]
            result = item["result"]
            history_decode_passes += item["decode_passes_inc"]
            history_rows_decoded += item["rows_decoded_inc"] + item["decoded_count"]
            structure_core_preview_count += item["preview_count_inc"]
            core_calculations += item["core_count"]
            generation_calls += 5 + 2 * item["range_check_count"]
            for kind in _RANGE_TYPES:
                evidence = result[kind].get("prior_anchor_evidence", {})
                range_history_status_counts[kind][
                    evidence.get("status", "UNKNOWN_DATA")
                ] += 1
            detail = {
                "source_symbol": sym,
                "market": item["market"],
                "board": item["board"],
                "target_source": item["target_source"],
                "structures": result,
            }
            if include_source_symbol_structure_results:
                source_symbol_structure_results[sym] = {
                    "history_row_count": item["history_row_count"],
                    "market": item["market"],
                    "board": item["board"],
                    "target_source": detail["target_source"],
                    "structures": {
                        kind: {
                            "state": outcome["state"],
                            "reason": outcome.get("reason"),
                            "anchor": outcome.get("anchor"),
                        }
                        for kind, outcome in result.items()
                    },
                }

            if structure_changes:
                candidate_changes = item["candidate_changes"] or []
                symbol_change_summary = {
                    "anchor_count": len(candidate_changes),
                    "material_change_anchor_count": 0,
                    "anchor_counts_by_type": Counter(),
                    "material_change_anchor_counts_by_type": Counter(),
                    "material_change_status_counts": Counter(),
                    "material_change_status_counts_by_type": {
                        kind: Counter() for kind in active_structure_types
                    },
                    "material_change_reason_anchor_counts": Counter(),
                    "material_change_reason_anchor_counts_by_type": {
                        kind: Counter() for kind in active_structure_types
                    },
                }
                for change in candidate_changes:
                    change_status_counts[change["change_classification"]] += 1
                    material_status = change["material_change_classification"]
                    symbol_change_summary["anchor_counts_by_type"][change["type"]] += 1
                    symbol_change_summary["material_change_status_counts"][
                        material_status
                    ] += 1
                    symbol_change_summary["material_change_status_counts_by_type"][
                        change["type"]
                    ][material_status] += 1
                    if material_status == "MATERIAL_CHANGE":
                        symbol_change_summary["material_change_anchor_count"] += 1
                        symbol_change_summary["material_change_anchor_counts_by_type"][
                            change["type"]
                        ] += 1
                        for reason in change["material_change_reasons"]:
                            if reason not in MATERIAL_CHANGE_REASONS:
                                continue
                            symbol_change_summary[
                                "material_change_reason_anchor_counts"
                            ][reason] += 1
                            symbol_change_summary[
                                "material_change_reason_anchor_counts_by_type"
                            ][change["type"]][reason] += 1
                            material_change_reason_anchor_counts[reason] += 1
                            material_change_reason_anchor_counts_by_type[
                                change["type"]
                            ][reason] += 1
                            material_change_reason_source_symbols[reason].add(sym)
                            material_change_reason_source_symbols_by_type[
                                change["type"]
                            ][reason].add(sym)
                    material_change_status_counts[material_status] += 1
                    material_change_status_counts_by_type[change["type"]][
                        material_status
                    ] += 1
                    support_status_counts[
                        change["support_change"]["classification"]
                    ] += 1
                    historical_anchor_count_by_type[change["type"]] += 1
                    if change["change_classification"] == "CHANGED":
                        changed_source_symbols.add(sym)
                    if change["material_change"]:
                        material_change_source_symbols.add(sym)
                    if (
                        (structure_type is None or change["type"] == structure_type)
                        and (
                            structure_change_status is None
                            or change["change_classification"]
                            == structure_change_status
                        )
                        and (not material_changes_only or change["material_change"])
                        and (
                            material_change_reason is None
                            or (
                                material_status == "MATERIAL_CHANGE"
                                and material_change_reason
                                in change["material_change_reasons"]
                            )
                        )
                    ):
                        if offset <= filtered_anchor_count < offset + limit:
                            historical_change_page.append(change)
                        filtered_anchor_count += 1
                source_symbol_change_summaries[sym] = symbol_change_summary
                if include_source_symbol_d1_details:
                    source_symbol_d1_details[sym] = candidate_changes
                    source_symbol_active_anchors[sym] = item["active_events"] or []
                structure_timeline_candidate_count += 1
                generation_calls += len(active_structure_types) * len(days)
                if sym == structure_symbol:
                    selected_symbol_anchor_changes = candidate_changes
                    detail["historical_anchor_changes"] = candidate_changes
                    detail["structure_timeline"] = item["timeline_summary"]
            for kind, outcome in result.items():
                counts[kind][outcome["state"]] += 1
                if outcome["state"] == "UNKNOWN":
                    reason = outcome.get("reason") or "UNKNOWN_REASON_NOT_PROVIDED"
                    reason_counts[kind]["unknown"][reason] += 1
                elif outcome["state"] == "NOT_GENERATED":
                    reason = outcome.get("reason") or "STRUCTURE_PREDICATE_FALSE"
                    reason_counts[kind]["not_generated"][reason] += 1
                elif outcome["state"] == "GENERATED":
                    events.append(
                        {
                            "source_symbol": sym,
                            "market": item["market"],
                            "board": item["board"],
                            "structure": kind,
                            "relation": outcome["anchor"]["relation"],
                            "anchor": outcome["anchor"],
                            "generation_evidence": outcome["generation_evidence"],
                        }
                    )
            if sym == structure_symbol:
                selected_detail = detail

    compute_pool: ProcessPoolExecutor | None = shared_compute_pool
    owns_compute_pool = shared_compute_pool is None
    shared_day_ctx = (
        {
            "days": days,
            "target_session": target_session,
            "previous_session": previous_session,
            "target_index": target_index,
            "source_capture_id": source_capture_id,
            "calendar_id": calendar_id,
            "target_calendar_revision": target_calendar_revision,
            "structure_changes": structure_changes,
            "include_impulse": include_impulse,
            "include_source_symbol_d1_details": include_source_symbol_d1_details,
            "structure_symbol": structure_symbol,
        }
        if not owns_compute_pool
        else None
    )
    compute_futures: deque[Any] = deque()
    try:
        while True:
            page = _read_baostock_d1_candidate_page(
                config,
                target_session=target_session,
                research_cutoff=research_cutoff,
                sessions=days,
                source_capture_id=source_capture_id,
                offset=source_offset,
                limit=500,
                prefetched_histories=prefetched_histories,
            )
            candidates = page["candidates"]
            target_rows = page["rows"]
            for candidate in candidates:
                symbol = candidate["source_symbol"]
                rows = candidate["history_rows"]
                dates = [row["session_date"] for row in rows]
                target_matches = [
                    row for row in rows if row["session_date"] == target_session
                ]
                if (
                    symbol in seen_symbols
                    or (last_symbol is not None and symbol <= last_symbol)
                    or dates != sorted(set(dates))
                    or any(day not in days or day > target_session for day in dates)
                    or len(target_matches) != 1
                    or any(
                        row.get("source_symbol") != symbol
                        or row.get("qfq_price_coordinate") != "FORWARD_ADJUSTED"
                        for row in rows
                    )
                ):
                    raise PgResearchBindingError(
                        "D1_STRUCTURE_RAW_HISTORY_INVALID",
                        "来源历史重复、缺唯一目标行或跨代码、来源包、截止日",
                    )
                seen_symbols.add(symbol)
                last_symbol = symbol

            if source_context is None:
                source_context = read_source_version_context(
                    config,
                    target_session=target_session,
                    source_capture_id=None,
                    research_cutoff=research_cutoff,
                    price_coordinate=price_coordinate,
                    target_raw_rows=target_rows,
                    expected_raw_row_count=page["version_row_count"],
                )
                source_context_read_count += 1
                source_pool_total = source_context.get("research_expected_row_count")
            context = source_context
            page_capture = page.get("source_capture_id")
            if (
                page["version_status"] != "CLOSED"
                or not page["partition_closed"]
                or page["total_count"] != page["version_row_count"]
                or page["target_session"] != target_session.isoformat()
                or type(page_capture) is not int
                or page_capture <= 0
                or page["price_coordinate"] != price_coordinate
                or source_context.get("status") != "AVAILABLE"
                or context.get("coordinate_row_count") != page["version_row_count"]
                or page["version_expected_row_count"]
                != context.get("capture_expected_row_count")
                or any(
                    type(
                        (
                            row.get("qfq_source_capture_id")
                            if price_coordinate == "FORWARD_ADJUSTED"
                            else row.get("raw_source_capture_id")
                        )
                        or row.get("source_capture_id")
                    )
                    is not int
                    or (
                        (
                            row.get("qfq_source_capture_id")
                            if price_coordinate == "FORWARD_ADJUSTED"
                            else row.get("raw_source_capture_id")
                        )
                        or row.get("source_capture_id")
                    )
                    <= 0
                    or row.get("qfq_price_coordinate") != "FORWARD_ADJUSTED"
                    for row in target_rows
                )
            ):
                raise PgResearchBindingError(
                    "D1_STRUCTURE_SOURCE_POOL_NOT_CLOSED",
                    "Raw分页、目标日捕获或来源版本未闭合："
                    f"target={target_session.isoformat()} capture={source_capture_id} "
                    f"page_capture={page.get('source_capture_id')!r} "
                    f"page_status={page.get('version_status')!r} "
                    f"partition_closed={page.get('partition_closed')!r} "
                    f"page_rows={page.get('version_row_count')!r}/"
                    f"{page.get('version_expected_row_count')!r} "
                    f"coordinate_context={context.get('coordinate_row_count')!r}/"
                    f"{context.get('capture_expected_row_count')!r} "
                    f"source_status={context.get('status')!r}",
                )

            use_pool = (
                d1_compute_workers > 1
                and page["total_count"] > 200
                and len(candidates) > 0
            )
            if use_pool:
                if compute_pool is None:
                    compute_pool = ProcessPoolExecutor(
                        max_workers=d1_compute_workers,
                        initializer=_d1_page_worker_init,
                        initargs=(
                            days,
                            target_session,
                            previous_session,
                            target_index,
                            source_capture_id,
                            calendar_id,
                            target_calendar_revision,
                            structure_changes,
                            include_impulse,
                            include_source_symbol_d1_details,
                            structure_symbol,
                        ),
                    )
                page_dynamic_ma, page_rel_market_1 = _slice_d1_page_inputs(
                    candidates,
                    dynamic_ma_events_by_symbol,
                    rel_market_1_by_session_symbol,
                )
                compute_futures.append(
                    compute_pool.submit(
                        _d1_page_worker_compute,
                        candidates,
                        page_dynamic_ma,
                        page_rel_market_1,
                        shared_day_ctx,
                    )
                )
                # 有界背压：按提交页顺序及时消费并释放，避免全池页堆积撑爆 IPC 与内存。
                from stock_a.application.pg_price_profiles import (
                    DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS as _D1_WORKER_TIMEOUT,
                    await_compute_future as _await_d1_future,
                )

                while len(compute_futures) >= d1_compute_workers:
                    _consume_computed_page(
                        _await_d1_future(
                            compute_futures.popleft(),
                            timeout_seconds=_D1_WORKER_TIMEOUT,
                            timeout_error_factory=lambda err: PgResearchBindingError(
                                "D1_COMPUTE_WORKER_TIMEOUT",
                                f"D1工作进程在{_D1_WORKER_TIMEOUT:.1f}s内无响应（target={target_session.isoformat()}）",
                            ),
                            broken_error_factory=lambda err: PgResearchBindingError(
                                "D1_COMPUTE_WORKER_BROKEN",
                                f"D1工作进程异常退出（target={target_session.isoformat()}）：{err}",
                            ),
                        )
                    )
            elif candidates:
                _consume_computed_page(
                    _compute_d1_candidates_batch(candidates, local_worker_ctx)
                )

            source_page_count += 1
            raw_page_count = int(page.get("page_count", len(candidates)))
            expected_next = source_offset + raw_page_count
            if page["next_offset"] is None:
                if expected_next != page["total_count"]:
                    raise PgResearchBindingError(
                        "D1_STRUCTURE_PAGE_INCOMPLETE", "完整来源池扫描分页提前结束"
                    )
                break
            if (
                raw_page_count <= 0
                or page["next_offset"] != expected_next
                or page["next_offset"] >= page["total_count"]
            ):
                raise PgResearchBindingError(
                    "D1_STRUCTURE_PAGE_INVALID", "来源池扫描分页游标不连续"
                )
            source_offset = page["next_offset"]

        if compute_futures:
            from stock_a.application.pg_price_profiles import (
                DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS as _D1_WORKER_TIMEOUT,
                await_compute_future as _await_d1_future,
            )

            while compute_futures:
                _consume_computed_page(
                    _await_d1_future(
                        compute_futures.popleft(),
                        timeout_seconds=_D1_WORKER_TIMEOUT,
                        timeout_error_factory=lambda err: PgResearchBindingError(
                            "D1_COMPUTE_WORKER_TIMEOUT",
                            f"D1工作进程在{_D1_WORKER_TIMEOUT:.1f}s内无响应（target={target_session.isoformat()}）",
                        ),
                        broken_error_factory=lambda err: PgResearchBindingError(
                            "D1_COMPUTE_WORKER_BROKEN",
                            f"D1工作进程异常退出（target={target_session.isoformat()}）：{err}",
                        ),
                    )
                )
    except Exception:
        for _pending_fut in compute_futures:
            _pending_fut.cancel()
        if compute_pool is not None and owns_compute_pool:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_d1_pool,
            )

            _shutdown_d1_pool(compute_pool, force_terminate=True)
            compute_pool = None
        raise
    finally:
        if compute_pool is not None and owns_compute_pool:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_d1_pool,
            )

            _shutdown_d1_pool(compute_pool, force_terminate=False)

    if (
        source_context is None
        or source_pool_total is None
        or len(seen_symbols) != source_pool_total
        or len(seen_symbols) != source_context["research_expected_row_count"]
    ):
        raise PgResearchBindingError(
            "D1_STRUCTURE_POOL_INCOMPLETE", "目标日来源池未完全评价"
        )
    for kind in active_structure_types:
        if sum(counts[kind].values()) != source_pool_total:
            raise PgResearchBindingError(
                "D1_STRUCTURE_TYPE_PARTITION_INCOMPLETE",
                f"{kind}生成/未生成/未知分母不守恒",
            )
    events.sort(key=lambda item: (item["source_symbol"], item["structure"]))
    page_events = (
        historical_change_page if structure_changes else events[offset : offset + limit]
    )
    page_total = filtered_anchor_count if structure_changes else len(events)
    selected_change_detail = (
        {
            "source_symbol": structure_symbol,
            "status": "AVAILABLE",
            "anchor_changes": selected_symbol_anchor_changes or [],
            "filtered_anchor_changes": [
                item
                for item in selected_symbol_anchor_changes or []
                if (structure_type is None or item["type"] == structure_type)
                and (
                    structure_change_status is None
                    or item["change_classification"] == structure_change_status
                )
                and (not material_changes_only or item["material_change"])
                and (
                    material_change_reason is None
                    or (
                        item["material_change"]
                        and material_change_reason in item["material_change_reasons"]
                    )
                )
            ],
        }
        if selected_symbol_anchor_changes is not None
        else {
            "source_symbol": structure_symbol,
            "status": "NOT_IN_TARGET_SOURCE_POOL"
            if structure_symbol is not None
            else "NOT_REQUESTED",
            "anchor_changes": [],
            "filtered_anchor_changes": [],
        }
        if structure_changes
        else None
    )
    if structure_changes and selected_detail is not None:
        selected_detail["historical_change_detail"] = selected_change_detail
    source_symbol_material_summary = None
    if structure_changes and include_source_symbol_change_summary:
        source_symbol_material_summary = {}
        for symbol in sorted(seen_symbols):
            summary = source_symbol_change_summaries.get(
                symbol,
                {
                    "anchor_count": 0,
                    "material_change_anchor_count": 0,
                    "anchor_counts_by_type": Counter(),
                    "material_change_anchor_counts_by_type": Counter(),
                    "material_change_status_counts": Counter(),
                    "material_change_status_counts_by_type": {
                        kind: Counter() for kind in active_structure_types
                    },
                    "material_change_reason_anchor_counts": Counter(),
                    "material_change_reason_anchor_counts_by_type": {
                        kind: Counter() for kind in active_structure_types
                    },
                },
            )
            statuses = summary["material_change_status_counts"]
            if statuses.get("MATERIAL_CHANGE", 0):
                group = "MATERIAL_CHANGE"
            elif statuses.get("UNKNOWN", 0):
                group = "UNKNOWN"
            elif statuses.get("NOT_COMPARABLE", 0):
                group = "NOT_COMPARABLE"
            elif statuses.get("NOT_EVALUABLE", 0):
                group = "NOT_EVALUABLE"
            elif sum(statuses.get(status, 0) for status in ("COUNT_ONLY", "UNCHANGED")):
                group = "KNOWN_NON_MATERIAL"
            else:
                group = "NO_PROVED_ANCHOR"
            source_symbol_material_summary[symbol] = {
                "group": group,
                "anchor_count": summary["anchor_count"],
                "material_change_anchor_count": summary["material_change_anchor_count"],
                "anchor_counts_by_type": dict(
                    sorted(summary["anchor_counts_by_type"].items())
                ),
                "material_change_anchor_counts_by_type": dict(
                    sorted(summary["material_change_anchor_counts_by_type"].items())
                ),
                "material_change_status_counts": dict(
                    sorted(summary["material_change_status_counts"].items())
                ),
                "material_change_status_counts_by_type": {
                    kind: dict(
                        sorted(
                            summary["material_change_status_counts_by_type"][
                                kind
                            ].items()
                        )
                    )
                    for kind in active_structure_types
                },
                "material_change_reason_anchor_counts": dict(
                    sorted(summary["material_change_reason_anchor_counts"].items())
                ),
                "material_change_reason_anchor_counts_by_type": {
                    kind: dict(
                        sorted(
                            summary["material_change_reason_anchor_counts_by_type"][
                                kind
                            ].items()
                        )
                    )
                    for kind in active_structure_types
                },
            }
    return {
        "ok": True,
        "status": "SOURCE_LEVEL_D1_STRUCTURE_CHANGE_DISCOVERY"
        if structure_changes
        else "SOURCE_LEVEL_D1_MULTI_STRUCTURE_DISCOVERY",
        "contract": STRUCTURE_CONTRACT,
        "producer_version": D1_PRODUCER_VERSION_10
        if (include_impulse or dynamic_ma_events_by_symbol is not None)
        else D1_PRODUCER_VERSION_5,
        "scope": "TEN_SOURCE_LEVEL_RESEARCH_TYPES_D1_CLOSURE"
        if (include_impulse or dynamic_ma_events_by_symbol is not None)
        else "FIVE_SOURCE_LEVEL_RESEARCH_TYPES_NOT_FORMAL_D1_TEN_TYPE_CLOSURE",
        "research_mode": "NON_PIT_RETROSPECTIVE",
        "identity_status": "SOURCE_SYMBOL_ONLY",
        "source_capture_id": source_capture_id,
        "cross_section_scope": target_cross_section_scope,
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "target_session": target_session.isoformat(),
        "research_cutoff": research_cutoff.isoformat(),
        "calendar": {
            "calendar_id": calendar_id,
            "calendar_revision": target_calendar_revision,
            "official_session_count": len(days),
            "history_start": days[0].isoformat(),
            "history_end": days[-1].isoformat(),
        },
        "source": source_context,
        "source_pool_count": source_pool_total,
        "evaluated_source_symbol_count": len(seen_symbols),
        "source_pool_partition_closed": len(seen_symbols) == source_pool_total,
        "structure_type_counts": {
            kind: {
                **counts[kind],
                "unknown_reason_counts": dict(
                    sorted(reason_counts[kind]["unknown"].items())
                ),
                "not_generated_reason_counts": dict(
                    sorted(reason_counts[kind]["not_generated"].items())
                ),
                "partition_closed": sum(counts[kind].values()) == source_pool_total,
            }
            for kind in active_structure_types
        },
        "generated_event_total": len(events),
        "historical_anchor_changes": {
            "status": "COMPLETE_FULL_POOL_ADJACENT_SESSION_SCAN"
            if structure_changes
            else "NOT_REQUESTED",
            "material_change_contract": "SOURCE_D1_STRUCTURE_MATERIAL_CHANGE_QFQ_R2",
            "previous_official_session": previous_session.isoformat()
            if previous_session
            else None,
            "target_session": target_session.isoformat(),
            "official_sessions_adjacent": previous_session is not None,
            "source_pool_symbol_denominator": source_pool_total,
            "evaluated_source_symbol_count": structure_timeline_candidate_count,
            "effective_old_anchor_count": sum(historical_anchor_count_by_type.values()),
            "effective_old_anchor_count_by_type": {
                kind: historical_anchor_count_by_type.get(kind, 0)
                for kind in active_structure_types
            },
            "support_comparable_anchor_count": support_status_counts.get("CHANGED", 0)
            + support_status_counts.get("UNCHANGED", 0),
            "support_status_counts": dict(sorted(support_status_counts.items())),
            "change_status_counts": dict(sorted(change_status_counts.items())),
            "field_change_status_counts": dict(sorted(change_status_counts.items())),
            "material_change_status_counts": dict(
                sorted(material_change_status_counts.items())
            ),
            "material_change_status_counts_by_type": {
                kind: dict(sorted(material_change_status_counts_by_type[kind].items()))
                for kind in active_structure_types
            },
            "material_change_reason_anchor_counts": dict(
                sorted(material_change_reason_anchor_counts.items())
            ),
            "material_change_reason_anchor_counts_by_type": {
                kind: dict(
                    sorted(material_change_reason_anchor_counts_by_type[kind].items())
                )
                for kind in active_structure_types
            },
            "material_change_reason_distinct_source_symbol_counts": {
                reason: len(symbols)
                for reason, symbols in sorted(
                    material_change_reason_source_symbols.items()
                )
            },
            "material_change_reason_distinct_source_symbol_counts_by_type": {
                kind: {
                    reason: len(symbols)
                    for reason, symbols in sorted(
                        material_change_reason_source_symbols_by_type[kind].items()
                    )
                }
                for kind in active_structure_types
            },
            "material_change_count": material_change_status_counts.get(
                "MATERIAL_CHANGE", 0
            ),
            "material_change_distinct_source_symbol_count": len(
                material_change_source_symbols
            ),
            "material_change_evaluable_anchor_count": sum(
                material_change_status_counts.get(status, 0)
                for status in ("MATERIAL_CHANGE", "COUNT_ONLY", "UNCHANGED")
            ),
            "material_change_denominator": sum(
                historical_anchor_count_by_type.values()
            ),
            "material_change_partition_closed": sum(
                material_change_status_counts.values()
            )
            == sum(historical_anchor_count_by_type.values()),
            "changed_anchor_count": change_status_counts.get("CHANGED", 0),
            "changed_distinct_source_symbol_count": len(changed_source_symbols),
            "field_changed_anchor_count": change_status_counts.get("CHANGED", 0),
            "field_changed_distinct_source_symbol_count": len(changed_source_symbols),
            "unknown_or_not_applicable_anchor_count": sum(
                change_status_counts.get(state, 0)
                for state in ("UNKNOWN", "NOT_APPLICABLE")
            ),
            "filters": {
                "structure_type": structure_type or "ALL",
                "material_change_reason": material_change_reason or "ALL",
                "change_status": structure_change_status or "ALL",
                "material_changes_only": material_changes_only,
                "applied_after_full_pool_evaluation": True,
            },
            "filtered_anchor_count": filtered_anchor_count,
            "source_symbol_anchor_details": selected_change_detail,
            "source_symbol_material_summary": source_symbol_material_summary,
            "source_symbol_d1_details": (
                source_symbol_d1_details if include_source_symbol_d1_details else None
            ),
            "source_symbol_active_anchors": (
                source_symbol_active_anchors
                if include_source_symbol_d1_details
                else None
            ),
            "source_symbol_structure_results": (
                source_symbol_structure_results
                if include_source_symbol_structure_results
                else None
            ),
        },
        "range_previous_anchor_evidence_counts": {
            kind: dict(sorted(range_history_status_counts[kind].items()))
            for kind in sorted(_RANGE_TYPES)
        },
        "page": {
            "offset": offset,
            "limit": limit,
            "result_count": len(page_events),
            "event_total": page_total,
            "next_offset": offset + limit if offset + limit < page_total else None,
            "stable_order": "source_symbol ASC, type ASC, created_session ASC, lower ASC, upper ASC"
            if structure_changes
            else "source_symbol ASC, structure ASC",
            "pagination_unit": "anchor_event",
            "results": page_events,
        },
        "selected_source_symbol_detail": selected_detail
        if selected_detail is not None
        else {
            "source_symbol": structure_symbol,
            "status": "NOT_IN_TARGET_SOURCE_POOL"
            if structure_symbol is not None
            else "NOT_REQUESTED",
        },
        "support_followup": {
            "status": "OBSERVED_FOR_ADJACENT_SESSIONS"
            if structure_changes
            else "NOT_AVAILABLE_AT_TARGET_WINDOW_END",
            "reason": "变化模式按同一历史锚比较相邻官方会话；填补单列且不构成正式失效"
            if structure_changes
            else "请求窗口截止于目标日；单股历史模式显示目标日之前已可见的后继状态",
            "resistance_types_excluded": ["PIVOT_HIGH", "RANGE_CEILING"],
        },
        "formal_downstream": {
            "formal_p15_anchor": "NOT_CREATED",
            "formal_d2": "NOT_CREATED",
            "priority": "NOT_EVALUATED",
            "focus": "NOT_EVALUATED",
            "trade_signal": "NOT_EVALUATED",
        },
        "execution": {
            "database_target": "127.0.0.1:5432/stock_a",
            "database_schema": "stock",
            "database_role": "stock_a",
            "database_transaction": "REPEATABLE_READ_READ_ONLY_PER_SOURCE_PAGE",
            "database_write_attempted": False,
            "ddl_executed": False,
            "dml_executed": False,
            "source_zip_opened": False,
            "source_pages_read": source_page_count,
            "raw_history_batch_reads": source_page_count,
            "source_version_context_reads": source_context_read_count,
            "full_pool_scan_passes": 1,
            "evaluated_source_rows": len(seen_symbols),
            "raw_history_rows_decoded": history_rows_decoded,
            "raw_history_decode_passes": history_decode_passes,
            "target_generation_raw_rows_decoded": history_rows_decoded,
            "structure_history_core_preview_sessions": structure_core_preview_count,
            "structure_timeline_candidates": structure_timeline_candidate_count,
            "core_calculations": core_calculations,
            "structure_kernel_calls": generation_calls,
            "wall_seconds": round(time.perf_counter() - started_wall, 6),
            "cpu_seconds": round(time.process_time() - started_cpu, 6),
        },
    }


def evaluate_source_d1_structure_timeline(
    *,
    symbol: str,
    sessions: Sequence[date],
    history_rows: Sequence[Mapping[str, Any]],
    source_capture_id: int,
    core_previews_by_session: Mapping[date, Mapping[str, Any]],
    history_inputs=None,
    rel_market_1_by_session: Mapping[date, FieldValue] | None = None,
    include_impulse: bool = False,
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Event]] | None = None,
    include_generation_evidence: bool = True,
    dynamic_ma_only: bool = False,
) -> dict[str, Any]:
    """为单一来源代码沿已存会话生成锚并逐日观察后继，不回写PG。"""
    normalized = symbol.strip().upper()
    if history_inputs is None:
        history_inputs = _history_observations(
            symbol=normalized,
            sessions=sessions,
            history_rows=history_rows,
            source_capture_id=source_capture_id,
        )
    observations, bars, row_map = history_inputs
    if set(core_previews_by_session) != set(sessions):
        raise PgResearchBindingError(
            "D1_STRUCTURE_HISTORY_PREVIEW_INCOMPLETE",
            "单股结构观察需要每个输入会话的精确Core预览",
        )
    enable_impulse = bool(
        include_impulse
        or rel_market_1_by_session is not None
        or dynamic_ma_events_by_symbol is not None
    )
    active_structure_types = (
        ("DYNAMIC_MA5", "DYNAMIC_MA20")
        if dynamic_ma_only
        else (ALL_STRUCTURE_TYPES if enable_impulse else STRUCTURE_TYPES)
    )
    official_ordinals = _official_session_ordinals(sessions)
    range_state = {
        kind: unknown("RANGE_PRIOR_STATE_LEFT_CENSORED") for kind in _RANGE_TYPES
    }
    range_anchor: dict[str, Anchor | None] = {kind: None for kind in _RANGE_TYPES}
    anchors: dict[str, dict[str, Any]] = {}
    state_counts = {
        kind: {"GENERATED": 0, "NOT_GENERATED": 0, "UNKNOWN": 0}
        for kind in active_structure_types
    }
    points = []

    def core_field(day: date, name: str) -> FieldValue:
        preview = core_previews_by_session.get(day)
        fields = (
            preview.get("core", {}).get("fields")
            if isinstance(preview, Mapping)
            else None
        )
        item = fields.get(name) if isinstance(fields, Mapping) else None
        return _field_from_rendered(item, name)

    from stock_a.application.price_coordinate_reread import (
        QfqSeriesComparabilityIndex,
        evaluate_d1_support_anchor_observation,
    )

    comp_index = QfqSeriesComparabilityIndex(sessions=sessions, row_map=row_map)
    for index, day in enumerate(sessions):
        if dynamic_ma_only:
            previous_fields = None
            today_fields = {
                "core.ma5": core_field(day, "core.ma5"),
                "core.ma20": core_field(day, "core.ma20"),
            }
            day_rel_market_1 = None
        else:
            previous_core = (
                core_previews_by_session.get(sessions[index - 1]) if index > 0 else None
            )
            previous_fields = (
                {
                    "core.atr20": core_field(sessions[index - 1], "core.atr20"),
                    "core.ma_slope20_atr": core_field(
                        sessions[index - 1], "core.ma_slope20_atr"
                    ),
                }
                if previous_core is not None
                else None
            )
            today_fields = (
                {
                    "core.clv": core_field(day, "core.clv"),
                    "core.amount_ratio20": core_field(day, "core.amount_ratio20"),
                    "core.prior_high20": core_field(day, "core.prior_high20"),
                    "core.atr20": core_field(day, "core.atr20"),
                    "core.ma5": core_field(day, "core.ma5"),
                    "core.ma20": core_field(day, "core.ma20"),
                }
                if enable_impulse
                else None
            )
            day_rel_market_1 = (
                rel_market_1_by_session.get(
                    day, unknown("CROSS_REL_MARKET_1_UNAVAILABLE")
                )
                if isinstance(rel_market_1_by_session, Mapping)
                else (
                    unknown("CROSS_REL_MARKET_1_UNAVAILABLE")
                    if enable_impulse
                    else None
                )
            )
        results, _, anchor_models = _generate_day(
            symbol=normalized,
            target_index=index,
            sessions=sessions,
            observations=observations,
            bars=bars,
            row_map=row_map,
            source_capture_id=source_capture_id,
            calendar_id="OFFICIAL_SESSION_CALENDAR",
            calendar_revision="SOURCE_WINDOW_BOUND",
            core_previous=previous_fields,
            core_today=today_fields,
            rel_market_1=day_rel_market_1,
            include_impulse=enable_impulse,
            dynamic_ma_events_by_symbol=dynamic_ma_events_by_symbol,
            official_ordinals=official_ordinals,
            prior_range_states=range_state,
            prior_range_anchors=range_anchor,
            include_generation_evidence=include_generation_evidence,
            dynamic_ma_only=dynamic_ma_only,
        )
        new_anchors: list[Anchor] = []
        for kind, outcome in results.items():
            state_counts[kind][outcome["state"]] += 1
            if kind in _RANGE_TYPES:
                if outcome["state"] == "GENERATED":
                    anchor = anchor_models[kind]
                    new_anchors.append(anchor)
                    range_anchor[kind] = anchor
                    range_state[kind] = FieldValue(True)
                elif outcome["state"] == "NOT_GENERATED":
                    if outcome.get("reason") == "RANGE_ANCHOR_REUSED_UNCHANGED_BOUNDS":
                        range_state[kind] = FieldValue(True)
                    else:
                        range_state[kind] = FieldValue(False)
                        range_anchor[kind] = None
                else:
                    range_state[kind] = unknown(
                        outcome.get("reason") or "RANGE_QUALIFICATION_UNKNOWN"
                    )
                    range_anchor[kind] = (
                        anchor_models.get(kind)
                        if outcome.get("reason") == "RANGE_ANCHOR_LEFT_CENSORED"
                        else None
                    )
            elif outcome["state"] == "GENERATED":
                new_anchors.append(anchor_models[kind])
                extra_ancs = anchor_models.get(f"{kind}__EXTRA")
                if isinstance(extra_ancs, list):
                    new_anchors.extend(extra_ancs)

        today = bars[index]
        actual = _actual_field(observations[index])
        clv = core_field(day, "core.clv")
        atr_previous = (
            core_field(sessions[index - 1], "core.atr20")
            if index > 0
            else unknown("PREVIOUS_CORE_UNAVAILABLE")
        )
        observed_anchors = []
        today_coord = observations[index].coordinate_id
        for anchor_id, item in anchors.items():
            anchor = item["anchor"]
            if anchor.relation != "SUPPORT" or index <= anchor.created_ordinal:
                continue
            coordinate_comparable, eval_lower, observation = (
                evaluate_d1_support_anchor_observation(
                    anchor=anchor,
                    target_ordinal=index,
                    sessions=sessions,
                    row_map=row_map,
                    today=today,
                    prior_obs=item.get("prior_observation"),
                    atr_previous=atr_previous,
                    clv=clv,
                    actual=actual,
                    comp_index=comp_index,
                )
            )
            item["prior_observation"] = observation
            observation_payload: dict[str, Any] = {
                "anchor_id": anchor_id,
                "type": anchor.kind,
                "session": day.isoformat(),
                "state": observation.state,
                "acceptance": observation.acceptance,
                "freshness": observation.freshness,
                "comparability_status": "COMPARABLE"
                if coordinate_comparable
                else "NOT_COMPARABLE",
                "reason": observation.reason,
                "breach_streak": observation.breach_streak,
                "acceptance_streak": observation.acceptance_streak,
                "test_count": observation.test_count,
                "separated_sessions": observation.separated_sessions,
                "retest_qualified": observation.retest_qualified,
                "atr_previous": _render_field(atr_previous),
                "clv": _render_field(clv),
                "price_inputs": {
                    "actual": _render_field(actual),
                    "open": _render_field(observations[index].open),
                    "high": _render_field(observations[index].high),
                    "low": _render_field(observations[index].low),
                    "close": _render_field(observations[index].close),
                    "price_coordinate": "FORWARD_ADJUSTED",
                    "coordinate_id": today_coord,
                },
                "source": _source_row_identity(row_map.get(day)),
            }
            if anchor.kind in IMPULSE_STRUCTURE_TYPES:
                offset_k = index - anchor.created_ordinal
                if offset_k in (1, 3):
                    t0_obs = observations[anchor.created_ordinal]
                    ret_num = None
                    ret_den = None
                    if not coordinate_comparable:
                        ret_val = unknown("NOT_COMPARABLE_PRICE_COORDINATE")
                    elif t0_obs.state != "ACTUAL":
                        ret_val = unknown("IMPULSE_T0_NOT_ACTUAL")
                    elif observations[index].state != "ACTUAL":
                        ret_val = unknown("IMPULSE_TK_NOT_ACTUAL")
                    else:
                        ret_val = impulse_retention(
                            t0_obs.close,
                            FieldValue(eval_lower),
                            observations[index].close,
                        )
                        if (
                            ret_val.quality == "OBSERVED"
                            and t0_obs.close.quality == "OBSERVED"
                            and observations[index].close.quality == "OBSERVED"
                        ):
                            ret_den = exact_number(t0_obs.close.value) - exact_number(
                                eval_lower
                            )
                            ret_num = exact_number(
                                observations[index].close.value
                            ) - exact_number(eval_lower)
                    rendered_ret = _render_field(ret_val)
                    rendered_ret["numerator"] = (
                        _render_value(ret_num) if ret_num is not None else None
                    )
                    rendered_ret["denominator"] = (
                        _render_value(ret_den) if ret_den is not None else None
                    )
                    observation_payload["impulse_retention_k"] = offset_k
                    observation_payload["impulse_retention"] = rendered_ret
                    item.setdefault("impulse_retention", {})[f"t0_plus_{offset_k}"] = (
                        rendered_ret
                    )
            item["support_observations"].append(observation_payload)
            observed_anchors.append(observation_payload)

            if anchor.kind == "GAP_ZONE":
                prior_fill = item["gap_fill_state"]
                if not coordinate_comparable:
                    next_fill = unknown("NOT_COMPARABLE_PRICE_COORDINATE")
                elif prior_fill.quality == "OBSERVED":
                    next_fill = gap_fill(
                        prior_fill.value,
                        low=(
                            observations[index].low
                            if observations[index].state == "ACTUAL"
                            else unknown("GAP_LOW_UNKNOWN")
                        ),
                        lower=anchor.lower,
                        upper=anchor.upper,
                    )
                else:
                    next_fill = prior_fill
                item["gap_fill_state"] = (
                    next_fill if coordinate_comparable else prior_fill
                )
                fill_payload = {
                    "anchor_id": anchor_id,
                    "type": anchor.kind,
                    "session": day.isoformat(),
                    "state": next_fill.value
                    if next_fill.quality == "OBSERVED"
                    else "UNKNOWN",
                    "quality": next_fill.quality,
                    "comparability_status": "COMPARABLE"
                    if coordinate_comparable
                    else "NOT_COMPARABLE",
                    "reason": next_fill.reason,
                    "low": _render_field(observations[index].low),
                    "price_coordinate": "FORWARD_ADJUSTED",
                    "coordinate_id": today_coord,
                    "source": _source_row_identity(row_map.get(day)),
                }
                item["gap_fill_observations"].append(fill_payload)
                observed_anchors.append({"gap_fill": fill_payload})

        for anchor in new_anchors:
            if anchor.anchor_id in anchors:
                continue
            result = results[anchor.kind]
            anchors[anchor.anchor_id] = {
                "anchor": anchor,
                "birth": {
                    **_anchor_payload(anchor, sessions),
                    "source_row": _source_row_identity(row_map.get(day)),
                    "generation_evidence": result["generation_evidence"],
                },
                "prior_observation": None,
                "support_observations": [],
                "gap_fill_state": FieldValue("UNTOUCHED"),
                "gap_fill_observations": [],
            }
        points.append(
            {
                "session": day.isoformat(),
                "target_bar_status": "ACTUAL"
                if observations[index].state == "ACTUAL"
                else "UNKNOWN",
                "structures": {
                    kind: {
                        "state": outcome["state"],
                        "reason": outcome.get("reason"),
                        "anchor_id": outcome["anchor"]["anchor_id"]
                        if outcome.get("anchor")
                        else None,
                    }
                    for kind, outcome in results.items()
                },
                "subsequent_support_observations": observed_anchors,
            }
        )

    event_payloads = []
    for item in anchors.values():
        anchor = item["anchor"]
        retention_payload = None
        if anchor.kind in IMPULSE_STRUCTURE_TYPES:
            stored_ret = item.get("impulse_retention", {})
            not_due_payload = {
                "quality": "NOT_DUE",
                "reason": "RETENTION_SESSION_NOT_DUE",
                "value": None,
                "numerator": None,
                "denominator": None,
            }
            retention_payload = {
                "t0_plus_1": stored_ret.get(
                    "t0_plus_1",
                    dict(not_due_payload)
                    if anchor.created_ordinal + 1 >= len(sessions)
                    else {
                        **_render_field(unknown("FUTURE_SESSION_NOT_IN_WINDOW")),
                        "numerator": None,
                        "denominator": None,
                    },
                ),
                "t0_plus_3": stored_ret.get(
                    "t0_plus_3",
                    dict(not_due_payload)
                    if anchor.created_ordinal + 3 >= len(sessions)
                    else {
                        **_render_field(unknown("FUTURE_SESSION_NOT_IN_WINDOW")),
                        "numerator": None,
                        "denominator": None,
                    },
                ),
            }
        event_payloads.append(
            {
                **item["birth"],
                "source_symbol": normalized,
                "support_observations": item["support_observations"],
                "gap_fill_observations": item["gap_fill_observations"]
                if anchor.kind == "GAP_ZONE"
                else [],
                "impulse_retention": retention_payload,
                "support_observation_status": "NOT_APPLICABLE"
                if anchor.relation == "RESISTANCE"
                else "NOT_AVAILABLE_AT_REQUEST_WINDOW_END"
                if anchor.test_from >= len(sessions)
                else "OBSERVED_FROM_NEXT_OFFICIAL_SESSION",
                "gap_fill_is_independent_of_formal_invalidation": (
                    anchor.kind == "GAP_ZONE"
                ),
            }
        )
    event_payloads.sort(
        key=lambda item: (item["created_session"], item["type"], item["anchor_id"])
    )
    return {
        "contract": STRUCTURE_CONTRACT,
        "producer_version": D1_PRODUCER_VERSION_10
        if enable_impulse
        else D1_PRODUCER_VERSION_5,
        "status": "SOURCE_SYMBOL_D1_STRUCTURE_HISTORY",
        "research_mode": "NON_PIT_RETROSPECTIVE",
        "identity_status": "SOURCE_SYMBOL_ONLY",
        "source_capture_id": source_capture_id,
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "source_symbol": normalized,
        "window": {
            "start_session": sessions[0].isoformat(),
            "end_session": sessions[-1].isoformat(),
            "official_session_count": len(sessions),
            "future_session_rows_used": 0,
        },
        "type_counts": {
            kind: {
                **state_counts[kind],
                "evaluated_sessions": len(sessions),
                "partition_closed": sum(state_counts[kind].values()) == len(sessions),
            }
            for kind in active_structure_types
        },
        "events": event_payloads,
        "points": points,
        "resistance_types_excluded_from_support": [
            "PIVOT_HIGH",
            "RANGE_CEILING",
        ],
        "formal_downstream": {
            "formal_p15_anchor": "NOT_CREATED",
            "formal_d2": "NOT_CREATED",
            "priority": "NOT_EVALUATED",
            "focus": "NOT_EVALUATED",
            "trade_signal": "NOT_EVALUATED",
        },
    }


def discover_source_d1_prior_support_reference(
    *,
    symbol: str,
    sessions: Sequence[date],
    history_rows: Sequence[Mapping[str, Any]],
    source_capture_id: int,
    price_coordinate: str = "FORWARD_ADJUSTED",
    rel_market_1_by_session: Mapping[date, FieldValue] | None = None,
    include_impulse: bool = False,
    dynamic_ma_events_by_symbol: Mapping[str, Sequence[Event]] | None = None,
    include_generation_evidence: bool = True,
) -> dict[str, Any]:
    """按单股历史生成截至窗口末会话已可见的来源支撑参考。"""
    days = tuple(sessions)
    if (
        not days
        or tuple(sorted(set(days))) != days
        or len(days) > 60
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or price_coordinate != "FORWARD_ADJUSTED"
    ):
        raise PgResearchBindingError(
            "D1_SOURCE_PRIOR_REFERENCE_REQUEST_INVALID",
            "单股D1前态需要正数paired capture及最多75个递增官方会话",
        )
    normalized = symbol.strip().upper()
    history_inputs = _history_observations(
        symbol=normalized,
        sessions=days,
        history_rows=history_rows,
        source_capture_id=source_capture_id,
    )
    core_previews = _structure_history_core_previews(
        symbol=normalized,
        sessions=days,
        history_rows=history_rows,
        source_capture_id=source_capture_id,
        preview_context=prepare_source_d1_preview_context(days),
    )
    timeline = evaluate_source_d1_structure_timeline(
        symbol=normalized,
        sessions=days,
        history_rows=history_rows,
        source_capture_id=source_capture_id,
        core_previews_by_session=core_previews,
        history_inputs=history_inputs,
        rel_market_1_by_session=rel_market_1_by_session,
        include_impulse=include_impulse,
        dynamic_ma_events_by_symbol=dynamic_ma_events_by_symbol,
    )
    prior_session = days[-1]
    supported_types = {
        "PIVOT_LOW",
        "RANGE_FLOOR",
        "GAP_ZONE",
        "IMPULSE_BODY",
        "IMPULSE_LOW",
        "BREAKOUT_PLATFORM",
        "DYNAMIC_MA5",
        "DYNAMIC_MA20",
    }
    references = []
    for event in timeline["events"]:
        if (
            event.get("relation") != "SUPPORT"
            or event.get("type") not in supported_types
            or date.fromisoformat(event["created_session"]) >= prior_session
            or event.get("coordinate_id")
            != f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{source_capture_id}:{normalized}"
        ):
            continue
        observation = next(
            (
                item
                for item in event.get("support_observations", [])
                if item.get("session") == prior_session.isoformat()
            ),
            None,
        )
        if not isinstance(observation, Mapping):
            continue
        quality_reasons = _observation_quality_reasons(observation)
        gap_fill_observation = next(
            (
                item
                for item in event.get("gap_fill_observations", [])
                if item.get("session") == prior_session.isoformat()
            ),
            None,
        )
        gap_fill_quality_reasons = []
        if isinstance(gap_fill_observation, Mapping):
            if gap_fill_observation.get("quality") != "OBSERVED":
                gap_fill_quality_reasons.append(
                    "GAP_FILL_STATE:"
                    + str(
                        gap_fill_observation.get("reason")
                        or gap_fill_observation.get("quality")
                        or "UNKNOWN"
                    )
                )
        source = observation.get("source")
        birth_source = event.get("source_row")
        for label, row in (("OBSERVATION", source), ("BIRTH", birth_source)):
            if not isinstance(row, Mapping):
                quality_reasons.append(f"{label}_SOURCE_IDENTITY_MISSING")
                continue
            if row.get("source_capture_id") != source_capture_id:
                quality_reasons.append(f"{label}_SOURCE_PACKAGE_ID_MISMATCH")
        if source is None or source.get("session") != prior_session.isoformat():
            quality_reasons.append("OBSERVATION_SOURCE_SESSION_MISMATCH")
        quality_reasons = sorted(set(quality_reasons))
        observed = observation.get("state") != "UNKNOWN" and not quality_reasons
        references.append(
            {
                "source_symbol": normalized,
                "anchor_id": event.get("anchor_id"),
                "type": event.get("type"),
                "relation": event.get("relation"),
                "anchor_session": event.get("created_session"),
                "available_from_session": event.get("available_from_session"),
                "observable_session": prior_session.isoformat(),
                "coordinate_id": event.get("coordinate_id"),
                "price_coordinate": event.get("price_coordinate"),
                "identity_status": event.get("identity_status"),
                "lower": event.get("lower"),
                "upper": event.get("upper"),
                "state": observation.get("state", "UNKNOWN"),
                "acceptance": observation.get("acceptance", "UNKNOWN"),
                "freshness": observation.get("freshness", "UNKNOWN"),
                "breach_streak": observation.get("breach_streak"),
                "acceptance_streak": observation.get("acceptance_streak"),
                "test_count": observation.get("test_count"),
                "separated_sessions": observation.get("separated_sessions"),
                "retest_qualified": observation.get("retest_qualified"),
                "broken": observation.get("state") == "BROKEN"
                or observation.get("acceptance") == "BROKEN",
                "gap_fill": (
                    {
                        "state": gap_fill_observation.get("state"),
                        "quality": gap_fill_observation.get("quality"),
                        "reason": gap_fill_observation.get("reason"),
                        "source": gap_fill_observation.get("source"),
                    }
                    if isinstance(gap_fill_observation, Mapping)
                    else None
                ),
                "quality": "OBSERVED" if observed else "UNKNOWN",
                "quality_reasons": quality_reasons,
                "gap_fill_quality_reasons": gap_fill_quality_reasons,
                "generation_evidence": event.get("generation_evidence"),
                "source": source,
                "birth_source": birth_source,
                "research_mode": "NON_PIT_RETROSPECTIVE",
                "price_coordinate_status": "FORWARD_ADJUSTED",
                "formal_parent": "NOT_FORMAL_PARENT",
            }
        )
    usable = [
        item
        for item in references
        if item["quality"] == "OBSERVED"
        and item["state"]
        in {
            "IDLE",
            "APPROACHING",
            "TESTING",
            "HELD_TENTATIVE",
            "RETESTING",
            "HELD_CONFIRMED",
            "BREACHED_SHALLOW",
            "RECLAIMED",
        }
    ]
    return {
        "source_symbol": normalized,
        "source_capture_id": source_capture_id,
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "state": "TRUE" if usable else "UNKNOWN",
        "reason": "SOURCE_SUPPORT_OBSERVED"
        if usable
        else "SOURCE_SUPPORT_REFERENCES_ONLY_BROKEN_OR_UNKNOWN"
        if references
        else "NO_OBSERVED_SOURCE_SUPPORT_IN_WINDOW_LEFT_CENSORED",
        "source_prior_support_observed": "TRUE"
        if any(item["quality"] == "OBSERVED" for item in references)
        else "UNKNOWN",
        "source_prior_support_reason": "OBSERVED_SOURCE_SUPPORT_REFERENCE"
        if any(item["quality"] == "OBSERVED" for item in references)
        else "NO_QUALIFYING_SUPPORT_PROVEN_WITHIN_LEFT_CENSORED_WINDOW",
        "formal_parent": "NOT_FORMAL_PARENT",
        "references": references,
        "window": {
            "start_session": days[0].isoformat(),
            "prior_session": prior_session.isoformat(),
            "official_session_count": len(days),
            "left_censored_at_window_start": len(days) < 75,
            "future_session_rows_used": 0,
        },
        "identity_status": "SOURCE_SYMBOL_ONLY",
        "research_mode": "NON_PIT_RETROSPECTIVE",
        "raw_history_rows_decoded": len(history_inputs[2]),
        "database_write_attempted": False,
        "ddl_executed": False,
        "dml_executed": False,
    }
