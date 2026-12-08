"""正式 Cohort Observation 的业务短键与父 Enrollment 关系合同。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping, Sequence

_TIME_LANES = frozenset({"H", "L", "LATE"})
_ENROLLMENT_KINDS = frozenset(
    {
        "ENTRY",
        "DAILY_LANDMARK",
        "REENTRY",
        "FIRST_OBSERVED_LEFT_CENSORED",
        "UNKNOWN_PAUSED",
        "EXIT_PROVED",
    }
)


@dataclass(frozen=True, slots=True, order=True)
class ObservationBusinessKey:
    """T0观察业务键，不包含代理行号或冻结特征。"""

    t0_session: date
    time_lane: str
    rule_id: str
    entity_type: str
    entity_id: str
    observation_sub_key: str

    def as_manifest_value(self) -> tuple[str, str, str, str, str, str]:
        return (
            self.t0_session.isoformat(),
            self.time_lane,
            self.rule_id,
            self.entity_type,
            self.entity_id,
            self.observation_sub_key,
        )


@dataclass(frozen=True, slots=True)
class PriorEnrollment:
    """同一观察身份的已存历史行与Enrollment根身份。"""

    observation_id: int
    key: ObservationBusinessKey
    enrollment_kind: str
    root_observation_id: int | None = None
    root_key: ObservationBusinessKey | None = None
    episode_id: str | None = None
    event_id: str | None = None
    linked_anchor_id: str | None = None
    source_symbol: str | None = None


@dataclass(frozen=True, slots=True)
class RegistrationCandidate:
    """上游候选经过业务状态判定后的登记候选，不承载13规则数值谓词。"""

    key: ObservationBusinessKey
    enrollment_kind: str
    parent_observation_id: int | None = None
    source_symbol: str | None = None
    episode_id: str | None = None
    event_id: str | None = None
    linked_anchor_id: str | None = None
    origin_kind: str | None = None
    origin_key: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ParentScenarioCohortResolution:
    """PB/CONT总场景、正式准入与逐父明细的三态闭合结果。"""

    evaluation_state: str
    detail_states: tuple[str, ...]
    incomplete: bool
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ObservationKeyManifest:
    """按规则分组的短键描述符与不能安全闭合的规则原因。"""

    descriptors_by_rule: Mapping[str, tuple[Mapping[str, Any], ...]]
    incomplete_reasons_by_rule: Mapping[str, tuple[str, ...]]


def resolve_parent_scenario_cohort_state(
    *,
    total_raw_state: str,
    total_admission_status: str,
    detail_facts: Sequence[tuple[str, str]],
) -> ParentScenarioCohortResolution:
    """归约PB/CONT的R04总状态和逐父准入；缺父明细不等于完整FALSE。"""
    total_pair_valid = (
        (
            total_raw_state == "TRUE"
            and total_admission_status in {"READY", "BLOCKED", "NOT_READY"}
        )
        or (total_raw_state == "FALSE" and total_admission_status == "NOT_REQUIRED")
        or (total_raw_state == "UNKNOWN" and total_admission_status == "NOT_READY")
    )
    reasons: set[str] = set()
    if not total_pair_valid:
        reasons.add("PB_CONT_TOTAL_ADMISSION_STATE_INVALID")

    detail_states: list[str] = []
    invalid_detail = False
    has_ready_detail = False
    for raw_state, admission_status in detail_facts:
        pair_valid = (
            (
                raw_state == "TRUE"
                and admission_status in {"READY", "BLOCKED", "NOT_READY"}
            )
            or (raw_state == "FALSE" and admission_status == "NOT_REQUIRED")
            or (raw_state == "UNKNOWN" and admission_status == "NOT_READY")
        )
        invalid_detail = invalid_detail or not pair_valid
        is_ready = raw_state == "TRUE" and admission_status == "READY"
        has_ready_detail = has_ready_detail or is_ready
        if (raw_state == "FALSE" and admission_status == "NOT_REQUIRED") or (
            raw_state == "TRUE" and admission_status == "BLOCKED"
        ):
            detail_states.append("FALSE")
        elif (
            is_ready and total_raw_state == "TRUE" and total_admission_status == "READY"
        ):
            detail_states.append("TRUE")
        else:
            detail_states.append("UNKNOWN")

    if invalid_detail:
        reasons.add("PB_CONT_DETAIL_ADMISSION_STATE_INVALID")
    if has_ready_detail and not (
        total_raw_state == "TRUE" and total_admission_status == "READY"
    ):
        reasons.add("PB_CONT_READY_DETAIL_WITHOUT_READY_TOTAL")
    if total_raw_state == "TRUE" and not detail_facts:
        reasons.add("PB_CONT_TRUE_TOTAL_HAS_NO_PARENT_DETAIL")
    if (
        total_raw_state == "TRUE"
        and total_admission_status == "READY"
        and not has_ready_detail
    ):
        reasons.add("PB_CONT_READY_TOTAL_HAS_NO_READY_DETAIL")
    if (
        total_raw_state == "FALSE"
        and total_admission_status == "NOT_REQUIRED"
        and detail_states
        and any(state != "FALSE" for state in detail_states)
    ):
        reasons.add("PB_CONT_FALSE_TOTAL_HAS_UNRESOLVED_PARENT_DETAIL")
    if (
        total_raw_state in {"TRUE", "UNKNOWN"}
        and total_admission_status == "NOT_READY"
        and "TRUE" in detail_states
    ):
        reasons.add("PB_CONT_READY_DETAIL_WITH_NOT_READY_TOTAL")
    if (
        total_raw_state == "TRUE"
        and total_admission_status == "BLOCKED"
        and has_ready_detail
    ):
        reasons.add("PB_CONT_READY_DETAIL_WITH_BLOCKED_TOTAL")

    if (
        total_raw_state == "TRUE"
        and total_admission_status == "READY"
        and "TRUE" in detail_states
    ):
        evaluation_state = "TRUE"
    elif (
        total_raw_state == "FALSE"
        and total_admission_status == "NOT_REQUIRED"
        and (not detail_states or all(state == "FALSE" for state in detail_states))
    ):
        evaluation_state = "FALSE"
    elif (
        total_raw_state == "TRUE"
        and total_admission_status == "BLOCKED"
        and detail_states
        and all(state == "FALSE" for state in detail_states)
    ):
        evaluation_state = "FALSE"
    else:
        evaluation_state = "UNKNOWN"

    return ParentScenarioCohortResolution(
        evaluation_state=evaluation_state,
        detail_states=tuple(detail_states),
        incomplete=bool(reasons),
        reason_codes=tuple(sorted(reasons)),
    )


def resolve_enrollment_transition(
    *,
    state: str,
    previous_state: str | None,
    last_kind: str | None,
    root_observation_id: int | None,
    event_birth: bool = False,
) -> tuple[str | None, int | None, tuple[str, ...]]:
    """纯Enrollment转移；消费已判定的状态，不重算规则资格。"""
    active = root_observation_id is not None and last_kind != "EXIT_PROVED"
    if state == "TRUE":
        if event_birth and not active:
            return "ENTRY", None, ("VERIFIED_EVENT_BIRTH",)
        if previous_state == "FALSE":
            if root_observation_id is not None and last_kind == "EXIT_PROVED":
                return "REENTRY", root_observation_id, ("MATCH_AFTER_PROVED_EXIT",)
            if root_observation_id is None:
                return "ENTRY", None, ("ADJACENT_FALSE_TO_TRUE",)
            return (
                "UNKNOWN_PAUSED",
                root_observation_id,
                ("PRIOR_ENROLLMENT_EXIT_NOT_PROVED",),
            )
        if active:
            return (
                "DAILY_LANDMARK",
                root_observation_id,
                ("LANDMARK_FOR_ACTIVE_ENROLLMENT",),
            )
        if previous_state is None:
            return (
                "FIRST_OBSERVED_LEFT_CENSORED",
                None,
                ("LEFT_CENSORED_NO_PRIOR_EVIDENCE",),
            )
        return "UNKNOWN_PAUSED", None, ("UNKNOWN_RECOVERY_DOES_NOT_CREATE_ENTRY",)
    if active and state == "FALSE":
        return "EXIT_PROVED", root_observation_id, ("TRUE_TO_FALSE_EXIT",)
    if active and state == "UNKNOWN":
        return "UNKNOWN_PAUSED", root_observation_id, ("UNKNOWN_PAUSE_KEEP_ENROLLMENT",)
    return None, None, ()


def resolve_primary_enrollment_transition(
    *,
    state: str,
    previous_state: str | None,
    last_kind: str | None,
    root_observation_id: int | None,
) -> tuple[str | None, int | None, tuple[str, ...]]:
    """单一PRIMARY登记的历史转移合同，不处理事件/数值资格。"""
    active = root_observation_id is not None and last_kind != "EXIT_PROVED"
    if state == "TRUE":
        if previous_state == "FALSE":
            if last_kind == "EXIT_PROVED" and root_observation_id is not None:
                return "REENTRY", root_observation_id, ("MATCH_AFTER_PROVED_EXIT",)
            if root_observation_id is None:
                return "ENTRY", None, ("ADJACENT_FALSE_TO_TRUE",)
            return (
                "UNKNOWN_PAUSED",
                root_observation_id,
                ("PRIOR_ENROLLMENT_EXIT_NOT_PROVED",),
            )
        if previous_state is None:
            if active:
                return (
                    "DAILY_LANDMARK",
                    root_observation_id,
                    ("ACTIVE_ENROLLMENT_RECOVERED_FROM_HISTORY",),
                )
            return (
                "FIRST_OBSERVED_LEFT_CENSORED",
                None,
                ("LEFT_CENSORED_NO_PRIOR_EVIDENCE",),
            )
        if previous_state == "UNKNOWN":
            if active:
                return (
                    "DAILY_LANDMARK",
                    root_observation_id,
                    ("UNKNOWN_RECOVERED_ON_ACTIVE_ENROLLMENT",),
                )
            return (
                "UNKNOWN_PAUSED",
                None,
                ("UNKNOWN_RECOVERY_DOES_NOT_CREATE_ENTRY",),
            )
        if previous_state == "TRUE" and active:
            return (
                "DAILY_LANDMARK",
                root_observation_id,
                ("CONTINUED_MATCH_ACTIVE_ENROLLMENT",),
            )
        return "UNKNOWN_PAUSED", None, ("ENROLLMENT_ROOT_NOT_PROVEN",)
    if state == "FALSE" and active:
        return "EXIT_PROVED", root_observation_id, ("TRUE_TO_FALSE_EXIT",)
    if state == "UNKNOWN" and active:
        return "UNKNOWN_PAUSED", root_observation_id, ("UNKNOWN_PAUSE_KEEP_ENROLLMENT",)
    return None, None, ()


def resolve_unmapped_event_registration(
    *,
    episode_id: str | None,
    event_id: str | None,
    prior_kind: str | None,
    prior_root_observation_id: int | None,
    parent_episode_root_observation_id: int | None = None,
    parent_episode_id: str | None = None,
) -> tuple[str | None, int | None, tuple[str, ...]]:
    """无稳定实体身份时只保留有真实事件/episode身份的未知观察。"""
    if episode_id is None and event_id is None:
        return None, None, ()
    parent_id = (
        prior_root_observation_id
        if prior_root_observation_id is not None and prior_kind != "EXIT_PROVED"
        else None
    )
    reasons = ["IDENTITY_STABILITY_NOT_VERIFIED", "EVENT_IDENTITY_RETAINED"]
    if parent_episode_id is not None:
        parent_id = parent_episode_root_observation_id
        if parent_id is None:
            reasons.append("PARENT_ENROLLMENT_ROOT_NOT_PROVEN")
        else:
            reasons = ["PARENT_ENROLLMENT_ROOT_PROVEN"]
    return "UNKNOWN_PAUSED", parent_id, tuple(reasons)


def resolve_event_enrollment_transition(
    *,
    identity_quality: str,
    state: str,
    previous_state: str | None,
    prior_kind: str | None,
    prior_root_observation_id: int | None,
    event_birth: bool,
    episode_id: str | None,
    event_id: str | None,
    parent_episode_id: str | None,
    parent_episode_root_observation_id: int | None,
) -> tuple[str | None, int | None, tuple[str, ...]]:
    """事件观察的身份隔离、Enrollment转移与父Episode绑定合同。"""
    if identity_quality != "OBSERVED":
        kind, parent_id, reasons = resolve_unmapped_event_registration(
            episode_id=episode_id,
            event_id=event_id,
            prior_kind=prior_kind,
            prior_root_observation_id=prior_root_observation_id,
            parent_episode_root_observation_id=parent_episode_root_observation_id,
            parent_episode_id=parent_episode_id,
        )
        return kind, parent_id, reasons

    kind, parent_id, reasons = resolve_enrollment_transition(
        state=state,
        previous_state=previous_state,
        last_kind=prior_kind,
        root_observation_id=prior_root_observation_id,
        event_birth=event_birth,
    )
    if parent_episode_id is not None:
        if parent_episode_root_observation_id is None:
            return (
                "UNKNOWN_PAUSED",
                None,
                ("PARENT_ENROLLMENT_ROOT_NOT_PROVEN",),
            )
        if kind in {
            "ENTRY",
            "REENTRY",
            "FIRST_OBSERVED_LEFT_CENSORED",
        }:
            return (
                kind,
                parent_episode_root_observation_id,
                ("CHILD_EVENT_BIRTH_LINKED_TO_PARENT_ENROLLMENT",),
            )
    return kind, parent_id, reasons


def d2_cohort_episode_keys(
    *, rule_id: str, episode_state_rows: Sequence[tuple[Any, ...]]
) -> tuple[tuple[Any, ...], ...]:
    """从已完成D2 typed日状态投影Warm/Confirmed候选episode键。

    输入字段是D2既有资格/成熟状态，不重算原始价格谓词或阈值。
    返回的行仍携带原始typed字段，供生产器读取episode元数据。
    """
    if rule_id == "STOCK_WARM":
        max_bucket = 1
        maturities = {"WARM", "CONFIRMED"}
    elif rule_id == "STOCK_CONFIRMED":
        max_bucket = 0
        maturities = {"CONFIRMED"}
    else:
        raise ValueError("rule_id must be STOCK_WARM or STOCK_CONFIRMED")
    return tuple(
        row
        for row in episode_state_rows
        if row[2] is True
        and row[3] == "OBSERVED"
        and row[9] == "VALID"
        and row[10] == "OBSERVED"
        and row[6] == "ACTIVE"
        and row[4] is not None
        and int(row[4]) <= max_bucket
        and row[5] in maturities
    )


def classify_code_level_stock_identity(
    *,
    symbol: str,
    market: str | None,
    board: str | None,
    basic: tuple[Any, ...] | None,
    target_session: date,
) -> tuple[str, str, str]:
    """按 §11.8 唯一代码级 NON_PIT 描述性研究口径判定单股当日身份。

    返回 `(universe_status, entity_id, identity_quality)`，供生产器与独立键核验器共享。
    """
    security_type, ipo_date, out_date, basic_quality = (
        basic if basic is not None else (None, None, None, None)
    )
    if (
        basic_quality == "OBSERVED"
        and security_type is not None
        and security_type != "STOCK"
    ):
        return ("EXCLUDED", f"EXCLUDED:{symbol}", "UNKNOWN")
    if board == "BEIJING_BOARD" or symbol.startswith("BJ."):
        return ("EXCLUDED", f"EXCLUDED:{symbol}", "UNKNOWN")
    if board not in ("MAIN_BOARD", "GEM", "STAR_BOARD"):
        return ("UNMAPPED_UNKNOWN", f"UNMAPPED:{symbol}", "UNKNOWN")
    if str(market) not in {"SH", "SZ"}:
        return ("UNMAPPED_UNKNOWN", f"UNMAPPED:{symbol}", "UNKNOWN")
    if (
        basic_quality == "OBSERVED"
        and ipo_date is not None
        and target_session < ipo_date
    ) or (
        basic_quality == "OBSERVED"
        and out_date is not None
        and target_session >= out_date
    ):
        return ("EXCLUDED", f"EXCLUDED:{symbol}", "UNKNOWN")
    if (
        basic_quality == "OBSERVED"
        and security_type == "STOCK"
        and ipo_date is not None
        and target_session >= ipo_date
        and (out_date is None or target_session < out_date)
    ):
        return ("ELIGIBLE", symbol, "OBSERVED")
    return ("UNMAPPED_UNKNOWN", f"UNMAPPED:{symbol}", "UNKNOWN")


def d0_admission_observation_subkey(event_id: Any) -> str:
    """D0 Admission事件在Observation业务键中的稳定子键。"""
    return str(event_id)


def d0_parent_detail_observation_subkey(
    parent_episode_id: Any, peak_ordinal_key: Any, event_id: Any
) -> str:
    """D0 PB/CONT父事件明细子键，与detail来源键保持同一投影。"""
    return f"{parent_episode_id}:{peak_ordinal_key}:{event_id or ''}"


def _validate_key(key: ObservationBusinessKey) -> str | None:
    if type(key.t0_session) is not date:
        return "OBSERVATION_T0_SESSION_INVALID"
    if key.time_lane not in _TIME_LANES:
        return "OBSERVATION_TIME_LANE_INVALID"
    if any(
        not isinstance(value, str) or not value.strip()
        for value in (
            key.rule_id,
            key.entity_type,
            key.entity_id,
            key.observation_sub_key,
        )
    ):
        return "OBSERVATION_SHORT_KEY_INVALID"
    if key.entity_type not in {"STOCK", "INDUSTRY", "CONCEPT"}:
        return "OBSERVATION_ENTITY_TYPE_INVALID"
    return None


def build_observation_key_manifest(
    candidates: Sequence[RegistrationCandidate],
    prior_history: Sequence[PriorEnrollment],
    *,
    expected_rule_ids: Sequence[str] = (),
) -> ObservationKeyManifest:
    """校验候选短键并用历史根将parent行号映射回业务键。

    调用方负责从完整的typed事件/episode候选与历史Enrollment构造输入；
    此函数只闭合短键、Lane、重复候选及parent引用，不计算规则资格。
    """
    reasons: dict[str, set[str]] = {}
    prior_key_by_id: dict[int, ObservationBusinessKey] = {}
    if (
        isinstance(expected_rule_ids, (str, bytes))
        or not isinstance(expected_rule_ids, Sequence)
        or any(
            not isinstance(rule_id, str) or not rule_id.strip()
            for rule_id in expected_rule_ids
        )
        or len(set(expected_rule_ids)) != len(expected_rule_ids)
    ):
        raise ValueError("expected_rule_ids must be a unique text sequence")

    def add_reason(rule_id: str, reason: str) -> None:
        reasons.setdefault(rule_id or "UNKNOWN_RULE", set()).add(reason)

    def register_prior_id(
        observation_id: int,
        key: ObservationBusinessKey,
        rule_id: str,
    ) -> None:
        existing = prior_key_by_id.get(observation_id)
        if existing is not None and existing != key:
            add_reason(rule_id, "PRIOR_OBSERVATION_ID_KEY_CONFLICT")
            add_reason(existing.rule_id, "PRIOR_OBSERVATION_ID_KEY_CONFLICT")
        else:
            prior_key_by_id[observation_id] = key

    for history in prior_history:
        rule_id = history.key.rule_id
        key_error = _validate_key(history.key)
        if key_error:
            add_reason(rule_id, key_error)
        if type(history.observation_id) is not int or history.observation_id <= 0:
            add_reason(rule_id, "PRIOR_OBSERVATION_ID_INVALID")
            continue
        if history.enrollment_kind not in _ENROLLMENT_KINDS:
            add_reason(rule_id, "PRIOR_ENROLLMENT_KIND_INVALID")
        register_prior_id(history.observation_id, history.key, rule_id)
        if history.root_observation_id is not None:
            if (
                type(history.root_observation_id) is not int
                or history.root_observation_id <= 0
                or history.root_key is None
            ):
                add_reason(rule_id, "PRIOR_ENROLLMENT_ROOT_INVALID")
            else:
                root_error = _validate_key(history.root_key)
                if root_error:
                    add_reason(rule_id, root_error)
                register_prior_id(
                    history.root_observation_id, history.root_key, rule_id
                )

    keys_by_rule: dict[str, set[ObservationBusinessKey]] = {}
    candidates_by_rule: dict[str, list[RegistrationCandidate]] = {}
    for candidate in candidates:
        key = candidate.key
        rule_id = key.rule_id if isinstance(key.rule_id, str) else "UNKNOWN_RULE"
        key_error = _validate_key(key)
        if key_error:
            add_reason(rule_id, key_error)
        if candidate.enrollment_kind not in _ENROLLMENT_KINDS:
            add_reason(rule_id, "ENROLLMENT_KIND_INVALID")
        rule_keys = keys_by_rule.setdefault(rule_id, set())
        if key in rule_keys:
            add_reason(rule_id, "OBSERVATION_SHORT_KEY_DUPLICATE")
        rule_keys.add(key)
        candidates_by_rule.setdefault(rule_id, []).append(candidate)
        if candidate.parent_observation_id is not None:
            if (
                type(candidate.parent_observation_id) is not int
                or candidate.parent_observation_id <= 0
            ):
                add_reason(rule_id, "PARENT_OBSERVATION_ID_INVALID")
                continue
            parent_key = prior_key_by_id.get(candidate.parent_observation_id)
            if parent_key is None:
                add_reason(rule_id, "PARENT_OBSERVATION_HISTORY_NOT_PROVEN")
                continue
            if (
                parent_key.time_lane != key.time_lane
                or parent_key.entity_type != key.entity_type
                or parent_key.entity_id != key.entity_id
                or parent_key.t0_session >= key.t0_session
            ):
                add_reason(rule_id, "PARENT_OBSERVATION_BUSINESS_KEY_MISMATCH")

    descriptors_by_rule: dict[str, tuple[Mapping[str, Any], ...]] = {}
    for rule_id, rule_candidates in candidates_by_rule.items():
        if reasons.get(rule_id):
            continue
        descriptors: list[Mapping[str, Any]] = []
        for candidate in sorted(rule_candidates, key=lambda item: item.key):
            parent_key = (
                prior_key_by_id.get(candidate.parent_observation_id)
                if candidate.parent_observation_id is not None
                else None
            )
            descriptors.append(
                {
                    "key": candidate.key.as_manifest_value(),
                    "enrollment_kind": candidate.enrollment_kind,
                    "parent_key": (
                        parent_key.as_manifest_value()
                        if parent_key is not None
                        else None
                    ),
                    "parent_observation_id": candidate.parent_observation_id,
                    "source_symbol": candidate.source_symbol,
                    "episode_id": candidate.episode_id,
                    "event_id": candidate.event_id,
                    "linked_anchor_id": candidate.linked_anchor_id,
                    "origin_kind": candidate.origin_kind,
                    "origin_key": tuple(candidate.origin_key),
                }
            )
        descriptors_by_rule[rule_id] = tuple(descriptors)
    for rule_id in expected_rule_ids:
        if rule_id not in reasons:
            descriptors_by_rule.setdefault(rule_id, ())
    return ObservationKeyManifest(
        descriptors_by_rule=descriptors_by_rule,
        incomplete_reasons_by_rule={
            rule_id: tuple(sorted(rule_reasons))
            for rule_id, rule_reasons in sorted(reasons.items())
        },
    )


def parse_qfq_capture_id_from_coordinate(coordinate_id: Any) -> int | None:
    """从正式 QFQ 经济坐标字符串中解析供应方 source_capture_id。"""
    if not isinstance(coordinate_id, str) or not coordinate_id:
        return None
    prefix = "FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:"
    if not coordinate_id.startswith(prefix):
        return None
    tail = coordinate_id[len(prefix) :].split(":", 1)[0].strip()
    if tail.isdigit():
        parsed = int(tail)
        return parsed if parsed > 0 else None
    return None


_FROZEN_FEATURE_GROUPS: tuple[tuple[tuple[int, ...], int, frozenset[str]], ...] = (
    ((15, 16), 30, frozenset({"OBSERVED"})),
    ((17, 18), 31, frozenset({"OBSERVED"})),
    ((19, 20), 32, frozenset({"OBSERVED"})),
    ((21,), 33, frozenset({"OBSERVED", "NON_PIT"})),
    ((22,), 36, frozenset({"OBSERVED"})),
    ((23,), 37, frozenset({"OBSERVED"})),
    ((24,), 34, frozenset({"OBSERVED"})),
    ((38, 39, 40), 41, frozenset({"OBSERVED"})),
)


def merge_preserved_frozen_observation_row(
    old_values: Sequence[Any],
    new_values: Sequence[Any],
    *,
    time_lane: str,
    new_coord_is_supplier_rebase: bool,
) -> tuple[Any, ...]:
    """在正式 Cohort Writer 中按通道与换基证据保护既有 T0 冻结出生金融证据。

    - L / LATE：真实实时/迟采 PIT 出生记录，保护已有冻结价格、特征、时钟与出生关系，不以新坐标覆写；
    - H：仅当原行已有合法 OBSERVED T0 P0 且本次新坐标来自供应方除权换基捕获时，复用原冻结 T0 价格、
      坐标、时钟与已有合法特征，避免将换基新坐标写回原出生；普通 H 非冻结错值纠正照常替换。
    """
    if len(old_values) < 42 or len(new_values) < 42:
        return tuple(new_values)
    is_pit_lane = time_lane in {"L", "LATE"}
    has_old_p0 = (
        old_values[28] == "OBSERVED"
        and old_values[12] is not None
        and old_values[13] is not None
    )
    if not is_pit_lane and not (has_old_p0 and new_coord_is_supplier_rebase):
        return tuple(new_values)

    merged = list(new_values)
    if has_old_p0:
        for idx in (12, 13, 14, 28, 29):
            merged[idx] = old_values[idx]
    for value_indexes, quality_idx, allowed_qualities in _FROZEN_FEATURE_GROUPS:
        if old_values[quality_idx] in allowed_qualities:
            for idx in value_indexes:
                merged[idx] = old_values[idx]
            merged[quality_idx] = old_values[quality_idx]
    if old_values[35] == "OBSERVED":
        merged[6] = old_values[6]
        merged[35] = old_values[35]
    if old_values[25] is not None:
        merged[25] = old_values[25]
    if old_values[26] is not None:
        merged[26] = old_values[26]
    if is_pit_lane:
        for idx in (7, 8, 9, 10, 11):
            if old_values[idx] is not None:
                merged[idx] = old_values[idx]
    return tuple(merged)
