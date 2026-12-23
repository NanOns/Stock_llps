"""现役D0/D1单日typed研究事实的PG写入和只读读取。"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import random
import re
import time
from typing import Any, Mapping, Sequence
from uuid import UUID

from stock_a.domain.research_day_facts import (
    D0LaunchFact,
    D1MaterialAnchorFact,
    D1StructureFact,
    ResearchDayFacts,
)
from stock_a.storage.postgres import source_raw


_SYMBOL = re.compile(r"^(SH|SZ)\.[0-9]{6}$")
_STRUCTURE_TYPES_5 = (
    "PIVOT_LOW",
    "PIVOT_HIGH",
    "RANGE_FLOOR",
    "RANGE_CEILING",
    "GAP_ZONE",
)
_STRUCTURE_TYPES_7 = _STRUCTURE_TYPES_5 + (
    "IMPULSE_BODY",
    "IMPULSE_LOW",
)
_STRUCTURE_TYPES_10 = _STRUCTURE_TYPES_7 + (
    "BREAKOUT_PLATFORM",
    "DYNAMIC_MA5",
    "DYNAMIC_MA20",
)
_STRUCTURE_TYPES = _STRUCTURE_TYPES_10
_STRUCTURE_TYPE_SET = frozenset(_STRUCTURE_TYPES)
_D0_LAUNCH_PRODUCER_VERSION = "STOCK_A_D0_LAUNCH_BAOSTOCK_READER_R5"
_D0_LAUNCH_ALGORITHM_CONTRACT = "ALG-28 + §11.6 D0_SCENARIO_FACTS_R3"
_D0_SESSION_CONTRACT = "D0_SESSION_R2"
_D1_PRODUCER_VERSION_5 = "STOCK_A_D1_BAOSTOCK_QFQ_R3"
_D1_PRODUCER_VERSION_7 = "STOCK_A_D1_BAOSTOCK_QFQ_R4"
_D1_PRODUCER_VERSION_10 = "STOCK_A_D1_BAOSTOCK_QFQ_R5"
_D1_PRODUCER_VERSION = _D1_PRODUCER_VERSION_5
_D1_SUPPORTED_PRODUCER_VERSIONS = (
    _D1_PRODUCER_VERSION_5,
    _D1_PRODUCER_VERSION_7,
    _D1_PRODUCER_VERSION_10,
)
_SEED_PRODUCER_VERSION = "SOURCE_POOL_SEED_CORE_PROFILE_R2"


def _expected_d1_structure_types(producer_version: str) -> tuple[str, ...]:
    """按已存或待写入D1生产者版本返回精确结构类型集合。"""
    if producer_version == _D1_PRODUCER_VERSION_10:
        return _STRUCTURE_TYPES_10
    if producer_version == _D1_PRODUCER_VERSION_7:
        return _STRUCTURE_TYPES_7
    if producer_version == _D1_PRODUCER_VERSION_5:
        return _STRUCTURE_TYPES_5
    raise ResearchDayPgError(
        "RESEARCH_DAY_D1_PRODUCER_VERSION_INVALID",
        f"不支持的D1生产者版本: {producer_version}",
    )


def _select_preferred_d1_scopes(
    scopes: Sequence[Sequence[Any]],
    *,
    version_index: int,
    comparable_indices: Sequence[int],
) -> list[Sequence[Any]]:
    """只在同一可比范围内优先R5/R4，保留异范围与同版多键以报歧义。"""
    items = list(scopes)
    if len(items) <= 1:
        return items
    groups: dict[tuple[Any, ...], list[Sequence[Any]]] = {}
    for row in items:
        key = tuple(row[index] for index in comparable_indices)
        groups.setdefault(key, []).append(row)
    selected: list[Sequence[Any]] = []
    for group in groups.values():
        r5_items = [
            row for row in group if row[version_index] == _D1_PRODUCER_VERSION_10
        ]
        if r5_items:
            selected.extend(r5_items)
            continue
        r4_items = [
            row for row in group if row[version_index] == _D1_PRODUCER_VERSION_7
        ]
        selected.extend(r4_items or group)
    return selected


def _select_verified_d0_scope(
    scopes: Sequence[Sequence[Any]],
    *,
    target_session: date,
    before_session: date,
    calendar_revision: str,
    source_capture_id: int,
    expected_source_count: int,
) -> Sequence[Any]:
    """按同一官方日历链、相邻窗口和完整来源分母唯一选取D0事实。"""
    from stock_a.research.entry_context.sessions import _load_calendar

    payload, _metadata, revision_chain, sessions = _load_calendar(target_session)
    if (
        not isinstance(calendar_revision, str)
        or not calendar_revision
        or calendar_revision != revision_chain
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_D0_CALENDAR_REVISION_INVALID",
            "D1/Home读取日历修订与目标日官方日历链不一致",
        )
    try:
        target_index = sessions.index(target_session)
        before_index = sessions.index(before_session)
    except ValueError as error:
        raise ResearchDayPgError(
            "RESEARCH_DAY_D0_SESSION_INVALID",
            "D0前态或目标日不在完整官方日历链内",
        ) from error
    if target_index < 20 or before_index != target_index - 1:
        raise ResearchDayPgError(
            "RESEARCH_DAY_D0_SESSION_INVALID",
            "D0目标日必须紧邻前态且具备完整20个前态会话",
        )
    before_window_start = sessions[before_index - 20]
    target_window_start = sessions[target_index - 20]
    allowed_revisions = {revision_chain}
    single_year_revision = payload.get("revision") or payload.get("calendar_revision")
    if (
        isinstance(single_year_revision, str)
        and single_year_revision
        and before_window_start.year == target_session.year
    ):
        allowed_revisions.add(single_year_revision)
    compatible = [
        scope
        for scope in scopes
        if len(scope) >= 18
        and isinstance(scope[0], int)
        and scope[0] > 0
        and scope[1] == _D0_LAUNCH_PRODUCER_VERSION
        and scope[2] == _D0_LAUNCH_ALGORITHM_CONTRACT
        and scope[3] == _D0_SESSION_CONTRACT
        and scope[5] == expected_source_count
        and scope[7] == before_window_start
        and scope[8] == target_window_start
        and scope[9] == payload.get("calendar_id")
        and scope[10] in allowed_revisions
        and scope[14] == "NON_PIT_RETROSPECTIVE"
        and scope[15] == "FORWARD_ADJUSTED"
        and scope[16] == source_capture_id
        and scope[17] == before_session
    ]
    if len(compatible) == 1:
        return compatible[0]
    if not compatible:
        raise ResearchDayPgError(
            "RESEARCH_DAY_D0_SCOPE_NOT_COMPARABLE",
            "没有D0事实同时满足捕获、算法、官方日历链、相邻窗口和目标分母",
        )
    raise ResearchDayPgError(
        "RESEARCH_DAY_D0_SCOPE_AMBIGUOUS",
        "同一精确捕获、算法、官方日历链和窗口对应多个D0事实范围",
    )


_D0_COLUMNS = (
    "before_session",
    "target_session",
    "source_symbol",
    "market",
    "source_capture_id",
    "before_capture_id",
    "target_capture_id",
    "producer_version",
    "algorithm_contract",
    "session_contract",
    "before_window_start",
    "target_window_start",
    "before_source_count",
    "target_source_count",
    "union_source_count",
    "before_state",
    "before_reason",
    "after_state",
    "after_reason",
    "transition",
    "source_time_quality",
    "source_clock_role",
    "source_available_at",
    "calendar_id",
    "calendar_revision",
    "research_mode",
    "price_coordinate",
)
_D1_COLUMNS = (
    "before_session",
    "target_session",
    "source_symbol",
    "market",
    "board",
    "structure_type",
    "source_capture_id",
    "target_capture_id",
    "d1_history_session_count",
    "history_window_start",
    "history_window_end",
    "calendar_id",
    "calendar_revision",
    "producer_contract",
    "producer_version",
    "material_change_contract",
    "source_time_quality",
    "source_clock_role",
    "source_available_at",
    "research_mode",
    "price_coordinate",
    "history_row_count",
    "target_bar_status",
    "target_bar_reason",
    "target_price_quality",
    "target_price_reason",
    "generation_state",
    "generation_reason",
    "anchor_created_session",
    "anchor_available_from_session",
    "anchor_test_from_session",
    "coordinate_id",
    "relation",
    "lower_numerator",
    "lower_denominator",
    "upper_numerator",
    "upper_denominator",
    "source_ref",
    "historical_anchor_count",
    "material_change_anchor_count",
    "count_only_anchor_count",
    "unchanged_anchor_count",
    "unknown_anchor_count",
    "not_comparable_anchor_count",
    "not_evaluable_anchor_count",
    "not_applicable_anchor_count",
    "persisted_detail_count",
)
_ANCHOR_COLUMNS = (
    "d1_structure_id",
    "created_session",
    "previous_session",
    "coordinate_id",
    "relation",
    "lower_numerator",
    "lower_denominator",
    "upper_numerator",
    "upper_denominator",
    "birth_status",
    "birth_capture_id",
    "previous_capture_id",
    "official_sessions_adjacent",
    "anchor_birth_before_previous_session",
    "change_classification",
    "material_change_classification",
    "support_change_classification",
    "gap_fill_classification",
    "change_reasons",
    "material_change_reasons",
    "quality_reasons",
    "before_state",
    "before_quality",
    "before_acceptance",
    "before_freshness",
    "before_breach_streak",
    "before_acceptance_streak",
    "before_test_count",
    "before_separated_sessions",
    "before_retest_qualified",
    "after_state",
    "after_quality",
    "after_acceptance",
    "after_freshness",
    "after_breach_streak",
    "after_acceptance_streak",
    "after_test_count",
    "after_separated_sessions",
    "after_retest_qualified",
    "gap_before_state",
    "gap_before_quality",
    "gap_before_reason",
    "gap_after_state",
    "gap_after_quality",
    "gap_after_reason",
    "impulse_retention_1_numerator",
    "impulse_retention_1_denominator",
    "impulse_retention_1_quality",
    "impulse_retention_1_reason",
    "impulse_retention_3_numerator",
    "impulse_retention_3_denominator",
    "impulse_retention_3_quality",
    "impulse_retention_3_reason",
)
_D0_KEY = (
    "target_session",
    "source_symbol",
)
_D1_KEY = (
    "target_session",
    "source_symbol",
    "structure_type",
)
_ANCHOR_KEY = ("d1_structure_id", "created_session")
_TABLES = (
    ("source_d0_launch_day_facts", _D0_COLUMNS, _D0_KEY),
    ("source_d1_structure_day_facts", _D1_COLUMNS, _D1_KEY),
    ("source_d1_material_anchor_day_facts", _ANCHOR_COLUMNS, _ANCHOR_KEY),
)


class ResearchDayPgError(ValueError):
    """单日研究事实存储缺迁移、来源不一致或已存在内容冲突。"""

    preserve_transaction_error = True

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def _select_complete_seed_scopes(
    scopes: Sequence[Sequence[Any]],
    *,
    expected_source_count: int,
    history_session_count: int | None = None,
) -> tuple[list[Sequence[Any]], list[Sequence[Any]]]:
    """筛出请求窗口内的Seed范围及其完整子集。"""
    candidates = [
        scope
        for scope in scopes
        if history_session_count is None or scope[2] == history_session_count
    ]
    complete = [
        scope
        for scope in candidates
        if int(scope[7]) == expected_source_count
        and int(scope[8]) == expected_source_count
        and int(scope[9]) == expected_source_count
        and int(scope[10]) == expected_source_count
    ]
    return candidates, complete


def _available_at(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, TypeError, ValueError) as error:
        raise ResearchDayPgError(
            "SOURCE_AVAILABLE_AT_INVALID", "来源可用时间格式无效"
        ) from error
    if parsed.tzinfo is None:
        raise ResearchDayPgError(
            "SOURCE_AVAILABLE_AT_TIMEZONE_MISSING", "来源可用时间缺少时区"
        )
    return parsed


def _ratio_pair(value: Any) -> tuple[int | None, int | None]:
    if value is None:
        return None, None
    rational = Fraction(value.numerator, value.denominator)
    return rational.numerator, rational.denominator


def _d0_rows(facts: ResearchDayFacts) -> list[tuple[Any, ...]]:
    result = []
    for item in facts.d0_facts:
        result.append(
            (
                facts.before_session,
                facts.target_session,
                item.source_symbol,
                item.market,
                facts.source_capture_id,
                facts.before_capture_id,
                facts.target_capture_id,
                facts.d0_producer_version,
                facts.d0_algorithm_contract,
                facts.d0_session_contract,
                facts.d0_before_window_start,
                facts.d0_target_window_start,
                facts.d0_before_source_count,
                facts.d0_target_source_count,
                facts.d0_union_source_count,
                item.before_state,
                item.before_reason,
                item.after_state,
                item.after_reason,
                item.transition,
                facts.source_time_quality,
                facts.source_clock_role,
                _available_at(facts.source_available_at),
                facts.calendar_id,
                facts.calendar_revision,
                "NON_PIT_RETROSPECTIVE",
                "FORWARD_ADJUSTED",
            )
        )
    return result


def _d1_rows(facts: ResearchDayFacts) -> list[tuple[Any, ...]]:
    result = []
    for item in facts.d1_structure_facts:
        lower_num, lower_den = _ratio_pair(item.lower)
        upper_num, upper_den = _ratio_pair(item.upper)
        result.append(
            (
                facts.before_session,
                facts.target_session,
                item.source_symbol,
                item.market,
                item.board,
                item.structure_type,
                facts.source_capture_id,
                facts.target_capture_id,
                facts.d1_history_session_count,
                facts.d1_history_window_start,
                facts.d1_history_window_end,
                facts.calendar_id,
                facts.calendar_revision,
                facts.d1_producer_contract,
                facts.d1_producer_version,
                facts.d1_material_change_contract,
                facts.source_time_quality,
                facts.source_clock_role,
                _available_at(facts.source_available_at),
                "NON_PIT_RETROSPECTIVE",
                "FORWARD_ADJUSTED",
                item.history_row_count,
                item.target_bar_status,
                item.target_bar_reason,
                item.target_price_quality,
                item.target_price_reason,
                item.generation_state,
                item.generation_reason,
                item.anchor_created_session,
                item.anchor_available_from_session,
                item.anchor_test_from_session,
                item.coordinate_id,
                item.relation,
                lower_num,
                lower_den,
                upper_num,
                upper_den,
                item.source_ref,
                item.historical_anchor_count,
                item.material_change_anchor_count,
                item.count_only_anchor_count,
                item.unchanged_anchor_count,
                item.unknown_anchor_count,
                item.not_comparable_anchor_count,
                item.not_evaluable_anchor_count,
                item.not_applicable_anchor_count,
                item.persisted_detail_count,
            )
        )
    return result


def _retention_pair(
    num: Any, den: Any
) -> tuple[Decimal | int | None, Decimal | int | None]:
    if num is None and den is None:
        return None, None
    if den is None and hasattr(num, "numerator") and hasattr(num, "denominator"):
        return _ratio_pair(num)

    def _scalar(val: Any) -> Decimal | int | None:
        if (
            val is not None
            and hasattr(val, "numerator")
            and hasattr(val, "denominator")
            and not isinstance(val, (int, Decimal))
        ):
            return (
                int(val.numerator)
                if val.denominator == 1
                else Decimal(val.numerator) / Decimal(val.denominator)
            )
        return val

    return _scalar(num), _scalar(den)


def _anchor_rows(
    facts: ResearchDayFacts, structure_ids: Mapping[tuple[str, str], int]
) -> list[tuple[Any, ...]]:
    result = []
    for item in facts.d1_anchor_facts:
        lower_num, lower_den = _ratio_pair(item.lower)
        upper_num, upper_den = _ratio_pair(item.upper)
        result.append(
            (
                structure_ids[(item.source_symbol, item.structure_type)],
                item.created_session,
                item.previous_session,
                item.coordinate_id,
                item.relation,
                lower_num,
                lower_den,
                upper_num,
                upper_den,
                item.birth_status,
                item.birth_capture_id,
                item.previous_capture_id,
                item.official_sessions_adjacent,
                item.anchor_birth_before_previous_session,
                item.change_classification,
                item.material_change_classification,
                item.support_change_classification,
                item.gap_fill_classification,
                list(item.change_reasons),
                list(item.material_change_reasons),
                list(item.quality_reasons),
                item.before_state,
                item.before_quality,
                item.before_acceptance,
                item.before_freshness,
                item.before_breach_streak,
                item.before_acceptance_streak,
                item.before_test_count,
                item.before_separated_sessions,
                item.before_retest_qualified,
                item.after_state,
                item.after_quality,
                item.after_acceptance,
                item.after_freshness,
                item.after_breach_streak,
                item.after_acceptance_streak,
                item.after_test_count,
                item.after_separated_sessions,
                item.after_retest_qualified,
                item.gap_before_state,
                item.gap_before_quality,
                item.gap_before_reason,
                item.gap_after_state,
                item.gap_after_quality,
                item.gap_after_reason,
                *_retention_pair(
                    item.impulse_retention_1_numerator,
                    item.impulse_retention_1_denominator,
                ),
                item.impulse_retention_1_quality,
                item.impulse_retention_1_reason,
                *_retention_pair(
                    item.impulse_retention_3_numerator,
                    item.impulse_retention_3_denominator,
                ),
                item.impulse_retention_3_quality,
                item.impulse_retention_3_reason,
            )
        )
    return result


def _validate_facts(
    facts: ResearchDayFacts, *, include_d0: bool, include_d1: bool
) -> None:
    if not isinstance(facts, ResearchDayFacts):
        raise ResearchDayPgError("RESEARCH_DAY_FACTS_INVALID", "单日事实类型无效")
    if (
        type(include_d0) is not bool
        or type(include_d1) is not bool
        or not (include_d0 or include_d1)
        or facts.target_session <= facts.before_session
        or type(facts.source_capture_id) is not int
        or facts.source_capture_id <= 0
        or type(facts.before_capture_id) is not int
        or type(facts.target_capture_id) is not int
        or facts.before_capture_id <= 0
        or facts.target_capture_id <= 0
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_FACTS_INCOMPLETE", "单日来源身份或域选择无效"
        )
    if include_d0 and (
        facts.d0_before_source_count < 0
        or facts.d0_target_source_count < 1
        or facts.d0_union_source_count != len(facts.d0_facts)
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_FACTS_INCOMPLETE", "D0来源或窗口分母无效"
        )
    if include_d1 and (
        facts.d1_source_count < 1
        or facts.d1_history_session_count < 1
        or facts.d1_history_window_end != facts.target_session
        or facts.d1_history_window_start > facts.before_session
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_FACTS_INCOMPLETE", "D1来源或窗口分母无效"
        )
    d0_by_symbol = {item.source_symbol: item for item in facts.d0_facts}
    d1_by_key = {
        (item.source_symbol, item.structure_type): item
        for item in facts.d1_structure_facts
    }
    if (include_d0 and len(d0_by_symbol) != len(facts.d0_facts)) or (
        include_d1 and len(d1_by_key) != len(facts.d1_structure_facts)
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_FACTS_DUPLICATED_KEY", "D0或D1事实包含重复业务键"
        )
    before_symbols = set()
    target_symbols = set()
    for item in facts.d0_facts if include_d0 else ():
        if (
            _SYMBOL.fullmatch(item.source_symbol) is None
            or item.market not in {"SH", "SZ"}
            or item.source_symbol[:2] != item.market
            or item.before_state not in {None, "TRUE", "FALSE", "UNKNOWN"}
            or item.after_state not in {None, "TRUE", "FALSE", "UNKNOWN"}
            or (item.before_state is None and item.after_state is None)
            or not item.transition
        ):
            raise ResearchDayPgError(
                "RESEARCH_DAY_D0_FACT_INVALID", "D0三态、来源代码或转移原因无效"
            )
        if item.before_state is not None:
            before_symbols.add(item.source_symbol)
        if item.after_state is not None:
            target_symbols.add(item.source_symbol)
    if include_d0 and (
        len(before_symbols) != facts.d0_before_source_count
        or len(target_symbols) != facts.d0_target_source_count
        or len(facts.d0_facts) != facts.d0_union_source_count
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_D0_PARTITION_OPEN", "D0三态事实与前后总体分母未闭合"
        )
    expected_d1_types = (
        _expected_d1_structure_types(facts.d1_producer_version) if include_d1 else ()
    )
    expected_d1_type_set = frozenset(expected_d1_types)
    structures_by_symbol: dict[str, set[str]] = {}
    for item in facts.d1_structure_facts if include_d1 else ():
        key = (item.source_symbol, item.structure_type)
        structures_by_symbol.setdefault(item.source_symbol, set()).add(
            item.structure_type
        )
        status_total = sum(
            (
                item.material_change_anchor_count,
                item.count_only_anchor_count,
                item.unchanged_anchor_count,
                item.unknown_anchor_count,
                item.not_comparable_anchor_count,
                item.not_evaluable_anchor_count,
                item.not_applicable_anchor_count,
            )
        )
        if (
            _SYMBOL.fullmatch(item.source_symbol) is None
            or item.market not in {"SH", "SZ"}
            or item.source_symbol[:2] != item.market
            or item.board not in {"MAIN_BOARD", "GEM", "STAR_BOARD"}
            or item.structure_type not in expected_d1_type_set
            or item.generation_state not in {"GENERATED", "NOT_GENERATED", "UNKNOWN"}
            or item.history_row_count < 1
            or item.historical_anchor_count < 0
            or status_total != item.historical_anchor_count
            or item.persisted_detail_count < 0
        ):
            raise ResearchDayPgError(
                "RESEARCH_DAY_D1_FACT_INVALID", "D1结构、质量或分母字段无效"
            )
    if include_d1 and (
        len(facts.d1_structure_facts) != facts.d1_source_count * len(expected_d1_types)
        or any(
            set(kinds) != expected_d1_type_set
            for kinds in structures_by_symbol.values()
        )
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_D1_PARTITION_OPEN",
            f"D1逐股{len(expected_d1_types)}类结构事实未完整闭合",
        )
    detail_counts: dict[tuple[str, str], int] = {}
    anchor_keys = set()
    for item in facts.d1_anchor_facts if include_d1 else ():
        key = (
            item.source_symbol,
            item.structure_type,
            item.created_session,
        )
        anchor_keys.add(key)
        owner = (item.source_symbol, item.structure_type)
        detail_counts[owner] = detail_counts.get(owner, 0) + 1
        if (
            owner not in d1_by_key
            or item.created_session > facts.target_session
            or item.previous_session != facts.before_session
            or item.official_sessions_adjacent is not True
            or not item.material_change_classification
        ):
            raise ResearchDayPgError(
                "RESEARCH_DAY_D1_ANCHOR_INVALID", "D1材料或质量锚明细不完整"
            )
    if include_d1 and (
        len(anchor_keys) != len(facts.d1_anchor_facts)
        or any(
            detail_counts.get(key, 0) != item.persisted_detail_count
            for key, item in d1_by_key.items()
        )
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_D1_DETAIL_PARTITION_OPEN",
            "D1逐股结构分母与typed锚明细不一致",
        )
    if include_d0 and include_d1 and target_symbols != set(structures_by_symbol):
        raise ResearchDayPgError(
            "RESEARCH_DAY_SYMBOL_SET_MISMATCH", "D0目标分母与D1逐股分母不一致"
        )


def _normalize_value(value: Any) -> Any:
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else value
    if isinstance(value, list):
        return tuple(_normalize_value(item) for item in value)
    if isinstance(value, tuple):
        return tuple(_normalize_value(item) for item in value)
    return value


def _row_matches(expected: Sequence[Any], actual: Sequence[Any]) -> bool:
    return len(expected) == len(actual) and tuple(
        map(_normalize_value, expected)
    ) == tuple(map(_normalize_value, actual))


def _row_difference_columns(
    expected: Sequence[Any], actual: Sequence[Any], columns: Sequence[str]
) -> tuple[str, ...]:
    if len(expected) != len(actual) or len(expected) != len(columns):
        return ("ROW_WIDTH",)
    return tuple(
        name
        for name, expected_value, actual_value in zip(
            columns, expected, actual, strict=True
        )
        if _normalize_value(expected_value) != _normalize_value(actual_value)
    )


def _sort_rows(
    rows: Sequence[Sequence[Any]], columns: Sequence[str], key: Sequence[str]
) -> list[tuple[Any, ...]]:
    positions = tuple(columns.index(name) for name in key)
    return sorted(
        (tuple(row) for row in rows), key=lambda row: tuple(row[i] for i in positions)
    )


def _scope_predicate(
    table_name: str,
    facts: ResearchDayFacts,
    structure_ids: Sequence[int] = (),
) -> tuple[str, tuple[Any, ...]]:
    if table_name.endswith("source_d0_launch_day_facts"):
        return (
            "target_session=%s",
            (facts.target_session,),
        )
    if table_name.endswith("source_d1_structure_day_facts"):
        return (
            "target_session=%s",
            (facts.target_session,),
        )
    return "d1_structure_id = ANY(%s)", (list(structure_ids),)


def _verify_raw_source(
    cursor: Any,
    facts: ResearchDayFacts,
    *,
    include_d0: bool,
    include_d1: bool,
) -> None:
    target_symbols = (
        {item.source_symbol for item in facts.d0_facts if item.after_state is not None}
        if include_d0
        else {item.source_symbol for item in facts.d1_structure_facts}
    )
    before_symbols = (
        {item.source_symbol for item in facts.d0_facts if item.before_state is not None}
        if include_d0
        else set()
    )

    def raw_scope(session: date, symbols: set[str]):
        if not symbols:
            return None
        cursor.execute(
            """SELECT count(*),count(DISTINCT r.source_symbol),
                      count(*) FILTER (WHERE r.qfq_source_capture_id IS NOT NULL AND c.capture_id IS NOT NULL),
                      array_agg(DISTINCT r.qfq_source_capture_id ORDER BY r.qfq_source_capture_id)
               FROM source_raw_daily r
               LEFT JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
               WHERE r.session_date=%s AND r.board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                 AND r.source_symbol=ANY(%s::text[])""",
            (session, sorted(symbols)),
        )
        return cursor.fetchone()

    target = raw_scope(facts.target_session, target_symbols)
    before = raw_scope(facts.before_session, before_symbols) if include_d0 else None
    target_count = facts.d0_target_source_count if include_d0 else facts.d1_source_count
    target_caps = set(target[3] or ()) if target is not None else set()
    before_caps = set(before[3] or ()) if before is not None else set()
    if (
        target is None
        or (include_d0 and before is None)
        or target[0] != target_count
        or target[1] != target_count
        or target[2] != target_count
        or facts.target_capture_id not in target_caps
        or (
            include_d0
            and (
                before[0] != facts.d0_before_source_count
                or before[1] != facts.d0_before_source_count
                or before[2] != facts.d0_before_source_count
                or facts.before_capture_id not in before_caps
            )
        )
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_RAW_IDENTITY_MISMATCH",
            "D0/D1事实与固定PG中的前后态Raw总体、捕获或数据包编号不一致",
        )
    raw_symbols = set(target_symbols)
    d1_symbols = {item.source_symbol for item in facts.d1_structure_facts}
    d0_target_symbols = {
        item.source_symbol for item in facts.d0_facts if item.after_state is not None
    }
    if (include_d1 and raw_symbols != d1_symbols) or (
        include_d0 and raw_symbols != d0_target_symbols
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_RAW_SYMBOL_PARTITION_OPEN",
            "目标Raw、D0目标态和D1逐股集合不一致",
        )
    before_symbols = {
        item.source_symbol for item in facts.d0_facts if item.before_state is not None
    }
    fact_union_symbols = {item.source_symbol for item in facts.d0_facts}
    cursor.execute(
        """SELECT source_symbol FROM source_raw_daily
           WHERE session_date=%s AND board IN ('MAIN_BOARD','GEM','STAR_BOARD')
             AND source_symbol=ANY(%s::text[])
           ORDER BY source_symbol""",
        (facts.before_session, sorted(before_symbols)),
    )
    raw_before_symbols = {row[0] for row in cursor.fetchall()}
    if include_d0 and (
        before_symbols != raw_before_symbols
        or len(before_symbols) != facts.d0_before_source_count
        or fact_union_symbols != raw_before_symbols | raw_symbols
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_BEFORE_PARTITION_OPEN", "D0前态来源分母未闭合到事实行"
        )


def _ensure_tables(cursor: Any) -> None:
    cursor.execute(
        "SELECT to_regclass('source_d0_launch_day_facts') IS NOT NULL, "
        "to_regclass('source_d1_structure_day_facts') IS NOT NULL, "
        "to_regclass('source_d1_material_anchor_day_facts') IS NOT NULL"
    )
    if cursor.fetchone() != (True, True, True):
        raise ResearchDayPgError(
            "RESEARCH_DAY_MIGRATION_NOT_APPLIED",
            "R06前向迁移尚未应用，拒绝研究事实写入或已存读取",
        )


def _select_rows(
    cursor: Any,
    table: str,
    columns: Sequence[str],
    predicate: str,
    params: Sequence[Any],
) -> list[tuple[Any, ...]]:
    cursor.execute(
        f"SELECT {', '.join(columns)} FROM {table} WHERE {predicate} ORDER BY "
        + ", ".join(
            _D0_KEY
            if table.endswith("source_d0_launch_day_facts")
            else _D1_KEY
            if table.endswith("source_d1_structure_day_facts")
            else _ANCHOR_KEY
        ),
        tuple(params),
    )
    return cursor.fetchall()


def _insert_rows(
    cursor: Any,
    table: str,
    columns: Sequence[str],
    key: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> int:
    if not rows:
        return 0
    placeholders = ", ".join(["%s"] * len(columns))
    # 0087将多日事实唯一键统一为单一有效业务键。
    current_keys = {
        "source_d0_launch_day_facts": (
            "target_session",
            "source_symbol",
        ),
        "source_d1_structure_day_facts": (
            "target_session",
            "source_symbol",
            "structure_type",
        ),
        "source_d0_scenario_day_facts": (
            "target_session",
            "source_symbol",
            "scenario",
        ),
        "source_pool_seed_day_facts": (
            "target_session",
            "source_symbol",
        ),
    }
    conflict_cols = current_keys.get(table.rsplit(".", 1)[-1], key)
    conflict = ", ".join(conflict_cols)
    update_cols = [col for col in columns if col not in conflict_cols]
    conflict_action = (
        f"DO UPDATE SET {', '.join(f'{col}=EXCLUDED.{col}' for col in update_cols)}"
        if update_cols
        else "DO NOTHING"
    )
    inserted = 0
    # 参数数量有界；每一批仍属于同一个单日事务，完整读回后才提交。
    batch_size = min(500, max(1, 60000 // len(columns)))
    for offset in range(0, len(rows), batch_size):
        batch = rows[offset : offset + batch_size]
        values = ", ".join(f"({placeholders})" for _ in batch)
        cursor.execute(
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values} "
            f"ON CONFLICT ({conflict}) {conflict_action}",
            tuple(value for row in batch for value in row),
        )
        inserted += cursor.rowcount
    return inserted


def persist_source_research_day(
    config: Mapping[str, Any],
    facts: ResearchDayFacts,
    *,
    include_d0: bool = True,
    include_d1: bool = True,
    on_d0_changed_in_tx: Any = None,
) -> dict[str, Any]:
    """按明确D0/D1日期范围序列化重试单日typed事务；D0发生真实变化时在同事务内调用 on_d0_changed_in_tx(cursor)。"""
    if (
        type(include_d0) is not bool
        or type(include_d1) is not bool
        or not (include_d0 or include_d1)
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_DOMAIN_SELECTION_INVALID",
            "至少选择D0或D1一个正式生产域。",
        )
    for attempt in range(5):
        try:
            return _persist_source_research_day_once(
                config,
                facts,
                include_d0=include_d0,
                include_d1=include_d1,
                on_d0_changed_in_tx=on_d0_changed_in_tx,
            )
        except source_raw.RawSourcePgError as error:
            if getattr(error.__cause__, "sqlstate", None) != "40001" or attempt == 4:
                raise
            time.sleep(random.uniform(0.1, 0.3) * (2**attempt))
    raise AssertionError("不可达的研究事实事务重试状态")


def _persist_source_research_day_once(
    config: Mapping[str, Any],
    facts: ResearchDayFacts,
    *,
    include_d0: bool,
    include_d1: bool,
    on_d0_changed_in_tx: Any = None,
) -> dict[str, Any]:
    """串行化事务写所选D0/D1 typed表；同键异内容拒绝并回滚。"""
    _validate_facts(facts, include_d0=include_d0, include_d1=include_d1)
    d0_rows = _sort_rows(_d0_rows(facts), _D0_COLUMNS, _D0_KEY) if include_d0 else ()
    d1_rows = _sort_rows(_d1_rows(facts), _D1_COLUMNS, _D1_KEY) if include_d1 else ()
    inserted = {}
    expected_rows: dict[str, int] = {}
    existing_scopes: list[bool] = []
    existing_present: list[bool] = []
    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _connection,
        cursor,
        _connection_identity,
    ):
        _ensure_tables(cursor)
        _verify_raw_source(cursor, facts, include_d0=include_d0, include_d1=include_d1)
        if include_d0:
            predicate, params = _scope_predicate("source_d0_launch_day_facts", facts)
            existing_d0 = _select_rows(
                cursor, "source_d0_launch_day_facts", _D0_COLUMNS, predicate, params
            )
            d0_matches = len(existing_d0) == len(d0_rows) and all(
                _row_matches(expected, actual)
                for expected, actual in zip(d0_rows, existing_d0, strict=True)
            )
            existing_present.append(bool(existing_d0))
            existing_scopes.append(d0_matches)
            expected_rows["source_d0_launch_day_facts"] = len(d0_rows)
            if not d0_matches:
                if existing_d0:
                    d0_sym_idx = _D0_COLUMNS.index("source_symbol")
                    expected_d0_syms = {row[d0_sym_idx] for row in d0_rows}
                    stale_d0_syms = sorted(
                        {
                            row[d0_sym_idx]
                            for row in existing_d0
                            if row[d0_sym_idx] not in expected_d0_syms
                        }
                    )
                    if stale_d0_syms:
                        cursor.execute(
                            f"DELETE FROM source_d0_launch_day_facts WHERE {predicate} "
                            "AND source_symbol = ANY(%s::text[])",
                            params + (stale_d0_syms,),
                        )
                inserted["source_d0_launch_day_facts"] = _insert_rows(
                    cursor,
                    "source_d0_launch_day_facts",
                    _D0_COLUMNS,
                    _D0_KEY,
                    d0_rows,
                )
            actual_d0 = _select_rows(
                cursor, "source_d0_launch_day_facts", _D0_COLUMNS, predicate, params
            )
            d0_mismatch_details = [
                {
                    "source_symbol": expected[_D0_COLUMNS.index("source_symbol")],
                    "columns": list(
                        _row_difference_columns(expected, persisted, _D0_COLUMNS)
                    ),
                }
                for expected, persisted in zip(d0_rows, actual_d0, strict=False)
                if not _row_matches(expected, persisted)
            ][:3]
            if len(actual_d0) != len(d0_rows) or d0_mismatch_details:
                cursor.execute(
                    """SELECT count(*)::bigint,
                              count(DISTINCT before_capture_id)::bigint,
                              count(DISTINCT target_capture_id)::bigint
                       FROM source_d0_launch_day_facts
                       WHERE target_session=%s AND source_capture_id=%s""",
                    (facts.target_session, facts.source_capture_id),
                )
                broad_count, before_capture_count, target_capture_count = (
                    cursor.fetchone()
                )
                expected_sample = (
                    {
                        name: d0_rows[0][_D0_COLUMNS.index(name)]
                        for name in (
                            "target_session",
                            "source_capture_id",
                            "before_capture_id",
                            "target_capture_id",
                            "producer_version",
                            "algorithm_contract",
                            "session_contract",
                            "calendar_revision",
                        )
                    }
                    if d0_rows
                    else None
                )
                raise ResearchDayPgError(
                    "RESEARCH_DAY_TYPED_READBACK_MISMATCH",
                    "D0 typed事实事务内读回不一致，拒绝提交："
                    f"预期行数={len(d0_rows)}，实际行数={len(actual_d0)}，"
                    f"capture范围行数={int(broad_count)}，"
                    f"before_capture种类数={int(before_capture_count)}，"
                    f"target_capture种类数={int(target_capture_count)}，"
                    f"首行键={expected_sample}，差异样例={d0_mismatch_details}",
                )
            from stock_a.storage.postgres.research_enrollment import (
                insert_d0_enrollments,
            )

            enrollment = insert_d0_enrollments(
                cursor,
                target=facts.target_session,
                source_capture_id=facts.source_capture_id,
                target_capture_id=facts.target_capture_id,
                before=facts.before_session,
                before_capture_id=facts.before_capture_id,
                producer_version=facts.d0_producer_version,
                algorithm_contract=facts.d0_algorithm_contract,
                session_contract=facts.d0_session_contract,
                calendar_revision=facts.calendar_revision,
            )
            if callable(on_d0_changed_in_tx) and (
                not d0_matches or int(enrollment.get("inserted", 0) or 0) > 0
            ):
                on_d0_changed_in_tx(cursor)
        else:
            enrollment = {"inserted": 0, "status": "SKIPPED_BY_USER"}

        if include_d1:
            d1_predicate, d1_params = _scope_predicate(
                "source_d1_structure_day_facts", facts
            )
            existing_d1 = _select_rows(
                cursor,
                "source_d1_structure_day_facts",
                _D1_COLUMNS,
                d1_predicate,
                d1_params,
            )
            d1_matches = len(existing_d1) == len(d1_rows) and all(
                _row_matches(expected, actual)
                for expected, actual in zip(d1_rows, existing_d1, strict=True)
            )
            existing_present.append(bool(existing_d1))
            existing_scopes.append(d1_matches)
            expected_rows["source_d1_structure_day_facts"] = len(d1_rows)
            if not d1_matches:
                if existing_d1:
                    expected_d1_keys_pre = {
                        (item.source_symbol, item.structure_type)
                        for item in facts.d1_structure_facts
                    }
                    cursor.execute(
                        "SELECT id, source_symbol, structure_type "
                        f"FROM source_d1_structure_day_facts WHERE {d1_predicate}",
                        d1_params,
                    )
                    stale_d1_ids = [
                        row_id
                        for row_id, sym, stype in cursor.fetchall()
                        if (sym, stype) not in expected_d1_keys_pre
                    ]
                    if stale_d1_ids:
                        cursor.execute(
                            "DELETE FROM source_d1_material_anchor_day_facts "
                            "WHERE d1_structure_id = ANY(%s::bigint[])",
                            (stale_d1_ids,),
                        )
                        cursor.execute(
                            "DELETE FROM source_d1_structure_day_facts "
                            "WHERE id = ANY(%s::bigint[])",
                            (stale_d1_ids,),
                        )
                inserted["source_d1_structure_day_facts"] = _insert_rows(
                    cursor,
                    "source_d1_structure_day_facts",
                    _D1_COLUMNS,
                    _D1_KEY,
                    d1_rows,
                )
            cursor.execute(
                "SELECT id, source_symbol, structure_type "
                f"FROM source_d1_structure_day_facts WHERE {d1_predicate} "
                "ORDER BY source_symbol, structure_type",
                d1_params,
            )
            structure_ids = {
                (source_symbol, structure_type): structure_id
                for structure_id, source_symbol, structure_type in cursor.fetchall()
            }
            expected_d1_keys = {
                (item.source_symbol, item.structure_type)
                for item in facts.d1_structure_facts
            }
            if set(structure_ids) != expected_d1_keys:
                raise ResearchDayPgError(
                    "RESEARCH_DAY_D1_PARENT_MISSING",
                    "D1材料锚无法绑定唯一的数字结构事实主键",
                )
            anchor_rows = _sort_rows(
                _anchor_rows(facts, structure_ids), _ANCHOR_COLUMNS, _ANCHOR_KEY
            )
            anchor_table, _anchor_columns, _anchor_key = _TABLES[2]
            anchor_predicate, anchor_params = _scope_predicate(
                anchor_table, facts, tuple(structure_ids.values())
            )
            existing_anchor = _select_rows(
                cursor,
                anchor_table,
                _ANCHOR_COLUMNS,
                anchor_predicate,
                anchor_params,
            )
            anchor_matches = len(existing_anchor) == len(anchor_rows) and all(
                _row_matches(expected, actual)
                for expected, actual in zip(anchor_rows, existing_anchor, strict=True)
            )
            existing_scopes.append(anchor_matches)
            expected_rows["source_d1_material_anchor_day_facts"] = len(anchor_rows)
            if not anchor_matches:
                # 修订重算或捕获更新时，在同一串行化事务内先清理该日旧锚点再写入新锚点，
                # 防止消失的旧锚点残留为脏行，随后由事务内全量读回严格核验。
                if existing_anchor:
                    cursor.execute(
                        f"DELETE FROM {anchor_table} WHERE {anchor_predicate}",
                        anchor_params,
                    )
                if anchor_rows:
                    inserted["source_d1_material_anchor_day_facts"] = _insert_rows(
                        cursor,
                        anchor_table,
                        _ANCHOR_COLUMNS,
                        _ANCHOR_KEY,
                        anchor_rows,
                    )
                else:
                    inserted["source_d1_material_anchor_day_facts"] = 0
            actual_d1 = _select_rows(
                cursor,
                "source_d1_structure_day_facts",
                _D1_COLUMNS,
                d1_predicate,
                d1_params,
            )
            actual_anchor = _select_rows(
                cursor,
                anchor_table,
                _ANCHOR_COLUMNS,
                anchor_predicate,
                anchor_params,
            )
            for expected, actual in (
                (d1_rows, actual_d1),
                (anchor_rows, actual_anchor),
            ):
                if len(actual) != len(expected) or any(
                    not _row_matches(wanted, persisted)
                    for wanted, persisted in zip(expected, actual, strict=True)
                ):
                    raise ResearchDayPgError(
                        "RESEARCH_DAY_TYPED_READBACK_MISMATCH",
                        "D1 typed事实事务内读回不一致，拒绝提交",
                    )
            if not d1_matches and source_raw.has_applied_migration(config, 126):
                from .limit_research import refresh_limit_structure_changes

                symbol_index = _D1_COLUMNS.index("source_symbol")
                type_index = _D1_COLUMNS.index("structure_type")
                state_index = _D1_COLUMNS.index("generation_state")
                created_index = _D1_COLUMNS.index("anchor_created_session")
                platform_sets = [
                    {
                        row[symbol_index]
                        for row in rows
                        if row[type_index] == "BREAKOUT_PLATFORM"
                        and row[state_index] == "GENERATED"
                        and row[created_index] == facts.target_session
                    }
                    for rows in (existing_d1, actual_d1)
                ]
                changed_platforms = platform_sets[0] ^ platform_sets[1]
                if changed_platforms:
                    refresh_limit_structure_changes(
                        cursor,
                        session=facts.target_session,
                        symbols=sorted(changed_platforms),
                    )

        if (
            len(existing_present) > 1
            and any(existing_present)
            and not all(existing_present)
        ):
            raise ResearchDayPgError(
                "RESEARCH_DAY_CROSS_TABLE_PARTIAL_SCOPE",
                "所选D0或D1事实表的既存范围不完整，拒绝跨表补写",
            )
        from stock_a.storage.postgres import completeness_ledger

        if include_d0:
            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="D0",
                target_session=facts.target_session,
                row_count=expected_rows.get("source_d0_launch_day_facts", 0),
                expected_row_count=expected_rows.get("source_d0_launch_day_facts", 0),
                calendar_revision=facts.calendar_revision,
            )
            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="SEED",
                target_session=facts.target_session,
                row_count=expected_rows.get("source_pool_seed_day_facts", 0),
                expected_row_count=expected_rows.get("source_pool_seed_day_facts", 0),
                calendar_revision=facts.calendar_revision,
            )
        if include_d1:
            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="D1",
                target_session=facts.target_session,
                row_count=expected_rows.get("source_d1_structure_day_facts", 0),
                expected_row_count=expected_rows.get(
                    "source_d1_structure_day_facts", 0
                ),
                calendar_revision=facts.calendar_revision,
                d1_history_session_count=getattr(
                    facts, "d1_history_session_count", None
                ),
            )
    return {
        "status": "IDEMPOTENT_ALREADY_PRESENT"
        if existing_scopes and all(existing_scopes) and enrollment["inserted"] == 0
        else "WRITTEN_AND_TYPED_READBACK_VERIFIED",
        "persisted_domains": {
            "D0": include_d0,
            "D1": include_d1,
        },
        "calendar_revision": facts.calendar_revision,
        "producer_versions": {
            **(
                {"source_d0_launch_day_facts": facts.d0_producer_version}
                if include_d0
                else {}
            ),
            **(
                {
                    "source_d1_structure_day_facts": facts.d1_producer_version,
                    "source_d1_material_anchor_day_facts": facts.d1_producer_version,
                }
                if include_d1
                else {}
            ),
            **(
                {"source_research_enrollments": facts.d0_producer_version}
                if include_d0
                else {}
            ),
        },
        "rows_expected": expected_rows,
        "rows_inserted": inserted,
        "research_enrollments": enrollment,
        "same_input_retry": "ZERO_INSERTS_TYPED_EQUALITY_VERIFIED"
        if all(existing_scopes) and enrollment["inserted"] == 0
        else None,
        "transaction": "SERIALIZABLE_ATOMIC_SELECTED_DOMAIN_TABLES",
        "database_write_attempted": any(inserted.values())
        or enrollment["inserted"] > 0,
        "ddl_executed": False,
        "dml_executed": any(inserted.values()) or enrollment["inserted"] > 0,
    }


def _json_value(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, tuple):
        return [_json_value(item) for item in value]
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    return value


def _as_dict(columns: Sequence[str], row: Sequence[Any]) -> dict[str, Any]:
    return {
        column: _json_value(value) for column, value in zip(columns, row, strict=True)
    }


def _read_selected_board_observation(
    cursor: Any,
    *,
    target_session: date,
    source_capture_id: int,
    target_capture_id: int,
    history_session_count: int | None,
    d1_history_session_count: int,
    d1_predicate: str,
    d1_params: tuple[Any, ...],
    d0_predicate: str,
    d0_params: tuple[Any, ...],
    snapshot_specs: Sequence[tuple[int, str]],
    board_kind: str,
    board_native_id: str,
    offset: int,
    limit: int,
    expected_d1_structure_count: int = len(_STRUCTURE_TYPES_5),
) -> dict[str, Any]:
    """同一只读快照读取一个当前板块的成员、重叠及已保存研究事实。"""
    selected_snapshot = next(
        (snapshot_id for snapshot_id, kind in snapshot_specs if kind == board_kind),
        None,
    )
    if selected_snapshot is None:
        return {"status": "NOT_COMPUTED", "reason": "所选板块成员快照不可用"}
    cursor.execute(
        "SELECT m.source_symbol, m.membership_quality "
        "FROM tdx_sector_catalog c JOIN tdx_sector_members m "
        "ON m.catalog_id=c.id AND m.board_kind=c.board_kind "
        "AND m.board_native_id=c.board_native_id "
        "WHERE c.snapshot_id=%s AND c.board_kind=%s AND c.board_native_id=%s "
        "ORDER BY m.source_symbol",
        (selected_snapshot, board_kind, board_native_id),
    )
    member_rows = cursor.fetchall()
    symbols = [row[0] for row in member_rows]
    if not symbols:
        return {
            "status": "AVAILABLE",
            "board_kind": board_kind,
            "board_native_id": board_native_id,
            "membership_scope": "NON_PIT_CURRENT_SNAPSHOT",
            "snapshot_member_count": 0,
            "source_pool": {"inside": 0, "outside": 0},
            "d0": {
                "true": 0,
                "false": 0,
                "unknown": 0,
                "missing": 0,
                "transitions": {},
            },
            "seed": {
                "scope_status": "NOT_COMPUTED",
                "true": 0,
                "false": 0,
                "unknown": 0,
                "missing": 0,
            },
            "d1": {
                "scope_status": "AVAILABLE",
                "material_change_members": 0,
                "material_anchor_count": 0,
                "target_price_observed": 0,
                "target_price_unknown": 0,
            },
            "cross_kind_overlap": {"member_count": 0, "top_boards": []},
            "pagination": {
                "offset": 0,
                "limit": limit,
                "total_count": 0,
                "next_offset": None,
            },
            "members": [],
        }

    cursor.execute(
        "SELECT source_symbol FROM source_raw_daily "
        "WHERE session_date=%s AND source_capture_id=%s",
        (target_session, source_capture_id),
    )
    target_source_symbols = {row[0] for row in cursor.fetchall()}

    cursor.execute(
        "SELECT source_symbol, before_state, after_state, transition "
        f"FROM source_d0_launch_day_facts WHERE {d0_predicate} "
        "AND source_symbol=ANY(%s) ORDER BY source_symbol",
        d0_params + (symbols,),
    )
    d0_by_symbol = {
        row[0]: {"before_state": row[1], "after_state": row[2], "transition": row[3]}
        for row in cursor.fetchall()
    }

    # Seed画像窗与D1结构窗各自有独立业务键，不能强制使用同一会话数。
    seed_scope_predicate = (
        "s.target_session=%s AND s.source_capture_id=%s AND s.producer_version=%s"
    )
    seed_scope_parameters: list[Any] = [
        target_session,
        source_capture_id,
        _SEED_PRODUCER_VERSION,
    ]
    if history_session_count is not None:
        seed_scope_predicate += " AND s.history_session_count=%s"
        seed_scope_parameters.append(history_session_count)
    cursor.execute(
        "SELECT s.producer_contract, s.producer_version, "
        "s.history_session_count, s.calendar_id, s.calendar_revision, "
        "s.research_mode, s.price_coordinate, count(*)::bigint, "
        "count(DISTINCT s.source_symbol)::bigint, "
        "count(*) FILTER (WHERE EXISTS (SELECT 1 FROM source_raw_daily r "
        "WHERE r.session_date=s.target_session "
        "AND r.source_capture_id=s.source_capture_id "
        "AND r.source_symbol=s.source_symbol))::bigint, "
        "count(*) FILTER (WHERE EXISTS (SELECT 1 FROM source_symbol_price_profiles p "
        "WHERE p.target_session=s.target_session "
        "AND p.source_capture_id=s.source_capture_id "
        "AND p.source_symbol=s.source_symbol "
        "AND p.history_window_start=s.history_window_start "
        "AND p.history_window_end=s.history_window_end "
        "AND p.history_requested_session_count=s.history_session_count "
        "AND p.history_calendar_id=s.calendar_id "
        "AND (p.history_calendar_revision=s.calendar_revision OR "
        "strpos('+' || p.history_calendar_revision || '+', '+' || "
        "to_char(s.target_session, 'YYYY') || ':' || s.calendar_revision || '+') > 0) "
        "AND p.price_coordinate=s.price_coordinate))::bigint "
        "FROM source_pool_seed_day_facts s "
        f"WHERE {seed_scope_predicate} "
        "GROUP BY s.producer_contract, s.producer_version, "
        "s.history_session_count, s.calendar_id, s.calendar_revision, "
        "s.research_mode, s.price_coordinate "
        "ORDER BY s.producer_contract, s.producer_version, "
        "s.history_session_count",
        tuple(seed_scope_parameters),
    )
    seed_scopes = cursor.fetchall()
    candidate_seed_scopes, complete_seed_scopes = _select_complete_seed_scopes(
        seed_scopes,
        expected_source_count=len(target_source_symbols),
        history_session_count=history_session_count,
    )
    seed_scope = None
    seed_scope_status = "NOT_COMPUTED"
    if len(complete_seed_scopes) == 1:
        candidate = complete_seed_scopes[0]
        if (
            candidate[5] == "NON_PIT_RETROSPECTIVE"
            and candidate[6] == "FORWARD_ADJUSTED"
        ):
            seed_scope = candidate
            seed_scope_status = "AVAILABLE"
        else:
            seed_scope_status = "UNKNOWN"
    elif len(complete_seed_scopes) > 1 or len(candidate_seed_scopes) > 1:
        seed_scope_status = "AMBIGUOUS"
    elif candidate_seed_scopes:
        seed_scope_status = "INCOMPLETE"

    seed_by_symbol: dict[str, tuple[Any, ...]] = {}
    if seed_scope is not None:
        cursor.execute(
            "SELECT source_symbol, s1_state, s1_reasons, s2_state, s2_reasons, "
            "source_seed_state, source_seed_reasons, safety_state, safety_reasons, "
            "target_close_quality, rps5_numerator, rps5_denominator, rps5_quality, "
            "rps20_numerator, rps20_denominator, rps20_quality "
            "FROM source_pool_seed_day_facts "
            "WHERE target_session=%s AND source_capture_id=%s "
            "AND producer_contract=%s AND producer_version=%s "
            "AND history_session_count=%s AND calendar_id=%s AND calendar_revision=%s "
            "AND research_mode=%s AND price_coordinate=%s AND source_symbol=ANY(%s) "
            "ORDER BY source_symbol",
            (
                target_session,
                source_capture_id,
                *seed_scope[0:7],
                symbols,
            ),
        )
        seed_by_symbol = {row[0]: row for row in cursor.fetchall()}

    cursor.execute(
        "SELECT source_symbol, count(*)::bigint, "
        "count(*) FILTER (WHERE material_change_anchor_count>0)::bigint, "
        "coalesce(sum(material_change_anchor_count),0)::bigint, "
        "count(*) FILTER (WHERE target_price_quality='OBSERVED')::bigint, "
        "count(*) FILTER (WHERE target_price_quality='UNKNOWN')::bigint, "
        "array_agg(DISTINCT target_price_quality ORDER BY target_price_quality) "
        f"FROM source_d1_structure_day_facts WHERE {d1_predicate} "
        "AND source_symbol=ANY(%s) GROUP BY source_symbol ORDER BY source_symbol",
        d1_params + (symbols,),
    )
    d1_by_symbol = {row[0]: row[1:] for row in cursor.fetchall()}

    opposite_kind = "CONCEPT" if board_kind == "INDUSTRY" else "INDUSTRY"
    opposite_snapshot = next(
        (snapshot_id for snapshot_id, kind in snapshot_specs if kind == opposite_kind),
        None,
    )
    overlap_count = 0
    overlap_boards: list[dict[str, Any]] = []
    if opposite_snapshot is not None:
        cursor.execute(
            "SELECT count(DISTINCT m.source_symbol) FROM tdx_sector_catalog c "
            "JOIN tdx_sector_members m ON m.catalog_id=c.id "
            "AND m.board_kind=c.board_kind AND m.board_native_id=c.board_native_id "
            "WHERE c.snapshot_id=%s AND c.board_kind=%s AND m.source_symbol=ANY(%s)",
            (opposite_snapshot, opposite_kind, symbols),
        )
        overlap_count = int(cursor.fetchone()[0] or 0)
        cursor.execute(
            "SELECT c.board_native_id, c.board_name, count(DISTINCT m.source_symbol)::bigint "
            "FROM tdx_sector_catalog c JOIN tdx_sector_members m "
            "ON m.catalog_id=c.id AND m.board_kind=c.board_kind "
            "AND m.board_native_id=c.board_native_id "
            "WHERE c.snapshot_id=%s AND c.board_kind=%s AND m.source_symbol=ANY(%s) "
            "GROUP BY c.board_native_id,c.board_name "
            "ORDER BY count(DISTINCT m.source_symbol) DESC,c.board_name,c.board_native_id LIMIT 5",
            (opposite_snapshot, opposite_kind, symbols),
        )
        overlap_boards = [
            {
                "board_native_id": row[0],
                "board_name": row[1],
                "overlap_member_count": int(row[2]),
            }
            for row in cursor.fetchall()
        ]

    members: list[dict[str, Any]] = []
    state_counts = {"TRUE": 0, "FALSE": 0, "UNKNOWN": 0, "NOT_COMPUTED": 0}
    transition_counts: dict[str, int] = {}
    seed_counts = {"TRUE": 0, "FALSE": 0, "UNKNOWN": 0, "NOT_COMPUTED": 0}
    d1_anchor_members = 0
    d1_anchor_count = 0
    d1_price_observed_members = 0
    d1_price_unknown_members = 0
    d1_price_observed_structure_rows = 0
    d1_price_unknown_structure_rows = 0
    d1_price_quality_counts: dict[str, int] = {}
    rps5_values: dict[str, Fraction] = {}
    rps20_values: dict[str, Fraction] = {}
    for symbol, membership_quality in member_rows:
        d1 = d1_by_symbol.get(symbol)
        in_target_source_pool = symbol in target_source_symbols
        d0 = d0_by_symbol.get(symbol)
        after_state = d0.get("after_state") if d0 else None
        d0_state = (
            after_state
            if after_state in {"TRUE", "FALSE", "UNKNOWN"}
            else "NOT_COMPUTED"
        )
        if in_target_source_pool:
            state_counts[d0_state] += 1
        transition = d0.get("transition") if d0 else None
        if in_target_source_pool and isinstance(transition, str):
            transition_counts[transition] = transition_counts.get(transition, 0) + 1
        seed = seed_by_symbol.get(symbol)
        if not in_target_source_pool:
            seed_metric: dict[str, Any] = {"status": "NOT_APPLICABLE"}
        else:
            seed_state = (
                seed[5]
                if seed and seed[5] in {"TRUE", "FALSE", "UNKNOWN"}
                else "NOT_COMPUTED"
                if seed_scope_status == "NOT_COMPUTED"
                else "UNKNOWN"
            )
            seed_counts[seed_state] += 1
            seed_metric = {
                "status": "NOT_COMPUTED"
                if seed_scope_status == "NOT_COMPUTED"
                else "UNKNOWN"
            }
        if seed and in_target_source_pool:
            seed_metric = {
                "status": "AVAILABLE"
                if seed_scope_status == "AVAILABLE"
                else "PARTIAL",
                "s1": seed[1] or "UNKNOWN",
                "s2": seed[3] or "UNKNOWN",
                "source_seed": seed[5] or "UNKNOWN",
                "safety": seed[7] or "UNKNOWN",
                "target_close_quality": seed[9] or "UNKNOWN",
                "rps5": None,
                "rps5_quality": seed[12] or "UNKNOWN",
                "rps5_board_rank": None,
                "rps5_board_rank_denominator": 0,
                "rps5_board_tie_count": 0,
                "rps5_value_scope": "FULL_SOURCE_POOL_RPS",
                "rps5_rank_scope": "CURRENT_BOARD_OBSERVED_MEMBERS",
                "rps20": None,
                "rps20_quality": seed[15] or "UNKNOWN",
                "rps20_board_rank": None,
                "rps20_board_rank_denominator": 0,
                "rps20_board_tie_count": 0,
                "rps20_value_scope": "FULL_SOURCE_POOL_RPS",
                "rps20_rank_scope": "CURRENT_BOARD_OBSERVED_MEMBERS",
            }
            for name, numerator, denominator, quality, destination in (
                ("rps5", seed[10], seed[11], seed[12], rps5_values),
                ("rps20", seed[13], seed[14], seed[15], rps20_values),
            ):
                if (
                    numerator is not None
                    and denominator is not None
                    and int(denominator) > 0
                ):
                    ratio = Fraction(int(numerator), int(denominator))
                    seed_metric[name] = f"{ratio.numerator}/{ratio.denominator}"
                    if in_target_source_pool and quality == "OBSERVED":
                        destination[symbol] = ratio
        if d1:
            anchors_for_member = int(d1[2] or 0)
            d1_anchor_count += anchors_for_member
            d1_anchor_members += int(int(d1[1] or 0) > 0)
            d1_price_observed_structure_rows += int(d1[3] or 0)
            d1_price_unknown_structure_rows += int(d1[4] or 0)
            quality_set = set(d1[5] or ())
            d1_price_observed_members += int("OBSERVED" in quality_set)
            d1_price_unknown_members += int("UNKNOWN" in quality_set)
            price_quality = (
                "OBSERVED"
                if quality_set == {"OBSERVED"}
                else "UNKNOWN"
                if "UNKNOWN" in quality_set
                else next(iter(quality_set))
                if len(quality_set) == 1
                else "PARTIAL"
            )
            d1_price_quality_counts[price_quality] = (
                d1_price_quality_counts.get(price_quality, 0) + 1
            )
            d1_view = {
                "status": "AVAILABLE"
                if int(d1[0]) == expected_d1_structure_count
                else "PARTIAL",
                "structure_rows": int(d1[0]),
                "expected_structure_rows": expected_d1_structure_count,
                "target_price_quality": price_quality,
                "material_change_members": int(int(d1[1] or 0) > 0),
                "material_anchor_count": anchors_for_member,
            }
        else:
            d1_view = {
                "status": "NOT_COMPUTED",
                "structure_rows": 0,
                "expected_structure_rows": expected_d1_structure_count,
                "target_price_quality": "UNKNOWN",
                "material_change_members": 0,
                "material_anchor_count": 0,
            }
        members.append(
            {
                "source_symbol": symbol,
                "membership_quality": membership_quality,
                "source_pool_status": "IN_TARGET_SOURCE_POOL"
                if in_target_source_pool
                else "OUTSIDE_TARGET_SOURCE_POOL",
                "d0": {
                    "before_state": d0.get("before_state") if d0 else None,
                    "after_state": d0_state,
                    "transition": transition or "NOT_COMPUTED",
                },
                "seed": seed_metric,
                "d1": d1_view,
            }
        )
    for metric_name, values in (("rps5", rps5_values), ("rps20", rps20_values)):
        ordered_values = sorted(set(values.values()), reverse=True)
        ranks = {value: index + 1 for index, value in enumerate(ordered_values)}
        tie_counts = Counter(values.values())
        for member in members:
            seed_metric = member["seed"]
            if member["source_symbol"] in values:
                value = values[member["source_symbol"]]
                seed_metric[f"{metric_name}_board_rank"] = ranks[value]
                seed_metric[f"{metric_name}_board_rank_denominator"] = len(values)
                seed_metric[f"{metric_name}_board_tie_count"] = tie_counts[value]

    state_order = {"TRUE": 0, "FALSE": 1, "UNKNOWN": 2, "NOT_COMPUTED": 3}
    members.sort(
        key=lambda member: (
            member["source_pool_status"] != "IN_TARGET_SOURCE_POOL",
            state_order.get(member["d0"]["after_state"], 3),
            member["source_symbol"],
        )
    )
    page = members[offset : offset + limit]
    return {
        "status": "AVAILABLE",
        "board_kind": board_kind,
        "board_native_id": board_native_id,
        "membership_scope": "NON_PIT_CURRENT_SNAPSHOT",
        "snapshot_member_count": len(member_rows),
        "source_pool": {
            "inside": sum(
                member["source_pool_status"] == "IN_TARGET_SOURCE_POOL"
                for member in members
            ),
            "outside": sum(
                member["source_pool_status"] == "OUTSIDE_TARGET_SOURCE_POOL"
                for member in members
            ),
        },
        "d0": {
            "true": state_counts["TRUE"],
            "false": state_counts["FALSE"],
            "unknown": state_counts["UNKNOWN"],
            "missing": state_counts["NOT_COMPUTED"],
            "target_source_pool_denominator": sum(
                member["source_pool_status"] == "IN_TARGET_SOURCE_POOL"
                for member in members
            ),
            "outside_target_source_pool": sum(
                member["source_pool_status"] == "OUTSIDE_TARGET_SOURCE_POOL"
                for member in members
            ),
            "transitions": transition_counts,
        },
        "seed": {
            "scope_status": seed_scope_status,
            "history_session_count": int(seed_scope[2])
            if seed_scope is not None
            else None,
            "target_source_pool_denominator": sum(
                member["source_pool_status"] == "IN_TARGET_SOURCE_POOL"
                for member in members
            ),
            "true": seed_counts["TRUE"],
            "false": seed_counts["FALSE"],
            "unknown": seed_counts["UNKNOWN"],
            "missing": seed_counts["NOT_COMPUTED"],
        },
        "d1": {
            "scope_status": "AVAILABLE"
            if len(d1_by_symbol)
            == sum(
                1
                for member in members
                if member["source_pool_status"] == "IN_TARGET_SOURCE_POOL"
            )
            and all(
                int(item[0]) == expected_d1_structure_count
                for item in d1_by_symbol.values()
            )
            else "PARTIAL",
            "material_change_members": d1_anchor_members,
            "material_anchor_count": d1_anchor_count,
            "target_price_observed": d1_price_observed_members,
            "target_price_unknown": d1_price_unknown_members,
            "target_price_observed_structure_rows": d1_price_observed_structure_rows,
            "target_price_unknown_structure_rows": d1_price_unknown_structure_rows,
            "target_price_quality_counts": d1_price_quality_counts,
        },
        "cross_kind_overlap": {
            "kind": opposite_kind,
            "member_count": overlap_count,
            "top_boards": overlap_boards,
        },
        "pagination": {
            "offset": offset,
            "limit": limit,
            "total_count": len(members),
            "next_offset": offset + limit if offset + limit < len(members) else None,
        },
        "members": page,
    }


def read_source_research_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    d1_history_session_count: int,
    history_session_count: int | None = None,
    offset: int = 0,
    limit: int = 30,
    symbol: str | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    board_kind: str | None = None,
    board_native_id: str | None = None,
    structure_type: str | None = None,
    material_change_reason: str | None = None,
    include_all_results: bool = False,
    priority_page: int = 1,
    priority_page_size: int = 30,
    priority_status_filter: str | None = None,
) -> dict[str, Any]:
    """只读分页读取PG事实；未迁移或未计算时返回明确状态，不重算回退。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(d1_history_session_count) is not int
        or not 1 <= d1_history_session_count <= 32767
        or history_session_count is not None
        and (
            type(history_session_count) is not int
            or not 1 <= history_session_count <= 250
        )
        or type(offset) is not int
        or offset < 0
        or type(limit) is not int
        or type(include_all_results) is not bool
        or not 1 <= limit <= 200
        and not include_all_results
        or (symbol is not None and _SYMBOL.fullmatch(symbol) is None)
        or (board_kind is not None and board_kind not in {"INDUSTRY", "CONCEPT"})
        or (
            board_native_id is not None
            and (board_kind is None or not board_native_id.strip())
        )
        or (
            board_kind is not None
            and board_native_id is not None
            and not (
                industry_snapshot_id is not None
                if board_kind == "INDUSTRY"
                else concept_snapshot_id is not None
            )
        )
        or (structure_type is not None and structure_type not in _STRUCTURE_TYPE_SET)
        or (
            material_change_reason is not None
            and (not material_change_reason or len(material_change_reason) > 128)
        )
    ):
        raise ResearchDayPgError(
            "RESEARCH_DAY_QUERY_INVALID", "PG研究事实读取键或分页参数无效"
        )

    def incomplete_result(reason: str, **details: Any) -> dict[str, Any]:
        return {
            "storage_status": "INCOMPLETE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "d1_history_session_count": d1_history_session_count,
            "results": [],
            "reason": reason,
            "integrity_details": details,
            "r04_formal_summary": _read_r04_formal_summary_readonly(
                config,
                target_session=target_session,
                selected_symbols=(symbol,) if symbol else (),
                priority_page=priority_page,
                priority_page_size=priority_page_size,
                priority_status_filter=priority_status_filter,
                symbol_filter=symbol,
            ),
        }

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _connection_identity,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        for _mod_code in ("D0", "D1", "SEED"):
            _mod_state = get_module_session_read_state_in_cursor(
                cursor,
                module_code=_mod_code,
                target_session=target_session,
                legacy_readback=True,
            )
            if _mod_state["blocked"]:
                return incomplete_result(
                    f"{_mod_code}_LEDGER_SCOPE_UNAVAILABLE",
                    module_code=_mod_code,
                    ledger_status=_mod_state["status"],
                )
        cursor.execute(
            "SELECT to_regclass('source_d0_launch_day_facts') IS NOT NULL, "
            "to_regclass('source_d1_structure_day_facts') IS NOT NULL, "
            "to_regclass('source_d1_material_anchor_day_facts') IS NOT NULL"
        )
        if cursor.fetchone() != (True, True, True):
            return {
                "storage_status": "NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "source_capture_id": source_capture_id,
                "d1_history_session_count": d1_history_session_count,
                "results": [],
                "reason": "R06事实迁移尚未应用",
                "r04_formal_summary": _read_r04_formal_summary_readonly(
                    config,
                    target_session=target_session,
                    selected_symbols=(symbol,) if symbol else (),
                    priority_page=priority_page,
                    priority_page_size=priority_page_size,
                    priority_status_filter=priority_status_filter,
                    symbol_filter=symbol,
                ),
            }
        cursor.execute(
            "SELECT DISTINCT target_capture_id, d1_history_session_count, "
            "history_window_start, history_window_end, calendar_id, calendar_revision, "
            "producer_contract, producer_version, material_change_contract, "
            "research_mode, price_coordinate "
            "FROM source_d1_structure_day_facts "
            "WHERE target_session=%s AND source_capture_id=%s "
            "AND producer_version=ANY(%s) AND d1_history_session_count=%s "
            "ORDER BY target_capture_id, d1_history_session_count, "
            "history_window_start, history_window_end, calendar_id, calendar_revision, "
            "producer_contract, producer_version, material_change_contract, "
            "research_mode, price_coordinate",
            (
                target_session,
                source_capture_id,
                list(_D1_SUPPORTED_PRODUCER_VERSIONS),
                d1_history_session_count,
            ),
        )
        d1_scopes = _select_preferred_d1_scopes(
            cursor.fetchall(),
            version_index=7,
            comparable_indices=(0, 1, 2, 3, 4, 5, 6, 8, 9, 10),
        )
        if not d1_scopes:
            return {
                "storage_status": "NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "source_capture_id": source_capture_id,
                "d1_history_session_count": d1_history_session_count,
                "results": [],
                "reason": "该精确来源与D1窗口尚无已保存研究事实",
                "r04_formal_summary": _read_r04_formal_summary_readonly(
                    config,
                    target_session=target_session,
                    selected_symbols=(symbol,) if symbol else (),
                    priority_page=priority_page,
                    priority_page_size=priority_page_size,
                    priority_status_filter=priority_status_filter,
                    symbol_filter=symbol,
                ),
            }
        if len(d1_scopes) != 1:
            raise ResearchDayPgError(
                "RESEARCH_DAY_SCOPE_AMBIGUOUS", "同一读取键对应多个目标捕获或生产版本"
            )
        (
            target_capture_id,
            _selected_d1_history_count,
            _selected_d1_window_start,
            _selected_d1_window_end,
            calendar_id,
            calendar_revision,
            producer_contract,
            d1_producer_version,
            material_change_contract,
            _selected_d1_research_mode,
            _selected_d1_price_coordinate,
        ) = d1_scopes[0]
        d1_predicate = (
            "target_session=%s AND source_capture_id=%s "
            "AND target_capture_id=%s AND d1_history_session_count=%s "
            "AND history_window_start=%s AND history_window_end=%s "
            "AND calendar_id=%s AND calendar_revision=%s "
            "AND producer_contract=%s AND producer_version=%s "
            "AND material_change_contract=%s AND research_mode=%s "
            "AND price_coordinate=%s"
        )
        d1_params = (
            target_session,
            source_capture_id,
            target_capture_id,
            d1_history_session_count,
            _selected_d1_window_start,
            _selected_d1_window_end,
            calendar_id,
            calendar_revision,
            producer_contract,
            d1_producer_version,
            material_change_contract,
            _selected_d1_research_mode,
            _selected_d1_price_coordinate,
        )
        snapshot_specs = []
        for supplied_id, kind, source_kind in (
            (industry_snapshot_id, "INDUSTRY", "TDX_TDXHY_CFG"),
            (concept_snapshot_id, "CONCEPT", "TDX_INFOHARBOR_BLOCK_DAT"),
        ):
            if supplied_id is None:
                continue
            if type(supplied_id) is not int or supplied_id <= 0:
                raise ResearchDayPgError(
                    "RESEARCH_DAY_MEMBER_SNAPSHOT_INVALID",
                    "板块成员快照必须是正整数ID",
                )
            cursor.execute(
                "SELECT source_kind, research_mode FROM tdx_sector_source_snapshots "
                "WHERE snapshot_id=%s",
                (supplied_id,),
            )
            snapshot_meta = cursor.fetchone()
            if snapshot_meta != (
                source_kind,
                "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT",
            ):
                raise ResearchDayPgError(
                    "RESEARCH_DAY_MEMBER_SNAPSHOT_NOT_AVAILABLE",
                    f"{kind}快照缺失、类型不符或未标记NON_PIT",
                )
            snapshot_specs.append((supplied_id, kind))
        cursor.execute(
            f"SELECT before_session, history_window_start, history_window_end, "
            f"calendar_id, calendar_revision, producer_contract, material_change_contract, "
            f"source_time_quality, source_clock_role, source_available_at, research_mode, "
            f"price_coordinate, min(source_capture_id), count(DISTINCT source_capture_id), "
            f"count(DISTINCT source_symbol), count(*) "
            f"FROM source_d1_structure_day_facts WHERE {d1_predicate} "
            f"GROUP BY before_session, history_window_start, history_window_end, calendar_id, "
            f"calendar_revision, producer_contract, material_change_contract, "
            f"source_time_quality, source_clock_role, source_available_at, research_mode, price_coordinate",
            d1_params,
        )
        contexts = cursor.fetchall()
        if not contexts:
            return incomplete_result("D1单日事实缺少窗口或来源质量上下文")
        if len(contexts) != 1:
            raise ResearchDayPgError(
                "RESEARCH_DAY_D1_CONTEXT_AMBIGUOUS", "D1单日事实上下文不唯一"
            )
        d1_context = contexts[0]
        before_session = d1_context[0]
        source_capture_id = d1_context[12]
        if d1_context[13] != 1:
            return incomplete_result(
                "D1逐股事实绑定多个来源数据包",
                distinct_source_package_count=d1_context[13],
            )
        expected_d1_types = _expected_d1_structure_types(d1_producer_version)
        d1_source_count = d1_context[-2]
        d1_row_count = d1_context[-1]
        if d1_row_count != d1_source_count * len(expected_d1_types):
            return incomplete_result(
                f"D1逐股{len(expected_d1_types)}类结构行数不闭合",
                source_symbol_count=d1_source_count,
                observed_structure_rows=d1_row_count,
                expected_structure_rows=d1_source_count * len(expected_d1_types),
            )
        cursor.execute(
            f"SELECT structure_type, count(*), count(DISTINCT source_symbol) "
            f"FROM source_d1_structure_day_facts WHERE {d1_predicate} "
            "GROUP BY structure_type ORDER BY structure_type",
            d1_params,
        )
        type_counts = cursor.fetchall()
        if {row[0] for row in type_counts} != set(expected_d1_types) or any(
            row[1] != d1_source_count or row[2] != d1_source_count
            for row in type_counts
        ):
            return incomplete_result(
                f"D1{len(expected_d1_types)}类结构逐股分母不一致",
                structure_type_counts=[list(row) for row in type_counts],
                source_symbol_count=d1_source_count,
            )
        cursor.execute(
            f"SELECT count(*), sum(persisted_detail_count) "
            f"FROM source_d1_structure_day_facts WHERE {d1_predicate}",
            d1_params,
        )
        d1_rows_count, expected_anchor_count = cursor.fetchone()
        cursor.execute(
            "SELECT count(*) FROM source_d1_material_anchor_day_facts "
            "WHERE d1_structure_id = ANY (SELECT id FROM source_d1_structure_day_facts "
            f"WHERE {d1_predicate})",
            d1_params,
        )
        actual_anchor_count = cursor.fetchone()[0]
        if actual_anchor_count != expected_anchor_count:
            return incomplete_result(
                "D1锚明细与逐股分母不一致",
                expected_anchor_rows=expected_anchor_count,
                observed_anchor_rows=actual_anchor_count,
            )
        cursor.execute(
            "SELECT DISTINCT before_capture_id, producer_version, algorithm_contract, session_contract, "
            "before_source_count, target_source_count, union_source_count, before_window_start, "
            "target_window_start, calendar_id, calendar_revision, "
            "source_time_quality, source_clock_role, source_available_at, research_mode, price_coordinate, "
            "source_capture_id, before_session "
            "FROM source_d0_launch_day_facts WHERE target_session=%s "
            "AND source_capture_id=%s AND target_capture_id=%s "
            "AND producer_version=%s ORDER BY before_capture_id, producer_version, session_contract",
            (
                target_session,
                source_capture_id,
                target_capture_id,
                _D0_LAUNCH_PRODUCER_VERSION,
            ),
        )
        d0_scopes = cursor.fetchall()
        if not d0_scopes:
            return incomplete_result("精确目标D0事实缺失")
        d0_scope = _select_verified_d0_scope(
            d0_scopes,
            target_session=target_session,
            before_session=before_session,
            calendar_revision=calendar_revision,
            source_capture_id=source_capture_id,
            expected_source_count=d1_source_count,
        )
        if d0_scope[16] != source_capture_id:
            return incomplete_result(
                "D0与D1绑定的来源数据包编号不一致",
                d0_source_capture_id=d0_scope[16],
                d1_source_capture_id=source_capture_id,
            )
        if d0_scope[17] != before_session or (
            d0_scope[10] != calendar_revision
            and not (
                isinstance(d0_scope[10], str)
                and isinstance(calendar_revision, str)
                and calendar_revision.endswith(f":{d0_scope[10]}")
            )
        ):
            return incomplete_result(
                "D0与D1目标日、前态或官方日历上下文不一致",
                d0_before_session=_json_value(d0_scope[17]),
                d1_before_session=_json_value(before_session),
                d0_calendar_revision=d0_scope[10],
                d1_calendar_revision=calendar_revision,
            )
        d0_predicate = (
            "target_session=%s AND source_capture_id=%s "
            "AND before_capture_id=%s AND target_capture_id=%s "
            "AND producer_version=%s AND algorithm_contract=%s AND session_contract=%s "
            "AND calendar_revision=%s"
        )
        d0_params = (
            target_session,
            source_capture_id,
            d0_scope[0],
            target_capture_id,
            d0_scope[1],
            d0_scope[2],
            d0_scope[3],
            d0_scope[10],
        )
        cursor.execute(
            "SELECT count(*), count(DISTINCT source_symbol), min(union_source_count), "
            "max(union_source_count), count(*) FILTER (WHERE after_state IS NOT NULL) "
            f"FROM source_d0_launch_day_facts WHERE {d0_predicate}",
            d0_params,
        )
        d0_counts = cursor.fetchone()
        if (
            d0_counts[0] != d0_scope[6]
            or d0_counts[1] != d0_scope[6]
            or d0_counts[2] != d0_scope[6]
            or d0_counts[3] != d0_scope[6]
            or d0_counts[4] != d1_source_count
        ):
            return incomplete_result(
                "D0并集分母或目标态股票数不闭合",
                observed_d0_rows=d0_counts[0],
                distinct_d0_symbols=d0_counts[1],
                declared_union_count=d0_scope[6],
                d0_target_symbols=d0_counts[4],
                d1_target_symbols=d1_source_count,
            )
        cursor.execute(
            "SELECT EXISTS ((SELECT DISTINCT source_symbol FROM source_d1_structure_day_facts "
            f"WHERE {d1_predicate}) EXCEPT (SELECT source_symbol FROM source_d0_launch_day_facts "
            f"WHERE {d0_predicate} AND after_state IS NOT NULL)) "
            "OR EXISTS ((SELECT source_symbol FROM source_d0_launch_day_facts "
            f"WHERE {d0_predicate} AND after_state IS NOT NULL) "
            f"EXCEPT (SELECT DISTINCT source_symbol FROM source_d1_structure_day_facts WHERE {d1_predicate}))",
            d1_params + d0_params + d0_params + d1_params,
        )
        if cursor.fetchone()[0]:
            return incomplete_result("D0目标态与D1逐股集合不一致")
        cursor.execute(
            "SELECT before_state, after_state, transition, count(*) FROM source_d0_launch_day_facts "
            f"WHERE {d0_predicate} "
            "GROUP BY before_state, after_state, transition ORDER BY before_state NULLS FIRST, after_state NULLS FIRST, transition",
            d0_params,
        )
        d0_transitions = [
            {
                "before_state": row[0],
                "after_state": row[1],
                "transition": row[2],
                "count": row[3],
            }
            for row in cursor.fetchall()
        ]
        cursor.execute(
            "SELECT sum(material_change_anchor_count), sum(unknown_anchor_count), "
            "sum(not_comparable_anchor_count), sum(not_evaluable_anchor_count) "
            f"FROM source_d1_structure_day_facts WHERE {d1_predicate}",
            d1_params,
        )
        material_count, unknown_count, not_comparable_count, not_evaluable_count = (
            cursor.fetchone()
        )
        material_count = material_count or 0
        quality_count = (
            (unknown_count or 0)
            + (not_comparable_count or 0)
            + (not_evaluable_count or 0)
        )
        result_status = (
            "HAS_MATERIAL_CHANGE"
            if material_count
            else "UNKNOWN"
            if quality_count
            else "NO_CHANGE"
        )

        d1_alias_predicate = (
            "d.target_session=%s AND d.source_capture_id=%s "
            "AND d.target_capture_id=%s AND d.d1_history_session_count=%s "
            "AND d.history_window_start=%s AND d.history_window_end=%s "
            "AND d.calendar_id=%s AND d.calendar_revision=%s "
            "AND d.producer_contract=%s AND d.producer_version=%s "
            "AND d.material_change_contract=%s AND d.research_mode=%s "
            "AND d.price_coordinate=%s"
        )
        filters = []
        filter_params = []
        if structure_type is not None:
            filters.extend(("d.structure_type=%s", "d.material_change_anchor_count>0"))
            filter_params.append(structure_type)
        if material_change_reason is not None:
            filters.append(
                "EXISTS (SELECT 1 FROM source_d1_material_anchor_day_facts a "
                "WHERE a.d1_structure_id=d.id "
                "AND a.material_change_classification='MATERIAL_CHANGE' "
                + "AND %s = ANY(a.material_change_reasons))"
            )
            filter_params.append(material_change_reason)
        if board_kind is not None and board_native_id is not None:
            snapshot_id = next(
                snapshot for snapshot, kind in snapshot_specs if kind == board_kind
            )
            filters.append(
                "EXISTS (SELECT 1 FROM tdx_sector_catalog c "
                "JOIN tdx_sector_members m ON m.catalog_id=c.id "
                "WHERE c.snapshot_id=%s AND c.board_kind=%s AND c.board_native_id=%s "
                "AND m.source_symbol=d.source_symbol)"
            )
            filter_params.extend((snapshot_id, board_kind, board_native_id))
        if symbol is not None:
            filters.append("d.source_symbol=%s")
            filter_params.append(symbol)
        filter_sql = "".join(f" AND ({item})" for item in filters)
        selected_query = (
            "SELECT d.source_symbol, d.market, d.board "
            "FROM source_d1_structure_day_facts d "
            f"WHERE {d1_alias_predicate}{filter_sql} "
            "GROUP BY d.source_symbol, d.market, d.board ORDER BY d.source_symbol"
        )
        cursor.execute(
            "SELECT count(*) FROM (" + selected_query + ") AS selected_stocks",
            d1_params + tuple(filter_params),
        )
        stock_total = cursor.fetchone()[0]
        if include_all_results:
            offset = 0
            limit = stock_total
        cursor.execute(
            selected_query + " OFFSET %s LIMIT %s",
            d1_params + tuple(filter_params) + (offset, limit),
        )
        stock_page = cursor.fetchall()
        page_symbols = [row[0] for row in stock_page]
        board_summaries = []
        membership_coverage = []
        for snapshot_id, kind in snapshot_specs:
            anchor_filters = ["a.material_change_classification='MATERIAL_CHANGE'"]
            anchor_params = []
            if structure_type is not None:
                anchor_filters.append("d.structure_type=%s")
                anchor_params.append(structure_type)
            if material_change_reason is not None:
                anchor_filters.append("%s = ANY(a.material_change_reasons)")
                anchor_params.append(material_change_reason)
            cursor.execute(
                "WITH source_symbols AS (SELECT DISTINCT source_symbol "
                f"FROM source_d1_structure_day_facts WHERE {d1_predicate} "
                "), selected_anchors AS (SELECT d.source_symbol, count(*) AS material_anchor_count "
                "FROM source_d1_structure_day_facts d "
                "JOIN source_d1_material_anchor_day_facts a ON a.d1_structure_id=d.id "
                f"WHERE {d1_alias_predicate} AND "
                + " AND ".join(anchor_filters)
                + " GROUP BY d.source_symbol), stock_summary AS (SELECT s.source_symbol, "
                "coalesce(a.material_anchor_count, 0) AS material_anchor_count "
                "FROM source_symbols s LEFT JOIN selected_anchors a USING (source_symbol)) "
                "SELECT c.board_kind, c.board_native_id, c.board_name, "
                "count(DISTINCT m.source_symbol) FILTER (WHERE s.source_symbol IS NOT NULL), "
                "count(DISTINCT m.source_symbol) FILTER (WHERE s.material_anchor_count>0), "
                "coalesce(sum(s.material_anchor_count), 0) "
                "FROM tdx_sector_catalog c JOIN tdx_sector_members m "
                "ON m.catalog_id=c.id AND m.board_kind=c.board_kind "
                "AND m.board_native_id=c.board_native_id "
                "LEFT JOIN stock_summary s ON s.source_symbol=m.source_symbol "
                "WHERE c.snapshot_id=%s AND c.board_kind=%s "
                "GROUP BY c.board_kind, c.board_native_id, c.board_name "
                "ORDER BY c.board_name, c.board_native_id OFFSET %s LIMIT %s",
                d1_params
                + d1_params
                + tuple(anchor_params)
                + (snapshot_id, kind, offset, limit),
            )
            board_summaries.extend(
                {
                    "board_kind": row[0],
                    "board_native_id": row[1],
                    "board_name": row[2],
                    "source_stock_count": row[3],
                    "material_change_stock_count": row[4],
                    "material_change_anchor_count": int(row[5]),
                    "snapshot_id": snapshot_id,
                    "membership_scope": "NON_PIT_CURRENT_SNAPSHOT",
                }
                for row in cursor.fetchall()
            )
            cursor.execute(
                "WITH source_symbols AS (SELECT DISTINCT source_symbol "
                f"FROM source_d1_structure_day_facts WHERE {d1_predicate}) "
                "SELECT count(*), count(*) FILTER (WHERE m.source_symbol IS NULL) "
                "FROM source_symbols s LEFT JOIN (SELECT DISTINCT c.snapshot_id, m.source_symbol "
                "FROM tdx_sector_members m JOIN tdx_sector_catalog c ON c.id=m.catalog_id "
                "WHERE c.snapshot_id=%s) m "
                "ON m.source_symbol=s.source_symbol",
                d1_params + (snapshot_id,),
            )
            coverage_total, unmapped_count = cursor.fetchone()
            membership_coverage.append(
                {
                    "board_kind": kind,
                    "snapshot_id": snapshot_id,
                    "source_symbol_denominator": coverage_total,
                    "mapped_source_symbol_count": coverage_total - unmapped_count,
                    "unmapped_source_symbol_count": unmapped_count,
                    "membership_scope": "NON_PIT_CURRENT_SNAPSHOT",
                }
            )
        if not page_symbols:
            d1_selected, d0_selected, anchors_selected = [], [], []
        else:
            cursor.execute(
                f"SELECT {', '.join(_D1_COLUMNS)} FROM source_d1_structure_day_facts "
                f"WHERE {d1_predicate} AND source_symbol = ANY(%s) "
                "ORDER BY source_symbol, structure_type",
                d1_params + (page_symbols,),
            )
            d1_selected = [_as_dict(_D1_COLUMNS, row) for row in cursor.fetchall()]
            d0_columns = _D0_COLUMNS
            cursor.execute(
                f"SELECT {', '.join(d0_columns)} FROM source_d0_launch_day_facts "
                f"WHERE {d0_predicate} AND source_symbol = ANY(%s) ORDER BY source_symbol",
                d0_params + (page_symbols,),
            )
            d0_selected = [_as_dict(d0_columns, row) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT d.source_symbol, d.structure_type, "
                + ", ".join(f"a.{column}" for column in _ANCHOR_COLUMNS)
                + " FROM source_d1_structure_day_facts d "
                "JOIN source_d1_material_anchor_day_facts a ON a.d1_structure_id=d.id "
                f"WHERE {d1_alias_predicate} AND d.source_symbol = ANY(%s) "
                "ORDER BY d.source_symbol, d.structure_type, a.created_session",
                d1_params + (page_symbols,),
            )
            anchors_selected = []
            for row in cursor.fetchall():
                anchor = _as_dict(_ANCHOR_COLUMNS, row[2:])
                anchor["source_symbol"] = row[0]
                anchor["structure_type"] = row[1]
                anchors_selected.append(anchor)
        memberships_by_symbol: dict[str, list[dict[str, Any]]] = {}
        if snapshot_specs and page_symbols:
            snapshot_ids = [snapshot for snapshot, _kind in snapshot_specs]
            cursor.execute(
                "SELECT m.source_symbol, c.board_kind, c.board_native_id, c.board_name, "
                "m.membership_quality, c.snapshot_id "
                "FROM tdx_sector_members m JOIN tdx_sector_catalog c "
                "ON c.id=m.catalog_id AND c.board_kind=m.board_kind "
                "AND c.board_native_id=m.board_native_id "
                "WHERE c.snapshot_id = ANY(%s) AND m.source_symbol = ANY(%s) "
                "ORDER BY m.source_symbol, c.board_kind, c.board_name, c.board_native_id",
                (snapshot_ids, page_symbols),
            )
            for row in cursor.fetchall():
                memberships_by_symbol.setdefault(row[0], []).append(
                    {
                        "board_kind": row[1],
                        "board_native_id": row[2],
                        "board_name": row[3],
                        "membership_quality": row[4],
                        "snapshot_id": row[5],
                        "scope": "NON_PIT_CURRENT_SNAPSHOT",
                    }
                )
        by_symbol = {
            row[0]: {
                "source_symbol": row[0],
                "market": row[1],
                "board": row[2],
                "memberships": memberships_by_symbol.get(row[0], []),
                "structures": [],
            }
            for row in stock_page
        }
        for item in d1_selected:
            by_symbol[item["source_symbol"]]["structures"].append(item)
        for item in d0_selected:
            by_symbol[item["source_symbol"]]["d0"] = item
        for item in anchors_selected:
            by_symbol[item["source_symbol"]].setdefault("material_anchors", []).append(
                item
            )
        if page_symbols:
            cursor.execute(
                """
                SELECT s.source_symbol, s.scenario, s.scenario_state, s.scenario_reason,
                       s.predicate_ids, s.predicate_states, s.predicate_qualities,
                       s.predicate_reason_codes, s.predicate_value_numerators,
                       s.predicate_value_denominators,
                       a.admission_status, a.admission_reason, a.event_id,
                       a.prior_episode_id, a.linked_anchor_id,
                       a.failure_level_numerator, a.failure_level_denominator,
                       a.failure_coordinate, a.failure_source, a.effective_from_session
                FROM stock.source_d0_scenario_day_facts s
                LEFT JOIN stock.source_d0_formal_admission_day_facts a
                  ON a.raw_fact_id = s.id
                WHERE s.target_session = %s
                  AND s.source_symbol = ANY(%s)
                ORDER BY s.source_symbol, s.scenario
                """,
                (target_session, page_symbols),
            )
            sc_cols = [d[0] for d in cursor.description]
            for r in cursor.fetchall():
                sr = dict(zip(sc_cols, r))
                sym_entry = by_symbol.get(sr["source_symbol"])
                if sym_entry is None:
                    continue
                d0_sc_map = sym_entry.setdefault(
                    "d0_scenarios", {"scenarios": {}, "parent_details": []}
                )
                d0_sc_map["scenarios"][sr["scenario"]] = {
                    "scenario": sr["scenario"],
                    "scenario_state": sr["scenario_state"],
                    "scenario_reason": sr["scenario_reason"],
                    "admission_status": sr["admission_status"],
                    "admission_reason": sr["admission_reason"],
                    "event_id": sr["event_id"],
                    "prior_episode_id": sr["prior_episode_id"],
                    "linked_anchor_id": sr["linked_anchor_id"],
                    "failure_level": _json_value(
                        Fraction(
                            int(sr["failure_level_numerator"]),
                            int(sr["failure_level_denominator"]),
                        )
                    )
                    if sr["failure_level_numerator"] is not None
                    and sr["failure_level_denominator"] not in (None, 0)
                    else None,
                    "failure_coordinate": sr["failure_coordinate"],
                    "failure_source": sr["failure_source"],
                    "effective_from_session": _json_value(sr["effective_from_session"]),
                    "predicate_ids": list(sr["predicate_ids"] or ()),
                    "predicate_states": list(sr["predicate_states"] or ()),
                    "predicate_qualities": list(sr["predicate_qualities"] or ()),
                    "predicate_reason_codes": list(sr["predicate_reason_codes"] or ()),
                    "predicate_value_numerators": [
                        _json_value(v) for v in (sr["predicate_value_numerators"] or ())
                    ],
                    "predicate_value_denominators": [
                        _json_value(v)
                        for v in (sr["predicate_value_denominators"] or ())
                    ],
                }
            cursor.execute(
                """
                SELECT source_symbol, scenario, parent_episode_id, peak_event_id,
                       peak_ordinal_key, raw_state, raw_reason,
                       predicate_ids, predicate_states, predicate_qualities,
                       predicate_reason_codes, predicate_value_numerators,
                       predicate_value_denominators,
                       admission_status, admission_reason, event_id, linked_anchor_id,
                       failure_level_numerator, failure_level_denominator,
                       failure_coordinate, failure_source, effective_from_session
                FROM stock.d0_parent_scenario_detail_facts
                WHERE target_session = %s
                  AND source_symbol = ANY(%s)
                ORDER BY source_symbol, scenario, parent_episode_id, peak_ordinal_key
                """,
                (target_session, page_symbols),
            )
            det_cols = [d[0] for d in cursor.description]
            for r in cursor.fetchall():
                dr = dict(zip(det_cols, r))
                sym_entry = by_symbol.get(dr["source_symbol"])
                if sym_entry is None:
                    continue
                d0_sc_map = sym_entry.setdefault(
                    "d0_scenarios", {"scenarios": {}, "parent_details": []}
                )
                d0_sc_map["parent_details"].append(
                    {
                        "scenario": dr["scenario"],
                        "parent_episode_id": dr["parent_episode_id"],
                        "peak_event_id": dr["peak_event_id"],
                        "peak_ordinal_key": dr["peak_ordinal_key"],
                        "raw_state": dr["raw_state"],
                        "raw_reason": dr["raw_reason"],
                        "admission_status": dr["admission_status"],
                        "admission_reason": dr["admission_reason"],
                        "event_id": dr["event_id"],
                        "linked_anchor_id": dr["linked_anchor_id"],
                        "failure_level": _json_value(
                            Fraction(
                                int(dr["failure_level_numerator"]),
                                int(dr["failure_level_denominator"]),
                            )
                        )
                        if dr["failure_level_numerator"] is not None
                        and dr["failure_level_denominator"] not in (None, 0)
                        else None,
                        "failure_coordinate": dr["failure_coordinate"],
                        "failure_source": dr["failure_source"],
                        "effective_from_session": _json_value(
                            dr["effective_from_session"]
                        ),
                        "predicate_ids": list(dr["predicate_ids"] or ()),
                        "predicate_states": list(dr["predicate_states"] or ()),
                        "predicate_qualities": list(dr["predicate_qualities"] or ()),
                        "predicate_reason_codes": list(
                            dr["predicate_reason_codes"] or ()
                        ),
                        "predicate_value_numerators": [
                            _json_value(v)
                            for v in (dr["predicate_value_numerators"] or ())
                        ],
                        "predicate_value_denominators": [
                            _json_value(v)
                            for v in (dr["predicate_value_denominators"] or ())
                        ],
                    }
                )
        selected_board_observation = None
        if board_kind is not None and board_native_id is not None:
            selected_board_observation = _read_selected_board_observation(
                cursor,
                target_session=target_session,
                source_capture_id=source_capture_id,
                target_capture_id=target_capture_id,
                history_session_count=history_session_count,
                d1_history_session_count=d1_history_session_count,
                d1_predicate=d1_predicate,
                d1_params=d1_params,
                d0_predicate=d0_predicate,
                d0_params=d0_params,
                snapshot_specs=snapshot_specs,
                board_kind=board_kind,
                board_native_id=board_native_id,
                offset=offset,
                limit=limit,
                expected_d1_structure_count=len(expected_d1_types),
            )
        return {
            "storage_status": "SAVED",
            "target_session": target_session.isoformat(),
            "before_session": _json_value(before_session),
            "source_capture_id": source_capture_id,
            "target_capture_id": target_capture_id,
            "d1_history_session_count": d1_history_session_count,
            "calendar_revision": calendar_revision,
            "d1_producer_contract": producer_contract,
            "d1_producer_version": d1_producer_version,
            "d1_material_change_contract": material_change_contract,
            "research_mode": "NON_PIT_RETROSPECTIVE",
            "price_coordinate": "FORWARD_ADJUSTED",
            "result_status": result_status,
            "membership_snapshots": [
                {
                    "board_kind": kind,
                    "snapshot_id": snapshot_id,
                    "scope": "NON_PIT_CURRENT_SNAPSHOT",
                }
                for snapshot_id, kind in snapshot_specs
            ],
            "membership_coverage": membership_coverage,
            "board_summaries": board_summaries,
            "board_counts_are_non_additive": bool(snapshot_specs),
            "selected_filters": {
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "structure_type": structure_type,
                "material_change_reason": material_change_reason,
                "source_symbol": symbol,
            },
            "d0": {
                "union_source_count": d0_counts[0],
                "target_source_count": d0_counts[4],
                "algorithm_contract": d0_scope[2],
                "session_contract": d0_scope[3],
                "transitions": d0_transitions,
            },
            "d1": {
                "source_symbol_count": d1_source_count,
                "structure_type_counts": {row[0]: row[1] for row in type_counts},
                "typed_structure_rows": d1_rows_count,
                "typed_anchor_rows": actual_anchor_count,
                "material_change_anchor_count": material_count,
                "quality_anchor_count": quality_count,
            },
            "pagination": {
                "offset": offset,
                "limit": limit,
                "total_count": stock_total,
                "next_offset": offset + limit if offset + limit < stock_total else None,
            },
            "results": [by_symbol[symbol] for symbol in page_symbols],
            "selected_board_observation": selected_board_observation,
            "r04_formal_summary": _read_r04_formal_summary_readonly(
                config,
                target_session=target_session,
                selected_symbols=page_symbols,
                priority_page=priority_page,
                priority_page_size=priority_page_size,
                priority_status_filter=priority_status_filter,
                symbol_filter=symbol,
            ),
            "execution": {
                "database_mode": "READ_ONLY",
                "database_write_attempted": False,
                "ddl_executed": False,
                "dml_executed": False,
            },
        }


def _read_r04_formal_summary_readonly(
    config: Mapping[str, Any],
    *,
    target_session: date,
    selected_symbols: Sequence[str],
    priority_page: int = 1,
    priority_page_size: int = 30,
    priority_status_filter: str | None = None,
    symbol_filter: str | None = None,
) -> dict[str, Any]:
    """只读读取当日R04正式D2选主、股票风险、Priority、Radar与Near-Miss汇总；缺结果返回NOT_COMPUTED。"""
    from stock_a.research.state import CONTRACT as D2_CONTRACT
    from stock_a.research.state import Rules as D2Rules
    from stock_a.research.entry_context.sessions import _load_calendar
    from stock_a.storage.postgres.data_jobs import (
        check_d2_lifecycle_day_completion_in_cursor,
    )
    from stock_a.storage.postgres.r04_formal_facts import (
        read_d2_primary_projections,
        read_stock_priority_page,
        read_stock_radar_and_near_miss,
        read_stock_risk_summary_and_rows,
    )

    payload, _meta, _chain, _sessions = _load_calendar(target_session)
    calendar_id = str(payload.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
    rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity
    with source_raw._transaction(config, write=False) as (_c, cur, _s):
        completion = check_d2_lifecycle_day_completion_in_cursor(
            cur,
            target_session=target_session,
            calendar_id=calendar_id,
            rule_identity=rule_identity,
        )
    if not completion.get("is_complete"):
        return {
            "status": "NOT_COMPUTED",
            "reason": str(
                completion.get("reason") or "R04_FORMAL_LIFECYCLE_NOT_COMPUTED"
            ),
            "session_date": target_session.isoformat(),
        }
    target_entity = symbol_filter or None
    primaries = read_d2_primary_projections(
        config,
        session_date=target_session,
        calendar_id=calendar_id,
        rule_identity=rule_identity,
        entity_id=target_entity,
    )
    risk_summary = read_stock_risk_summary_and_rows(
        config, session_date=target_session, source_symbol=target_entity
    )
    priority_page_data = read_stock_priority_page(
        config,
        session_date=target_session,
        page=max(1, int(priority_page)),
        page_size=max(1, min(200, int(priority_page_size))),
        status_filter=priority_status_filter,
        source_symbol=target_entity,
    )
    radar_nm = read_stock_radar_and_near_miss(
        config, session_date=target_session, source_symbol=target_entity
    )
    priority_symbols = {
        str(item["source_symbol"])
        for item in priority_page_data.get("items", ())
        if isinstance(item, Mapping) and item.get("source_symbol")
    }
    if target_entity is not None:
        projection_set = {target_entity}
    else:
        projection_set = set(selected_symbols) | priority_symbols
    return {
        "status": "AVAILABLE",
        "session_date": target_session.isoformat(),
        "scope": "SINGLE_SYMBOL" if target_entity is not None else "FULL_MARKET",
        "d2_primary_by_symbol": {
            row["entity_id"]: row
            for row in primaries
            if not projection_set or row["entity_id"] in projection_set
        },
        "stock_risk_summary": {
            "total": risk_summary["total"],
            "known": risk_summary["known"],
            "unknown": risk_summary["unknown"],
            "coverage": risk_summary["coverage"],
            "rule_changed_count": risk_summary.get("rule_changed_count", 0),
            "by_symbol": {
                row["source_symbol"]: row
                for row in risk_summary["items"]
                if not projection_set or row["source_symbol"] in projection_set
            },
        },
        "stock_priority": priority_page_data,
        "radar_events": radar_nm["radar_events"],
        "near_miss_items": radar_nm["near_miss_items"],
        "rule_change_explanations": [
            item
            for item in radar_nm.get("rule_change_explanations", ())
            if not projection_set or item.get("source_symbol") in projection_set
        ],
    }


def persist_d1_active_anchors_and_observations_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    active_anchors: Sequence[Any],
    active_observations: Sequence[Any],
    replace_scope: str = "FULL",
    scoped_symbols: Sequence[str] | None = None,
    scoped_structure_types: Sequence[str] | None = None,
    scoped_created_session: date | None = None,
    structure_day_updates: Sequence[Mapping[str, Any]] | None = None,
    research_cutoff: date | None = None,
    specialty_ready: bool = False,
) -> dict[str, int]:
    """在既有写事务cursor内幂等持久化D1稳定出生锚与当日支撑观察，并清理不再成立的旧观察与幽灵锚。"""

    def read_limit_structure_inputs() -> dict[tuple[int, str], tuple[Any, ...]]:
        cursor.execute(
            """
            SELECT anchor_id, source_symbol, state, quality, comparability_status, is_active
            FROM stock.source_d1_anchor_day_observations WHERE target_session = %s
            """,
            (target_session,),
        )
        return {(row[0], row[1]): tuple(row[2:]) for row in cursor.fetchall()}

    prior_limit_inputs = read_limit_structure_inputs()
    removed_limit_inputs = []
    existing_anchor_meta: dict[str, tuple[int, date, Any, Any, Any, Any]] = {}
    if active_anchors:
        uids = sorted({str(anc.anchor_uid) for anc in active_anchors})
        cursor.execute(
            """
            SELECT anchor_uid, id, created_session,
                   lower_numerator, lower_denominator,
                   upper_numerator, upper_denominator
            FROM stock.source_d1_anchors
            WHERE anchor_uid = ANY(%s::text[])
            """,
            (uids,),
        )
        for row in cursor.fetchall():
            existing_anchor_meta[str(row[0])] = (
                int(row[1]),
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
            )

    anchor_id_by_uid: dict[str, int] = {}
    changed_birth_anchor_ids: list[int] = []
    anchors_to_upsert: list[tuple[Any, ...]] = []
    anchors_prev_meta_for_upsert: dict[str, tuple[int, date, Any, Any, Any, Any]] = {}
    seen_upsert_rows: dict[str, tuple[Any, ...]] = {}
    for anc in active_anchors:
        uid_str = str(anc.anchor_uid)
        l_num, l_den = _ratio_pair(anc.lower)
        u_num, u_den = _ratio_pair(anc.upper)
        prev_meta = existing_anchor_meta.get(uid_str)
        if prev_meta is not None and prev_meta[1] < target_session:
            # 历史已出生锚在后继日推进时仅保原冻结边界与birth_capture_id，不覆盖
            anchor_id_by_uid[anc.anchor_uid] = prev_meta[0]
            continue
        anchor_row = (
            anc.anchor_uid,
            anc.source_symbol,
            anc.structure_type,
            anc.relation,
            anc.created_session,
            anc.available_from_session,
            anc.test_from_session,
            anc.coordinate_id,
            l_num,
            l_den,
            u_num,
            u_den,
            anc.source_event_id,
            anc.source_ref,
            anc.birth_capture_id,
        )
        prev_seen = seen_upsert_rows.get(uid_str)
        if prev_seen is not None:
            if prev_seen != anchor_row:
                raise ResearchDayPgError(
                    "D1_ANCHOR_BATCH_DUPLICATE_CONFLICT",
                    f"同批次D1出生锚({uid_str})存在重复键且内容冲突，拒绝静默覆盖。",
                )
            continue
        seen_upsert_rows[uid_str] = anchor_row
        if prev_meta is not None:
            anchors_prev_meta_for_upsert[uid_str] = prev_meta
        anchors_to_upsert.append(anchor_row)

    for offset in range(0, len(anchors_to_upsert), 500):
        batch = anchors_to_upsert[offset : offset + 500]
        placeholders = ", ".join(
            "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            for _ in batch
        )
        cursor.execute(
            f"""
            INSERT INTO stock.source_d1_anchors (
                anchor_uid, source_symbol, structure_type, relation,
                created_session, available_from_session, test_from_session,
                coordinate_id, lower_numerator, lower_denominator,
                upper_numerator, upper_denominator,
                source_event_id, source_ref, birth_capture_id
            ) VALUES {placeholders}
            ON CONFLICT (anchor_uid) DO UPDATE SET
                available_from_session = EXCLUDED.available_from_session,
                test_from_session = EXCLUDED.test_from_session,
                coordinate_id = EXCLUDED.coordinate_id,
                lower_numerator = EXCLUDED.lower_numerator,
                lower_denominator = EXCLUDED.lower_denominator,
                upper_numerator = EXCLUDED.upper_numerator,
                upper_denominator = EXCLUDED.upper_denominator,
                source_event_id = EXCLUDED.source_event_id,
                source_ref = EXCLUDED.source_ref,
                birth_capture_id = COALESCE(
                    stock.source_d1_anchors.birth_capture_id,
                    EXCLUDED.birth_capture_id
                )
            RETURNING anchor_uid, id, lower_numerator, lower_denominator,
                      upper_numerator, upper_denominator
            """,
            tuple(v for row in batch for v in row),
        )
        for r_uid, r_id, r_l_num, r_l_den, r_u_num, r_u_den in cursor.fetchall():
            uid_key = str(r_uid)
            aid = int(r_id)
            anchor_id_by_uid[uid_key] = aid
            prev_meta = anchors_prev_meta_for_upsert.get(uid_key)
            if prev_meta is not None and (
                prev_meta[2] != r_l_num
                or prev_meta[3] != r_l_den
                or prev_meta[4] != r_u_num
                or prev_meta[5] != r_u_den
            ):
                changed_birth_anchor_ids.append(aid)

    if changed_birth_anchor_ids:
        cursor.execute(
            """
            DELETE FROM stock.source_d1_anchor_day_observations
            WHERE anchor_id = ANY(%s::bigint[])
              AND target_session > %s
            RETURNING target_session, source_symbol, anchor_id
            """,
            (changed_birth_anchor_ids, target_session),
        )
        removed_limit_inputs = cursor.fetchall()

    missing_uids = sorted(
        {
            obs.anchor_uid
            for obs in active_observations
            if obs.anchor_uid not in anchor_id_by_uid
        }
    )
    if missing_uids:
        cursor.execute(
            "SELECT anchor_uid, id FROM stock.source_d1_anchors WHERE anchor_uid = ANY(%s::text[])",
            (missing_uids,),
        )
        for uid, aid in cursor.fetchall():
            anchor_id_by_uid[uid] = int(aid)

    obs_rows_by_key: dict[int, tuple[Any, ...]] = {}
    for obs in active_observations:
        aid = anchor_id_by_uid.get(obs.anchor_uid)
        if aid is None:
            continue
        r1_num, r1_den = _retention_pair(
            obs.impulse_retention_1_numerator, obs.impulse_retention_1_denominator
        )
        r3_num, r3_den = _retention_pair(
            obs.impulse_retention_3_numerator, obs.impulse_retention_3_denominator
        )
        obs_row = (
            aid,
            obs.anchor_uid,
            target_session,
            obs.source_symbol,
            obs.structure_type,
            obs.observation_status,
            obs.state,
            obs.quality,
            obs.acceptance,
            obs.freshness,
            int(obs.breach_streak),
            int(obs.acceptance_streak),
            int(obs.test_count),
            int(obs.separated_sessions),
            bool(obs.retest_qualified),
            bool(obs.is_active),
            obs.reason,
            obs.comparability_status,
            obs.observation_capture_id,
            r1_num,
            r1_den,
            obs.impulse_retention_1_quality,
            obs.impulse_retention_1_reason,
            r3_num,
            r3_den,
            obs.impulse_retention_3_quality,
            obs.impulse_retention_3_reason,
        )
        prev_obs = obs_rows_by_key.get(aid)
        if prev_obs is not None:
            if prev_obs != obs_row:
                raise ResearchDayPgError(
                    "D1_OBSERVATION_BATCH_DUPLICATE_CONFLICT",
                    f"同批次D1逐日观察({obs.anchor_uid}, {target_session})存在重复键且内容冲突，拒绝静默覆盖。",
                )
            continue
        obs_rows_by_key[aid] = obs_row
    obs_rows = list(obs_rows_by_key.values())
    obs_inserted = 0
    obs_row_tpl = (
        "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, "
        "%s, %s, %s, %s, %s, %s, %s, %s)"
    )
    for offset in range(0, len(obs_rows), 500):
        batch = obs_rows[offset : offset + 500]
        placeholders = ", ".join(obs_row_tpl for _ in batch)
        cursor.execute(
            f"""
            INSERT INTO stock.source_d1_anchor_day_observations (
                anchor_id, anchor_uid, target_session, source_symbol, structure_type,
                observation_status, state, quality, acceptance, freshness,
                breach_streak, acceptance_streak, test_count, separated_sessions,
                retest_qualified, is_active, reason, comparability_status,
                observation_capture_id,
                impulse_retention_1_numerator, impulse_retention_1_denominator,
                impulse_retention_1_quality, impulse_retention_1_reason,
                impulse_retention_3_numerator, impulse_retention_3_denominator,
                impulse_retention_3_quality, impulse_retention_3_reason
            ) VALUES {placeholders}
            ON CONFLICT (anchor_id, target_session) DO UPDATE SET
                observation_status = EXCLUDED.observation_status,
                state = EXCLUDED.state,
                quality = EXCLUDED.quality,
                acceptance = EXCLUDED.acceptance,
                freshness = EXCLUDED.freshness,
                breach_streak = EXCLUDED.breach_streak,
                acceptance_streak = EXCLUDED.acceptance_streak,
                test_count = EXCLUDED.test_count,
                separated_sessions = EXCLUDED.separated_sessions,
                retest_qualified = EXCLUDED.retest_qualified,
                is_active = EXCLUDED.is_active,
                reason = EXCLUDED.reason,
                comparability_status = EXCLUDED.comparability_status,
                observation_capture_id = EXCLUDED.observation_capture_id,
                impulse_retention_1_numerator = EXCLUDED.impulse_retention_1_numerator,
                impulse_retention_1_denominator = EXCLUDED.impulse_retention_1_denominator,
                impulse_retention_1_quality = EXCLUDED.impulse_retention_1_quality,
                impulse_retention_1_reason = EXCLUDED.impulse_retention_1_reason,
                impulse_retention_3_numerator = EXCLUDED.impulse_retention_3_numerator,
                impulse_retention_3_denominator = EXCLUDED.impulse_retention_3_denominator,
                impulse_retention_3_quality = EXCLUDED.impulse_retention_3_quality,
                impulse_retention_3_reason = EXCLUDED.impulse_retention_3_reason
            """,
            tuple(v for row in batch for v in row),
        )
        obs_inserted += cursor.rowcount
    kept_uids = sorted({str(obs.anchor_uid) for obs in active_observations})
    if replace_scope == "FULL":
        if kept_uids:
            cursor.execute(
                """
                DELETE FROM stock.source_d1_anchor_day_observations
                WHERE target_session = %s
                  AND NOT (anchor_uid = ANY(%s::text[]))
                """,
                (target_session, kept_uids),
            )
        else:
            cursor.execute(
                "DELETE FROM stock.source_d1_anchor_day_observations WHERE target_session = %s",
                (target_session,),
            )
        cursor.execute(
            """
            DELETE FROM stock.source_d1_anchors a
            WHERE a.created_session = %s
              AND NOT EXISTS (
                  SELECT 1 FROM stock.source_d1_anchor_day_observations o
                  WHERE o.anchor_id = a.id
              )
            """,
            (target_session,),
        )
    elif replace_scope == "SCOPED" and scoped_symbols and scoped_structure_types:
        sym_list = sorted({str(s) for s in scoped_symbols})
        st_list = sorted({str(s) for s in scoped_structure_types})
        created_clause = (
            " AND a.created_session = %s" if scoped_created_session is not None else ""
        )
        extra_params: tuple[Any, ...] = (
            (scoped_created_session,) if scoped_created_session is not None else ()
        )
        if kept_uids:
            cursor.execute(
                f"""
                DELETE FROM stock.source_d1_anchor_day_observations o
                USING stock.source_d1_anchors a
                WHERE o.anchor_id = a.id
                  AND o.target_session = %s
                  AND o.source_symbol = ANY(%s::text[])
                  AND o.structure_type = ANY(%s::text[])
                  {created_clause}
                  AND NOT (o.anchor_uid = ANY(%s::text[]))
                """,
                (target_session, sym_list, st_list, *extra_params, kept_uids),
            )
        else:
            cursor.execute(
                f"""
                DELETE FROM stock.source_d1_anchor_day_observations o
                USING stock.source_d1_anchors a
                WHERE o.anchor_id = a.id
                  AND o.target_session = %s
                  AND o.source_symbol = ANY(%s::text[])
                  AND o.structure_type = ANY(%s::text[])
                  {created_clause}
                """,
                (target_session, sym_list, st_list, *extra_params),
            )
        anchor_created = scoped_created_session or target_session
        cursor.execute(
            """
            DELETE FROM stock.source_d1_anchors a
            WHERE a.created_session = %s
              AND a.source_symbol = ANY(%s::text[])
              AND a.structure_type = ANY(%s::text[])
              AND NOT EXISTS (
                  SELECT 1 FROM stock.source_d1_anchor_day_observations o
                  WHERE o.anchor_id = a.id
              )
            """,
            (anchor_created, sym_list, st_list),
        )
    structure_facts_updated = 0
    if structure_day_updates:
        update_params: list[tuple[Any, ...]] = []
        expected_keys: list[tuple[date, str, str]] = []
        for item in structure_day_updates:
            l_num, l_den = _ratio_pair(item.get("lower"))
            u_num, u_den = _ratio_pair(item.get("upper"))
            key_triple = (
                item["target_session"],
                str(item["source_symbol"]),
                str(item["structure_type"]),
            )
            expected_keys.append(key_triple)
            update_params.append(
                (
                    item["generation_state"],
                    item.get("generation_reason"),
                    item.get("anchor_created_session"),
                    item.get("anchor_available_from_session"),
                    item.get("anchor_test_from_session"),
                    item.get("coordinate_id"),
                    item.get("relation"),
                    l_num,
                    l_den,
                    u_num,
                    u_den,
                    item.get("source_ref"),
                    key_triple[0],
                    key_triple[1],
                    key_triple[2],
                )
            )
        expected_key_set = set(expected_keys)
        cursor.execute(
            """
            SELECT target_session, source_symbol, structure_type
            FROM stock.source_d1_structure_day_facts
            WHERE target_session = ANY(%s::date[])
              AND source_symbol = ANY(%s::text[])
              AND structure_type = ANY(%s::text[])
            """,
            (
                sorted({k[0] for k in expected_key_set}),
                sorted({k[1] for k in expected_key_set}),
                sorted({k[2] for k in expected_key_set}),
            ),
        )
        existing_keys = {
            (row[0], str(row[1]), str(row[2])) for row in cursor.fetchall()
        }
        missing_keys = sorted(expected_key_set - existing_keys)
        if missing_keys:
            sample = ", ".join(
                f"{d.isoformat()}/{s}/{t}" for d, s, t in missing_keys[:5]
            )
            raise ResearchDayPgError(
                "D1_STRUCTURE_DAY_FACT_MISSING",
                f"动态MA结构日事实缺少目标行({len(missing_keys)}条，样例: {sample})，拒绝提交半成品锚点与观察，请先补齐D1结构日事实。",
            )
        update_sql = """
            UPDATE stock.source_d1_structure_day_facts
            SET generation_state = %s,
                generation_reason = %s,
                anchor_created_session = %s,
                anchor_available_from_session = %s,
                anchor_test_from_session = %s,
                coordinate_id = %s,
                relation = %s,
                lower_numerator = %s,
                lower_denominator = %s,
                upper_numerator = %s,
                upper_denominator = %s,
                source_ref = %s
            WHERE target_session = %s
              AND source_symbol = %s
              AND structure_type = %s
        """
        for param in update_params:
            cursor.execute(update_sql, param)
            if cursor.rowcount != 1:
                raise ResearchDayPgError(
                    "D1_STRUCTURE_DAY_FACT_UPDATE_MISMATCH",
                    f"动态MA结构日事实更新匹配行数异常({cursor.rowcount}!=1): {param[12]}/{param[13]}/{param[14]}",
                )
            structure_facts_updated += int(cursor.rowcount)
    from .limit_research import refresh_limit_structure_dependencies

    current_limit_inputs = read_limit_structure_inputs()
    changed_limit_inputs = [
        (target_session, symbol, anchor)
        for anchor, symbol in prior_limit_inputs.keys() | current_limit_inputs.keys()
        if prior_limit_inputs.get((anchor, symbol))
        != current_limit_inputs.get((anchor, symbol))
    ]
    if specialty_ready:
        refresh_limit_structure_dependencies(
            cursor,
            changes=tuple(set(changed_limit_inputs + removed_limit_inputs)),
            cutoff=research_cutoff or target_session,
        )
    return {
        "anchors_upserted": len(anchor_id_by_uid),
        "observations_upserted": obs_inserted,
        "structure_facts_updated": structure_facts_updated,
    }


def persist_d1_active_anchors_and_observations(
    config: Mapping[str, Any],
    *,
    target_session: date,
    active_anchors: Sequence[Any],
    active_observations: Sequence[Any],
    replace_scope: str = "FULL",
    scoped_symbols: Sequence[str] | None = None,
    scoped_structure_types: Sequence[str] | None = None,
    scoped_created_session: date | None = None,
    structure_day_updates: Sequence[Mapping[str, Any]] | None = None,
    research_cutoff: date | None = None,
) -> dict[str, int]:
    """在独立事务中持久化D1稳定出生锚、当日全量支撑观察及同日结构事实同步（供动态MA局部补齐调用）。"""
    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _conn,
        cursor,
        _scope,
    ):
        return persist_d1_active_anchors_and_observations_in_cursor(
            cursor,
            specialty_ready=source_raw.has_applied_migration(config, 126),
            target_session=target_session,
            active_anchors=active_anchors,
            active_observations=active_observations,
            replace_scope=replace_scope,
            scoped_symbols=scoped_symbols,
            scoped_structure_types=scoped_structure_types,
            scoped_created_session=scoped_created_session,
            structure_day_updates=structure_day_updates,
            research_cutoff=research_cutoff,
        )


def read_d1_active_support_observations(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_symbol: str | None = None,
    anchor_uid: str | None = None,
    include_inactive: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """只读读取指定交易日已落库的D1稳定出生锚全量支撑观察事实，按证券代码分组供D0/D2与风险消费。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        if get_module_session_read_state_in_cursor(
            cursor,
            module_code="D1",
            target_session=target_session,
            legacy_readback=True,
        )["blocked"]:
            return {}
        where = ["o.target_session = %s", "a.relation = 'SUPPORT'"]
        params: list[Any] = [target_session]
        if source_symbol is not None:
            where.append("o.source_symbol = %s")
            params.append(source_symbol)
        if anchor_uid is not None:
            where.append("o.anchor_uid = %s")
            params.append(anchor_uid)
        if not include_inactive:
            where.append("o.is_active = TRUE")
        rows = cursor.execute(
            f"""
            SELECT o.anchor_id, o.anchor_uid, o.source_symbol, o.structure_type,
                   a.created_session, a.available_from_session, a.test_from_session,
                   a.coordinate_id, a.lower_numerator, a.lower_denominator,
                   a.upper_numerator, a.upper_denominator,
                   a.source_event_id, a.source_ref,
                   o.observation_status,
                   o.state AS after_state, o.quality AS after_quality,
                   o.acceptance AS after_acceptance, o.freshness AS after_freshness,
                   o.breach_streak AS after_breach_streak,
                   o.acceptance_streak AS after_acceptance_streak,
                   o.test_count AS after_test_count,
                   o.separated_sessions AS after_separated_sessions,
                   o.retest_qualified AS after_retest_qualified,
                   o.is_active, o.reason, o.comparability_status,
                   o.impulse_retention_1_numerator, o.impulse_retention_1_denominator,
                   o.impulse_retention_1_quality, o.impulse_retention_1_reason,
                   o.impulse_retention_3_numerator, o.impulse_retention_3_denominator,
                   o.impulse_retention_3_quality, o.impulse_retention_3_reason
            FROM stock.source_d1_anchor_day_observations o
            JOIN stock.source_d1_anchors a ON a.id = o.anchor_id
            WHERE {" AND ".join(where)}
            ORDER BY o.source_symbol, a.created_session DESC, o.structure_type, o.anchor_id
            """,
            tuple(params),
        ).fetchall()
        cols = [d[0] for d in cursor.description]
        grouped: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            item = dict(zip(cols, r))
            if item["lower_numerator"] is not None and item["lower_denominator"]:
                item["lower"] = Fraction(Decimal(item["lower_numerator"])) / Fraction(
                    Decimal(item["lower_denominator"])
                )
            else:
                item["lower"] = None
            if item["upper_numerator"] is not None and item["upper_denominator"]:
                item["upper"] = Fraction(Decimal(item["upper_numerator"])) / Fraction(
                    Decimal(item["upper_denominator"])
                )
            else:
                item["upper"] = None
            grouped.setdefault(item["source_symbol"], []).append(item)
        return grouped


def read_d1_symbol_anchor_day_facts(
    config: Mapping[str, Any],
    *,
    target_session: date,
    previous_session: date | None,
    source_symbol: str,
) -> list[dict[str, Any]]:
    """只读读取单股当日现役 D1 稳定锚逐日观察，并仅在同锚前日存在真实观察时关联前态。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        if get_module_session_read_state_in_cursor(
            cursor,
            module_code="D1",
            target_session=target_session,
            legacy_readback=True,
        )["blocked"]:
            return []
        eff_prev = previous_session
        if (
            eff_prev is not None
            and get_module_session_read_state_in_cursor(
                cursor,
                module_code="D1",
                target_session=eff_prev,
                legacy_readback=True,
            )["blocked"]
        ):
            eff_prev = None
        rows = cursor.execute(
            """
            SELECT o.anchor_id, o.anchor_uid, o.source_symbol, o.structure_type,
                   a.relation, a.created_session, a.available_from_session,
                   a.test_from_session, a.coordinate_id,
                   a.lower_numerator, a.lower_denominator,
                   a.upper_numerator, a.upper_denominator,
                   o.observation_status, o.state AS target_state,
                   o.quality AS target_quality, o.is_active,
                   o.reason, o.comparability_status,
                   prev.state AS previous_state,
                   prev.quality AS previous_quality,
                   prev.observation_status AS previous_observation_status
            FROM stock.source_d1_anchor_day_observations o
            JOIN stock.source_d1_anchors a ON a.id = o.anchor_id
            LEFT JOIN stock.source_d1_anchor_day_observations prev
              ON prev.anchor_id = o.anchor_id
             AND prev.target_session = %s
            WHERE o.target_session = %s
              AND o.source_symbol = %s
            ORDER BY a.created_session DESC, o.structure_type, o.anchor_id
            """,
            (eff_prev, target_session, source_symbol),
        ).fetchall()
        cols = [d[0] for d in cursor.description]
        results: list[dict[str, Any]] = []
        for raw_row in rows:
            item = dict(zip(cols, raw_row))
            lower_val = (
                str(
                    Fraction(Decimal(item["lower_numerator"]))
                    / Fraction(Decimal(item["lower_denominator"]))
                )
                if item["lower_numerator"] is not None and item["lower_denominator"]
                else None
            )
            upper_val = (
                str(
                    Fraction(Decimal(item["upper_numerator"]))
                    / Fraction(Decimal(item["upper_denominator"]))
                )
                if item["upper_numerator"] is not None and item["upper_denominator"]
                else None
            )
            created_day = item["created_session"]
            prev_state = item["previous_state"]
            target_state = item["target_state"]
            if prev_state is not None:
                prev_state_out = str(prev_state)
                if target_state is not None and item["comparability_status"] not in {
                    "NOT_COMPARABLE",
                    "UNKNOWN",
                }:
                    change_cls = (
                        "UNCHANGED" if prev_state == target_state else "STATE_CHANGED"
                    )
                else:
                    change_cls = "NOT_COMPARABLE"
            elif created_day == target_session:
                prev_state_out = "NOT_APPLICABLE"
                change_cls = "NEW_ANCHOR"
            else:
                prev_state_out = "NOT_COMPUTED"
                change_cls = "NOT_COMPUTED"
            results.append(
                {
                    "anchor_id": int(item["anchor_id"]),
                    "anchor_uid": item["anchor_uid"],
                    "structure_type": item["structure_type"],
                    "relation": item["relation"],
                    "anchor_session": (
                        created_day.isoformat()
                        if isinstance(created_day, date)
                        else str(created_day)
                    ),
                    "available_from_session": (
                        item["available_from_session"].isoformat()
                        if isinstance(item["available_from_session"], date)
                        else None
                    ),
                    "test_from_session": (
                        item["test_from_session"].isoformat()
                        if isinstance(item["test_from_session"], date)
                        else None
                    ),
                    "coordinate_id": item["coordinate_id"],
                    "generation_status": item["observation_status"],
                    "previous_session": (
                        previous_session.isoformat()
                        if isinstance(previous_session, date)
                        else None
                    ),
                    "previous_state": prev_state_out,
                    "target_state": target_state,
                    "target_quality": item["target_quality"],
                    "is_active": bool(item["is_active"]),
                    "comparability_status": item["comparability_status"],
                    "change_classification": change_cls,
                    "reason": item["reason"],
                    "lower": lower_val,
                    "upper": upper_val,
                    "lower_touch_followup": {
                        "first_touch_status": "NOT_APPLICABLE",
                        "first_proved_touch": None,
                        "note": "旧source_research_events已退役；本项展示现役D1稳定锚逐日观察，不伪造源级触线。",
                    },
                    "fact_source": "source_d1_anchor_day_observations",
                }
            )
        return results


def read_source_research_day_scope(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
) -> dict[str, Any]:
    """读取单日D1 typed事实的唯一已保存窗口键，不计算或修改事实。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
    ):
        raise ResearchDayPgError("RESEARCH_DAY_QUERY_INVALID", "PG研究事实范围键无效")
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _,
        cursor,
        _connection_identity,
    ):
        cursor.execute(
            "SELECT to_regclass('source_d1_structure_day_facts') IS NOT NULL"
        )
        if cursor.fetchone() != (True,):
            return {
                "status": "NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "source_capture_id": source_capture_id,
                "d1_history_session_count": None,
                "scope_count": 0,
                "database_write_attempted": False,
                "ddl_executed": False,
                "dml_executed": False,
            }
        cursor.execute(
            "SELECT DISTINCT d1_history_session_count, target_capture_id, "
            "history_window_start, history_window_end, calendar_id, "
            "calendar_revision, producer_contract, producer_version, "
            "material_change_contract, research_mode, price_coordinate "
            "FROM source_d1_structure_day_facts "
            "WHERE target_session=%s AND source_capture_id=%s "
            "AND producer_version=ANY(%s) "
            "ORDER BY d1_history_session_count, target_capture_id, "
            "history_window_start, history_window_end, calendar_id, calendar_revision, "
            "producer_contract, producer_version, material_change_contract, "
            "research_mode, price_coordinate",
            (
                target_session,
                source_capture_id,
                list(_D1_SUPPORTED_PRODUCER_VERSIONS),
            ),
        )
        scopes = _select_preferred_d1_scopes(
            cursor.fetchall(),
            version_index=7,
            comparable_indices=(0, 1, 2, 3, 4, 5, 6, 8, 9, 10),
        )
    if not scopes:
        return {
            "status": "NOT_COMPUTED",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "d1_history_session_count": None,
            "scope_count": 0,
            "database_write_attempted": False,
            "ddl_executed": False,
            "dml_executed": False,
        }
    if len(scopes) != 1:
        raise ResearchDayPgError(
            "RESEARCH_DAY_SCOPE_AMBIGUOUS",
            "同一目标日和来源包对应多个D1静态事实读取键",
        )
    return {
        "status": "SAVED_SCOPE_UNIQUE",
        "target_session": target_session.isoformat(),
        "source_capture_id": source_capture_id,
        "d1_history_session_count": scopes[0][0],
        "target_capture_id": scopes[0][1],
        "history_window_start": scopes[0][2].isoformat(),
        "history_window_end": scopes[0][3].isoformat(),
        "calendar_id": scopes[0][4],
        "calendar_revision": scopes[0][5],
        "producer_contract": scopes[0][6],
        "producer_version": scopes[0][7],
        "material_change_contract": scopes[0][8],
        "research_mode": scopes[0][9],
        "price_coordinate": scopes[0][10],
        "scope_count": 1,
        "database_write_attempted": False,
        "ddl_executed": False,
        "dml_executed": False,
    }


def read_source_board_comparison(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    d1_history_session_count: int,
    history_session_count: int | None = None,
    snapshot_ids: Mapping[str, int | None],
    board_a_kind: str,
    board_a_native_id: str,
    board_b_kind: str,
    board_b_native_id: str,
) -> dict[str, Any]:
    """在同一只读快照内比较两个当前板块及其已存来源级事实。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(d1_history_session_count) is not int
        or not 1 <= d1_history_session_count <= 32767
        or history_session_count is not None
        and (
            type(history_session_count) is not int
            or not 1 <= history_session_count <= 250
        )
        or not isinstance(snapshot_ids, Mapping)
        or set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
        or board_a_kind not in {"INDUSTRY", "CONCEPT"}
        or board_b_kind not in {"INDUSTRY", "CONCEPT"}
        or not isinstance(board_a_native_id, str)
        or not board_a_native_id.strip()
        or not isinstance(board_b_native_id, str)
        or not board_b_native_id.strip()
    ):
        raise ResearchDayPgError("BOARD_COMPARISON_QUERY_INVALID", "双板块比较键无效")
    selected = (
        (board_a_kind, board_a_native_id),
        (board_b_kind, board_b_native_id),
    )
    if selected[0] == selected[1]:
        raise ResearchDayPgError(
            "BOARD_COMPARISON_DUPLICATE", "请选择两个不同的精确板块"
        )
    for kind, snapshot_id in snapshot_ids.items():
        if snapshot_id is not None and (
            type(snapshot_id) is not int or snapshot_id <= 0
        ):
            raise ResearchDayPgError(
                "BOARD_COMPARISON_SNAPSHOT_INVALID", "板块快照编号无效"
            )
    for kind, _native_id in selected:
        if snapshot_ids[kind] is None:
            raise ResearchDayPgError(
                "BOARD_COMPARISON_SNAPSHOT_MISSING",
                f"所选{kind}板块缺少精确成员快照",
            )

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _,
        cursor,
        _connection_identity,
    ):
        for kind, snapshot_id in snapshot_ids.items():
            if snapshot_id is None:
                continue
            expected_source_kind = (
                "TDX_TDXHY_CFG" if kind == "INDUSTRY" else "TDX_INFOHARBOR_BLOCK_DAT"
            )
            cursor.execute(
                "SELECT source_kind,research_mode FROM tdx_sector_source_snapshots "
                "WHERE snapshot_id=%s",
                (snapshot_id,),
            )
            if cursor.fetchone() != (
                expected_source_kind,
                "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT",
            ):
                raise ResearchDayPgError(
                    "BOARD_COMPARISON_SNAPSHOT_MISMATCH",
                    f"{kind}成员快照来源或NON_PIT身份不匹配",
                )

        cursor.execute(
            "SELECT c.capture_id,c.provider,c.range_start_session,"
            "c.range_end_session,c.price_coordinates,"
            "count(r.source_symbol)::bigint,"
            "count(DISTINCT r.source_symbol)::bigint "
            "FROM source_captures c LEFT JOIN source_raw_daily r "
            "ON r.source_capture_id=c.capture_id AND r.session_date=%s "
            "WHERE c.capture_id=%s "
            "GROUP BY c.capture_id,c.provider,c.range_start_session,"
            "c.range_end_session,c.price_coordinates "
            "ORDER BY c.capture_id LIMIT 2",
            (target_session, source_capture_id),
        )
        captures = cursor.fetchall()
        if len(captures) != 1:
            raise ResearchDayPgError(
                "BOARD_COMPARISON_SOURCE_VERSION_AMBIGUOUS",
                "目标日期与来源捕获没有唯一Raw事实范围",
            )
        (
            target_capture_id,
            capture_provider,
            capture_range_start,
            capture_range_end,
            price_coordinates,
            source_row_count,
            source_symbol_count,
        ) = captures[0]
        capture_scope_valid = (
            capture_provider == "BAOSTOCK"
            and capture_range_start is not None
            and capture_range_start <= target_session
            and capture_range_end is not None
            and target_session <= capture_range_end
            and set(price_coordinates or ()) == {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
        )
        cursor.execute(
            "SELECT source_symbol FROM source_raw_daily "
            "WHERE session_date=%s AND source_capture_id=%s "
            "ORDER BY source_symbol",
            (target_session, source_capture_id),
        )
        source_symbols = {row[0] for row in cursor.fetchall()}
        source_pool_status = (
            "AVAILABLE"
            if capture_scope_valid
            and source_row_count > 0
            and source_row_count == source_symbol_count
            and len(source_symbols) == source_symbol_count
            else "INCOMPLETE"
        )

        board_sets: list[set[str]] = []
        board_sizes: list[int] = []
        for kind, native_id in selected:
            cursor.execute(
                "SELECT c.id FROM tdx_sector_catalog c "
                "WHERE c.snapshot_id=%s AND c.board_kind=%s AND c.board_native_id=%s",
                (snapshot_ids[kind], kind, native_id),
            )
            catalog_ids = [int(row[0]) for row in cursor.fetchall()]
            if len(catalog_ids) != 1:
                raise ResearchDayPgError(
                    "BOARD_COMPARISON_BOARD_NOT_UNIQUE",
                    "精确板块在绑定快照中不存在或不唯一",
                )
            cursor.execute(
                "SELECT source_symbol FROM tdx_sector_members "
                "WHERE catalog_id=%s ORDER BY source_symbol",
                (catalog_ids[0],),
            )
            members = {row[0] for row in cursor.fetchall()}
            board_sizes.append(len(members))
            board_sets.append(members)

        cursor.execute(
            "SELECT DISTINCT before_capture_id,producer_version,algorithm_contract,"
            "session_contract,before_source_count,target_source_count,"
            "union_source_count,before_window_start,target_window_start,calendar_id,"
            "calendar_revision,source_time_quality,source_clock_role,"
            "source_available_at,research_mode,price_coordinate,source_capture_id,"
            "before_session FROM source_d0_launch_day_facts "
            "WHERE target_session=%s AND source_capture_id=%s AND target_capture_id=%s "
            "AND producer_version=%s "
            "ORDER BY before_capture_id,producer_version,algorithm_contract,"
            "session_contract,calendar_revision",
            (
                target_session,
                source_capture_id,
                target_capture_id,
                _D0_LAUNCH_PRODUCER_VERSION,
            ),
        )
        d0_scopes = cursor.fetchall()
        d0_by_symbol: dict[str, tuple[str | None, str | None]] = {}
        d0_status = "NOT_COMPUTED"
        d0_scope = None
        if d0_scopes:
            from stock_a.research.entry_context.sessions import _load_calendar

            _payload, _metadata, calendar_revision, sessions = _load_calendar(
                target_session
            )
            target_index = sessions.index(target_session)
            before_session = sessions[target_index - 1] if target_index > 0 else None
            if before_session is None:
                d0_status = "NOT_COMPARABLE"
            else:
                try:
                    d0_scope = _select_verified_d0_scope(
                        d0_scopes,
                        target_session=target_session,
                        before_session=before_session,
                        calendar_revision=calendar_revision,
                        source_capture_id=source_capture_id,
                        expected_source_count=source_symbol_count,
                    )
                except ResearchDayPgError as error:
                    d0_status = (
                        "AMBIGUOUS"
                        if error.code == "RESEARCH_DAY_D0_SCOPE_AMBIGUOUS"
                        else "NOT_COMPARABLE"
                    )
        if d0_scope is not None:
            d0_predicate = (
                "target_session=%s AND source_capture_id=%s "
                "AND before_capture_id=%s AND target_capture_id=%s "
                "AND producer_version=%s AND algorithm_contract=%s "
                "AND session_contract=%s AND calendar_revision=%s"
            )
            d0_params = (
                target_session,
                source_capture_id,
                d0_scope[0],
                target_capture_id,
                d0_scope[1],
                d0_scope[2],
                d0_scope[3],
                d0_scope[10],
            )
            cursor.execute(
                "SELECT source_symbol,transition,after_state "
                f"FROM source_d0_launch_day_facts WHERE {d0_predicate} "
                "AND after_state IS NOT NULL",
                d0_params,
            )
            rows = cursor.fetchall()
            d0_by_symbol = {row[0]: (row[1], row[2]) for row in rows}
            d0_target_symbols = {row[0] for row in rows}
            d0_status = (
                "AVAILABLE"
                if len(rows) == source_symbol_count
                and len(d0_by_symbol) == source_symbol_count
                and d0_target_symbols == source_symbols
                else "INCOMPLETE"
            )

        seed_scope_predicate = (
            "s.target_session=%s AND s.source_capture_id=%s AND s.producer_version=%s"
        )
        seed_scope_parameters: list[Any] = [
            target_session,
            source_capture_id,
            _SEED_PRODUCER_VERSION,
        ]
        if history_session_count is not None:
            seed_scope_predicate += " AND s.history_session_count=%s"
            seed_scope_parameters.append(history_session_count)
        cursor.execute(
            "SELECT s.producer_contract,s.producer_version,"
            "s.history_session_count,s.calendar_id,s.calendar_revision,"
            "s.research_mode,s.price_coordinate,count(*)::bigint,"
            "count(DISTINCT s.source_symbol)::bigint,"
            "count(*) FILTER (WHERE EXISTS (SELECT 1 FROM source_raw_daily r "
            "WHERE r.session_date=s.target_session "
            "AND r.source_capture_id=s.source_capture_id "
            "AND r.source_symbol=s.source_symbol))::bigint, "
            "count(*) FILTER (WHERE EXISTS (SELECT 1 FROM source_symbol_price_profiles p "
            "WHERE p.target_session=s.target_session "
            "AND p.source_capture_id=s.source_capture_id "
            "AND p.source_symbol=s.source_symbol "
            "AND p.history_window_start=s.history_window_start "
            "AND p.history_window_end=s.history_window_end "
            "AND p.history_requested_session_count=s.history_session_count "
            "AND p.history_calendar_id=s.calendar_id "
            "AND (p.history_calendar_revision=s.calendar_revision OR "
            "strpos('+' || p.history_calendar_revision || '+', '+' || "
            "to_char(s.target_session, 'YYYY') || ':' || s.calendar_revision || '+') > 0) "
            "AND p.price_coordinate=s.price_coordinate))::bigint, "
            "s.ranking_universe_count,s.evaluation_universe_count "
            "FROM source_pool_seed_day_facts s "
            f"WHERE {seed_scope_predicate} "
            "GROUP BY s.producer_contract,s.producer_version,"
            "s.history_session_count,s.calendar_id,s.calendar_revision,"
            "s.research_mode,s.price_coordinate,"
            "s.ranking_universe_count,s.evaluation_universe_count "
            "ORDER BY s.producer_version,s.history_session_count",
            tuple(seed_scope_parameters),
        )
        seed_scopes = cursor.fetchall()
        candidate_seed_scopes, complete_seed_scopes = _select_complete_seed_scopes(
            seed_scopes,
            expected_source_count=len(source_symbols),
            history_session_count=history_session_count,
        )
        seed_scope = None
        seed_by_symbol: dict[str, str] = {}
        seed_status = "NOT_COMPUTED"
        if len(candidate_seed_scopes) > 1:
            seed_status = "AMBIGUOUS"
        elif len(complete_seed_scopes) == 1:
            seed_scope = complete_seed_scopes[0]
            if (
                seed_scope[5] == "NON_PIT_RETROSPECTIVE"
                and seed_scope[6] == "FORWARD_ADJUSTED"
            ):
                cursor.execute(
                    "SELECT source_symbol,source_seed_state FROM source_pool_seed_day_facts "
                    "WHERE target_session=%s AND source_capture_id=%s "
                    "AND producer_contract=%s AND producer_version=%s "
                    "AND history_session_count=%s AND calendar_id=%s AND calendar_revision=%s "
                    "AND research_mode=%s AND price_coordinate=%s "
                    "AND ranking_universe_count IS NOT DISTINCT FROM %s "
                    "AND evaluation_universe_count IS NOT DISTINCT FROM %s",
                    (
                        target_session,
                        source_capture_id,
                        *seed_scope[0:7],
                        *seed_scope[11:13],
                    ),
                )
                rows = cursor.fetchall()
                seed_by_symbol = {row[0]: row[1] or "UNKNOWN" for row in rows}
                seed_status = (
                    "AVAILABLE"
                    if len(seed_by_symbol) == source_symbol_count
                    and {row[0] for row in rows} == source_symbols
                    else "INCOMPLETE"
                )
            else:
                seed_scope = None
                seed_status = "UNKNOWN"
        elif len(complete_seed_scopes) > 1 or len(candidate_seed_scopes) > 1:
            seed_status = "AMBIGUOUS"
        elif candidate_seed_scopes:
            seed_status = "INCOMPLETE"

        cursor.execute(
            "SELECT DISTINCT d1_history_session_count,calendar_id,"
            "calendar_revision,producer_contract,producer_version,"
            "material_change_contract,research_mode,price_coordinate,"
            "history_window_start,history_window_end "
            "FROM source_d1_structure_day_facts "
            "WHERE target_session=%s AND source_capture_id=%s AND target_capture_id=%s "
            "AND producer_version=ANY(%s) AND d1_history_session_count=%s "
            "ORDER BY calendar_revision,producer_contract,producer_version,"
            "history_window_start,history_window_end",
            (
                target_session,
                source_capture_id,
                target_capture_id,
                list(_D1_SUPPORTED_PRODUCER_VERSIONS),
                d1_history_session_count,
            ),
        )
        d1_scopes = _select_preferred_d1_scopes(
            cursor.fetchall(),
            version_index=4,
            comparable_indices=(0, 1, 2, 3, 5, 6, 7, 8, 9),
        )
        d1_by_symbol: dict[str, tuple[str, int, int, frozenset[str]]] = {}
        d1_status = "NOT_COMPUTED"
        if len(d1_scopes) == 1:
            d1_scope = d1_scopes[0]
            if (
                d1_scope[6] == "NON_PIT_RETROSPECTIVE"
                and d1_scope[7] == "FORWARD_ADJUSTED"
            ):
                cursor.execute(
                    "SELECT source_symbol,"
                    "array_agg(DISTINCT target_price_quality ORDER BY target_price_quality),"
                    "coalesce(sum(material_change_anchor_count),0)::bigint,count(*)::int,"
                    "array_agg(DISTINCT structure_type ORDER BY structure_type) "
                    "FROM source_d1_structure_day_facts "
                    "WHERE target_session=%s AND source_capture_id=%s AND target_capture_id=%s "
                    "AND d1_history_session_count=%s AND calendar_revision=%s "
                    "AND calendar_id=%s AND producer_contract=%s "
                    "AND producer_version=%s "
                    "AND material_change_contract=%s AND research_mode=%s "
                    "AND price_coordinate=%s AND history_window_start=%s "
                    "AND history_window_end=%s "
                    "GROUP BY source_symbol",
                    (
                        target_session,
                        source_capture_id,
                        target_capture_id,
                        d1_scope[0],
                        d1_scope[2],
                        d1_scope[1],
                        *d1_scope[3:8],
                        d1_scope[8],
                        d1_scope[9],
                    ),
                )
                rows = cursor.fetchall()
                d1_by_symbol = {
                    row[0]: (
                        "OBSERVED"
                        if set(row[1] or ()) == {"OBSERVED"}
                        else "UNKNOWN"
                        if "UNKNOWN" in set(row[1] or ())
                        else "PARTIAL",
                        int(row[2] or 0),
                        int(row[3]),
                        frozenset(row[4] or ()),
                    )
                    for row in rows
                }
                expected_compare_d1_count = len(
                    _expected_d1_structure_types(d1_scope[4])
                )
                d1_status = (
                    "AVAILABLE"
                    if len(d1_by_symbol) == source_symbol_count
                    and all(
                        item[2] == expected_compare_d1_count
                        and item[3]
                        == frozenset(_expected_d1_structure_types(d1_scope[4]))
                        for item in d1_by_symbol.values()
                    )
                    else "INCOMPLETE"
                )
            else:
                d1_status = "UNKNOWN"
        elif len(d1_scopes) > 1:
            d1_status = "AMBIGUOUS"

    intersection = board_sets[0] & board_sets[1]
    union = board_sets[0] | board_sets[1]
    set_groups = {
        "board_a": board_sets[0],
        "board_b": board_sets[1],
        "intersection": intersection,
        "board_a_only": board_sets[0] - board_sets[1],
        "board_b_only": board_sets[1] - board_sets[0],
        "union_deduplicated": union,
    }

    def cohort_summary(symbols: set[str]) -> dict[str, Any]:
        in_source = symbols & source_symbols
        new_symbols = {
            symbol
            for symbol in in_source
            if d0_by_symbol.get(symbol, (None, None))[0] == "FALSE_TO_TRUE"
        }
        seed_symbols = in_source & seed_by_symbol.keys()
        d1_symbols = in_source & d1_by_symbol.keys()
        return {
            "membership_count": len(symbols),
            "source_pool_member_count": len(in_source),
            "source_pool_denominator": source_symbol_count,
            "d0_new_count": len(new_symbols) if d0_status == "AVAILABLE" else None,
            "seed": {
                "status": seed_status,
                "stored_member_denominator": len(seed_symbols),
                "true_count": sum(
                    seed_by_symbol[item] == "TRUE" for item in seed_symbols
                )
                if seed_status == "AVAILABLE"
                else None,
                "unknown_count": sum(
                    seed_by_symbol[item] == "UNKNOWN" for item in seed_symbols
                )
                if seed_status == "AVAILABLE"
                else None,
            },
            "target_price": {
                "status": d1_status,
                "stored_member_denominator": len(d1_symbols),
                "observed_count": sum(
                    d1_by_symbol[item][0] == "OBSERVED" for item in d1_symbols
                )
                if d1_status == "AVAILABLE"
                else None,
                "unknown_count": sum(
                    d1_by_symbol[item][0] == "UNKNOWN" for item in d1_symbols
                )
                if d1_status == "AVAILABLE"
                else None,
            },
            "d1_material_member_count": sum(
                d1_by_symbol[item][1] > 0 for item in d1_symbols
            )
            if d1_status == "AVAILABLE"
            else None,
        }

    return {
        "status": "AVAILABLE" if source_pool_status == "AVAILABLE" else "INCOMPLETE",
        "target_session": target_session.isoformat(),
        "source_capture_id": source_capture_id,
        "source_pool_count": source_symbol_count,
        "d0_scope_status": d0_status,
        "seed_scope_status": seed_status,
        "seed_selection": {
            "history_session_count": int(seed_scope[2])
            if seed_scope is not None
            else None,
            "requested_history_session_count": history_session_count,
        },
        "d1_scope_status": d1_status,
        "boards": [
            {
                "board_kind": selected[index][0],
                "board_native_id": selected[index][1],
                "snapshot_member_count": board_sizes[index],
            }
            for index in range(2)
        ],
        "comparison": {
            name: cohort_summary(symbols) for name, symbols in set_groups.items()
        },
        "membership_overlap_count": len(intersection),
        "membership_union_deduplicated_count": len(union),
        "execution": {
            "transaction": "READ ONLY PG SNAPSHOT",
            "database_write_attempted": False,
            "ddl_executed": False,
            "dml_executed": False,
        },
    }


__all__ = [
    "ResearchDayPgError",
    "persist_source_research_day",
    "read_source_research_day",
    "read_source_board_comparison",
    "read_source_research_day_scope",
]
